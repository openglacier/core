//! One client connection: read requests, route them, answer each one.
#![cfg_attr(rustfmt, rustfmt_skip)]

use super::*;
use std::sync::atomic::AtomicUsize;
use crate::cancel::Cancel;

/// Why a handler stopped before its normal end.
pub(super) enum Stop {
    /// The request is answered with this response (an error, or a failed query).
    Reply(QueryResponse),
    /// The connection itself failed.
    Connection(ConnectionError),
}

impl From<QueryResponse> for Stop {
    fn from(response: QueryResponse) -> Self { Self::Reply(response) }
}

impl From<ConnectionError> for Stop {
    fn from(error: ConnectionError) -> Self { Self::Connection(error) }
}

/// What a handler returns: `Err` holds the answer it stopped on.
pub(super) type Handled = Result<(), Stop>;

pub(super) fn request_error(id: RequestId, code: impl Into<String>, message: impl Into<String>) -> Stop {
    Stop::Reply(QueryResponse::request_error(id, code, message))
}

/// Maps a failure to a request error with `code` and the failure's message.
pub(super) fn failed<E: Display>(id: RequestId, code: &'static str) -> impl FnOnce(E) -> Stop {
    move |error| request_error(id, code, error.to_string())
}

/// [`failed`] for a function answering a [`QueryResponse`].
pub(super) fn failure<E: Display>(id: RequestId, code: &'static str) -> impl FnOnce(E) -> QueryResponse {
    move |error| QueryResponse::request_error(id, code, error.to_string())
}

pub(super) fn auth_failed(id: RequestId) -> impl FnOnce(crate::AuthError) -> Stop {
    failed(id, "auth.failed")
}

pub(super) fn store_failed(id: RequestId) -> impl FnOnce(FileStoreError) -> Stop {
    move |error| Stop::Reply(file_store_query_error(id, error))
}

/// A request that reached a handler it does not belong to.
pub(super) fn routing_error(id: RequestId, detail: &str) -> QueryResponse {
    debug::log(DebugTopic::Core, None, format!("routing invariant violated for request {id}: {detail}"));
    QueryResponse::request_error(id, "operation.internal_error", format!("internal routing error: {detail}"))
}

pub(super) fn diverged(id: RequestId) -> Handled {
    Err(routing_error(id, "handler domain and routed variant diverged").into())
}

pub(super) fn reply(writer: &mut Writer, id: RequestId, data: JsonValue) -> Result<(), ConnectionError> {
    write_operation_response(writer, &OperationResponse::new(id, data))
}

/// Answers `id` with `data`, then the raw bytes of `source` it announces, holding the writer between the two: nothing
/// else, not even an event, comes in between. The bytes copied.
pub(super) fn reply_then_raw(writer: &Writer, id: RequestId, data: JsonValue, source: &mut dyn io::Read) -> Result<u64, ConnectionError> {
    let header = operation_response_bytes(&OperationResponse::new(id, data)).map_err(ConnectionError::Encode)?;
    let mut stream = writer.raw();
    let copied = stream.write_all(&header).and_then(|()| io::copy(source, &mut *stream)).map_err(ConnectionError::Write)?;
    super::activity::note_bytes(header.len() + usize::try_from(copied).unwrap_or(usize::MAX));
    Ok(copied)
}

/// Writes the whole response of `query`, then publishes the event when it succeeded.
pub(super) fn write_query_then_publish(writer: &mut Writer, cx: Cx<'_>, query: String, audience: Audience, event_type: &str, payload: JsonValue) -> Handled {
    let response = execute_request(cx.engine, QueryRequest::new(cx.id, query));
    let ok = response.is_ok();
    write_response(writer, &response)?;
    if ok { publish_durable_event(cx.engine, audience, event_type, payload); }
    Ok(())
}

pub(super) fn require_identity<'a>(principal: &'a Principal, id: RequestId, message: &str) -> Result<&'a str, Stop> {
    principal_identity_id(principal).ok_or_else(|| request_error(id, "authorization.required", message))
}

pub(super) fn authenticated_device(principal: &Principal, id: RequestId, message: &str) -> Result<(String, String), Stop> {
    match principal {
        Principal::Identity { identity_id, device_id } => Ok((identity_id.clone(), device_id.clone())),
        Principal::Anonymous => Err(request_error(id, "authorization.required", message)),
    }
}

pub(super) fn place_role(cx: Cx<'_>, identity_id: &str, place: &PlaceRecord) -> Result<PlaceRole, Stop> {
    resolve_place_role(cx, identity_id, place)?
        .ok_or_else(|| request_error(cx.id, "place.access_denied", "the identity does not have access to this Place"))
}

/// The caller's identity and the Place `place_id`, which it manages ([`require_place_owner`]): `anonymous` and
/// `not_owner` tell the refusals.
pub(super) fn owned_place<'a>(cx: Cx<'_>, principal: &'a Principal, place_id: &str, anonymous: &str, not_owner: &str) -> Result<(&'a str, PlaceRecord), Stop> {
    let identity_id = require_identity(principal, cx.id, anonymous)?;
    let place = load_place(cx, place_id)?;
    require_place_owner(cx, identity_id, &place, not_owner)?;
    Ok((identity_id, place))
}

pub(super) fn require_place_owner(cx: Cx<'_>, identity_id: &str, place: &PlaceRecord, message: &str) -> Handled {
    if !place_role(cx, identity_id, place)?.can_manage() { reject!(cx.id, "place.owner_required", message); }
    Ok(())
}

fn ensure_routed_static_authorized(settings: &ConnectionSettings, engine: Option<&Engine>, principal: &Principal, operation: &RoutedOperation) -> Handled {
    match operation.kind().access() {
        AccessPolicy::Permission { action, resource } => {
            let Some(engine) = engine else {
                reject!(operation.id(), "capability.unavailable", "this operation requires the local database engine");
            };
            ensure_authorized(settings, Cx { engine, id: operation.id() }, principal, action, resource)
        }
        AccessPolicy::Public | AccessPolicy::Authenticated | AccessPolicy::Query | AccessPolicy::DynamicPermission(_) => Ok(()),
    }
}

pub(super) fn ensure_operation_resource_authorized(settings: &ConnectionSettings, cx: Cx<'_>, principal: &Principal, operation: OperationKind, resource: &str) -> Handled {
    let (action, resource) = match operation.access() {
        AccessPolicy::DynamicPermission(action) => (action, resource),
        AccessPolicy::Permission { action, resource } => (action, resource),
        AccessPolicy::Public | AccessPolicy::Authenticated | AccessPolicy::Query => return Ok(()),
    };
    ensure_authorized(settings, cx, principal, action, resource)
}

/// `action` on `resource` for this connection, as an operation's own access policy would check it.
pub(super) fn ensure_permission(settings: &ConnectionSettings, cx: Cx<'_>, principal: &Principal, action: AuthorizationAction, resource: &str) -> Handled {
    ensure_authorized(settings, cx, principal, action, resource)
}

/// Whether this connection holds `action` on `resource`, without refusing: the admin operations a pool admin may
/// also run check it first (`policy_ops::Scope`).
pub(super) fn permission_granted(settings: &ConnectionSettings, engine: &Engine, principal: &Principal, action: AuthorizationAction, resource: &str) -> bool {
    !settings.authorization_mode.is_enforced() || authorize_connection(engine, principal, action, resource)
}

fn ensure_authorized(settings: &ConnectionSettings, cx: Cx<'_>, principal: &Principal, action: AuthorizationAction, resource: &str) -> Handled {
    if permission_granted(settings, cx.engine, principal, action, resource) {
        return Ok(());
    }
    Err(authorization_denied(cx.id, principal, action, resource).into())
}

pub(super) fn authorization_denied(id: RequestId, principal: &Principal, action: AuthorizationAction, resource: &str) -> QueryResponse {
    let message = match principal {
        Principal::Anonymous => format!("authentication is required for {} on {:?}", action.as_str(), resource),
        Principal::Identity { identity_id, .. } => format!("identity {:?} is not allowed to perform {} on {:?}", identity_id, action.as_str(), resource),
    };
    QueryResponse::request_error(id, "authorization.denied", message)
}

pub(super) fn place_role_denied(id: RequestId, context: &ExecutionContext, action: AuthorizationAction, resource: &str) -> QueryResponse {
    let message = format!( "Place grant {:?} is not allowed to perform {} on {:?} in Place {:?}", context.access.as_str(), action.as_str(), resource, context.place_id, );
    QueryResponse::request_error(id, "authorization.denied", message)
}

pub(super) fn serve_connection( connection_id: u64, stream: TcpStream, engine: Option<&Engine>, operation_router: &OperationRouter, event_engine: &EventEngine, settings: &ConnectionSettings, delegation: Option<GatewayDelegation>, ) -> Result<(), ConnectionError> {
    // A Gateway-delegated Agent provider channel can legitimately sit idle while
    // another capability (most notably llm.generate) is working. Reusing the
    // ordinary 30s connection read timeout here caused the Core side of a DB/file
    // provider channel to close while Qwen was thinking; the Gateway would then
    // try to reuse that stale channel for the next analytical query and report
    // `gateway.core_request_failed: The og-core connection was interrupted.`
    //
    // Use the dedicated Agent provider timeout on delegated channels as well as
    // on the outbound Agent->Gateway websocket. This keeps both ends of the
    // delegated provider session on the same lifetime policy without weakening
    // the timeout for normal client connections.
    let connection_read_timeout = if delegation.is_some() {
        settings.agent_provider_read_timeout
    } else {
        settings.read_timeout
    };
    stream.set_read_timeout(Some(connection_read_timeout)).map_err(ConnectionError::ConfigureSocket)?;
    stream.set_write_timeout(Some(settings.write_timeout)).map_err(ConnectionError::ConfigureSocket)?;
    stream.set_nodelay(true).map_err(ConnectionError::ConfigureSocket)?;

    let writer = Writer::new(stream.try_clone().map_err(ConnectionError::CloneSocket)?);
    let socket = stream.try_clone().map_err(ConnectionError::CloneSocket)?;
    let connection = Connection {
        id: connection_id,
        writer: writer.clone(),
        reader: BufReader::new(stream),
        events: None,
        authentication: delegation.as_ref().map(|value| ConnectionAuth::from_principal(value.principal.clone())).unwrap_or_default(),
        #[cfg(feature = "database")]
        load: None,
    };
    let turns = Turns { connection: Mutex::new(connection), in_flight: Mutex::new(0), settled: Condvar::new(), waiting: AtomicUsize::new(0), threads: AtomicUsize::new(1), closed: AtomicBool::new(false), failed: Mutex::new(None), socket, reads: Mutex::new(Vec::new()) };
    let serving = Serving { turns: &turns, engine, operation_router, event_engine, settings, delegation: delegation.as_ref() };
    thread::scope(|scope| serving.take_turns(scope, None));
    let failed = lock_unpoisoned(&turns.failed).take();
    failed.map_or(Ok(()), Err)
}

/// Requests of one connection that may run at once.
const IN_FLIGHT: usize = 8;

/// The threads serving one connection take turns: the one holding `connection` reads the next request. A read of
/// `query.execute` ([`concurrent`]) passes the turn to another thread, then runs beside the requests already in
/// flight; anything else waits until none is in flight and runs alone. A write thus sees every request read before
/// it, and every request read after it sees the write: only reads may end in another order than they came.
struct Turns {
    connection: Mutex<Connection>,
    /// Requests running beside the reader, and the wake of a turn waiting until none runs.
    in_flight: Mutex<usize>,
    settled: Condvar,
    /// Threads waiting for a turn, and threads serving the connection.
    waiting: AtomicUsize,
    threads: AtomicUsize,
    closed: AtomicBool,
    /// The first failure of the connection, which ends it.
    failed: Mutex<Option<ConnectionError>>,
    /// The socket, shut down to wake the reader when a request running beside it fails the connection.
    socket: TcpStream,
    /// The reads running beside the reader, by request id, which `query.cancel` or the end of the connection cancel.
    reads: Mutex<Vec<(RequestId, Cancel)>>,
}

impl Turns {
    /// Ends the connection, keeping its first failure: the threads waiting for a turn leave, those running a request
    /// leave once it is answered.
    fn close(&self, failure: Option<ConnectionError>) {
        if let Some(failure) = failure {
            lock_unpoisoned(&self.failed).get_or_insert(failure);
        }
        self.closed.store(true, Ordering::SeqCst);
        // No one is left to read the answers of the reads still running.
        self.cancel(None);
    }

    /// The token of a read about to run beside the reader as request `id`.
    fn track(&self, id: RequestId) -> Cancel {
        let cancel = Cancel::default();
        lock_unpoisoned(&self.reads).push((id, cancel.clone()));
        cancel
    }

    fn untrack(&self, cancel: &Cancel) {
        lock_unpoisoned(&self.reads).retain(|(_, read)| !read.same(cancel));
    }

    /// Cancels the reads running as request `id`, or all of them: whether there was one.
    fn cancel(&self, id: Option<RequestId>) -> bool {
        lock_unpoisoned(&self.reads).iter().filter(|(read, _)| id.is_none_or(|id| *read == id)).fold(false, |_, (_, cancel)| { cancel.raise(); true })
    }

    /// [`Turns::close`] from a request running beside the reader, which is woken from its read.
    fn fail(&self, failure: Option<ConnectionError>) {
        self.close(failure);
        let _ = self.socket.shutdown(std::net::Shutdown::Both);
    }

    /// Waits until no request runs beside the reader.
    fn settle(&self) {
        let mut in_flight = lock_unpoisoned(&self.in_flight);
        while *in_flight > 0 {
            in_flight = self.settled.wait(in_flight).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

/// At the end of a thread serving a connection: a thread added to it is counted out, and a panic ends the
/// connection, so that no thread waits for a turn that never comes.
struct Leaving<'a>(&'a Turns, bool);

impl Drop for Leaving<'_> {
    fn drop(&mut self) {
        if self.1 {
            self.0.threads.fetch_sub(1, Ordering::SeqCst);
        }
        if thread::panicking() {
            self.0.fail(None);
        }
    }
}

/// What the threads serving one connection share.
#[derive(Clone, Copy)]
struct Serving<'a> {
    turns: &'a Turns,
    engine: Option<&'a Engine>,
    operation_router: &'a OperationRouter,
    event_engine: &'a EventEngine,
    settings: &'a ConnectionSettings,
    delegation: Option<&'a GatewayDelegation>,
}

/// When a request was read and decoded, for its timings.
struct Timing {
    id: Option<RequestId>,
    /// The operation asked, `invalid` when the request could not be routed.
    op: &'static str,
    bytes: usize,
    started: Instant,
    decode_us: u64,
    wire_started: Instant,
}

impl<'a> Serving<'a> {
    /// Serves the connection turn after turn until it ends. `permit` admits a thread added to the connection, which
    /// leaves after a request when another thread already waits for the next turn.
    fn take_turns<'scope>(self, scope: &'scope thread::Scope<'scope, '_>, permit: Option<ConnectionPermit>) where 'a: 'scope {
        let _leaving = Leaving(self.turns, permit.is_some());
        let mut payload = Vec::with_capacity(4096);
        loop {
            self.turns.waiting.fetch_add(1, Ordering::SeqCst);
            let mut connection = lock_unpoisoned(&self.turns.connection);
            self.turns.waiting.fetch_sub(1, Ordering::SeqCst);
            if self.turns.closed.load(Ordering::SeqCst) {
                return;
            }
            match self.read(&mut connection, &mut payload) {
                Ok(Some(_)) => {}
                Ok(None) => return self.turns.close(None),
                Err(error) => return self.turns.close(Some(error)),
            }
            let (timing, routed) = self.route(connection.id, &payload);
            let mut compact = false;
            match routed {
                // Answered at once by the reader, whatever runs: it cancels a read of this connection.
                Ok((RoutedOperation::QueryCancel(Routed { id, input }), _)) => {
                    let cancelled = self.turns.cancel(Some(input.request_id));
                    let connection = &mut *connection;
                    let handled = reply(&mut connection.writer, id, serde_json::json!({"requestId": input.request_id, "cancelled": cancelled})).map_err(Stop::from);
                    let connection = &mut *connection;
                    if let Err(error) = self.answer(&mut connection.writer, connection.id, &connection.authentication.principal, handled, &timing, 0, compact) {
                        return self.turns.close(Some(error));
                    }
                }
                Ok((operation, authority_request)) if concurrent(&operation) && self.relay(scope) => {
                    let (mut writer, principal, connection_id) = (connection.writer.clone(), connection.authentication.principal.clone(), connection.id);
                    let cancel = matches!(operation, RoutedOperation::QueryExecute(_)).then(|| self.turns.track(operation.id()));
                    *lock_unpoisoned(&self.turns.in_flight) += 1;
                    drop(connection);
                    let handled = crate::cancel::with(cancel.clone(), || handle_concurrent(&mut writer, &principal, connection_id, self.settings, self.engine, self.event_engine, self.delegation, authority_request.as_ref(), operation, &mut compact));
                    if let Some(cancel) = &cancel {
                        self.turns.untrack(cancel);
                    }
                    let answered = self.answer(&mut writer, connection_id, &principal, handled, &timing, 0, compact);
                    *lock_unpoisoned(&self.turns.in_flight) -= 1;
                    self.turns.settled.notify_all();
                    if let Err(error) = answered {
                        return self.turns.fail(Some(error));
                    }
                    if permit.is_some() && self.turns.waiting.load(Ordering::SeqCst) > 0 {
                        return;
                    }
                }
                routed => {
                    let mut wait_us = 0;
                    let handled = routed.and_then(|(operation, authority_request)| {
                        let waiting = Instant::now();
                        self.turns.settle();
                        wait_us = elapsed_micros(waiting);
                        handle_operation(&mut connection, self.settings, self.engine, self.event_engine, self.delegation, authority_request.as_ref(), operation, &mut compact)
                    });
                    let connection = &mut *connection;
                    connection.events_see_principal();
                    if let Err(error) = self.answer(&mut connection.writer, connection.id, &connection.authentication.principal, handled, &timing, wait_us, compact) {
                        return self.turns.close(Some(error));
                    }
                }
            }
        }
    }

    /// Whether another thread takes the next turn: one waiting for it, or one added now within [`IN_FLIGHT`] and the
    /// admission of connection threads. Otherwise the request runs on its turn, as a request that waits.
    fn relay<'scope>(self, scope: &'scope thread::Scope<'scope, '_>) -> bool where 'a: 'scope {
        if self.turns.waiting.load(Ordering::SeqCst) > 0 {
            return true;
        }
        if self.turns.threads.load(Ordering::SeqCst) >= IN_FLIGHT {
            return false;
        }
        let Some(permit) = self.settings.connection_admission.acquire_until(1, AdmissionPriority::Gateway, Some(Instant::now())) else { return false };
        let name = thread::current().name().unwrap_or("ogd-connection").to_owned();
        self.turns.threads.fetch_add(1, Ordering::SeqCst);
        thread::Builder::new().name(name).spawn_scoped(scope, move || self.take_turns(scope, Some(permit))).map_err(|_| self.turns.threads.fetch_sub(1, Ordering::SeqCst)).is_ok()
    }

    /// Reads the next request into `payload`: `None` when the connection ends.
    fn read(self, connection: &mut Connection, payload: &mut Vec<u8>) -> Result<Option<usize>, ConnectionError> {
        loop {
            payload.clear();
            // A single large request must not pin up to MAX_REQUEST_BYTES for the
            // rest of the connection: admission assumes a small idle footprint.
            payload.shrink_to(64 * 1024);
            match read_message(&mut connection.reader, payload) {
                Ok(0) => return Ok(None),
                Ok(bytes) => return Ok(Some(bytes)),
                // An idle connection ends, unless it waits for events or for requests still running.
                Err(ConnectionError::Read(error)) if matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {
                    if connection.events.is_none() && *lock_unpoisoned(&self.turns.in_flight) == 0 {
                        return Ok(None);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// The operation `payload` asks for, with the request as it came when its authority may need it, or the answer
    /// that stops it.
    fn route(self, connection_id: u64, payload: &[u8]) -> (Timing, Result<(RoutedOperation, Option<OperationRequest>), Stop>) {
        if debug::protocol_enabled() {
            let value = rmp_serde::from_slice::<JsonValue>(payload)
                .map(debug::redact_json)
                .unwrap_or_else(|error| {
                    serde_json::json!({
                        "bytes": payload.len(),
                        "encoding": "invalid-msgpack",
                        "error": error.to_string(),
                    })
                });
            debug::log( DebugTopic::Protocol, Some(connection_id), format!( "< message bytes={} encoding=msgpack {}", payload.len(), value ), );
        }
        let started = Instant::now();
        super::activity::begin();
        let wired = self.operation_router.route_wire(payload);
        let decoded = if wired.is_some() { Err(ProtocolError::EmptyOperation) } else { decode_operation_request(payload) };
        let decode_us = elapsed_micros(started);
        let (id, routed) = match (wired, decoded) {
            (Some((id, routed)), _) => (Some(id), routed.map(|operation| (operation, None)).map_err(|error| QueryResponse::request_error(id, error.code(), error.to_string()).into())),
            (None, Ok(operation_request)) => {
                let id = operation_request.id;
                debug::log( DebugTopic::Router, Some(connection_id), format!( "request id={} op={}", id, operation_request.op ), );
                super::activity::note_asked(&operation_request.data);
                // Only an operation forwarded to the authority needs the request as it came.
                let authority_request = crate::operation::operation_by_name(&operation_request.op).is_none_or(|entry| entry.kind.scope() == OperationScope::Authority).then(|| operation_request.clone());
                (Some(id), self.operation_router.route(operation_request).map(|operation| (operation, authority_request)).map_err(|error| QueryResponse::request_error(id, error.code(), error.to_string()).into()))
            }
            (None, Err(error)) => {
                let code = match &error {
                    ProtocolError::InvalidMessagePackDecode(_) => "protocol.invalid_msgpack",
                    ProtocolError::UnsupportedVersion { .. } => "protocol.unsupported_version",
                    ProtocolError::MessageTooLarge { .. } => "protocol.payload_too_large",
                    ProtocolError::InvalidPayloadLength { .. } => "protocol.invalid_payload_length",
                    ProtocolError::EmptyOperation | ProtocolError::EmptyQuery => {
                        "protocol.invalid_message"
                    }
                    ProtocolError::InvalidMessagePackEncode(_)
                    | ProtocolError::InvalidWireProjection(_)
                    | ProtocolError::InvalidMessageKind { .. } => "protocol.invalid_message",
                    ProtocolError::UnsafeJavaScriptInteger { .. } => {
                        "protocol.unsafe_javascript_integer"
                    }
                };
                debug::log( DebugTopic::Protocol, Some(connection_id), format!("msgpack decode failed error={error}"), );
                (None, Err(QueryResponse::protocol_error(code, error.to_string()).into()))
            }
        };
        let op = routed.as_ref().map_or("invalid", |(operation, _)| operation.kind().name());
        (Timing { id, op, bytes: payload.len(), started, decode_us, wire_started: Instant::now() }, routed)
    }

    /// Writes the answer a request stopped on, then its timings and its activity, as `principal` after it: `Err` when
    /// the connection failed.
    #[allow(clippy::too_many_arguments)]
    fn answer(self, writer: &mut Writer, connection_id: u64, principal: &Principal, handled: Handled, timing: &Timing, wait_us: u64, compact: bool) -> Result<(), ConnectionError> {
        let answered = match handled {
            Ok(()) => Ok(()),
            Err(Stop::Reply(response)) => write_response(writer, &response),
            Err(Stop::Connection(error)) => Err(error),
        };
        if answered.is_err() { super::activity::note_error("connection.failed"); }
        super::activity::end(super::activity::Served { op: timing.op, started: timing.started, decode_us: timing.decode_us, wait_us, bytes_in: timing.bytes, connection: connection_id, gateway: self.delegation.is_some(), principal });
        answered?;
        let wire_us = elapsed_micros(timing.wire_started);
        let request_id = || timing.id.as_ref().map_or_else(|| "-".to_owned(), ToString::to_string);
        if debug::timing_enabled() {
            debug::log( DebugTopic::Executor, Some(connection_id), format!( "request_id={} decode_us={} wire_us={wire_us} total_us={}", request_id(), timing.decode_us, elapsed_micros(timing.started) ), );
        }
        if self.settings.import_metrics && compact {
            eprintln!( "ogd_import request_id={} request_bytes={} decode_us={} wire_us={} total_us={}", request_id(), timing.bytes, timing.decode_us, wire_us, elapsed_micros(timing.started), );
        }
        Ok(())
    }
}

/// Whether `operation` may run beside the other requests of its connection: a `query.execute` that only reads, or a
/// read of the node, of its Places and of what they hold. Anything else waits until none runs, then runs alone, in
/// the order received.
fn concurrent(operation: &RoutedOperation) -> bool {
    match operation {
        RoutedOperation::QueryExecute(Routed { input: QueryExecuteInput { query, .. }, .. }) => {
            let query = crate::query::split_explain(query).unwrap_or(query);
            crate::view::Statement::parse(query).is_none() && QueryAccess::analyze(query).is_ok_and(|access| access.action == AuthorizationAction::QueryRead)
        }
        RoutedOperation::CoreHealth(_) | RoutedOperation::CoreDiscover(_) | RoutedOperation::PlaceList(_) | RoutedOperation::PlaceGet(_) | RoutedOperation::PlaceAccessList(_) | RoutedOperation::PlaceResourceList(_) | RoutedOperation::QueryContextResolve(_) | RoutedOperation::CollectionsList(_) | RoutedOperation::CollectionsDescribe(_) | RoutedOperation::PlaceLinks(_) | RoutedOperation::PlaceSchema(_) | RoutedOperation::AppList(_) | RoutedOperation::AppInstanceList(_) | RoutedOperation::UsageGet(_) => true,
        _ => false,
    }
}

/// A request running beside others of its connection ([`concurrent`]): what [`handle_operation`] does for it, as the
/// principal the connection had when the request was read.
#[allow(clippy::too_many_arguments)]
fn handle_concurrent(writer: &mut Writer, principal: &Principal, connection_id: u64, settings: &ConnectionSettings, engine: Option<&Engine>, event_engine: &EventEngine, delegation: Option<&GatewayDelegation>, authority_request: Option<&OperationRequest>, operation: RoutedOperation, compact: &mut bool) -> Handled {
    admit(settings, engine, delegation, principal, &operation)?;
    if forwarded(writer, settings, principal, authority_request, &operation)? {
        return Ok(());
    }
    crate::storage::history::with_commit_author(operation_author(principal, delegation), || match operation.execution_mode() {
        #[cfg(feature = "database")]
        ExecutionMode::Query => super::query_ops::handle_query_operation(writer, principal, connection_id, settings, engine.expect("database operation routed without db-engine"), event_engine, delegation, operation, compact),
        _ => {
            let _ = (connection_id, compact);
            handle_standard_operation(writer, settings, engine, event_engine, &ConnectionAuth::from_principal(principal.clone()), delegation, operation)
        }
    })
}

/// Who the commits of a request are recorded with (`_by`, `_by_device` in `history`): an identity, not anonymous.
pub(super) fn commit_author(principal: &Principal) -> Option<crate::storage::history::CommitAuthor> {
    match principal {
        Principal::Anonymous => None,
        Principal::Identity { identity_id, device_id } => Some(crate::storage::history::CommitAuthor {
            identity: std::sync::Arc::from(identity_id.as_str()),
            device: (!device_id.is_empty()).then(|| std::sync::Arc::from(device_id.as_str())),
        }),
    }
}

/// The author of every commit an operation makes: the principal of a Gateway-delegated channel, otherwise the
/// connection's. A query sets its own (the principal of its Place context) inside.
fn operation_author(principal: &Principal, delegation: Option<&GatewayDelegation>) -> Option<crate::storage::history::CommitAuthor> {
    commit_author(delegation.map_or(principal, |delegation| &delegation.principal))
}

/// Whether an operation of the authority was answered by the upstream one, as `authority_request` came.
fn forwarded(writer: &mut Writer, settings: &ConnectionSettings, principal: &Principal, authority_request: Option<&OperationRequest>, operation: &RoutedOperation) -> Result<bool, ConnectionError> {
    let forwarded = authority_request.filter(|_| operation.kind().scope() == OperationScope::Authority).map_or(Ok(false), |request| forward_authority_operation(writer, settings, principal, request))?;
    if forwarded { super::activity::note_forwarded(); }
    Ok(forwarded)
}

/// The per-connection state handlers may read or change.
pub(super) struct Connection {
    pub(super) id: u64,
    pub(super) writer: Writer,
    pub(super) reader: BufReader<TcpStream>,
    pub(super) events: Option<Events>,
    pub(super) authentication: ConnectionAuth,
    /// The load this connection has open (`collection.load`): dropped with it, unfinished.
    #[cfg(feature = "database")]
    pub(super) load: Option<super::query_ops::LoadSession>,
}

impl Connection {
    /// Writes the events of `active` as they come, on a thread of their own, between the whole frames of the answers:
    /// they no longer wait for a request to end. It replaces the subscription the connection had.
    pub(super) fn subscribe(&mut self, active: EventSubscription) -> Result<u64, ConnectionError> {
        let (subscription_id, end, connection_id, mut writer) = (active.id(), active.end(), self.id, self.writer.clone());
        let principal = Arc::new(Mutex::new(Some(self.authentication.principal.clone())));
        let seen = Arc::clone(&principal);
        thread::Builder::new().name("og-events".into()).spawn(move || deliver_events(connection_id, &mut writer, &active, &seen)).map_err(ConnectionError::Write)?;
        self.events = Some(Events { principal, _end: end });
        Ok(subscription_id)
    }

    /// Events are then filtered for whom the connection is authenticated as now.
    pub(super) fn events_see_principal(&self) {
        if let Some(events) = &self.events {
            if let Some(seen) = lock_unpoisoned(&events.principal).as_mut() {
                seen.clone_from(&self.authentication.principal);
            }
        }
    }
}

/// The subscription of a connection, delivered by its own thread ([`deliver_events`]), which it ends when dropped.
pub(super) struct Events {
    /// Whom the events are for; `None` once the connection no longer takes them.
    principal: Arc<Mutex<Option<Principal>>>,
    _end: SubscriptionEnd,
}

impl Drop for Events {
    fn drop(&mut self) {
        *lock_unpoisoned(&self.principal) = None;
    }
}

fn handle_operation(connection: &mut Connection, settings: &ConnectionSettings, engine: Option<&Engine>, event_engine: &EventEngine, delegation: Option<&GatewayDelegation>, authority_request: Option<&OperationRequest>, operation: RoutedOperation, compact: &mut bool) -> Handled {
    admit(settings, engine, delegation, &connection.authentication.principal, &operation)?;
    if forwarded(&mut connection.writer, settings, &connection.authentication.principal, authority_request, &operation)? {
        return Ok(());
    }
    // Every routed operation belongs to a compiled provider: a mode whose feature is
    // not compiled falls to the routing error.
    let author = operation_author(&connection.authentication.principal, delegation);
    crate::storage::history::with_commit_author(author, || match operation.execution_mode() {
        #[cfg(feature = "database")]
        ExecutionMode::Query if matches!(operation, RoutedOperation::CollectionLoad(_)) => super::query_ops::handle_load_operation(connection, settings, engine.expect("database operation routed without db-engine"), event_engine, delegation, operation),
        #[cfg(feature = "database")]
        ExecutionMode::Query => super::query_ops::handle_query_operation(&mut connection.writer, &connection.authentication.principal, connection.id, settings, engine.expect("database operation routed without db-engine"), event_engine, delegation, operation, compact),
        #[cfg(feature = "auth")]
        ExecutionMode::Authentication => super::auth_ops::handle_authentication_operation(connection, settings, engine.expect("auth operation routed without db-engine"), event_engine, operation),
        #[cfg(feature = "events")]
        ExecutionMode::Subscription => super::query_ops::handle_subscription_operation(connection, settings, event_engine, operation),
        #[cfg(any(feature = "files", feature = "data-import"))]
        ExecutionMode::File => super::file_ops::handle_file_operation(connection, settings, engine, delegation, operation),
        ExecutionMode::Standard => handle_standard_operation(&mut connection.writer, settings, engine, event_engine, &connection.authentication, delegation, operation),
        #[allow(unreachable_patterns)]
        _ => Err(routing_error(operation.id(), "operation routed without its compiled provider feature").into()),
    })
}

/// The checks of every request before its handler: the capability of a delegated channel, then the authorization the
/// operation declares.
fn admit(settings: &ConnectionSettings, engine: Option<&Engine>, delegation: Option<&GatewayDelegation>, principal: &Principal, operation: &RoutedOperation) -> Handled {
    if let Some(delegation) = delegation {
        if let Some(provider) = operation.kind().provider_capability() {
            let expected_capability = if operation.kind().scope() == OperationScope::Authority {
                ServiceCapability::Auth.as_str()
            } else {
                provider.as_str()
            };
            if expected_capability != delegation.capability {
                reject!(operation.id(), "delegation.capability_mismatch", format!(
                    "delegated capability {:?} cannot execute operation {:?}; expected {:?}",
                    delegation.capability,
                    operation.kind().name(),
                    expected_capability,
                ));
            }
        }
    }
    ensure_routed_static_authorized(settings, engine, principal, operation)
}

fn handle_standard_operation(writer: &mut Writer, settings: &ConnectionSettings, engine: Option<&Engine>, event_engine: &EventEngine, authentication: &ConnectionAuth, delegation: Option<&GatewayDelegation>, operation: RoutedOperation) -> Handled {
    #[cfg(feature = "db-engine")]
    let database = engine.expect("database-backed operation routed without db-engine");
    match operation.handler() {
        HandlerKind::Core => super::core_ops::handle_core_operation(writer, settings, engine, authentication, operation),
        #[cfg(feature = "llm")]
        HandlerKind::Llm => super::core_ops::handle_llm_operation(writer, settings, authentication, delegation, operation),
        #[cfg(feature = "agent")]
        HandlerKind::Agent => super::core_ops::handle_agent_operation(writer, settings, engine, authentication, delegation, operation),
        #[cfg(feature = "mailsend")]
        HandlerKind::Mail => super::core_ops::handle_mail_operation(writer, settings, engine, authentication, delegation, operation),
        #[cfg(feature = "database")]
        HandlerKind::Collections | HandlerKind::Storage | HandlerKind::Backup => super::core_ops::handle_database_operation(writer, settings, database, authentication, delegation, operation),
        #[cfg(feature = "auth")]
        HandlerKind::Identity | HandlerKind::Device => super::auth_ops::handle_identity_operation(writer, settings, database, event_engine, authentication, operation),
        #[cfg(feature = "database")]
        HandlerKind::Permission | HandlerKind::Sharing | HandlerKind::Place => super::place_ops::handle_place_operation(writer, settings, database, authentication, operation),
        #[cfg(feature = "database")]
        HandlerKind::App => super::place_ops::handle_app_operation(writer, settings, database, authentication, delegation, operation),
        _ => Err(routing_error(operation.id(), "execution mode and handler domain diverged").into()),
    }
}
