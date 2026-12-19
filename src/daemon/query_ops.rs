//! Query execution and event subscription requests.
#![cfg_attr(rustfmt, rustfmt_skip)]

use super::*;
use super::serve::{place_role_denied, authorization_denied, diverged, reply, request_error, Connection, Handled, Stop};

#[cfg(feature = "database")]
#[allow(clippy::too_many_arguments)]
pub(super) fn handle_query_operation(writer: &mut Writer, principal: &Principal, connection_id: u64, settings: &ConnectionSettings, engine: &Engine, event_engine: &EventEngine, delegation: Option<&GatewayDelegation>, operation: RoutedOperation, compact: &mut bool) -> Handled {
    let cx = Cx { engine, id: operation.id() };
    let RoutedOperation::QueryExecute(Routed { id, input: QueryExecuteInput { query, context, read_only, params, .. } }) = operation else {
        return diverged(operation.id());
    };
    debug::log( DebugTopic::Query, Some(connection_id), format!("id={id} {}", query), );
    let started = (Instant::now(), crate::helpers::now_millis());
    let traced = debug::enabled(DebugTopic::QueryTrace).then(|| (query.clone(), params.clone()));
    // The text as asked (its parameters apart): the same hash for every run of one query.
    let hash = if traced.is_some() || activity::active() { crate::helpers::fnv1a64(query.as_bytes()) } else { 0 };

    // `explain <query>` goes through the same checks as `<query>`
    // but returns its plan instead of running it.
    let (explain, query) = match crate::query::split_explain(&query) {
        Some(inner) => (true, inner.to_owned()),
        None => (false, query),
    };

    // Place context is optional for backward compatibility; AppInstance is an optional sub-scope.
    // When supplied, it is untrusted wire data until og-core resolves it
    // against the authenticated principal and persisted system records.
    // `context.asOf`: the Place read at a point of its past, every source without its own `as of` or `history`
    // (lookups, unions, views computed from their sources), read-only (wip/TIMELINE.md, lot T1).
    let (context, as_of) = match context { Some(mut context) => { let point = context.as_of.take(); (Some(context), point.as_ref().map(crate::access::place::AsOfPoint::point)) } None => (None, None) };
    let execution_context = execution_context(cx, principal, delegation, context)?;

    // A query reading its Place (views, `let` queries) is prepared once the
    // Place is known.
    let query = match params {
        Some(parameters) => match crate::storage::history::with_default_as_of(as_of.clone(), || crate::view::prepare(engine, execution_context.as_ref().map(ExecutionContext::scope).as_ref(), &query, &parameters)) {
            Ok(prepared) => prepared,
            Err(message) => reject!(id, "query.invalid", message),
        },
        None => query,
    };
    let query = match crate::view::literals(engine, &query) {
        Ok(query) => query,
        Err(message) => reject!(id, "query.invalid", message),
    };
    let prepare_us = elapsed_micros(started.0);

    // A Place read at a point of its past writes nothing, `into` and views included.
    let as_of_read_only = || -> Handled { reject!(id, "query.as_of_read_only", "a Place read at a point of its past (context.asOf) is read-only") };
    if as_of.is_some() && crate::view::Statement::is_statement(&query) {
        return as_of_read_only();
    }

    // `define view` / `undefine view` write `_views` for the Place Owner, or a
    // standard view for a principal allowed to write `_views`.
    if let Some(statement) = crate::view::Statement::parse(&query) {
        let allowed = match execution_context.as_ref() {
            Some(context) => context.access.role() == Some(PlaceRole::Owner),
            None => !settings.authorization_mode.is_enforced() || authorize_connection(engine, principal, AuthorizationAction::QueryWrite, crate::view::VIEWS_COLLECTION),
        };
        if read_only && !explain {
            reject!(id, "query.read_only_violation", "readOnly query attempted to define a view");
        }
        if !allowed {
            reject!(id, "view.forbidden", "views are defined by the Owner of the Place");
        }
        let author = principal_actor(execution_context.as_ref().map_or(principal, |context| &context.principal));
        return match statement.and_then(|statement| statement.run(engine, execution_context.as_ref().map(|context| context.place_id.as_str()), &author, explain)) {
            Ok(view) => Err(QueryResponse::success(id, vec![view], None).into()),
            Err(message) => reject!(id, "view.invalid", message),
        };
    }

    if read_only {
        let readonly_plan = parse_pipeline(&query)
            .and_then(|pipeline| {
                crate::query::Planner::new()
                    .plan(&pipeline)
                    .map_err(|error| QueryTextError::Planning(error.to_string()))
            });
        match readonly_plan {
            Ok(plan) if !plan.is_write() => {}
            Ok(_) => reject!(id, "query.read_only_violation", "readOnly query attempted to mutate storage"),
            Err(error) => reject!(id, "query.invalid", error.to_string()),
        }
    }

    let analyzed_access = QueryAccess::analyze(&query).ok();
    if as_of.is_some() && analyzed_access.as_ref().is_none_or(|access| access.action == AuthorizationAction::QueryWrite || access.source_read.is_some()) {
        return as_of_read_only();
    }
    // Only og-core writes the cache of materialized views.
    if analyzed_access.as_ref().is_some_and(|access| access.action == AuthorizationAction::QueryWrite && access.collection.starts_with(crate::view::CACHE_COLLECTION)) {
        reject!(id, "query.invalid", "the cache of materialized views is written by og-core only");
    }
    let grows = analyzed_access.as_ref().is_some_and(|access| access.grows);
    let scoped_write_collection = analyzed_access.as_ref()
        .filter(|access| access.action == AuthorizationAction::QueryWrite)
        .map(|access| access.collection.clone());

    // The resolved Place grant is the capability ceiling for a scoped Place
    // query: every grant reads; writes need a writing role (Resident, Owner)
    // or a read/write public policy, before the scoped grant is considered.
    if let (Some(context), Some(access)) =
        (execution_context.as_ref(), analyzed_access.as_ref())
    {
        if access.action == AuthorizationAction::QueryWrite
            && !context.access.can_write()
        {
            return deny_place_role(writer, event_engine, id, principal, context, access.action, &access.collection);
        }
    }

    if settings.authorization_mode.is_enforced() {
        let Some(access) = analyzed_access else {
            return Err(execute_request(engine, QueryRequest::new(id, query)).into());
        };

        // A validated Place context is itself the grant for ordinary App
        // collections. When an AppInstance is supplied it narrows the scope.
        // The physical executor applies the trusted DocumentScope below the
        // query language, so this grant can never escape the requested Place.
        // Place roles remain
        // the capability ceiling: Member=read, Resident/Owner=read+write.
        // System collections keep the explicit global permission model.
        // A query ending in `into` also reads its source collection.
        let checks = std::iter::once((access.action, access.collection.as_str()))
            .chain(access.source_read.as_deref().map(|source| (AuthorizationAction::QueryRead, source)));
        for (action, resource) in checks {
            // A Place reads its own views (`_views`, restricted below to its
            // rows) and its cached rows of materialized views; anyone reads
            // the constant rows of `values […]`.
            let reading = action == AuthorizationAction::QueryRead;
            let scoped_app_collection = execution_context.is_some()
                && (!resource.starts_with('_') || (reading && (resource == crate::view::VIEWS_COLLECTION || resource == crate::query::vcollections::COMMITS || resource.starts_with(crate::view::CACHE_PREFIX))));
            if !scoped_app_collection && !(reading && resource.starts_with(crate::view::VALUES_PREFIX))
                && !authorize_connection(engine, principal, action, resource)
            {
                return deny(writer, event_engine, id, principal, execution_context.as_ref(), action, resource);
            }
        }
    }
    if explain {
        return Err(explain_request(cx, &query).into());
    }
    check_place_write(settings, cx, execution_context.as_ref(), grows, scoped_write_collection.as_deref())?;
    // The past a Place reads is bound by its pool (`historyDays`, `historyVersions`); only a query naming `as of` or `history` pays
    // for the lookup.
    #[cfg(feature = "auth")]
    let history_floor = match execution_context.as_ref().filter(|_| settings.enrollment_mode.is_policy() && (as_of.is_some() || reads_past(&query))) {
        Some(context) => super::policy_ops::history_floor(cx, &context.place_id)?,
        None => None,
    };
    #[cfg(not(feature = "auth"))]
    let history_floor = None;
    // `as of "name"` reads a snapshot of the Place: they are read for a query that reads the past.
    let snapshots = match execution_context.as_ref().filter(|_| as_of.is_some() || reads_past(&query)) {
        Some(context) => Some(Arc::new(cx.documents(quoted!("on _snapshots | where placeId == {}", &context.place_id))?.iter().filter_map(|snapshot| Some((snapshot.str_field("name")?.to_owned(), snapshot.u64_field("generation")?))).collect())),
        None => None,
    };
    let request = QueryRequest::new(id, query);
    *compact = request.query.contains("LOAD") || request.query.contains("load");
    event_engine.publish_global(
        "query.started",
        serde_json::json!({
            "requestId": id,
            "principal": principal,
            "context": execution_context.as_ref().map(|context| serde_json::json!({
                "placeId": context.place_id,
                "appInstanceId": context.app_instance_id,
                "placeRole": context.access.role().map(PlaceRole::as_str),
                "publicAccess": context.access.public_access().map(PublicAccess::as_str),
            })),
        }),
    );
    // A scoped read streams like any read: the trusted document scope is a
    // filter written into its plan, in front of every source it reads,
    // below query syntax. Scoped writes return a whole response.
    let scope = execution_context.as_ref().map(ExecutionContext::scope);
    // A Place read of rows kept or being read for another reader is not run again.
    let key = execution_context.as_ref().filter(|_| scoped_write_collection.is_none()).and_then(|context| result_key(engine, &request.query, context, as_of.as_ref()));
    let trace = |cache: &str, ok: bool| trace(&started, prepare_us, connection_id, principal, execution_context.as_ref(), traced, hash, cache, ok);
    let (lead, cache) = match key.map(|key| engine.results.begin(key)) {
        Some(Lookup::Hit(rows)) => {
            write_kept_rows(writer, id, &rows)?;
            trace("hit", true);
            event_engine.publish_global("query.finished", serde_json::json!({ "requestId": id }));
            return Ok(());
        }
        Some(Lookup::Lead(lead)) => (Some(lead), "lead"),
        Some(Lookup::Run) => (None, "run"),
        None => (None, "none"),
    };
    let mut capture = lead.as_ref().map(|_| Rows::new(true));
    let streaming = bound(history_floor, &snapshots, &as_of, || try_write_streaming_request(engine, writer, &request, scope.as_ref(), &mut capture));
    match streaming {
        Ok(true) => {
            if let Some(lead) = lead {
                lead.finish(capture);
            }
            trace(cache, true);
            event_engine.publish_global(
                "query.finished",
                serde_json::json!({ "requestId": id }),
            );
        }
        Ok(false) => {
            // Commits made by this query are recorded with its author
            // (`_by` / `_by_device` in `history`), when history is kept.
            let author = super::serve::commit_author(execution_context.as_ref().map_or_else(|| delegation.map_or(principal, |value| &value.principal), |context| &context.principal));
            let ok = match lead {
                // Rows the result cache keeps are listed whole.
                Some(lead) => {
                    let response = bound(history_floor, &snapshots, &as_of, || crate::storage::history::with_commit_author(author, || execute_request_scoped(engine, request, execution_context.as_ref())));
                    lead.finish(match &response {
                        QueryResponse::Ok { documents, statistics, .. } => {
                            let (mut rows, limit) = (Rows::new(false), engine.results.entry_limit());
                            documents.iter().all(|document| rows.push_value(document.clone(), limit)).then(|| rows.with_statistics(statistics.clone()))
                        }
                        QueryResponse::Error { .. } => None,
                    });
                    write_response(writer, &response)?;
                    response.is_ok()
                }
                // Otherwise sent one row at a time, the operation holding its memory until the last one.
                None => match bound(history_floor, &snapshots, &as_of, || crate::storage::history::with_commit_author(author, || run_request(engine, request, execution_context.as_ref()))) {
                    Ok(run) => { run.write(writer, id)?; true }
                    Err(response) => { write_response(writer, &response)?; false }
                },
            };
            trace(cache, ok);
            let event_type = if ok { "query.finished" } else { "query.failed" };
            event_engine.publish_global(
                event_type,
                serde_json::json!({ "requestId": id }),
            );
            if ok {
                if let (Some(context), Some(collection)) =
                    (execution_context.as_ref(), scoped_write_collection.as_ref())
                {
                    #[cfg(feature = "auth")]
                    if !grows { super::usage_ops::note_shrink(&context.place_id); }
                    let audience = place_audience(cx, &context.place_id)
                        .unwrap_or(Audience::Global);
                    publish_durable_event(
                        engine,
                        audience,
                        "app.data.changed",
                        serde_json::json!({
                            "placeId": context.place_id,
                            "appInstanceId": context.app_instance_id,
                            "collection": collection,
                        }),
                    );
                }
            }
        }
        Err(error) => {
            event_engine.publish_global("query.failed", serde_json::json!({ "requestId": id, "message": error.to_string() }));
            return Err(error.into());
        }
    }
    Ok(())
}

#[cfg(feature = "events")]
pub(super) fn handle_subscription_operation(connection: &mut Connection, settings: &ConnectionSettings, event_engine: &EventEngine, operation: RoutedOperation) -> Handled {
    let RoutedOperation::EventsSubscribe(Routed { id, input: EventsSubscribeInput { mut types } }) = operation else {
        return diverged(operation.id());
    };
    if settings.authenticated_keepalive
        && !matches!(connection.authentication.principal, Principal::Anonymous)
    {
        ensure_authenticated_keepalive_type(&mut types);
    }
    debug::log( DebugTopic::Events, Some(connection.id), format!("subscribe types={types:?}"), );
    let subscription_id = connection.subscribe(event_engine.subscribe(types))?;
    reply(&mut connection.writer, id, serde_json::json!({ "subscribed": true, "subscriptionId": subscription_id }))?;
    event_engine.publish_global(
        "core.started",
        serde_json::json!({ "subscriptionId": subscription_id }),
    );
    Ok(())
}

/// Runs `body` bound to what the Place read keeps of its past: its floor and its snapshots.
fn bound<R>(floor: Option<crate::storage::history::HistoryBound>, snapshots: &Option<Arc<std::collections::HashMap<String, u64>>>, as_of: &Option<crate::storage::history::AsOf>, body: impl FnOnce() -> R) -> R {
    crate::storage::history::with_history_floor(floor, || crate::storage::history::with_snapshots(snapshots.clone(), || crate::storage::history::with_default_as_of(as_of.clone(), body)))
}

/// The key of a Place read's rows in the result cache (`engine/results.rs`):
/// its prepared text, its scope and access filters, and the change tokens of
/// the collections it reads. `None` when its rows cannot be kept: it writes,
/// calls `now()`, or the storage cannot tell what changed.
pub(super) fn result_key(engine: &Engine, query: &str, context: &ExecutionContext, as_of: Option<&crate::storage::history::AsOf>) -> Option<String> {
    if query.split("now").skip(1).any(|rest| rest.trim_start().starts_with('(')) {
        return None;
    }
    let planned = engine.plan(&parse_pipeline(query).ok()?).ok()?;
    if planned.physical().is_write() {
        return None;
    }
    let mut reads = vec![planned.physical().source.collection.to_string()];
    crate::view::collect_reads(planned.physical().operators(), &mut reads);
    // A snapshot taken or deleted changes what `as of "name"` reads.
    if as_of.is_some() || reads_past(query) { reads.push("_snapshots".to_owned()); }
    let tokens = reads.iter().map(|read| engine.change_token(read, Some(&context.place_id))).collect::<Option<Vec<_>>>()?;
    // The point the Place is read at (`context.asOf`) is part of what is read.
    let point = as_of.map(ToString::to_string).unwrap_or_default();
    Some(format!("{}\n{}\n{:?}\n{}\n{point}\n{query}", context.place_id, context.app_instance_id.as_deref().unwrap_or_default(), context.filters, serde_json::Value::from(tokens)))
}

/// A query sent back: its hash (the text as asked), what the result cache did (`hit`, `lead`, `run`, `none`) and the
/// time to prepare it go to its activity; with `OGD_DEBUG=query.trace`, one line tells what was asked, in clear, in
/// which scope.
#[allow(clippy::too_many_arguments)]
fn trace(started: &(Instant, i64), prepare_us: u64, connection: u64, principal: &Principal, context: Option<&ExecutionContext>, asked: Option<(String, Option<serde_json::Map<String, serde_json::Value>>)>, hash: u64, cache: &str, ok: bool) {
    activity::note_query(hash, cache, prepare_us);
    let Some((query, params)) = asked else { return };
    let line = serde_json::json!({
        "t": started.1, "us": elapsed_micros(started.0), "prepare_us": prepare_us, "connection": connection,
        "who": principal_actor(context.map_or(principal, |context| &context.principal)),
        "place": context.map(|context| &context.place_id), "app": context.and_then(|context| context.app_instance_id.as_deref()),
        "filters": context.map(|context| format!("{:?}", context.filters)), "query": query, "params": params,
        "hash": format!("{hash:016x}"), "cache": cache, "ok": ok,
    });
    debug::log(DebugTopic::QueryTrace, Some(connection), line.to_string());
}

/// The commit author of a principal (`None` when anonymous).
/// Whether the text may hold a temporal source (`as of …`, `history`), in any pipeline: the words, whatever
/// separates them. A text that only looks like it costs a lookup, nothing else.
fn reads_past(query: &str) -> bool {
    let mut words = query.split(|character: char| !character.is_ascii_alphanumeric() && character != '_').filter(|word| !word.is_empty()).peekable();
    while let Some(word) = words.next() {
        if word == "history" || word == crate::query::vcollections::COMMITS || word == "as" && words.peek() == Some(&"of") { return true; }
    }
    false
}


/// The Place context of a request (`None`: it names none): the Gateway's
/// delegation when it covers that Place, else resolved for `principal`.
#[cfg(feature = "database")]
pub(super) fn execution_context(cx: Cx<'_>, principal: &Principal, delegation: Option<&GatewayDelegation>, context: Option<RequestedExecutionContext>) -> Result<Option<ExecutionContext>, Stop> {
    let Some(requested) = context else { return Ok(None) };
    let delegated = delegation.filter(|value| value.capability == "database" && value.place_id.as_deref() == Some(requested.place_id.as_str()) && value.app_instance_id.as_deref() == requested.app_instance_id.as_deref())
        .and_then(|value| value.access().map(|access| ExecutionContext { principal: value.principal.clone(), place_id: requested.place_id.clone(), app_instance_id: requested.app_instance_id.clone(), access, filters: value.filters.clone() }));
    let context = match delegated { Some(context) => context, None => resolve_query_execution_context(cx, principal, requested)? };
    activity::note_place(&context.place_id, context.app_instance_id.as_deref());
    Ok(Some(context))
}

/// Answers that the Place role of `context` cannot do `action` on `resource`, and tells the subscribers.
#[cfg(feature = "database")]
fn deny_place_role(writer: &mut Writer, event_engine: &EventEngine, id: RequestId, principal: &Principal, context: &ExecutionContext, action: AuthorizationAction, resource: &str) -> Handled {
    write_response(writer, &place_role_denied(id, context, action, resource))?;
    event_engine.publish_global("authorization.denied", serde_json::json!({
        "requestId": id, "action": action.as_str(), "resource": resource, "principal": principal, "placeId": context.place_id, "appInstanceId": context.app_instance_id,
        "placeRole": context.access.role().map(PlaceRole::as_str), "publicAccess": context.access.public_access().map(PublicAccess::as_str),
    }));
    Ok(())
}

/// Answers that `principal` cannot do `action` on `resource`, and tells the subscribers.
#[cfg(feature = "database")]
fn deny(writer: &mut Writer, event_engine: &EventEngine, id: RequestId, principal: &Principal, context: Option<&ExecutionContext>, action: AuthorizationAction, resource: &str) -> Handled {
    write_response(writer, &authorization_denied(id, principal, action, resource))?;
    event_engine.publish_global("authorization.denied", serde_json::json!({
        "requestId": id, "action": action.as_str(), "resource": resource, "principal": principal,
        "placeId": context.map(|context| &context.place_id), "appInstanceId": context.and_then(|context| context.app_instance_id.as_deref()),
    }));
    Ok(())
}

/// The policies of a Place write: past a storage limit, a Place takes no new
/// documents when the write `grows` (step 3 of POLICIES in wip/README.md); an
/// instance of an App its Owner's policy no longer includes is read-only
/// (step 4), outside any instance the `collection` written tells the App.
#[cfg(feature = "database")]
#[cfg_attr(not(feature = "auth"), allow(unused_variables))]
fn check_place_write(settings: &ConnectionSettings, cx: Cx<'_>, context: Option<&ExecutionContext>, grows: bool, collection: Option<&str>) -> Result<(), Stop> {
    #[cfg(feature = "auth")]
    if let Some(context) = context {
        if grows {
            super::usage_ops::check_storage(cx, &context.place_id, 0)?;
        }
        if settings.enrollment_mode.is_policy() && collection.is_some() {
            match (context.app_instance_id.as_deref(), collection) {
                (Some(instance_id), _) => super::policy_ops::check_instance_write(cx, &context.place_id, instance_id)?,
                (None, Some(collection)) => super::policy_ops::check_collection_write(cx, &context.place_id, collection)?,
                (None, None) => {}
            }
        }
    }
    Ok(())
}

/// One batch of a load bound to the connection (`collection.load`): the
/// first opens it with the checks of a write into the collection (a `load`
/// query's), the batch with `end` commits every batch at once.
#[cfg(feature = "database")]
pub(super) fn handle_load_operation(connection: &mut Connection, settings: &ConnectionSettings, engine: &Engine, event_engine: &EventEngine, delegation: Option<&GatewayDelegation>, operation: RoutedOperation) -> Handled {
    let cx = Cx { engine, id: operation.id() };
    let RoutedOperation::CollectionLoad(Routed { id, input: crate::operation::CollectionLoadInput { collection, context, batch, columns, end, .. } }) = operation else {
        return diverged(operation.id());
    };
    match connection.load.as_ref() {
        Some(open) if open.collection != collection || open.context != context || open.batches != batch => {
            connection.load = None;
            reject!(id, "load.invalid", "this batch does not follow the load open on this connection: the load is over");
        }
        None if batch != 0 => reject!(id, "load.invalid", "no load is open on this connection: a load starts at batch 0"),
        _ => {}
    }
    if connection.load.is_none() {
        let principal = &connection.authentication.principal;
        let writer = &mut connection.writer;
        let execution_context = execution_context(cx, principal, delegation, context.clone())?;
        if let Some(scoped) = execution_context.as_ref().filter(|scoped| !scoped.access.can_write()) {
            return deny_place_role(writer, event_engine, id, principal, scoped, AuthorizationAction::QueryWrite, &collection);
        }
        let scoped_app_collection = execution_context.is_some() && !collection.starts_with('_');
        if settings.authorization_mode.is_enforced() && !scoped_app_collection && !authorize_connection(engine, principal, AuthorizationAction::QueryWrite, &collection) {
            return deny(writer, event_engine, id, principal, execution_context.as_ref(), AuthorizationAction::QueryWrite, &collection);
        }
        check_place_write(settings, cx, execution_context.as_ref(), true, Some(&collection))?;
        let load = engine.load(&collection, execution_context.as_ref().map(ExecutionContext::scope)).map_err(|error| request_error(id, "load.invalid", error.to_string()))?;
        connection.load = Some(LoadSession { collection: collection.clone(), context, load, rows: 0, batches: 0 });
    }
    let rows = columns.rows();
    let session = connection.load.as_mut().ok_or_else(|| request_error(id, "load.invalid", "no load is open"))?;
    if let Err(error) = session.load.push(crate::storage::ColumnBatch { rows, columns: columns.0 }) {
        let message = error.to_string();
        connection.load = None;
        reject!(id, "load.failed", message);
    }
    session.rows += rows as u64;
    session.batches += 1;
    if !end {
        return Ok(reply(&mut connection.writer, id, serde_json::json!({ "collection": collection, "rows": session.rows }))?);
    }
    let Some(session) = connection.load.take() else { return diverged(id) };
    match session.load.finish() {
        Ok(commit) => Ok(reply(&mut connection.writer, id, serde_json::json!({ "collection": collection, "rows": session.rows, "inserted": commit.inserted(), "end": true }))?),
        Err(error) => reject!(id, "load.failed", error.to_string()),
    }
}

/// The load open on a connection (`collection.load`).
#[cfg(feature = "database")]
pub(super) struct LoadSession {
    collection: String,
    context: Option<RequestedExecutionContext>,
    load: crate::engine::EngineLoad,
    rows: u64,
    batches: u64,
}

#[cfg(test)]
mod past_tests {
    #[test] fn temporal_sources_are_spotted_by_their_words() { for query in ["on c as of 12", "on c as  of \"2026-01-01\"", "on c history", "on a | union | on c\thistory| end", "on a | lookup c as\nof 3 as o on o.x == x"] { assert!(super::reads_past(query), "{query}"); } for query in ["on c | select a as b", "on c | where office == \"as\"", "on c_history | count", "on c | derive historyDays = 1, of = 2"] { assert!(!super::reads_past(query), "{query}"); } }
}
