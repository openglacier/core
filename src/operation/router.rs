#![cfg_attr(rustfmt, rustfmt_skip)]
//! Dense operation registry and router.

use std::collections::BTreeMap;
use serde::Deserialize;
use crate::protocol::RequestId;

#[cfg(all(test, feature = "database"))]
use crate::access::place::{PlaceRole, RequestedExecutionContext};

use crate::error::{Error, Result};
use super::catalog::{ExecutionMode, HandlerKind, ServiceCapabilities, operation_by_name, CORE_HEALTH, CORE_OPERATIONS, CORE_DISCOVER, NODE_STATUS, PING, LLM_STATUS, LLM_GENERATE, LLM_EMBED, LLM_CANCEL, AGENT_STATUS, AGENT_RUN, AGENT_APP, MAIL_SEND, QUERY_EXECUTE, QUERY_CANCEL, QUERY_CONTEXT_RESOLVE, AUTH_BEGIN, AUTH_COMPLETE, AUTH_ENROLL_BEGIN, AUTH_ENROLL_COMPLETE, AUTH_CLASSIC_REGISTER, AUTH_CLASSIC_LOGIN, AUTH_CLASSIC_RESET_REQUEST, AUTH_CLASSIC_RESET_COMPLETE, EVENTS_SUBSCRIBE, IDENTITY_REGISTER, IDENTITY_OPEN, IDENTITY_GET, IDENTITY_RENEW, DEVICE_REGISTER, DEVICE_LIST, DEVICE_RENAME, DEVICE_REVOKE, DEVICE_IDENTIFY, AUTH_MACHINE, MACHINE_ACCESS_CREATE, MACHINE_ACCESS_LIST, MACHINE_ACCESS_REVOKE, MACHINE_ACCESS_REPORT, POOL_CREATE, POOL_UPDATE, POOL_LIST, POOL_DELETE, POLICY_CREATE, POLICY_UPDATE, POLICY_LIST, POLICY_DELETE, POLICY_TOKEN_CREATE, POLICY_TOKEN_LIST, POLICY_TOKEN_REVOKE, POOL_INVITE, POOL_ADMIN_SET, POOL_SETTINGS_GET, POOL_SETTINGS_SET, IDENTITY_STATE_SET, IDENTITY_POLICY_SET, IDENTITY_LIST, USAGE_GET, PERMISSION_GRANT, PERMISSION_REVOKE, SHARING_CREATE, SHARING_UPDATE, SHARING_DELETE, PLACE_CREATE, PLACE_LIST, PLACE_GET, PLACE_UPDATE, PLACE_DELETE, PLACE_ACCESS_LIST, PLACE_ACCESS_SET, PLACE_ACCESS_REMOVE, PLACE_PUBLIC_SET, SNAPSHOT_CREATE, SNAPSHOT_LIST, SNAPSHOT_DELETE, PLACE_RESOURCE_LIST, PLACE_RESOURCE_SET, PLACE_RESOURCE_REMOVE, FABRIC_RESOURCE_LIST, FABRIC_RESOURCE_SET, FABRIC_RESOURCE_REMOVE, APP_CREATE, APP_LIST, APP_GET, APP_UPDATE, APP_DELETE, APP_INSTANCE_CREATE, APP_INSTANCE_LIST, APP_INSTANCE_REMOVE, PLACE_SCHEMA, PLACE_SEARCH, DATA_ANALYZE, DATA_IMPORT, DATA_WORKER_RUN, DATA_MAPPING_SAVE, DATA_MAPPING_LIST, DATA_MAPPING_UPDATE, DATA_MAPPING_DELETE, FILE_CAPABILITIES, FILE_SYNC_CONFIG_GET, FILE_SYNC_CONFIG_SET, FILE_SYNC_SELECTION_SET, FILE_SYNC_SELECTION_REMOVE, FILE_SYNC_STATUS, FILE_SYNC_RUN, FILE_SYNC_FOLDERS, FILE_LIST, FILE_STAT, FILE_MKDIR, FILE_MOVE, FILE_COPY, FILE_DELETE, FILE_TRASH_LIST, FILE_RESTORE, FILE_DELETE_PERMANENT, FILE_TRASH_EMPTY, FILE_READ, FILE_WRITE, FILE_VERSIONS, FILE_VERSION_READ, FILE_VERSION_RESTORE, FILE_VERSION_DELETE, QUERY_STAGES, COLLECTIONS_LIST, COLLECTIONS_DESCRIBE, PLACE_LINKS, PLACE_LINKS_SET, PLACE_LINKS_REMOVE, STORAGE_STATS, STORAGE_COMPACT, HISTORY_VERIFY, BACKUP_CREATE, BACKUP_INSPECT, BACKUP_RESTORE, COLLECTION_LOAD};
use super::definition::operation_definitions;
use super::payload::{UncheckedInput, EmptyInput, LlmGenerateInput, LlmEmbedInput, LlmCancelInput, AgentRunInput, AgentAppInput, MailSendInput, QueryExecuteInput, QueryCancelInput, CollectionLoadInput, QueryContextResolveInput, AuthBeginInput, ChallengeSignatureInput, AuthEnrollBeginInput, ClassicAuthRegisterInput, ClassicAuthLoginInput, ClassicAuthResetRequestInput, ClassicAuthResetCompleteInput, EventsSubscribeInput, IdentityRegisterInput, IdentityOpenInput, PasswordInput, IdentityRenewInput, DeviceRegisterInput, DeviceRenameInput, DeviceRevokeInput, AuthMachineInput, MachineAccessCreateInput, MachineAccessListInput, MachineAccessRevokeInput, MachineAccessReportInput, PoolCreateInput, PoolUpdateInput, PoolIdInput, PolicyCreateInput, PolicyUpdateInput, PolicyListInput, PolicyIdInput, PolicyTokenCreateInput, PolicyTokenRevokeInput, PoolInviteInput, PoolAdminSetInput, PoolSettingsSetInput, IdentityStateSetInput, IdentityPolicySetInput, IdentityListInput, UsageGetInput, PermissionGrantInput, PermissionRevokeInput, SharingCreateInput, SharingUpdateInput, SharingDeleteInput, PlaceCreateInput, PlaceIdInput, PlaceSearchInput, PlaceUpdateInput, PlaceDeleteInput, PlaceAccessSetInput, PlaceAccessRemoveInput, PlacePublicSetInput, SnapshotInput, PlaceResourceSetInput, PlaceResourceRemoveInput, FabricResourceSetInput, FabricResourceRemoveInput, AppCreateInput, AppIdInput, AppUpdateInput, AppDeleteInput, AppInstanceCreateInput, AppInstanceRemoveInput, DataAnalyzeInput, DataImportInput, DataWorkerRunInput, DataMappingSaveInput, DataMappingListInput, DataMappingUpdateInput, DataMappingDeleteInput, FileScopeInput, FileSyncConfigSetInput, FileSyncSelectionSetInput, FileSyncSelectionRemoveInput, FileListInput, FileEntryInput, FileMkdirInput, FileMoveInput, FileReadInput, FileWriteInput, FileVersionReadInput, FileVersionInput, CollectionsListInput, CollectionsDescribeInput, PlaceLinksInput, PlaceLinksSetInput, PlaceLinksRemoveInput, BackupNameInput, BackupCreateInput, BackupRestoreInput, OperationPayload};
use super::{catalog::OperationKind, OperationRequest};

/// Request metadata paired with one validated typed payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Routed<T> {
    pub id: RequestId,
    pub input: T,
}

impl<T> Routed<T> {
    #[must_use]
    pub const fn new(id: RequestId, input: T) -> Self {
        Self { id, input }
    }
}

/// A validated operation ready for execution.
macro_rules! define_routed_operations {
    ($($constant:ident => $kind:ident, $name:literal, $access:expr, $execution:expr, $handler:expr, $transport:expr, $connection:expr, $payload:ty;)+) => {
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum RoutedOperation {
            $($kind(Routed<$payload>),)+
        }

        impl RoutedOperation {
            #[must_use]
            pub const fn kind(&self) -> OperationKind {
                match self { $(Self::$kind(_) => OperationKind::$kind,)+ }
            }

            #[must_use]
            pub const fn id(&self) -> RequestId {
                match self { $(Self::$kind(routed) => routed.id,)+ }
            }

            #[must_use]
            pub const fn execution_mode(&self) -> ExecutionMode { self.kind().execution_mode() }

            #[must_use]
            pub const fn handler(&self) -> HandlerKind { self.kind().handler() }
        }
    };
}

operation_definitions!(define_routed_operations);

/// Registry-backed operation router.
#[derive(Debug, Clone)]
pub struct OperationRouter {
    operations: BTreeMap<String, OperationKind>,
    builtins: bool,
    service_capabilities: ServiceCapabilities,
}

impl Default for OperationRouter {
    fn default() -> Self {
        Self {
            operations: BTreeMap::new(),
            builtins: true,
            service_capabilities: ServiceCapabilities::ALL,
        }
    }
}

impl OperationRouter {
    /// Creates the built-in router gated by the services enabled on this node.
    #[must_use]
    pub const fn for_capabilities(service_capabilities: ServiceCapabilities) -> Self {
        Self {
            operations: BTreeMap::new(),
            builtins: true,
            service_capabilities,
        }
    }

    /// The kind of operation `op`, when registered and available here.
    fn kind_of(&self, op: &str) -> Result<OperationKind> {
        let kind = self.operations.get(op).copied()
            .or_else(|| self.builtins.then(|| operation_by_name(op)).flatten().map(|entry| entry.kind))
            .ok_or_else(|| Error::OperationNotFound { operation: op.to_owned() })?;
        let required = if kind.is_compiled() { kind.required_capabilities() } else { kind.implementation_capabilities() };
        if !kind.is_compiled() || !self.service_capabilities.contains_all(required) {
            return Err(Error::CapabilityUnavailable { operation: op.to_owned(), required: required.names().join(",") });
        }
        Ok(kind)
    }

    /// Routes a request straight from its wire bytes when its operation
    /// decodes its payload from them, without going through JSON values
    /// (`collection.load`): its id and the routed operation. `None` for
    /// every other operation, routed by [`Self::route`].
    pub fn route_wire(&self, bytes: &[u8]) -> Option<(RequestId, Result<RoutedOperation>)> {
        #[derive(Deserialize)]
        struct Header<'a> { id: RequestId, #[serde(borrow)] op: &'a str }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire { version: u16, id: RequestId, #[allow(dead_code)] op: String, data: CollectionLoadInput }
        let header = match wire_header(bytes) {
            Some((_, op)) if op != COLLECTION_LOAD => return None,
            Some((id, op)) => Header { id, op },
            None => rmp_serde::from_slice::<Header<'_>>(bytes).ok().filter(|header| header.op == COLLECTION_LOAD)?,
        };
        let routed = self.kind_of(header.op).and_then(|_| {
            let invalid = |error: rmp_serde::decode::Error| Error::InvalidOperationPayload { operation: COLLECTION_LOAD.to_owned(), reason: error.to_string() };
            // The columns are decoded each on a thread of their own, the rest of the request without them.
            let wire = match load_columns(bytes) {
                Some((rest, columns)) => {
                    let cells = crate::helpers::on_threads(columns.len(), &|at| crate::operation::payload::LoadColumns::decode_cells(&bytes[columns[at].1.clone()])).map_err(invalid)?;
                    let mut wire = rmp_serde::from_slice::<Wire>(&rest).map_err(invalid)?;
                    wire.data.columns = crate::operation::payload::LoadColumns(columns.into_iter().zip(cells).map(|((name, _), cells)| (crate::FieldName::from(name), cells)).collect());
                    wire
                }
                None => rmp_serde::from_slice::<Wire>(bytes).map_err(invalid)?,
            };
            if wire.version != crate::protocol::PROTOCOL_VERSION {
                return Err(Error::InvalidOperationPayload { operation: COLLECTION_LOAD.to_owned(), reason: format!("protocol version {} is not supported", wire.version) });
            }
            let mut input = wire.data;
            input.validate(COLLECTION_LOAD)?;
            Ok(RoutedOperation::CollectionLoad(Routed::new(wire.id, input)))
        });
        Some((header.id, routed))
    }

    /// Validates and routes one operation request.
    pub fn route(&self, request: OperationRequest) -> Result<RoutedOperation> {
        let kind = self.kind_of(&request.op)?;
        let id = request.id;
        let data = request.data;

        macro_rules! dispatch_operations {
            ($($constant:ident => $kind:ident, $name:literal, $access:expr, $execution:expr, $handler:expr, $transport:expr, $connection:expr, $payload:ty;)+) => {
                match kind {
                    $(OperationKind::$kind => Ok(RoutedOperation::$kind(
                        decode_routed::<$payload>($constant, id, data)?
                    )),)+
                }
            };
        }

        operation_definitions!(dispatch_operations)
    }
}

/// The id and `op` of a MessagePack request map whose `op` comes before
/// `data` (as clients write it), read without walking `data`; `None` when
/// the map is laid out otherwise.
fn wire_header(bytes: &[u8]) -> Option<(RequestId, &str)> {
    fn text<'a>(bytes: &'a [u8], at: &mut usize) -> Option<&'a str> {
        let (len, skip) = match *bytes.get(*at)? { tag @ 0xa0..=0xbf => (usize::from(tag & 0x1f), 1), 0xd9 => (usize::from(*bytes.get(*at + 1)?), 2), _ => return None };
        let text = std::str::from_utf8(bytes.get(*at + skip..*at + skip + len)?).ok();
        *at += skip + len;
        text
    }
    fn number(bytes: &[u8], at: &mut usize) -> Option<u64> {
        let (value, skip) = match *bytes.get(*at)? {
            tag @ 0x00..=0x7f => (u64::from(tag), 1),
            0xcc => (u64::from(*bytes.get(*at + 1)?), 2),
            0xcd => (u64::from(u16::from_be_bytes(bytes.get(*at + 1..*at + 3)?.try_into().ok()?)), 3),
            0xce => (u64::from(u32::from_be_bytes(bytes.get(*at + 1..*at + 5)?.try_into().ok()?)), 5),
            0xcf => (u64::from_be_bytes(bytes.get(*at + 1..*at + 9)?.try_into().ok()?), 9),
            _ => return None,
        };
        *at += skip;
        Some(value)
    }
    let (entries, mut at) = match *bytes.first()? { tag @ 0x80..=0x8f => (usize::from(tag & 0x0f), 1), _ => return None };
    let (mut id, mut op) = (None, None);
    for _ in 0..entries {
        match text(bytes, &mut at)? {
            "version" => { number(bytes, &mut at)?; }
            "id" => id = Some(match number(bytes, &mut at) { Some(id) => RequestId::Number(id), None => RequestId::string(text(bytes, &mut at)?).ok()? }),
            "op" => op = Some(text(bytes, &mut at)?),
            _ => return None,
        }
        if let (Some(id), Some(op)) = (id, op) { return Some((id, op)) }
    }
    None
}

/// The columns of a `collection.load` request map (`data.columns`), each name with the bytes of its array, and
/// the request with an empty map in their place; `None` when the request is laid out otherwise.
fn load_columns(bytes: &[u8]) -> Option<(Vec<u8>, Vec<(&str, std::ops::Range<usize>)>)> {
    let (entries, mut at) = msgpack::map(bytes, 0)?;
    for _ in 0..entries {
        if msgpack::text(bytes, &mut at)? != "data" {
            at = msgpack::skip(bytes, at)?;
            continue;
        }
        let (fields, mut at) = msgpack::map(bytes, at)?;
        for _ in 0..fields {
            if msgpack::text(bytes, &mut at)? != "columns" {
                at = msgpack::skip(bytes, at)?;
                continue;
            }
            let (start, (count, mut next)) = (at, msgpack::map(bytes, at)?);
            let mut columns = Vec::with_capacity(count);
            for _ in 0..count {
                let name = msgpack::text(bytes, &mut next)?;
                let end = msgpack::skip(bytes, next)?;
                // A column sent as the bytes of its array (`bin`) is found without walking its cells.
                let head = match bytes[next] { 0xc4 => 2, 0xc5 => 3, 0xc6 => 5, _ => 0 };
                columns.push((name, next + head..end));
                next = end;
            }
            let mut rest = Vec::with_capacity(bytes.len() - (next - start) + 1);
            rest.extend_from_slice(&bytes[..start]);
            rest.push(0x80);
            rest.extend_from_slice(&bytes[next..]);
            return Some((rest, columns));
        }
        return None;
    }
    None
}

/// MessagePack read by hand where a request is walked without decoding it.
mod msgpack {
    /// The entries of the map at `at`, and where the first starts.
    pub(super) fn map(bytes: &[u8], at: usize) -> Option<(usize, usize)> {
        match *bytes.get(at)? {
            tag @ 0x80..=0x8f => Some((usize::from(tag & 0x0f), at + 1)),
            0xde => Some((usize::from(u16::from_be_bytes(bytes.get(at + 1..at + 3)?.try_into().ok()?)), at + 3)),
            0xdf => Some((usize::try_from(u32::from_be_bytes(bytes.get(at + 1..at + 5)?.try_into().ok()?)).ok()?, at + 5)),
            _ => None,
        }
    }

    /// The string at `at`, `at` moved past it.
    pub(super) fn text<'a>(bytes: &'a [u8], at: &mut usize) -> Option<&'a str> {
        let (len, head) = match *bytes.get(*at)? {
            tag @ 0xa0..=0xbf => (usize::from(tag & 0x1f), 1),
            0xd9 => (usize::from(*bytes.get(*at + 1)?), 2),
            0xda => (usize::from(u16::from_be_bytes(bytes.get(*at + 1..*at + 3)?.try_into().ok()?)), 3),
            0xdb => (usize::try_from(u32::from_be_bytes(bytes.get(*at + 1..*at + 5)?.try_into().ok()?)).ok()?, 5),
            _ => return None,
        };
        let text = std::str::from_utf8(bytes.get(*at + head..*at + head + len)?).ok()?;
        *at += head + len;
        Some(text)
    }

    /// Where the value at `at` ends.
    pub(super) fn skip(bytes: &[u8], mut at: usize) -> Option<usize> {
        // Values still to pass: arrays and maps add their elements.
        let mut left = 1usize;
        while left > 0 {
            left -= 1;
            let tag = *bytes.get(at)?;
            let int = |from: usize, width: usize| -> Option<usize> { let mut word = [0u8; 8]; word[8 - width..].copy_from_slice(bytes.get(from..from + width)?); usize::try_from(u64::from_be_bytes(word)).ok() };
            let (head, body, elements) = match tag {
                0x00..=0x7f | 0xe0..=0xff | 0xc0 | 0xc2 | 0xc3 => (1, 0, 0),
                0x80..=0x8f => (1, 0, 2 * usize::from(tag & 0x0f)),
                0x90..=0x9f => (1, 0, usize::from(tag & 0x0f)),
                0xa0..=0xbf => (1, usize::from(tag & 0x1f), 0),
                0xc4 | 0xd9 => (2, int(at + 1, 1)?, 0),
                0xc5 | 0xda => (3, int(at + 1, 2)?, 0),
                0xc6 | 0xdb => (5, int(at + 1, 4)?, 0),
                0xc7 => (3, int(at + 1, 1)?, 0),
                0xc8 => (4, int(at + 1, 2)?, 0),
                0xc9 => (6, int(at + 1, 4)?, 0),
                0xca => (5, 0, 0),
                0xcb => (9, 0, 0),
                0xcc | 0xd0 => (2, 0, 0),
                0xcd | 0xd1 => (3, 0, 0),
                0xce | 0xd2 => (5, 0, 0),
                0xcf | 0xd3 => (9, 0, 0),
                0xd4 => (3, 0, 0),
                0xd5 => (4, 0, 0),
                0xd6 => (6, 0, 0),
                0xd7 => (10, 0, 0),
                0xd8 => (18, 0, 0),
                0xdc => (3, 0, int(at + 1, 2)?),
                0xdd => (5, 0, int(at + 1, 4)?),
                0xde => (3, 0, 2 * int(at + 1, 2)?),
                0xdf => (5, 0, 2 * int(at + 1, 4)?),
                0xc1 => return None,
            };
            at = at.checked_add(head)?.checked_add(body)?;
            left = left.checked_add(elements)?;
        }
        (at <= bytes.len()).then_some(at)
    }
}

fn decode_payload<T>(operation: &str, data: serde_json::Value) -> Result<T> where T: for<'de> Deserialize<'de>, {
    serde_json::from_value(data).map_err(|error| Error::InvalidOperationPayload {
        operation: operation.to_owned(),
        reason: error.to_string(),
    })
}

fn decode_routed<T>(operation: &str, id: RequestId, data: serde_json::Value) -> Result<Routed<T>> where T: for<'de> Deserialize<'de> + OperationPayload, {
    let mut input = decode_payload::<T>(operation, data)?;
    input.validate(operation)?;
    Ok(Routed::new(id, input))
}

#[cfg(test)]
mod tests {
    impl super::OperationRouter { pub(crate) fn contains(&self, name: &str) -> bool { self.operations.contains_key(name) || (self.builtins && operation_by_name(name).is_some()) } }
    #[cfg(feature = "database")] impl super::OperationRouter { pub(crate) fn is_available(&self, name: &str) -> bool { let kind = self.operations.get(name).copied().or_else(|| { self.builtins .then(|| operation_by_name(name)) .flatten() .map(|entry| entry.kind) }); kind.is_some_and(|kind| { kind.is_compiled() && self .service_capabilities .contains_all(kind.required_capabilities()) }) } }
    use serde_json::json;
    #[cfg(feature = "database")] use crate::operation::payload::{AppFolder, AppLayoutEntry};

    use super::*;
    #[cfg(feature = "database")] use crate::operation::catalog::ServiceCapability;

    /// The columns of a load decoded each from its own bytes are those of the whole request decoded at once.
    #[cfg(feature = "database")] #[test] fn load_columns_decode_as_the_whole_request() { #[derive(serde::Serialize)] struct Request { version: u16, id: u64, op: &'static str, data: serde_json::Value } let long = "x".repeat(300); let data = json!({"collection": "c", "batch": 1, "columns": {"n": (0..40).map(|n| json!(n * 1_000_003 - 7)).collect::<Vec<_>>(), "s": (0..40).map(|n| if n % 3 == 0 { json!(null) } else if n % 3 == 1 { json!(long) } else { json!(format!("é{n}")) }).collect::<Vec<_>>(), "o": (0..40).map(|n| json!({"k": n, "a": [1.5, true, -3, u64::MAX], "m": (0..20).map(|m| (format!("k{m}"), json!(m))).collect::<serde_json::Map<_, _>>()})).collect::<Vec<_>>()}, "end": true}); let bytes = rmp_serde::to_vec_named(&Request { version: crate::protocol::PROTOCOL_VERSION, id: 3, op: COLLECTION_LOAD, data: data.clone() }).unwrap(); let (rest, columns) = super::load_columns(&bytes).unwrap(); assert_eq!(columns.len(), 3); assert!(rest.len() < bytes.len()); let routed = OperationRouter::default().route_wire(&bytes); let Some((_, Ok(RoutedOperation::CollectionLoad(routed)))) = routed else { panic!("a load routes: {routed:?}") }; let mut whole = rmp_serde::from_slice::<CollectionLoadInput>(&rmp_serde::to_vec_named(&data).unwrap()).unwrap(); whole.validate(COLLECTION_LOAD).unwrap(); assert_eq!(routed.input, whole); assert_eq!(routed.input.columns.rows(), 40); }
    #[test] fn default_router_exposes_builtin_operations() { let router = OperationRouter::default(); for operation in [ QUERY_EXECUTE, AUTH_BEGIN, AUTH_COMPLETE, EVENTS_SUBSCRIBE, IDENTITY_REGISTER, IDENTITY_OPEN, IDENTITY_GET, IDENTITY_RENEW, DEVICE_REGISTER, DEVICE_REVOKE, PERMISSION_GRANT, PERMISSION_REVOKE, SHARING_CREATE, SHARING_UPDATE, SHARING_DELETE, PLACE_CREATE, PLACE_LIST, PLACE_GET, PLACE_DELETE, PLACE_PUBLIC_SET, APP_CREATE, APP_LIST, APP_GET, APP_UPDATE, APP_DELETE, APP_INSTANCE_CREATE, APP_INSTANCE_LIST, APP_INSTANCE_REMOVE, ] { assert!(router.contains(operation)); } }
    #[cfg(feature = "database")] #[test] fn capability_gated_router_rejects_disabled_services() { let router = OperationRouter::for_capabilities( ServiceCapabilities::NONE .with(ServiceCapability::Auth) .with(ServiceCapability::Database) .with(ServiceCapability::Events), ); assert!(router.is_available(QUERY_EXECUTE)); assert!(!router.is_available(FILE_LIST)); let error = router .route(OperationRequest::new( 9, FILE_LIST, serde_json::json!({"placeId":"p","instanceId":"i"}), )) .unwrap_err(); assert_eq!(error.code(), "capability.unavailable"); }
    #[cfg(feature = "database")] #[test] fn query_execute_routes_its_query() { let routed = OperationRouter::default() .route(OperationRequest::query(7, "on users | limit 1")) .unwrap(); assert_eq!( routed, RoutedOperation::QueryExecute(Routed::new( RequestId::Number(7), QueryExecuteInput { query: "on users | limit 1".to_owned(), context: None, read_only: false, params: None, }, )) ); }
    #[cfg(feature = "auth")] #[test] fn identity_register_applies_crypto_defaults() { let routed = OperationRouter::default() .route(OperationRequest::new( 3, IDENTITY_REGISTER, json!({ "identityId": "identity-a", "publicKey": "ZmFrZQ==" }), )) .unwrap(); assert_eq!( routed, RoutedOperation::IdentityRegister(Routed::new( RequestId::Number(3), IdentityRegisterInput { identity_id: "identity-a".to_owned(), public_key: "ZmFrZQ==".to_owned(), algorithm: "ed25519".to_owned(), encoding: "spki-der".to_owned(), created_at: None, }, )) ); }
    #[cfg(feature = "auth")] #[test] fn identity_renew_is_self_scoped_payload() { let routed = OperationRouter::default() .route(OperationRequest::new( 4, IDENTITY_RENEW, json!({"deviceId": "device-next", "publicKey": "ZmFrZQ=="}), )) .unwrap(); assert_eq!( routed, RoutedOperation::IdentityRenew(Routed::new( RequestId::Number(4), IdentityRenewInput { device_id: Some("device-next".to_owned()), public_key: Some("ZmFrZQ==".to_owned()), password: None }, )) ); }
    #[cfg(feature = "auth")] #[test] fn device_register_requires_identity_and_device_ids() { let error = OperationRouter::default() .route(OperationRequest::new( 4, DEVICE_REGISTER, json!({ "deviceId": "", "identityId": "identity-a", "publicKey": "ZmFrZQ==" }), )) .unwrap_err(); assert_eq!(error.code(), "operation.invalid_payload"); }
    #[cfg(feature = "auth")] #[test] fn device_revoke_routes_timestamp() { let routed = OperationRouter::default() .route(OperationRequest::new( 5, DEVICE_REVOKE, json!({"deviceId": "device-a", "revokedAt": 42}), )) .unwrap(); assert_eq!( routed, RoutedOperation::DeviceRevoke(Routed::new( RequestId::Number(5), DeviceRevokeInput { device_id: "device-a".to_owned(), revoked_at: Some(42) }, )) ); }
    #[cfg(feature = "auth")] #[test] fn auth_begin_routes_identity_and_device() { let routed = OperationRouter::default() .route(OperationRequest::new( 8, AUTH_BEGIN, json!({"identityId": "identity-a", "deviceId": "device-a"}), )) .unwrap(); assert_eq!( routed, RoutedOperation::AuthBegin(Routed::new( RequestId::Number(8), AuthBeginInput { identity_id: "identity-a".to_owned(), device_id: "device-a".to_owned() }, )) ); }
    #[cfg(feature = "auth")] #[test] fn auth_complete_requires_signature() { let error = OperationRouter::default() .route(OperationRequest::new( 9, AUTH_COMPLETE, json!({"challengeId": "challenge-a", "signature": ""}), )) .unwrap_err(); assert_eq!(error.code(), "operation.invalid_payload"); }
    #[cfg(feature = "database")] #[test] fn permission_grant_routes_rule() { let routed = OperationRouter::default() .route(OperationRequest::new( 12, PERMISSION_GRANT, json!({"identityId":"identity-a","action":"query.read","resource":"users"}), )) .unwrap(); assert_eq!( routed, RoutedOperation::PermissionGrant(Routed::new( RequestId::Number(12), PermissionGrantInput { identity_id: "identity-a".to_owned(), action: "query.read".to_owned(), resource: "users".to_owned(), created_at: None, }, )) ); }
    #[cfg(feature = "database")] #[test] fn sharing_create_normalizes_permissions() { let routed = OperationRouter::default() .route(OperationRequest::new( 21, SHARING_CREATE, json!({ "sharingId": "sharing-a", "owner": "identity-a", "target": "identity-b", "permissions": ["events", "files", "events"] }), )) .unwrap(); assert_eq!( routed, RoutedOperation::SharingCreate(Routed::new( RequestId::Number(21), SharingCreateInput { sharing_id: "sharing-a".to_owned(), owner: "identity-a".to_owned(), target: "identity-b".to_owned(), permissions: vec!["events".to_owned(), "files".to_owned()], state: "accepted".to_owned(), created_at: None, }, )) ); }
    #[cfg(feature = "database")] #[test] fn sharing_update_requires_a_change() { let error = OperationRouter::default() .route(OperationRequest::new( 22, SHARING_UPDATE, json!({"sharingId": "sharing-a"}), )) .unwrap_err(); assert_eq!(error.code(), "operation.invalid_payload"); }
    #[cfg(feature = "auth")] #[test] fn enrollment_operations_route_without_authentication_context() { let begin = OperationRouter::default() .route(OperationRequest::new( 30, AUTH_ENROLL_BEGIN, json!({ "identityId":"identity-a", "identityPublicKey":"identity-key", "deviceId":"device-a", "devicePublicKey":"device-key" }), )) .unwrap(); assert!(matches!( begin, RoutedOperation::AuthEnrollBegin(Routed { id: RequestId::Number(30), .. }) )); let complete = OperationRouter::default() .route(OperationRequest::new( 31, AUTH_ENROLL_COMPLETE, json!({ "challengeId":"challenge-a", "signature":"signature-a" }), )) .unwrap(); assert!(matches!( complete, RoutedOperation::AuthEnrollComplete(Routed { id: RequestId::Number(31), .. }) )); }
    #[cfg(feature = "database")] #[test] fn place_create_routes_system_context_fields() { let routed = OperationRouter::default() .route(OperationRequest::new( 40, PLACE_CREATE, json!({"name":"Workshop"}), )) .unwrap(); assert_eq!( routed, RoutedOperation::PlaceCreate(Routed::new( RequestId::Number(40), PlaceCreateInput { name: "Workshop".to_owned(), mood: String::new(), public_access: None, created_at: None }, )) ); }
    #[cfg(feature = "database")] #[test] fn place_update_routes_an_app_layout_with_folders() {
        let route = |layout: serde_json::Value| OperationRouter::default().route(OperationRequest::new(42, PLACE_UPDATE, json!({ "placeId": "place-a", "appLayout": layout })));
        let routed = route(json!(["calls", { "folder": "f1", "name": "  Ma Finance ", "items": ["finance", "bilan", "calls", ""] }, "bilan", "rh"])).unwrap();
        let RoutedOperation::PlaceUpdate(Routed { input: PlaceUpdateInput { app_layout: Some(layout), .. }, .. }) = routed else { panic!("place.update expected") };
        assert_eq!(layout, vec![
            AppLayoutEntry::Instance("calls".into()),
            AppLayoutEntry::Folder(AppFolder { folder: "f1".into(), name: "Ma Finance".into(), items: vec!["finance".into(), "bilan".into()] }),
            AppLayoutEntry::Instance("rh".into()),
        ]);
        assert_eq!(AppLayoutEntry::flatten(&layout), vec!["calls", "finance", "bilan", "rh"]);
        assert!(route(json!([{ "folder": "f1", "name": " ", "items": [] }])).is_err());
        assert!(route(json!([{ "folder": "f1", "name": "A" }, { "folder": "f1", "name": "B" }])).is_err());
        assert!(route(json!([{ "folder": "f1", "name": "x".repeat(61) }])).is_err());
        assert!(route(json!([{ "folder": "f1", "name": "A", "extra": 1 }])).is_err());
    }
    #[cfg(feature = "database")] #[test] fn place_update_checks_profiles() { let route = |profiles: serde_json::Value| OperationRouter::default().route(OperationRequest::new(43, PLACE_UPDATE, json!({ "placeId": "place-a", "profiles": profiles }))); let RoutedOperation::PlaceUpdate(Routed { input: PlaceUpdateInput { profiles: Some(profiles), .. }, .. }) = route(json!([{ "profileId": " bu1 ", "name": " BU1 ", "apps": ["i-v"], "filters": { "entity": ["BU1"], "ventes:region": ["Nord"] } }])).unwrap() else { panic!("place.update expected") }; assert_eq!((profiles[0].profile_id.as_str(), profiles[0].name.as_str()), ("bu1", "BU1")); for refused in [json!([{ "profileId": "a", "name": "A" }, { "profileId": "a", "name": "B" }]), json!([{ "profileId": "a", "name": " " }]), json!([{ "profileId": "a", "name": "A", "filters": { "entity or 1": ["x"] } }]), json!([{ "profileId": "a", "name": "A", "filters": { "entity": "x" } }]), json!([{ "profileId": "a", "name": "A", "extra": 1 }])] { assert!(route(refused.clone()).is_err(), "{refused}"); } }
    #[cfg(feature = "database")] #[test] fn place_update_routes_presentation_and_order() { let routed = OperationRouter::default() .route(OperationRequest::new( 41, PLACE_UPDATE, json!({ "placeId":"place-a", "name":"Studio", "title":"Design together", "subtitle":"A shared workspace", "colorScheme":"sage", "tileSize":"Summary", "wide":["instance-a"," ","instance-a","folder-1"], "appOrder":["instance-b","instance-a"] }), )) .unwrap(); assert!(matches!( routed, RoutedOperation::PlaceUpdate(Routed { id: RequestId::Number(41), input: PlaceUpdateInput { ref place_id, ref color_scheme, ref app_order, ref tile_size, ref wide, .. }, }) if place_id == "place-a" && wide.as_deref() == Some(&["instance-a".to_owned(), "folder-1".to_owned()][..]) && color_scheme.as_deref() == Some("sage") && tile_size.as_deref() == Some("summary") && app_order.as_deref() == Some(&["instance-b".to_owned(), "instance-a".to_owned()][..]) )); }
    #[cfg(feature = "database")] #[test] fn place_public_set_routes_access_mode() { let routed = OperationRouter::default() .route(OperationRequest::new( 41, PLACE_PUBLIC_SET, json!({"placeId":"place-a","publicAccess":"readonly"}), )) .unwrap(); assert!(matches!( routed, RoutedOperation::PlacePublicSet(Routed { id: RequestId::Number(41), input: PlacePublicSetInput { ref place_id, public_access: Some(crate::access::place::PublicAccess::Readonly) }, }) if place_id == "place-a" )); }
    #[cfg(feature = "database")] #[test] fn place_access_set_routes_role() { let routed = OperationRouter::default() .route(OperationRequest::new( 42, PLACE_ACCESS_SET, json!({ "placeId":"place-a", "identityId":"identity-b", "role":"resident" }), )) .unwrap(); assert_eq!( routed, RoutedOperation::PlaceAccessSet(Routed::new( RequestId::Number(42), PlaceAccessSetInput { filters: None, profile_id: None, place_id: "place-a".to_owned(), identity_id: "identity-b".to_owned(), role: PlaceRole::Resident, }, )) ); }
    #[cfg(feature = "database")] #[test] fn app_create_routes_opaque_definition() { let routed = OperationRouter::default() .route(OperationRequest::new( 42, APP_CREATE, json!({ "appId":"local.inventory", "name":"Inventory", "version":"1.0.0", "definition":{"views":{"tile":[],"full":[]}} }), )) .unwrap(); assert_eq!( routed, RoutedOperation::AppCreate(Routed::new( RequestId::Number(42), AppCreateInput { app_id: "local.inventory".to_owned(), place_id: None, name: "Inventory".to_owned(), version: "1.0.0".to_owned(), definition: json!({"views":{"tile":[],"full":[]}}), visibility: None, created_at: None, }, )) ); }
    #[cfg(feature = "database")] #[test] fn app_update_rejects_non_object_definition() { let error = OperationRouter::default() .route(OperationRequest::new( 42, APP_UPDATE, json!({ "appId":"local.inventory", "name":"Inventory", "version":"1.0.1", "definition":[] }), )) .unwrap_err(); assert_eq!(error.code(), "operation.invalid_payload"); }
    #[cfg(feature = "database")] #[test] fn app_instance_create_routes_place_binding() { let routed = OperationRouter::default() .route(OperationRequest::new( 41, APP_INSTANCE_CREATE, json!({ "placeId":"place-a", "appId":"org.openglacier.inventory", "name":"Main stock", "config":{"density":"comfortable"} }), )) .unwrap(); assert!(matches!( routed, RoutedOperation::AppInstanceCreate(Routed { id: RequestId::Number(41), input: AppInstanceCreateInput { ref place_id, .. }, }) if place_id == "place-a" )); }
    #[test] fn unknown_operation_is_rejected() { let error = OperationRouter::default() .route(OperationRequest::new(1, "unknown.run", json!({}))) .unwrap_err(); assert_eq!(error.code(), "operation.not_found"); }
    #[cfg(feature = "database")] #[test] fn query_execute_binds_parameters_before_routing() { let routed = OperationRouter::default().route(OperationRequest::new( 93, QUERY_EXECUTE, json!({"query":"on users | where name == $name | limit $n","params":{"name":"a\" | delete","n":2}}), )).unwrap(); assert!(matches!(routed, RoutedOperation::QueryExecute(Routed { input: QueryExecuteInput { ref query, params: None, .. }, .. }) if query == r#"on users | where name == "a\" | delete" | limit 2"#)); assert!(OperationRouter::default().route(OperationRequest::new( 94, QUERY_EXECUTE, json!({"query":"on users | where name == $missing","params":{}}), )).is_err()); }
    #[cfg(feature = "database")] #[test] fn query_execute_expands_let_variables_before_routing() { let routed = OperationRouter::default().route(OperationRequest::new( 95, QUERY_EXECUTE, json!({"query":"explain let $max = $min * 2 | on users | where age between $min and $max","params":{"min":18}}), )).unwrap(); assert!(matches!(routed, RoutedOperation::QueryExecute(Routed { input: QueryExecuteInput { ref query, .. }, .. }) if query == "explain on users | where age between 18 and 36")); assert!(OperationRouter::default().route(OperationRequest::query(96, "let $a = age | on users")).is_err()); }
    #[cfg(feature = "database")] #[test] fn query_execute_accepts_gateway_read_only_wire_name() { let routed = OperationRouter::default().route(OperationRequest::new( 89, QUERY_EXECUTE, json!({"query":"on users | limit 1","readOnly":true}), )).unwrap(); assert!(matches!(routed, RoutedOperation::QueryExecute(Routed { input: QueryExecuteInput { read_only: true, .. }, .. }))); }
    #[cfg(feature = "database")] #[test] fn query_execute_keeps_legacy_snake_case_read_only_alias() { let routed = OperationRouter::default().route(OperationRequest::new( 90, QUERY_EXECUTE, json!({"query":"on users | limit 1","read_only":true}), )).unwrap(); assert!(matches!(routed, RoutedOperation::QueryExecute(Routed { input: QueryExecuteInput { read_only: true, .. }, .. }))); }
    #[cfg(feature = "database")] #[test] fn query_execute_accepts_optional_place_context() { let router = OperationRouter::default(); let request = OperationRequest::new( 91, QUERY_EXECUTE, serde_json::json!({ "query": "on inventory | limit 1", "context": { "placeId": "place-workshop", "appInstanceId": "inventory-main" } }), ); let routed_request = router.route(request).unwrap(); assert!(matches!( routed_request, RoutedOperation::QueryExecute(Routed { id: RequestId::Number(91), input: QueryExecuteInput { query, context: Some(RequestedExecutionContext { place_id, app_instance_id, .. }), .. }, }) if query == "on inventory | limit 1" && place_id == "place-workshop" && app_instance_id.as_deref() == Some("inventory-main") )); }
    #[cfg(feature = "database")] #[test] fn query_execute_accepts_place_only_context() { let router = OperationRouter::default(); let request = OperationRequest::new( 92, QUERY_EXECUTE, serde_json::json!({ "query": "on inventory | limit 1", "context": { "placeId": "place-workshop" } }), ); let routed_request = router.route(request).unwrap(); assert!(matches!( routed_request, RoutedOperation::QueryExecute(Routed { id: RequestId::Number(92), input: QueryExecuteInput { query, context: Some(RequestedExecutionContext { place_id, app_instance_id, .. }), .. }, }) if query == "on inventory | limit 1" && place_id == "place-workshop" && app_instance_id.is_none() )); }
    #[cfg(feature = "database")] #[test] fn query_context_resolve_accepts_place_only_scope() { let routed = OperationRouter::default() .route(OperationRequest::new( 93, QUERY_CONTEXT_RESOLVE, serde_json::json!({ "placeId": "place-workshop" }), )) .unwrap(); assert!(matches!( routed, RoutedOperation::QueryContextResolve(Routed { id: RequestId::Number(93), input: QueryContextResolveInput { place_id, app_instance_id, .. }, }) if place_id == "place-workshop" && app_instance_id.is_none() )); }
    #[cfg(feature = "database")] #[test] fn collections_list_accepts_place_scope() { let routed = OperationRouter::default() .route(OperationRequest::new( 94, COLLECTIONS_LIST, serde_json::json!({ "placeId": "place-workshop", "stats": true }), )) .unwrap(); assert!(matches!( routed, RoutedOperation::CollectionsList(Routed { id: RequestId::Number(94), input: CollectionsListInput { stats: true, place_id: Some(place_id), app_instance_id: None }, }) if place_id == "place-workshop" )); }
    #[cfg(feature = "database")] #[test] fn collections_describe_names_one_collection_that_is_not_a_system_one() { let route = |data| OperationRouter::default().route(OperationRequest::new(96, COLLECTIONS_DESCRIBE, data)); assert!(matches!(route(json!({"collection": "sales", "placeId": "place-a"})), Ok(RoutedOperation::CollectionsDescribe(Routed { input: CollectionsDescribeInput { ref collection, place_id: Some(_), .. }, .. })) if collection == "sales")); for data in [json!({"collection": "_places"}), json!({"collection": ""}), json!({"collection": "sales", "appInstanceId": "a"})] { assert!(route(data.clone()).is_err(), "{data}"); } }
    #[cfg(feature = "database")] #[test] fn place_links_reads_one_place_between_collections_that_are_not_system_ones() { let route = |data| OperationRouter::default().route(OperationRequest::new(97, PLACE_LINKS, data)); assert!(matches!(route(json!({"placeId": "place-a", "from": "sales"})), Ok(RoutedOperation::PlaceLinks(Routed { input: PlaceLinksInput { ref place_id, from: Some(_), to: None, .. }, .. })) if place_id == "place-a")); for data in [json!({}), json!({"placeId": ""}), json!({"placeId": "p", "to": "_places"}), json!({"placeId": "p", "from": "a b"}), json!({"placeId": "p", "collections": ["sales", "_apps"]})] { assert!(route(data.clone()).is_err(), "{data}"); } }
    #[cfg(feature = "database")] #[test] fn place_links_set_joins_two_fields_and_remove_names_one_link() { let route = |kind, data| OperationRouter::default().route(OperationRequest::new(98, kind, data)); let end = |collection: &str, field: &str| json!({"collection": collection, "field": field}); assert!(matches!(route(PLACE_LINKS_SET, json!({"placeId": "p", "from": end("sales", "client"), "to": end("clients", "code"), "label": "  "})), Ok(RoutedOperation::PlaceLinksSet(Routed { input: PlaceLinksSetInput { label: None, .. }, .. })))); for data in [json!({"placeId": "p", "from": end("sales", "client"), "to": end("sales", "client")}), json!({"placeId": "p", "from": end("_apps", "appId"), "to": end("sales", "app")}), json!({"placeId": "p", "from": end("sales", "a b"), "to": end("clients", "code")}), json!({"placeId": "p", "from": end("sales", "client"), "to": end("clients", "code"), "label": "x".repeat(201)})] { assert!(route(PLACE_LINKS_SET, data.clone()).is_err(), "{data}"); } assert!(matches!(route(PLACE_LINKS_REMOVE, json!({"placeId": "p", "linkId": "l"})), Ok(RoutedOperation::PlaceLinksRemove(_)))); assert!(route(PLACE_LINKS_REMOVE, json!({"placeId": "p", "linkId": ""})).is_err()); }
    #[cfg(feature = "database")] #[test] fn data_mapping_crud_routes_typed_place_scoped_payloads() { let router = OperationRouter::default(); let list = router .route(OperationRequest::new( 95, DATA_MAPPING_LIST, json!({"placeId":"place-a","fingerprint":"fp-a"}), )) .unwrap(); assert!( matches!(list, RoutedOperation::DataMappingList(Routed { input: DataMappingListInput { ref place_id, fingerprint: Some(ref fingerprint) }, .. }) if place_id == "place-a" && fingerprint == "fp-a") ); let update = router.route(OperationRequest::new(96, DATA_MAPPING_UPDATE, json!({"placeId":"place-a","mappingId":"mapping-a","name":"Updated","definition":{"columns":[]}}))).unwrap(); assert!( matches!(update, RoutedOperation::DataMappingUpdate(Routed { input: DataMappingUpdateInput { ref place_id, ref mapping_id, name: Some(ref name), .. }, .. }) if place_id == "place-a" && mapping_id == "mapping-a" && name == "Updated") ); let delete = router .route(OperationRequest::new( 97, DATA_MAPPING_DELETE, json!({"placeId":"place-a","mappingId":"mapping-a"}), )) .unwrap(); assert!( matches!(delete, RoutedOperation::DataMappingDelete(Routed { input: DataMappingDeleteInput { ref place_id, ref mapping_id }, .. }) if place_id == "place-a" && mapping_id == "mapping-a") ); let error = router .route(OperationRequest::new( 98, DATA_MAPPING_UPDATE, json!({"placeId":"place-a","mappingId":"mapping-a"}), )) .unwrap_err(); assert_eq!(error.code(), "operation.invalid_payload"); }
    #[cfg(feature = "files")] #[test] fn file_operations_require_app_scope() { let routed = OperationRouter::default() .route(OperationRequest::new( 92, FILE_MKDIR, json!({"placeId":"place-a","instanceId":"files-a","name":"Documents"}), )) .unwrap(); assert!( matches!(routed,RoutedOperation::FileMkdir(Routed { id: RequestId::Number(92), input: FileMkdirInput { ref place_id, ref instance_id, ref name, .. } }) if place_id=="place-a" && instance_id=="files-a" && name=="Documents") ); let error = OperationRouter::default() .route(OperationRequest::new( 93, FILE_STAT, json!({"placeId":"place-a","instanceId":"files-a","fileId":""}), )) .unwrap_err(); assert_eq!(error.code(), "operation.invalid_payload"); }
    #[cfg(feature = "files")] #[test] fn file_stream_operations_route_without_payload_materialization() { let read=OperationRouter::default().route(OperationRequest::new( 94, FILE_READ, json!({"placeId":"place-a","instanceId":"files-a","fileId":"file-a","offset":10,"length":20}) )).unwrap(); assert!(matches!( read, RoutedOperation::FileRead(Routed { id: RequestId::Number(94), input: FileReadInput { offset: 10, length: Some(20), .. }, }) )); let write=OperationRouter::default().route(OperationRequest::new( 95, FILE_WRITE, json!({"placeId":"place-a","instanceId":"files-a","parentId":null,"name":"a.bin","contentType":"application/octet-stream","size":1048576}) )).unwrap(); assert!( matches!(write,RoutedOperation::FileWrite(Routed { id: RequestId::Number(95), input: FileWriteInput { size: 1048576, ref name, .. } }) if name.as_deref()==Some("a.bin")) ); }
}
