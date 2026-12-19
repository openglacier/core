//! OG Core public API and module wiring.
#![cfg_attr(rustfmt, rustfmt_skip)]
#![deny(unsafe_code)] // only exception: the segment mapping (storage/backend/glacier/segment.rs)
#![deny(missing_debug_implementations, rust_2018_idioms, unused_must_use)]

/// jemalloc for every binary of the crate, with the `jemalloc` feature on Linux with glibc (Cargo.toml).
#[cfg(all(feature = "jemalloc", target_os = "linux", target_env = "gnu"))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

pub mod access;
pub mod cancel;
pub mod backup;
pub mod build;
pub mod model;
pub mod debug;
pub mod error;
pub mod event_engine;
pub mod files;
pub mod indexing;
pub mod helpers;
pub mod memory;
pub mod operation;
pub mod query;
pub mod search;
pub mod service;
pub mod daemon;
pub mod view;
#[cfg(any(feature = "native-import", feature = "search-documents"))]
mod zip_dates;
pub(crate) mod describe;
pub(crate) mod links;
#[cfg(feature = "cli")]
pub mod cli;
pub mod spill;
#[cfg(feature = "native-import")]
pub mod import;
pub use model::compare::{compare, equals, CompareFailure, CompareResult};
pub use model::coercion::{is_integer_syntax, parse_number_value, CoercionFailure, CoercionResult};
pub use model::document::{Document, FieldName};
pub use debug::{DebugTopic, enabled as debug_enabled, log as debug_log, memory_enabled as debug_memory_enabled, protocol_enabled as debug_protocol_enabled, redact_json as redact_debug_json, timing_enabled as debug_timing_enabled};
pub use error::{Error, Result};
pub use model::field_path::{FieldPath, FieldPathSegment, ResolvedValue};
pub use indexing::{IndexingEngine, IndexingSnapshot, ObservedAccess, QueryAggregate, QueryFingerprint, QueryObservation, DEFAULT_OBSERVATION_CAPACITY};
pub use spill::{SpillEngine, SpillRun, SpillRunReader, SpillRunWriter};
pub use access::auth::{AuthChallenge, AuthError, ConnectionAuth, DeviceCredential, EnrollmentIdentity, Principal, DEFAULT_CHALLENGE_TTL};
pub use access::place::{parse_sharing_permission, sharing_permission, ExecutionContext, PlaceAccess, PlaceRole, PublicAccess, RequestedExecutionContext};
pub use operation::{decode_operation_request, Audience, Event as CoreEvent, IncomingRequest, OperationKind, OperationRequest, OperationResponse, OperationRouter, RoutedOperation, APP_CREATE, APP_DELETE, APP_GET, APP_INSTANCE_CREATE, APP_INSTANCE_LIST, APP_INSTANCE_REMOVE, APP_LIST, APP_UPDATE, AUTH_BEGIN, AUTH_COMPLETE, BACKUP_CREATE, BACKUP_INSPECT, BACKUP_RESTORE, COLLECTIONS_LIST, COLLECTIONS_DESCRIBE, PLACE_LINKS, PLACE_LINKS_SET, PLACE_LINKS_REMOVE, AUTH_ENROLL_BEGIN, AUTH_ENROLL_COMPLETE, DEVICE_REGISTER, DEVICE_REVOKE, EVENTS_SUBSCRIBE, DATA_ANALYZE, DATA_IMPORT, DATA_MAPPING_SAVE, IDENTITY_REGISTER, IDENTITY_RENEW, PLACE_CREATE, PLACE_DELETE, PLACE_GET, PLACE_LIST, PLACE_UPDATE, PLACE_PUBLIC_SET, QUERY_EXECUTE, SHARING_CREATE, SHARING_DELETE, SHARING_UPDATE};
pub use event_engine::{EventEngine, EventEngineSnapshot, EventSubscription, SubscriptionEnd, DEFAULT_EVENT_CAPACITY, DEFAULT_SUBSCRIBER_CAPACITY};
pub use files::{FileCapabilities, FileEntry, FileId, FileKind, FileMetadata, FileRange, FileReader, FileResult, FileStore, FileStoreEntry, FileStoreError, FileWrite, StoreId};
pub use memory::{MemoryClass, MemoryClassSnapshot, MemoryEvent, MemoryEventKind, MemoryEventSnapshot, MemoryGovernor, MemoryProfile, MemoryProfileConfig, MemoryReservation, MemoryReservationError, MemorySnapshot, ProcessMemoryPressure, ProcessMemoryPressureError, ProcessMemorySnapshot, QueryAdmissionError, QueryMemoryPermit, QueryMemoryRecord, QueryMemorySnapshot, WorkloadClass, DEFAULT_MEMORY_EVENT_CAPACITY, MEMORY_EVENT_MIN_BYTES};
pub use model::value::{Number, PhysicalKind, Value};

pub mod engine;
pub mod storage;
pub use engine::{ Engine, EngineError, EngineErrorKind, EngineResult, PlannedQuery, QueryOutput };
pub mod protocol;
