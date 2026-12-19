//! Core error types and conversions.
#![cfg_attr(rustfmt, rustfmt_skip)]
use std::{error, fmt};
pub type Result<T> = std::result::Result<T, Error>;

crate::helpers::described! {
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Error {
    NonFiniteNumber { value: f64 } => "numeric values must be finite; received {value}",
    EmptyFieldPath => "field path must not be empty",
    EmptyFieldPathSegment { index: usize } => "field path segment at index {index} must not be empty",
    OperationNotFound { operation: String } => "operation {operation:?} is not registered",
    InvalidOperationPayload { operation: String, reason: String } => "invalid payload for operation {operation:?}: {reason}",
    CapabilityUnavailable { operation: String, required: String } => "operation {operation:?} requires unavailable capability {required}",
}
}

impl Error {
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::NonFiniteNumber { .. } => "validation.non_finite_number",
            Self::EmptyFieldPath => "validation.empty_field_path",
            Self::EmptyFieldPathSegment { .. } => "validation.empty_field_path_segment",
            Self::OperationNotFound { .. } => "operation.not_found",
            Self::InvalidOperationPayload { .. } => "operation.invalid_payload",
            Self::CapabilityUnavailable { .. } => "capability.unavailable",
        }
    }
}

impl error::Error for Error {}

crate::helpers::described! {
/// Failures produced while validating, encoding, or decoding protocol messages.
#[derive(Debug)]
pub enum ProtocolError {
    /// The peer used an unsupported protocol version (the version received, the one supported here).
    UnsupportedVersion { received: u16, supported: u16 } => "unsupported protocol version {received}; supported version is {supported}",
    /// The request contained only whitespace.
    EmptyQuery => "query must not be empty",
    /// The operation name contained only whitespace.
    EmptyOperation => "operation must not be empty",
    /// A message exceeded its configured wire limit: its kind, its encoded size and the maximum accepted.
    MessageTooLarge { kind: MessageKind, actual: usize, maximum: usize } => "{kind} message is {actual} bytes; maximum is {maximum} bytes",
    /// A server-to-client value could not be projected to the JS-safe wire representation.
    InvalidWireProjection(error: serde_json::Error) => "message cannot be projected to the wire representation: {error}",
    /// A server-to-client integer cannot be represented exactly by JavaScript.
    UnsafeJavaScriptInteger { value: String } => "integer {value} exceeds JavaScript safe integer range",
    /// A `MessagePack` payload could not be decoded.
    InvalidMessagePackDecode(error: rmp_serde::decode::Error) => "message is not valid MessagePack: {error}",
    /// A value could not be encoded as `MessagePack`.
    InvalidMessagePackEncode(error: rmp_serde::encode::Error) => "message cannot be encoded as MessagePack: {error}",
    /// A payload length was zero or otherwise invalid.
    InvalidPayloadLength { length: usize } => "invalid payload length {length}",
    /// A decoded message used the wrong top-level kind.
    InvalidMessageKind { expected: &'static str, received: String } => "invalid message kind {received:?}; expected {expected:?}",
}
}

impl error::Error for ProtocolError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::InvalidWireProjection(error) => Some(error),
            Self::InvalidMessagePackDecode(error) => Some(error),
            Self::InvalidMessagePackEncode(error) => Some(error),
            _ => None,
        }
    }
}

crate::helpers::named! {
/// Protocol message category used in diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageKind {
    /// Client-to-server request.
    Request => "request",
    /// Server-to-client response.
    Response => "response",
}
}

/// Error returned when standard RFC 4648 Base64 input is malformed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Base64DecodeError;
impl fmt::Display for Base64DecodeError { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("invalid base64 data") } }
impl error::Error for Base64DecodeError {}

crate::helpers::described! {
/// Authentication failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthError {
    Random(reason: String) => "cannot generate authentication challenge: {reason}",
    NoPendingChallenge => "no authentication challenge is pending",
    ChallengeMismatch => "authentication challenge does not match",
    ChallengeExpired => "authentication challenge has expired",
    DeviceMismatch => "device credential does not match the pending challenge",
    UnsupportedAlgorithm(value: String) => "unsupported public-key algorithm {value:?}",
    UnsupportedEncoding(value: String) => "unsupported public-key encoding {value:?}",
    InvalidBase64 => "invalid base64 authentication material",
    InvalidPublicKey => "invalid Ed25519 public key",
    InvalidSignature => "invalid Ed25519 signature",
}
}
impl error::Error for AuthError {}

crate::helpers::described! {
/// Backup and restore failure.
#[derive(Debug)]
pub enum BackupError {
    Io(error: std::io::Error) => "I/O error: {error}",
    Storage(error: crate::storage::StorageError) => "storage error: {error}",
    Encode(error: rmp_serde::encode::Error) => "backup encode error: {error}",
    Decode(error: rmp_serde::decode::Error) => "backup decode error: {error}",
    Invalid(reason: String) => "invalid backup: {reason}",
}
}
impl error::Error for BackupError {}
impl From<std::io::Error> for BackupError { fn from(value: std::io::Error) -> Self { Self::Io(value) } }
impl From<crate::storage::StorageError> for BackupError { fn from(value: crate::storage::StorageError) -> Self { Self::Storage(value) } }

/// Error returned when a real allocation-producing operation is attempted while process RSS is above the hard limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessMemoryPressureError { pub class: crate::memory::MemoryClass, pub requested_bytes: usize, pub rss_bytes: usize, pub soft_limit_bytes: usize, pub hard_limit_bytes: usize }
impl fmt::Display for ProcessMemoryPressureError { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "process memory pressure for {}: RSS is {} bytes, requested growth is {} bytes, soft limit is {} bytes and hard limit is {} bytes", self.class, self.rss_bytes, self.requested_bytes, self.soft_limit_bytes, self.hard_limit_bytes) } }
impl error::Error for ProcessMemoryPressureError {}

/// Query memory admission failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryAdmissionError { pub class: crate::memory::WorkloadClass, pub running_operations: usize, pub query_slots: usize, pub active_heavy_operations: usize }
impl fmt::Display for QueryAdmissionError { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "no query slot for {} within the queue wait: {} operations running for {} slots per pool, {} heavy operations", self.class.as_str(), self.running_operations, self.query_slots, self.active_heavy_operations) } }
impl error::Error for QueryAdmissionError {}

/// Error returned when the hard memory budget cannot satisfy a reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryReservationError { pub class: crate::memory::MemoryClass, pub requested_bytes: usize, pub current_bytes: usize, pub limit_bytes: Option<usize> }
impl fmt::Display for MemoryReservationError { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { match self.limit_bytes { Some(limit) => write!(f, "memory reservation rejected for {}: requested {} bytes with {} bytes already reserved; limit is {} bytes", self.class, self.requested_bytes, self.current_bytes, limit), None => write!(f, "memory reservation rejected for {}: byte accounting overflow", self.class), } } }
impl error::Error for MemoryReservationError {}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn result_alias_accepts_success() { let result: Result<u32> = Ok(42); assert_eq!(result, Ok(42)); }
    #[test] fn non_finite_number_preserves_value() { let error = Error::NonFiniteNumber { value: f64::INFINITY, }; assert_eq!( error, Error::NonFiniteNumber { value: f64::INFINITY, } ); }
    #[test] fn non_finite_number_has_expected_code() { let error = Error::NonFiniteNumber { value: f64::INFINITY, }; assert_eq!(error.code(), "validation.non_finite_number"); }
    #[test] fn non_finite_number_has_a_readable_message() { let error = Error::NonFiniteNumber { value: f64::NEG_INFINITY, }; assert_eq!( error.to_string(), "numeric values must be finite; received -inf" ); }
    #[test] fn empty_field_path_has_expected_code() { assert_eq!(Error::EmptyFieldPath.code(), "validation.empty_field_path"); }
    #[test] fn empty_field_path_has_a_readable_message() { let error = Error::EmptyFieldPath; assert_eq!(error.to_string(), "field path must not be empty"); }
    #[test] fn empty_field_path_segment_has_expected_code() { let error = Error::EmptyFieldPathSegment { index: 2 }; assert_eq!(error.code(), "validation.empty_field_path_segment"); }
    #[test] fn empty_field_path_segment_has_a_readable_message() { let error = Error::EmptyFieldPathSegment { index: 2 }; assert_eq!( error.to_string(), "field path segment at index 2 must not be empty" ); }
    #[test] fn operation_not_found_has_expected_code() { let error = Error::OperationNotFound { operation: "test".into(), }; assert_eq!(error.code(), "operation.not_found"); }
    #[test] fn operation_not_found_has_a_readable_message() { let error = Error::OperationNotFound { operation: "test".into(), }; assert_eq!(error.to_string(), r#"operation "test" is not registered"#); }
    #[test] fn invalid_operation_payload_has_expected_code() { let error = Error::InvalidOperationPayload { operation: "test".into(), reason: "missing field".into(), }; assert_eq!(error.code(), "operation.invalid_payload"); }
    #[test] fn invalid_operation_payload_has_a_readable_message() { let error = Error::InvalidOperationPayload { operation: "test".into(), reason: "missing field".into(), }; assert_eq!( error.to_string(), r#"invalid payload for operation "test": missing field"# ); }
    #[test] fn capability_unavailable_has_expected_code() { let error = Error::CapabilityUnavailable { operation: "file.list".into(), required: "files".into() }; assert_eq!(error.code(), "capability.unavailable"); }
    #[test] fn capability_unavailable_has_a_readable_message() { let error = Error::CapabilityUnavailable { operation: "file.list".into(), required: "files".into() }; assert_eq!(error.to_string(), r#"operation "file.list" requires unavailable capability files"#); }
    #[test] fn error_implements_standard_error() { fn assert_standard_error<T: std::error::Error>() {} assert_standard_error::<Error>(); }
    #[test] fn error_is_send_and_sync() { fn assert_send_and_sync<T: Send + Sync>() {} assert_send_and_sync::<Error>(); }
}
