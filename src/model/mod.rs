#![cfg_attr(rustfmt, rustfmt_skip)]
pub mod coercion;
pub mod compare;
pub mod document;
pub mod field_path;
pub mod value;
pub use coercion::{is_integer_syntax, parse_number_value, CoercionFailure, CoercionResult};
pub use compare::{compare, compare_for_sort, equals, CompareFailure, CompareResult};
pub use document::{Document, FieldName};
pub use field_path::{FieldPath, FieldPathSegment, ResolvedValue};
pub use value::{Number, PhysicalKind, Value};
