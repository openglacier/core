//! Runtime value types and numeric representation.
#![cfg_attr(rustfmt, rustfmt_skip)]
use std::sync::Arc;
use crate::model::Document;
use crate::{Error, Result};

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Number(Number),
    String(Arc<str>),
    Array(Arc<[Self]>),
    Object(Arc<Document>),
    Date(i64),
    Timestamp(i64),
}

impl Value {
    #[must_use] pub const fn null() -> Self { Self::Null }
    #[must_use] pub const fn bool(value: bool) -> Self { Self::Bool(value) }
    #[must_use] pub const fn signed(value: i64) -> Self { Self::Number(Number::Signed(value)) }
    #[must_use] pub const fn unsigned(value: u64) -> Self { Self::Number(Number::Unsigned(value)) }
    pub fn float(value: f64) -> Result<Self> { Number::float(value).map(Self::Number) }
    #[must_use] pub fn string(value: impl Into<Arc<str>>) -> Self { Self::String(value.into()) }
    #[must_use] pub fn array(values: impl IntoIterator<Item = Self>) -> Self { Self::Array(Arc::from(values.into_iter().collect::<Vec<_>>())) }
    #[must_use] pub const fn date(days: i64) -> Self { Self::Date(days) }
    #[must_use] pub const fn timestamp(millis: i64) -> Self { Self::Timestamp(millis) }

    /// The instant of a date (its midnight) or a timestamp, in milliseconds.
    #[must_use]
    pub const fn instant(&self) -> Option<i64> {
        match self { Self::Date(days) => Some(days.saturating_mul(crate::query::dates::MS_PER_DAY)), Self::Timestamp(millis) => Some(*millis), _ => None }
    }

    /// The canonical text of a date or a timestamp: what the wire and the
    /// text functions see.
    #[must_use]
    pub fn time_text(&self) -> Option<String> {
        match self { Self::Date(days) => Some(crate::query::dates::day_text(*days)), Self::Timestamp(millis) => Some(crate::query::dates::to_iso(*millis)), _ => None }
    }

    #[must_use] pub const fn is_null(&self) -> bool { matches!(self, Self::Null) }
    #[must_use] pub const fn is_array(&self) -> bool { matches!(self, Self::Array(_)) }
    #[must_use] pub const fn as_bool(&self) -> Option<bool> { match self { Self::Bool(v) => Some(*v), _ => None } }
    #[must_use] pub const fn as_number(&self) -> Option<&Number> { match self { Self::Number(v) => Some(v), _ => None } }
    #[must_use] pub fn as_str(&self) -> Option<&str> { match self { Self::String(v) => Some(v), _ => None } }
    #[must_use] pub fn as_array(&self) -> Option<&[Self]> { match self { Self::Array(v) => Some(v), _ => None } }
    #[must_use] pub fn object(document: Document) -> Self { Self::Object(Arc::new(document)) }
    #[must_use] pub fn as_object(&self) -> Option<&Document> { match self { Self::Object(v) => Some(v.as_ref()), _ => None } }
    #[must_use] pub fn into_object(self) -> Option<Arc<Document>> { match self { Self::Object(v) => Some(v), _ => None } }

    #[must_use]
    pub const fn physical_kind(&self) -> PhysicalKind {
        match self {
            Self::Null => PhysicalKind::Null,
            Self::Bool(_) => PhysicalKind::Bool,
            Self::Number(_) => PhysicalKind::Number,
            Self::String(_) => PhysicalKind::String,
            Self::Array(_) => PhysicalKind::Array,
            Self::Object(_) => PhysicalKind::Object,
            Self::Date(_) => PhysicalKind::Date,
            Self::Timestamp(_) => PhysicalKind::Timestamp,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum Number {
    Signed(i64),
    Unsigned(u64),
    Float(f64),
}

impl Number {
    #[must_use] pub const fn signed(value: i64) -> Self { Self::Signed(value) }
    #[must_use] pub const fn unsigned(value: u64) -> Self { Self::Unsigned(value) }

    pub fn float(value: f64) -> Result<Self> {
        if value.is_finite() { Ok(Self::Float(crate::helpers::normalize_zero(value))) }
        else { Err(Error::NonFiniteNumber { value }) }
    }

    /// The value as `f64`, rounding large integers.
    #[must_use] pub const fn to_f64(self) -> f64 { match self { Self::Signed(v) => v as f64, Self::Unsigned(v) => v as f64, Self::Float(v) => v } }

    /// The value as `i64` when it is an integer that fits.
    #[must_use] pub const fn to_i64(self) -> Option<i64> { match self { Self::Signed(v) => Some(v), Self::Unsigned(v) if v <= i64::MAX as u64 => Some(v as i64), _ => None } }

    #[must_use] pub const fn is_integer(self) -> bool { matches!(self, Self::Signed(_) | Self::Unsigned(_)) }
    #[must_use] pub const fn into_value(self) -> Value { Value::Number(self) }
}

crate::helpers::named! {
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PhysicalKind {
    Null => "null", Bool => "bool", Number => "number", String => "string", Array => "array", Object => "object", Date => "date", Timestamp => "timestamp",
}
}

impl PhysicalKind {
    /// Every kind, in this order (the order of glacier's per-kind counts).
    pub const ALL: [Self; 8] = [Self::Null, Self::Bool, Self::Number, Self::String, Self::Array, Self::Object, Self::Date, Self::Timestamp];
}

macro_rules! from_integers { ($($integer:ty => $variant:ident($wide:ty)),+) => { $(
    impl From<$integer> for Number { fn from(v: $integer) -> Self { Self::$variant(<$wide>::from(v)) } }
    impl From<$integer> for Value { fn from(v: $integer) -> Self { Self::Number(Number::from(v)) } }
)+ }; }
from_integers!(i8 => Signed(i64), i16 => Signed(i64), i32 => Signed(i64), i64 => Signed(i64), u8 => Unsigned(u64), u16 => Unsigned(u64), u32 => Unsigned(u64), u64 => Unsigned(u64));
impl TryFrom<f32> for Number { type Error = Error; fn try_from(v: f32) -> Result<Self> { Self::float(f64::from(v)) } }
impl TryFrom<f64> for Number { type Error = Error; fn try_from(v: f64) -> Result<Self> { Self::float(v) } }

impl From<&Document> for Value { fn from(d: &Document) -> Self { Self::object(d.clone()) } }
impl From<Document> for Value { fn from(d: Document) -> Self { Self::object(d) } }
impl From<Arc<Document>> for Value { fn from(d: Arc<Document>) -> Self { Self::Object(d) } }
impl From<()> for Value { fn from((): ()) -> Self { Self::Null } }
impl From<bool> for Value { fn from(v: bool) -> Self { Self::Bool(v) } }
impl From<Number> for Value { fn from(v: Number) -> Self { Self::Number(v) } }
impl TryFrom<f32> for Value { type Error = Error; fn try_from(v: f32) -> Result<Self> { Number::try_from(v).map(Self::Number) } }
impl TryFrom<f64> for Value { type Error = Error; fn try_from(v: f64) -> Result<Self> { Number::try_from(v).map(Self::Number) } }
impl From<&str> for Value { fn from(v: &str) -> Self { Self::string(v) } }
impl From<String> for Value { fn from(v: String) -> Self { Self::string(v) } }
impl From<Arc<str>> for Value { fn from(v: Arc<str>) -> Self { Self::String(v) } }
impl From<Vec<Self>> for Value { fn from(v: Vec<Self>) -> Self { Self::Array(Arc::from(v)) } }
impl From<Box<[Self]>> for Value { fn from(v: Box<[Self]>) -> Self { Self::Array(Arc::from(v)) } }
impl From<Arc<[Self]>> for Value { fn from(v: Arc<[Self]>) -> Self { Self::Array(v) } }
impl<const LENGTH: usize> From<[Self; LENGTH]> for Value { fn from(v: [Self; LENGTH]) -> Self { Self::Array(Arc::from(v)) } }

#[cfg(test)]
mod tests {
    impl super::Value { pub(crate) fn into_number(self) -> Option<Number> { match self { Self::Number(v) => Some(v), _ => None } } pub(crate) fn into_string(self) -> Option<Arc<str>> { match self { Self::String(v) => Some(v), _ => None } } pub(crate) const fn is_number(&self) -> bool { matches!(self, Self::Number(_)) } pub(crate) const fn is_object(&self) -> bool { matches!(self, Self::Object(_)) } pub(crate) const fn is_string(&self) -> bool { matches!(self, Self::String(_)) } }
    use super::*;
    use std::sync::Arc;

    #[test] fn null_constructor_creates_null() { assert_eq!(Value::null(), Value::Null); assert!(Value::null().is_null()); }
    #[test] fn unit_converts_to_null() { assert_eq!(Value::from(()), Value::Null); }
    #[test] fn bool_constructor_preserves_value() { assert_eq!(Value::bool(true), Value::Bool(true)); assert_eq!(Value::bool(false), Value::Bool(false)); }
    #[test] fn bool_accessor_only_accepts_bool_values() { assert_eq!(Value::Bool(true).as_bool(), Some(true)); assert_eq!(Value::Null.as_bool(), None); }
    #[test] fn signed_integer_preserves_its_physical_representation() { let value = Value::from(-42_i64); assert_eq!(value, Value::Number(Number::Signed(-42))); assert_eq!(value.as_number(), Some(&Number::Signed(-42))); }
    #[test] fn unsigned_integer_preserves_its_physical_representation() { assert_eq!(Value::from(u64::MAX), Value::Number(Number::Unsigned(u64::MAX))); }
    #[test] fn signed_and_unsigned_numbers_are_physically_distinct() { assert_ne!(Number::Signed(1), Number::Unsigned(1)); assert_ne!(Value::from(1_i64), Value::from(1_u64)); }
    #[test] fn integer_and_float_numbers_are_physically_distinct() { let float = Value::try_from(1.0_f64).expect("1.0 must be finite"); assert_ne!(Value::from(1_i64), float); }
    #[test] fn finite_float_is_accepted() { let value = Value::float(42.5).expect("42.5 must be finite"); assert_eq!(value, Value::Number(Number::Float(42.5))); }
    #[test] fn positive_infinity_is_rejected() { let error = Value::float(f64::INFINITY).expect_err("positive infinity must be rejected"); assert!(matches!(error, Error::NonFiniteNumber { value } if value == f64::INFINITY)); }
    #[test] fn negative_infinity_is_rejected() { let error = Value::float(f64::NEG_INFINITY).expect_err("negative infinity must be rejected"); assert!(matches!(error, Error::NonFiniteNumber { value } if value == f64::NEG_INFINITY)); }
    #[test] fn nan_is_rejected() { let error = Value::float(f64::NAN).expect_err("NaN must be rejected"); assert!(matches!(error, Error::NonFiniteNumber { value } if value.is_nan())); }
    #[test] fn negative_zero_is_normalized() { let value = Number::float(-0.0).expect("-0.0 must be finite"); assert_eq!(value, Number::Float(0.0)); let Number::Float(value) = value else { panic!("expected a floating-point number") }; assert_eq!(value.to_bits(), 0.0_f64.to_bits()); }
    #[test] fn string_constructor_preserves_text() { let value = Value::string("OG"); assert_eq!(value.as_str(), Some("OG")); assert_eq!(value.physical_kind(), PhysicalKind::String); }
    #[test] fn owned_string_converts_to_value() { let source = String::from("OG"); let value = Value::from(source); assert_eq!(value.as_str(), Some("OG")); }
    #[test] fn arc_string_is_reused() { let source: Arc<str> = Arc::from("shared"); let value = Value::from(source.clone()); let Value::String(stored) = value else { panic!("expected a string value") }; assert!(Arc::ptr_eq(&source, &stored)); }
    #[test] fn array_constructor_preserves_values() { let value = Value::array([Value::from(1_i64), Value::from("two"), Value::Null]); assert_eq!(value.as_array(), Some([Value::from(1_i64), Value::from("two"), Value::Null,].as_slice())); }
    #[test] fn vector_converts_to_array() { let value = Value::from(vec![Value::from(true), Value::from(false)]); assert_eq!(value.as_array(), Some([Value::Bool(true), Value::Bool(false)].as_slice())); }
    #[test] fn cloned_string_values_share_their_allocation() { let original = Value::string("shared"); let cloned = original.clone(); let (Value::String(original), Value::String(cloned)) = (original, cloned) else { panic!("expected string values") }; assert!(Arc::ptr_eq(&original, &cloned)); }
    #[test] fn cloned_array_values_share_their_allocation() { let original = Value::array([Value::from(1_i64), Value::from(2_i64)]); let cloned = original.clone(); let (Value::Array(original), Value::Array(cloned)) = (original, cloned) else { panic!("expected array values") }; assert!(Arc::ptr_eq(&original, &cloned)); }
    #[test] fn value_predicates_match_physical_variants() { assert!(Value::Null.is_null()); assert!(Value::from(1_i64).is_number()); assert!(Value::from("text").is_string()); assert!(Value::array([]).is_array()); assert!(Value::from(Document::new()).is_object()); assert!(!Value::Null.is_object()); assert!(!Value::from("text").is_number()); }
    #[test] fn owned_accessors_preserve_shared_allocations() { let string: Arc<str> = Arc::from("shared"); let value = Value::from(string.clone()); let extracted = value.into_string().expect("expected string"); assert!(Arc::ptr_eq(&string, &extracted)); let object = Arc::new(Document::from_fields([("a", Value::from(1_i64))])); let value = Value::from(object.clone()); let extracted = value.into_object().expect("expected object"); assert!(Arc::ptr_eq(&object, &extracted)); }
    #[test] fn number_helpers_preserve_physical_representation() { assert!(Number::Signed(-1).is_integer()); assert_eq!(Number::Unsigned(1).into_value(), Value::Number(Number::Unsigned(1))); assert_eq!(Value::Number(Number::Signed(-1)).into_number(), Some(Number::Signed(-1))); }
    #[test] fn borrowed_document_converts_by_cloning() { let document = Document::from_fields([("name", Value::from("Tom"))]); let value = Value::from(&document); assert_eq!(value.as_object(), Some(&document)); }
    #[test] fn physical_kind_names_are_stable() { assert_eq!(PhysicalKind::Null.as_str(), "null"); assert_eq!(PhysicalKind::Bool.as_str(), "bool"); assert_eq!(PhysicalKind::Number.as_str(), "number"); assert_eq!(PhysicalKind::String.as_str(), "string"); assert_eq!(PhysicalKind::Array.as_str(), "array"); }
}
