#![cfg_attr(rustfmt, rustfmt_skip)]
//! Comparison of values: numbers exactly across their representations, dates and timestamps as instants; a text is
//! never read as a number.

use super::{coercion::{signed_to_exact_float, unsigned_to_exact_float}, CoercionFailure, Number, Value};
use std::cmp::Ordering;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CompareFailure {
    IncompatibleValues,
    Coercion(CoercionFailure),
}

impl fmt::Display for CompareFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IncompatibleValues => formatter.write_str("values are not comparable"),
            Self::Coercion(failure) => write!(formatter, "value coercion failed: {failure}"),
        }
    }
}

impl std::error::Error for CompareFailure {}

impl From<CoercionFailure> for CompareFailure {
    fn from(failure: CoercionFailure) -> Self { Self::Coercion(failure) }
}

pub type CompareResult<T> = std::result::Result<T, CompareFailure>;

pub fn compare(left: &Value, right: &Value) -> CompareResult<Ordering> {
    match (left, right) {
        (Value::Null, Value::Null) => Ok(Ordering::Equal),
        (Value::Bool(left), Value::Bool(right)) => Ok(left.cmp(right)),
        (Value::String(left), Value::String(right)) => Ok(left.cmp(right)),
        (Value::Number(left), Value::Number(right)) => compare_numbers(*left, *right),
        (Value::Number(_), Value::String(_)) | (Value::String(_), Value::Number(_)) => Err(CoercionFailure::ForbiddenByPolicy.into()),
        (Value::Date(left), Value::Date(right)) | (Value::Timestamp(left), Value::Timestamp(right)) => Ok(left.cmp(right)),
        (Value::Date(_) | Value::Timestamp(_), _) | (_, Value::Date(_) | Value::Timestamp(_)) => compare_instants(left, right),
        _ => Err(CompareFailure::IncompatibleValues),
    }
}

/// A date or a timestamp against another one, as instants (a date is its
/// midnight), against an ISO-8601 text, read as a date, or against a number
/// of epoch milliseconds, the timestamps of the date functions.
fn compare_instants(left: &Value, right: &Value) -> CompareResult<Ordering> {
    let instant = |value: &Value| match value {
        Value::String(text) => crate::query::dates::parse_iso(text).ok(),
        Value::Number(number) => number.to_i64(),
        other => other.instant(),
    };
    instant(left).zip(instant(right)).map(|(left, right)| left.cmp(&right)).ok_or(CompareFailure::IncompatibleValues)
}

/// Orders two values for `sort`, totally: by kind first (`null`, booleans,
/// numbers, texts, arrays, objects, dates and timestamps, as group keys sort), then numbers by
/// value, texts lexically and arrays or objects by their encoding.
pub fn compare_for_sort(left: &Value, right: &Value) -> CompareResult<Ordering> {
    let rank = |value: &Value| match value { Value::Null => 0, Value::Bool(_) => 1, Value::Number(_) => 2, Value::String(_) => 3, Value::Array(_) => 4, Value::Object(_) => 5, Value::Date(_) | Value::Timestamp(_) => 6 };
    match (rank(left).cmp(&rank(right)), left) {
        (Ordering::Equal, Value::Array(_) | Value::Object(_)) => {
            let encoded = |value| { let mut bytes = Vec::new(); crate::query::codec::encode_value(&mut bytes, value); bytes };
            Ok(encoded(left).cmp(&encoded(right)))
        }
        (Ordering::Equal, _) => compare(left, right),
        (ordering, _) => Ok(ordering),
    }
}

/// Equality, total across kinds that do not compare (`null` against a boolean: not equal).
pub fn equals(left: &Value, right: &Value) -> CompareResult<bool> {
    match compare(left, right) {
        Ok(ordering) => Ok(ordering.is_eq()),
        Err(CompareFailure::IncompatibleValues) => Ok(left == right),
        Err(failure) => Err(failure),
    }
}

/// Two numbers, exactly: integers of both signs as one representation (none for a negative one against an
/// integer above `i64`), an integer against a float only when the float holds it exactly. Comparisons run on
/// every row: no intermediate pair is built.
#[inline]
fn compare_numbers(left: Number, right: Number) -> CompareResult<Ordering> {
    use Number::{Float, Signed, Unsigned};
    let floats = |left: f64, right: f64| left.partial_cmp(&right).ok_or(CompareFailure::IncompatibleValues);
    let mixed = |signed: i64, unsigned: u64| match (i64::try_from(unsigned), u64::try_from(signed)) {
        (Ok(unsigned), _) => Ok(signed.cmp(&unsigned)),
        (_, Ok(signed)) => Ok(signed.cmp(&unsigned)),
        _ => Err(CompareFailure::Coercion(CoercionFailure::OutOfRange)),
    };
    match (left, right) {
        (Signed(left), Signed(right)) => Ok(left.cmp(&right)),
        (Unsigned(left), Unsigned(right)) => Ok(left.cmp(&right)),
        (Float(left), Float(right)) => floats(left, right),
        (Float(left), Unsigned(right)) => floats(left, unsigned_to_exact_float(right)?),
        (Unsigned(left), Float(right)) => floats(unsigned_to_exact_float(left)?, right),
        (Float(left), Signed(right)) => floats(left, signed_to_exact_float(right)?),
        (Signed(left), Float(right)) => floats(signed_to_exact_float(left)?, right),
        (Signed(left), Unsigned(right)) => mixed(left, right),
        (Unsigned(left), Signed(right)) => mixed(right, left).map(Ordering::reverse),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Document;
    use Ordering::{Equal, Greater, Less};

    #[test] fn values_of_one_kind_compare_and_others_are_only_unequal() { assert_eq!((compare(&Value::Null, &Value::Null), compare(&Value::from(false), &Value::from(true)), compare(&Value::from("alice"), &Value::from("bob"))), (Ok(Equal), Ok(Less), Ok(Less))); assert_eq!(compare(&Value::Null, &Value::from(false)), Err(CompareFailure::IncompatibleValues)); assert_eq!(compare(&Value::from(true), &Value::from("true")), Err(CompareFailure::IncompatibleValues)); assert_eq!((equals(&Value::Null, &Value::from("1.598-900.0")), equals(&Value::Null, &Value::from(false)), equals(&Value::from(true), &Value::from("true"))), (Ok(false), Ok(false), Ok(false))); let (array, object) = (Value::array([Value::from(1_i64), Value::from(2_i64)]), Value::from(Document::from_fields([("name", Value::from("Tom"))]))); assert_eq!((equals(&array, &array.clone()), equals(&object, &object.clone()), equals(&Value::array([Value::from(1_i64)]), &Value::array([Value::from(2_i64)]))), (Ok(true), Ok(true), Ok(false))); }
    #[test] fn numbers_compare_exactly_across_representations_and_never_with_texts() { for (left, right, expected) in [(Number::Signed(18), Number::Signed(18), Ok(Equal)), (Number::Signed(-1), Number::Signed(18), Ok(Less)), (Number::Unsigned(20), Number::Unsigned(18), Ok(Greater)), (Number::Float(18.5), Number::Float(18.0), Ok(Greater)), (Number::Signed(18), Number::Unsigned(18), Ok(Equal)), (Number::Unsigned(u64::MAX), Number::Signed(18), Ok(Greater)), (Number::Signed(-1), Number::Unsigned(u64::MAX), Err(CompareFailure::Coercion(CoercionFailure::OutOfRange))), (Number::Signed(18), Number::Float(18.5), Ok(Less)), (Number::Unsigned(19), Number::Float(18.5), Ok(Greater)), (Number::Signed(9_007_199_254_740_993), Number::Float(1.0), Err(CompareFailure::Coercion(CoercionFailure::PrecisionLoss)))] { assert_eq!(compare(&Value::Number(left), &Value::Number(right)), expected, "{left:?} {right:?}"); } assert_eq!(compare(&Value::from(18_i64), &Value::from("18")), Err(CompareFailure::Coercion(CoercionFailure::ForbiddenByPolicy))); assert_eq!(compare(&Value::from("18"), &Value::from("2")), Ok(Less)); assert_eq!((CompareFailure::IncompatibleValues.to_string(), CompareFailure::Coercion(CoercionFailure::PrecisionLoss).to_string()), ("values are not comparable".to_owned(), "value coercion failed: precision_loss".to_owned())); }
    #[test] fn sort_orders_values_by_kind_then_value() { for (left, right, expected) in [(Value::Null, Value::from(1_i64), Less), (Value::from("a"), Value::Null, Greater), (Value::Null, Value::Null, Equal), (Value::from(true), Value::from("true"), Less), (Value::from("10"), Value::from(9_i64), Greater), (Value::from(2_i64), Value::float(10.5).unwrap(), Less)] { assert_eq!(compare_for_sort(&left, &right), Ok(expected)); } }
    #[test] fn dates_and_timestamps_compare_as_instants() { let (day, noon) = (Value::date(15_901), Value::timestamp(15_901 * 86_400_000 + 43_200_000)); assert_eq!(compare(&day, &noon).unwrap(), Less); assert_eq!(compare(&day, &Value::timestamp(15_901 * 86_400_000)).unwrap(), Equal); assert_eq!(compare(&day, &Value::string("2013-07-15")).unwrap(), Equal); assert_eq!(compare(&noon, &Value::string("2013-07-15 12:00:01")).unwrap(), Less); assert_eq!(compare(&Value::signed(15_901 * 86_400_000), &day).unwrap(), Equal); assert!(compare(&day, &Value::string("soon")).is_err()); assert!(!equals(&day, &Value::string("soon")).unwrap()); assert_eq!(compare_for_sort(&Value::string("z"), &day).unwrap(), Less); }
}
