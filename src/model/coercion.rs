#![cfg_attr(rustfmt, rustfmt_skip)]
//! Numbers read from texts, and the exact conversions between number representations comparisons make.

use std::num::{IntErrorKind, ParseIntError};

use crate::Number;

crate::helpers::named! {
/// Why a value is no number, or two numbers have no common representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CoercionFailure {
    /// A text against a number: texts are never read as numbers in a comparison.
    ForbiddenByPolicy => "forbidden_by_policy",
    IncompatibleValue => "incompatible_value",
    OutOfRange => "out_of_range",
    PrecisionLoss => "precision_loss",
}
}

pub type CoercionResult<T> = std::result::Result<T, CoercionFailure>;

/// The number `text` writes, without spaces around it: an integer, signed when it fits, or a finite float.
pub fn parse_number_value(text: &str) -> CoercionResult<Number> {
    if text.is_empty() || text.trim() != text {
        return Err(CoercionFailure::IncompatibleValue);
    }
    if is_integer_syntax(text) {
        let failure = |error: ParseIntError| match error.kind() { IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => CoercionFailure::OutOfRange, _ => CoercionFailure::IncompatibleValue };
        return match text.parse::<i64>() { Ok(value) => Ok(Number::Signed(value)), Err(error) if text.starts_with('-') => Err(failure(error)), Err(_) => text.parse::<u64>().map(Number::Unsigned).map_err(failure) };
    }
    let value = text.parse::<f64>().map_err(|_| CoercionFailure::IncompatibleValue)?;
    if value.is_finite() { Ok(Number::Float(crate::helpers::normalize_zero(value))) } else { Err(CoercionFailure::OutOfRange) }
}

/// Digits, with a sign or not.
#[must_use]
pub fn is_integer_syntax(text: &str) -> bool {
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation, reason = "the round-trip cast verifies exact representability")]
pub(crate) const fn signed_to_exact_float(value: i64) -> CoercionResult<f64> {
    let converted = value as f64;
    if converted as i64 == value { Ok(converted) } else { Err(CoercionFailure::PrecisionLoss) }
}

#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "the round-trip cast verifies exact representability")]
pub(crate) const fn unsigned_to_exact_float(value: u64) -> CoercionResult<f64> {
    let converted = value as f64;
    if converted as u64 == value { Ok(converted) } else { Err(CoercionFailure::PrecisionLoss) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CoercionFailure::{IncompatibleValue, OutOfRange};

    #[test] fn texts_read_as_integers_signed_when_they_fit_else_floats() { for (text, number) in [("18", Number::Signed(18)), ("+18", Number::Signed(18)), ("-18", Number::Signed(-18)), ("018", Number::Signed(18)), (&u64::MAX.to_string(), Number::Unsigned(u64::MAX)), ("18.5", Number::Float(18.5)), ("1e3", Number::Float(1000.0))] { assert_eq!(parse_number_value(text), Ok(number), "{text}"); } let Ok(Number::Float(zero)) = parse_number_value("-0.0") else { panic!() }; assert_eq!(zero.to_bits(), 0.0_f64.to_bits()); }
    #[test] fn texts_out_of_range_or_not_numbers_are_refused() { for (text, failure) in [("18446744073709551616", OutOfRange), ("-9223372036854775809", OutOfRange), ("NaN", OutOfRange), ("inf", OutOfRange), ("-inf", OutOfRange), (" 18", IncompatibleValue), ("18 ", IncompatibleValue), ("", IncompatibleValue), ("1_000", IncompatibleValue), ("0x10", IncompatibleValue), ("eighteen", IncompatibleValue)] { assert_eq!(parse_number_value(text), Err(failure), "{text}"); } assert_eq!([CoercionFailure::ForbiddenByPolicy.as_str(), IncompatibleValue.as_str(), OutOfRange.as_str(), CoercionFailure::PrecisionLoss.as_str()], ["forbidden_by_policy", "incompatible_value", "out_of_range", "precision_loss"]); }
    #[test] fn integer_syntax_is_digits_with_a_sign_or_not() { assert!(["18", "+18", "-18", "018"].iter().all(|text| is_integer_syntax(text))); assert!(!["", "+", "-", "18.0", "1e3", "1_000"].iter().any(|text| is_integer_syntax(text))); }
    #[test] fn integers_become_floats_only_exactly() { assert_eq!((signed_to_exact_float(18), unsigned_to_exact_float(18)), (Ok(18.0), Ok(18.0))); assert_eq!((signed_to_exact_float(9_007_199_254_740_993), unsigned_to_exact_float(9_007_199_254_740_993)), (Err(CoercionFailure::PrecisionLoss), Err(CoercionFailure::PrecisionLoss))); }
}
