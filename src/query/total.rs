#![cfg_attr(rustfmt, rustfmt_skip)]
//! Running total of numbers, exact whatever the order of its terms.

use crate::model::Number;

/// A sum of numbers kept exact while it can be: a finite float is a binary fraction `m·2^e`, so the terms add
/// up without rounding as `wide·2^scale` in 128 bits, rounded once when read ([`Self::to_f64`]). The total does
/// not depend on the order of its terms: partial totals, folded by several workers, merge into the same number.
/// Past 128 bits (terms of far apart magnitudes) it goes on as a float, added in the order the terms come.
/// `seen` tells a total of no term (a sum of none is null), in the struct's padding.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Total { bits: [u64; 2], scale: i16, kind: Kind, pub(crate) seen: bool }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// Every term an integer: `scale` is 0.
    Integer,
    /// A term was a float.
    Fraction,
    /// No longer exact: `bits[0]` holds the float total.
    Float,
}

/// Smallest scale kept exact: `wide·2^scale` then stays a normal float.
const MIN_SCALE: i32 = -1000;

impl Total {
    pub(crate) const ZERO: Self = Self { bits: [0; 2], scale: 0, kind: Kind::Integer, seen: false };

    pub(crate) fn add(&mut self, number: Number) {
        match number {
            Number::Signed(value) => self.add_integer(i128::from(value)),
            Number::Unsigned(value) => self.add_integer(i128::from(value)),
            Number::Float(value) => self.add_float(value),
        }
    }

    #[inline(always)]
    pub(crate) fn add_integer(&mut self, term: i128) {
        self.seen = true;
        if self.scale == 0 && self.kind != Kind::Float {
            if let Some(wide) = self.wide().checked_add(term) {
                return self.set_wide(wide, 0);
            }
        }
        self.add_scaled(term, 0, term as f64);
    }

    #[inline(always)]
    pub(crate) fn add_float(&mut self, value: f64) {
        self.seen = true;
        // Mostly a normal float at most 2^63 times the total's unit: its mantissa shifted to it, added.
        let bits = value.to_bits();
        let biased = (bits >> 52 & 0x7ff) as i32;
        let by = biased - 1075 - i32::from(self.scale);
        if self.kind == Kind::Fraction && ((biased - 1) as u32) < 0x7fe && (by as u32) < 64 {
            let sign = i128::from((bits as i64) >> 63);
            let term = ((i128::from(bits & ((1 << 52) - 1) | 1 << 52) << by) ^ sign) - sign;
            if let Some(wide) = self.wide().checked_add(term) {
                return self.bits = [wide as u64, (wide >> 64) as u64];
            }
        }
        self.add_any_float(value);
    }

    /// [`Self::add_float`] of `value`, which is `term·2^scale` ([`Self::term`]): at once
    /// when the total counts in that unit.
    #[inline(always)]
    pub(crate) fn add_term(&mut self, term: i128, scale: i32, value: f64) {
        self.seen = true;
        if self.kind == Kind::Fraction && i32::from(self.scale) == scale {
            if let Some(wide) = self.wide().checked_add(term) {
                return self.bits = [wide as u64, (wide >> 64) as u64];
            }
        }
        self.add_any_term(term, scale, value);
    }

    /// Adds floats whose terms of the unit `2^scale` ([`Self::float_unit`]) sum to `term`, at once: exact as each
    /// added alone.
    pub(crate) fn add_floats_sum(&mut self, term: i128, scale: i32) {
        self.seen = true;
        if self.kind == Kind::Integer {
            self.kind = Kind::Fraction;
        }
        self.add_scaled(term, scale, term as f64 * 2f64.powi(scale));
    }

    #[inline(never)]
    fn add_any_term(&mut self, term: i128, scale: i32, value: f64) {
        // A total in a coarser unit moves to this one, for the next terms.
        if self.kind != Kind::Float && i32::from(self.scale) > scale && scale >= MIN_SCALE {
            if let Some(wide) = shift(self.wide(), i32::from(self.scale) - scale) {
                self.kind = Kind::Fraction;
                self.set_wide(wide, scale);
                return self.add_scaled(term, scale, value);
            }
        }
        self.add_any_float(value);
    }

    /// The unit `2^scale` the floats `values` read in as integers ([`Self::term`]): the smallest of `unit`,
    /// which it updates, and of the block's floats. `None` when one is not finite, or lies 2^64 units or more.
    pub(crate) fn float_unit(values: &[f64], unit: &mut i32) -> Option<i32> {
        let exponent = |bits: u64| ((bits >> 52) as i32).max(1) - 1075;
        // Exponents grow with the bits of a magnitude.
        let (least, most) = values.iter().fold((u64::MAX, 0), |(least, most), value| {
            let bits = value.to_bits() & !(1 << 63);
            (if bits == 0 { least } else { least.min(bits) }, most.max(bits))
        });
        if most >= 0x7ff << 52 {
            return None;
        }
        if least != u64::MAX {
            *unit = (*unit).min(exponent(least));
        }
        let scale = if *unit == i32::MAX { 0 } else { *unit };
        (scale >= MIN_SCALE && (most == 0 || exponent(most) - scale < 64)).then_some(scale)
    }

    /// `value` as an integer of the unit `2^scale` [`Self::float_unit`] gave for it.
    #[inline(always)]
    pub(crate) fn term(value: f64, scale: i32) -> i128 {
        let bits = value.to_bits();
        let biased = (bits >> 52 & 0x7ff) as i32;
        let mantissa = bits & ((1 << 52) - 1) | u64::from(biased != 0) << 52;
        // A zero has no exponent of its own: any shift keeps it zero.
        let by = (biased.max(1) - 1075 - scale) as u32 & 63;
        let magnitude = (i128::from(mantissa >> 1 >> (63 - by)) << 64) | i128::from(mantissa << by);
        let sign = i128::from((bits as i64) >> 63);
        (magnitude ^ sign) - sign
    }

    fn add_any_float(&mut self, value: f64) {
        if self.kind == Kind::Float {
            return self.bits[0] = (f64::from_bits(self.bits[0]) + value).to_bits();
        }
        self.kind = Kind::Fraction;
        let bits = value.to_bits();
        let (biased, fraction) = ((bits >> 52 & 0x7ff) as i32, bits & ((1 << 52) - 1));
        let (mantissa, exponent) = match biased {
            0x7ff => return self.lose(self.to_f64() + value),
            0 => (fraction, -1074),
            _ => (fraction | 1 << 52, biased - 1075),
        };
        if mantissa != 0 {
            let zeros = mantissa.trailing_zeros();
            let magnitude = i128::from(mantissa >> zeros);
            self.add_scaled(if value < 0.0 { -magnitude } else { magnitude }, exponent + zeros as i32, value);
        }
    }

    /// Adds `term·2^exponent`, which is `value`.
    fn add_scaled(&mut self, term: i128, exponent: i32, value: f64) {
        let (wide, scale) = (self.wide(), i32::from(self.scale));
        let exact = if self.kind == Kind::Float {
            None
        } else if exponent >= scale {
            shift(term, exponent - scale).and_then(|term| wide.checked_add(term)).map(|wide| (wide, scale))
        } else if exponent >= MIN_SCALE {
            shift(wide, scale - exponent).and_then(|wide| wide.checked_add(term)).map(|wide| (wide, exponent))
        } else {
            None
        };
        match exact {
            Some((wide, scale)) => self.set_wide(wide, scale),
            None => self.lose(self.to_f64() + value),
        }
    }

    /// Adds the terms of `other`.
    pub(crate) fn merge(&mut self, other: Self) {
        self.seen |= other.seen;
        match other.kind {
            Kind::Float => self.lose(self.to_f64() + other.to_f64()),
            Kind::Fraction => {
                if self.kind == Kind::Integer {
                    self.kind = Kind::Fraction;
                }
                self.add_scaled(other.wide(), other.scale.into(), other.to_f64());
            }
            Kind::Integer => self.add_scaled(other.wide(), 0, other.to_f64()),
        }
    }

    /// Whether the total is exact: then it is the same whatever the order of its terms.
    pub(crate) fn exact(&self) -> bool { self.kind != Kind::Float }

    /// The total, an integer when every term is one and it fits 64 bits.
    pub(crate) fn number(&self) -> Number {
        match self.kind {
            Kind::Integer => i64::try_from(self.wide()).map_or_else(|_| Number::Float(self.to_f64()), Number::Signed),
            _ => Number::Float(self.to_f64()),
        }
    }

    /// The total as the float nearest to it while exact.
    pub(crate) fn to_f64(self) -> f64 {
        match self.kind {
            Kind::Float => f64::from_bits(self.bits[0]),
            // Rounded once to 53 bits, then scaled exactly: `scale` keeps it a normal float.
            _ => self.wide() as f64 * f64::from_bits(((1023 + i32::from(self.scale)) as u64) << 52),
        }
    }

    /// The parts of the total, which [`Self::from_parts`] takes back.
    pub(crate) fn parts(&self) -> (u8, i16, [u64; 2]) { (self.kind as u8, self.scale, self.bits) }

    pub(crate) fn from_parts(kind: u8, scale: i16, bits: [u64; 2]) -> Option<Self> {
        let kind = match kind { 0 => Kind::Integer, 1 => Kind::Fraction, 2 => Kind::Float, _ => return None };
        Some(Self { bits, scale, kind, seen: true })
    }

    fn wide(&self) -> i128 { (u128::from(self.bits[1]) << 64 | u128::from(self.bits[0])) as i128 }

    fn set_wide(&mut self, wide: i128, scale: i32) {
        self.bits = [wide as u64, (wide >> 64) as u64];
        self.scale = scale as i16;
    }

    fn lose(&mut self, total: f64) { *self = Self { bits: [total.to_bits(), 0], scale: 0, kind: Kind::Float, seen: true }; }
}

/// `value·2^by` (`by` ≥ 0), when it fits.
fn shift(value: i128, by: i32) -> Option<i128> {
    if value == 0 {
        return Some(0);
    }
    (by < 127).then(|| value << by).filter(|shifted| shifted >> by == value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sum(numbers: &[Number]) -> Total { let mut total = Total::ZERO; numbers.iter().for_each(|number| total.add(*number)); total }

    #[test] fn a_total_does_not_depend_on_the_order_of_its_terms() { let terms = [0.1, 1e15, 0.2, -1e15, 0.3, 1e-6].map(Number::Float); let mut reversed = terms; reversed.reverse(); let (left, right) = (sum(&terms), sum(&reversed)); assert!(left.exact()); assert_eq!(left.to_f64(), right.to_f64()); let (mut halves, rest) = (sum(&terms[..3]), sum(&terms[3..])); halves.merge(rest); assert_eq!(halves.to_f64(), left.to_f64()); assert_eq!(sum(&[0.1, 0.2, 0.3].map(Number::Float)).to_f64(), 0.6); }
    #[test] fn integers_stay_integers_past_64_bits() { let total = sum(&[Number::Signed(i64::MAX), Number::Signed(i64::MAX), Number::Signed(-i64::MAX)]); assert!(matches!(total.number(), Number::Signed(i64::MAX))); assert!(matches!(sum(&[Number::Signed(1), Number::Float(2.0)]).number(), Number::Float(value) if value == 3.0)); assert!(matches!(sum(&[Number::Unsigned(u64::MAX)]).number(), Number::Float(_))); }
    #[test] fn floats_read_as_terms_of_one_unit_add_up_alike() { let values = [0.1, -2.5, 0.0, 1e6, 3e-5, -0.0, 7.0, f64::MIN_POSITIVE / 4.0]; let mut unit = i32::MAX; let scale = Total::float_unit(&values[..7], &mut unit).unwrap(); let (mut read, mut alone) = (Total::ZERO, Total::ZERO); read.add_integer(5); alone.add_integer(5); values[..7].iter().for_each(|value| read.add_term(Total::term(*value, scale), scale, *value)); values[..7].iter().for_each(|value| alone.add_float(*value)); assert_eq!(read.to_f64(), alone.to_f64()); assert!(read.exact()); assert_eq!(Total::term(-2.5, -51), -(5 << 50)); assert!(Total::float_unit(&[1.0, f64::NAN], &mut unit).is_none()); assert!(Total::float_unit(&[1e30], &mut unit).is_none()); assert!(Total::float_unit(&values, &mut unit).is_none()); }
    #[test] fn a_total_past_128_bits_goes_on_as_a_float() { let total = sum(&[Number::Float(1e300), Number::Float(1e-300), Number::Float(f64::MIN_POSITIVE)]); assert!(!total.exact()); assert_eq!(total.to_f64(), 1e300); let (kind, scale, bits) = total.parts(); assert_eq!(Total::from_parts(kind, scale, bits).unwrap().to_f64(), 1e300); }
}
