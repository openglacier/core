#![cfg_attr(rustfmt, rustfmt_skip)]
//! Built-in functions whose arguments are all evaluated before the call.
//!
//! [`super::eval`] handles the functions that choose which arguments to
//! evaluate or accept missing ones (`if`, `case`, `coalesce`, `exists`, …) and
//! delegates everything else here, with the arguments already computed.

use std::sync::Arc;

use std::cmp::Ordering;

use crate::model::{compare, equals, Document, Number, Value};

use super::dates::{self, DateUnit};
use super::eval::{error, float, integral, number, text};
use super::{ExecutionResult, Function, Function as F};

/// Largest array `range` may build, so a typo cannot allocate unbounded memory.
const MAX_RANGE_ITEMS: i64 = 1_000_000;

/// Calls one eager built-in function.
pub(super) fn call(function: Function, arguments: &[Value]) -> ExecutionResult<Value> {
    let name = function.as_str();
    // A text function reads a date or a timestamp as its canonical text.
    let rendered;
    let arguments = if reads_text(function) && arguments.iter().any(|argument| argument.instant().is_some()) {
        rendered = arguments.iter().map(|argument| argument.time_text().map_or_else(|| argument.clone(), Value::string)).collect::<Vec<_>>();
        &rendered[..]
    } else {
        arguments
    };
    let argument = |index: usize| &arguments[index];
    let optional = |index: usize| arguments.get(index);
    Ok(match function {
        // Numeric functions.
        F::Abs => match number(name, argument(0))? {
            Number::Float(value) => float(value.abs())?,
            integer => integer.to_i64().and_then(i64::checked_abs).map_or_else(|| float(integer.to_f64().abs()), |value| Ok(Value::signed(value)))?,
        },
        F::Sqrt => {
            let value = number(name, argument(0))?.to_f64();
            if value < 0.0 {
                return Err(error(format!("`sqrt` expects a non-negative number, found {value}")));
            }
            float(value.sqrt())?
        }
        F::Floor | F::Ceil | F::Round | F::Trunc => {
            let value = number(name, argument(0))?;
            let even = match optional(2).map(|mode| text(name, mode)).transpose()? {
                None | Some("half_up") => false,
                Some("half_even") => true,
                Some(other) => return Err(error(format!("`{name}` mode must be \"half_up\" or \"half_even\", found {other:?}"))),
            };
            let digits = match optional(1) {
                Some(digits) => number(name, digits)?.to_i64()
                    .filter(|digits| (0..=15).contains(digits))
                    .ok_or_else(|| error(format!("`{name}` digits must be an integer between 0 and 15")))?,
                None => 0,
            };
            if value.is_integer() {
                Value::Number(value)
            } else {
                let scale = 10_f64.powi(digits as i32);
                let scaled = value.to_f64() * scale;
                let rounded = match function { F::Floor => scaled.floor(), F::Ceil => scaled.ceil(), F::Trunc => scaled.trunc(), _ => round_half(scaled, even) };
                if digits == 0 { integral(rounded)? } else { float(rounded / scale)? }
            }
        }
        F::Pow => {
            let (base, exponent) = (number(name, argument(0))?, number(name, argument(1))?);
            match (base.to_i64(), exponent.to_i64().and_then(|exponent| u32::try_from(exponent).ok())) {
                (Some(base), Some(exponent)) if base.checked_pow(exponent).is_some() => Value::signed(base.pow(exponent)),
                _ => float(base.to_f64().powf(exponent.to_f64()))?,
            }
        }
        F::Min | F::Max => {
            // One array argument aggregates its elements: `max(scores)`.
            let values = match arguments {
                [Value::Array(items)] => items.as_ref(),
                _ => arguments,
            };
            let wanted = if function == F::Min { Ordering::Less } else { Ordering::Greater };
            let mut best: Option<&Value> = None;
            for value in values {
                let replace = match best {
                    None => true,
                    Some(current) => compare(value, current)
                        .map_err(|failure| error(format!("`{name}` cannot compare {value:?} and {current:?}: {failure}")))?
                        == wanted,
                };
                if replace {
                    best = Some(value);
                }
            }
            best.cloned().unwrap_or_else(Value::null)
        }
        // Text and collection functions.
        F::Len => {
            let length = match argument(0) {
                Value::String(text) => text.chars().count(),
                Value::Array(items) => items.len(),
                Value::Object(object) => object.len(),
                other => return Err(error(format!("`len` expects a string, array or object, found {other:?}"))),
            };
            Value::unsigned(length as u64)
        }
        F::Lower => Value::string(text(name, argument(0))?.to_lowercase()),
        F::Upper => Value::string(text(name, argument(0))?.to_uppercase()),
        F::Trim => Value::string(text(name, argument(0))?.trim()),
        F::Concat => {
            if arguments.iter().all(Value::is_array) {
                Value::array(arguments.iter().flat_map(|value| value.as_array().unwrap_or_default().iter().cloned()))
            } else {
                let mut output = String::new();
                for value in arguments {
                    match value {
                        Value::String(text) => output.push_str(text),
                        Value::Null => {}
                        Value::Bool(_) | Value::Number(_) => output.push_str(&crate::helpers::value_to_json(value).to_string()),
                        other => return Err(error(format!("`concat` cannot join {other:?} with text"))),
                    }
                }
                Value::string(output)
            }
        }
        F::Contains => {
            let (haystack, needle) = (argument(0), argument(1));
            match haystack {
                Value::Array(items) => Value::bool(items.iter().any(|item| equals(item, needle).unwrap_or(false))),
                _ => Value::bool(text(name, haystack)?.contains(text(name, needle)?)),
            }
        }
        F::StartsWith => Value::bool(text(name, argument(0))?.starts_with(text(name, argument(1))?)),
        F::EndsWith => Value::bool(text(name, argument(0))?.ends_with(text(name, argument(1))?)),
        F::Type => Value::string(argument(0).physical_kind().as_str()),

        // Conversions.
        F::ToInt => to_int(argument(0))?,
        F::ToFloat => to_float(argument(0))?,
        F::ToString => match argument(0) {
            Value::Null => Value::null(),
            Value::String(value) => Value::String(Arc::clone(value)),
            time @ (Value::Date(_) | Value::Timestamp(_)) => Value::string(time.time_text().unwrap_or_default()),
            other => Value::string(crate::helpers::value_to_json(other).to_string()),
        },
        F::ToBool => to_bool(argument(0))?,
        // A second argument is the value of one that does not read as a date (`to_date(d, d)` keeps such a text).
        F::ToDate | F::ToTimestamp => match (argument(0), timestamp(name, argument(0))) {
            (Value::Null, _) => Value::null(),
            (Value::Date(days), _) if function == F::ToDate => Value::date(*days),
            (_, Ok(millis)) => if function == F::ToDate { Value::date(dates::day_of(millis)) } else { Value::timestamp(millis) },
            (_, Err(_)) if arguments.len() > 1 => argument(1).clone(),
            (_, Err(error)) => return Err(error),
        },

        // Mathematics.
        F::Ln | F::Log10 | F::Log => {
            let value = number(name, argument(0))?.to_f64();
            let base = match function {
                F::Ln => std::f64::consts::E,
                F::Log10 => 10.0,
                _ => number(name, argument(1))?.to_f64(),
            };
            if value <= 0.0 || base <= 0.0 || base == 1.0 {
                return Err(error(format!("`{name}` expects a positive number and a positive base other than 1, found {value} and {base}")));
            }
            // Dedicated routines are exact on powers of their base.
            #[allow(clippy::float_cmp)]
            let result = if function == F::Ln {
                value.ln()
            } else if base == 2.0 {
                value.log2()
            } else if base == 10.0 {
                value.log10()
            } else {
                value.log(base)
            };
            float(result)?
        }
        F::Exp => float(number(name, argument(0))?.to_f64().exp())?,
        F::Sign => {
            let value = number(name, argument(0))?.to_f64();
            Value::signed(if value > 0.0 { 1 } else if value < 0.0 { -1 } else { 0 })
        }
        F::Sum | F::Avg => {
            let values = numbers_or_array(arguments);
            let values = values.iter().filter(|value| !value.is_null()).collect::<Vec<_>>();
            if function == F::Avg {
                if values.is_empty() {
                    return Ok(Value::null());
                }
                let mut total = super::total::Total::ZERO;
                values.iter().try_for_each(|value| number(name, value).map(|number| total.add(number)))?;
                float(total.to_f64() / values.len() as f64)?
            } else {
                sum(values.into_iter())?
            }
        }
        F::Median | F::Percentile | F::Stddev => {
            let (values, fraction) = match function { F::Percentile => (&arguments[..1], number(name, &arguments[1])?.to_f64()), F::Median => (arguments, 0.5), _ => (arguments, 0.0) };
            let mut values = numbers_or_array(values).iter().filter(|value| !value.is_null()).map(|value| number(name, value).map(Number::to_f64)).collect::<ExecutionResult<Vec<_>>>()?;
            if !(0.0..=1.0).contains(&fraction) {
                return Err(error(format!("`{name}` expects a fraction between 0 and 1, found {fraction}")));
            }
            let count = values.len() as f64;
            match function {
                F::Stddev if values.len() < 2 => Value::null(),
                F::Stddev => {
                    let mean = values.iter().sum::<f64>() / count;
                    float((values.iter().map(|value| (value - mean).powi(2)).sum::<f64>() / (count - 1.0)).sqrt())?
                }
                _ if values.is_empty() => Value::null(),
                // Linear between the two closest ranks, as spreadsheets' inclusive percentile.
                _ => {
                    values.sort_by(f64::total_cmp);
                    let rank = fraction * (count - 1.0);
                    let (low, high) = (values[rank.floor() as usize], values[rank.ceil() as usize]);
                    float(low + (high - low) * rank.fract())?
                }
            }
        }

        // Text.
        F::Substr => {
            let value = text(name, argument(0))?;
            let (start, end) = window(name, value.chars().count(), argument(1), optional(2))?;
            let byte = |position: usize| value.char_indices().nth(position).map_or(value.len(), |(byte, _)| byte);
            Value::string(&value[byte(start)..byte(end)])
        }
        F::Left | F::Right => {
            let value = text(name, argument(0))?;
            let len = value.chars().count();
            let kept = count(name, argument(1))?.min(len);
            let start = if function == F::Left { 0 } else { len - kept };
            Value::string(value.chars().skip(start).take(kept).collect::<String>())
        }
        F::Split => {
            let (value, separator) = (text(name, argument(0))?, text(name, argument(1))?);
            if separator.is_empty() {
                Value::array(value.chars().map(|character| Value::string(character.to_string())))
            } else {
                Value::array(value.split(separator).map(Value::string))
            }
        }
        F::Replace => {
            let (value, from, to) = (text(name, argument(0))?, text(name, argument(1))?, text(name, argument(2))?);
            if from.is_empty() {
                return Err(error("`replace` expects a non-empty search string"));
            }
            Value::string(value.replace(from, to))
        }
        F::IndexOf => Value::signed(match argument(0) {
            Value::Array(items) => items.iter().position(|item| equals(item, argument(1)).unwrap_or(false)),
            value => {
                let (value, needle) = (text(name, value)?, text(name, argument(1))?);
                value.find(needle).map(|byte| value[..byte].chars().count())
            }
        }.map_or(-1, |index| index as i64)),
        F::PadLeft | F::PadRight => {
            let value = text(name, argument(0))?;
            let width = count(name, argument(1))?;
            let fill = match optional(2) {
                Some(fill) => {
                    let mut characters = text(name, fill)?.chars();
                    match (characters.next(), characters.next()) {
                        (Some(character), None) => character,
                        _ => return Err(error(format!("`{name}` fill must be exactly one character"))),
                    }
                }
                None => ' ',
            };
            let padding = fill.to_string().repeat(width.saturating_sub(value.chars().count()));
            Value::string(if function == F::PadLeft { padding + value } else { format!("{value}{padding}") })
        }
        F::Ltrim => Value::string(text(name, argument(0))?.trim_start()),
        F::Rtrim => Value::string(text(name, argument(0))?.trim_end()),

        // Arrays.
        F::At => {
            let items = array(name, argument(0))?;
            let index = integer(name, argument(1))?;
            let position = if index < 0 { items.len() as i64 + index } else { index };
            usize::try_from(position).ok().and_then(|position| items.get(position)).cloned().unwrap_or_else(Value::null)
        }
        F::Slice => {
            let items = array(name, argument(0))?;
            let (start, end) = window(name, items.len(), argument(1), optional(2))?;
            Value::array(items[start..end].iter().cloned())
        }
        F::Reverse => match argument(0) {
            Value::String(value) => Value::string(value.chars().rev().collect::<String>()),
            value => Value::array(array(name, value)?.iter().rev().cloned()),
        },
        F::SortArray => {
            let descending = match optional(1).map(|direction| text(name, direction)).transpose()? {
                None | Some("asc") => false,
                Some("desc") => true,
                Some(other) => return Err(error(format!("`sort_array` direction must be \"asc\" or \"desc\", found {other:?}"))),
            };
            let mut items = array(name, argument(0))?.to_vec();
            let mut failure = None;
            items.sort_by(|left, right| match compare(left, right) {
                Ok(comparison) => comparison,
                Err(_) => {
                    failure.get_or_insert_with(|| error(format!("`sort_array` cannot compare {left:?} and {right:?}")));
                    Ordering::Equal
                }
            });
            if let Some(failure) = failure {
                return Err(failure);
            }
            if descending {
                items.reverse();
            }
            Value::array(items)
        }
        F::Unique => {
            let mut kept: Vec<Value> = Vec::new();
            for item in array(name, argument(0))? {
                if !kept.iter().any(|existing| equals(existing, item).unwrap_or(false)) {
                    kept.push(item.clone());
                }
            }
            Value::array(kept)
        }
        F::Flatten => Value::array(array(name, argument(0))?.iter().flat_map(|item| match item {
            Value::Array(inner) => inner.to_vec(),
            other => vec![other.clone()],
        })),
        F::Range => {
            let (start, end) = (integer(name, argument(0))?, integer(name, argument(1))?);
            let step = optional(2).map(|step| integer(name, step)).transpose()?.unwrap_or(1);
            if step == 0 {
                return Err(error("`range` step must not be 0"));
            }
            let length = if (step > 0 && end > start) || (step < 0 && end < start) {
                (i128::from(end) - i128::from(start)).unsigned_abs().div_ceil(u128::from(step.unsigned_abs()))
            } else {
                0
            };
            if length > MAX_RANGE_ITEMS as u128 {
                return Err(error(format!("`range` would build {length} items; the limit is {MAX_RANGE_ITEMS}")));
            }
            Value::array((0..length as i64).map(|index| Value::signed(start + index * step)))
        }

        // Objects.
        F::Keys => Value::array(object(name, argument(0))?.keys().map(|key| Value::string(key.as_arc().clone()))),
        F::Values => Value::array(object(name, argument(0))?.values().cloned()),
        F::Merge => {
            let mut merged = Document::new();
            for value in arguments.iter().filter(|value| !value.is_null()) {
                for (key, value) in object(name, value)?.iter() {
                    merged.insert(key.clone(), value.clone());
                }
            }
            Value::object(merged)
        }
        F::Get => {
            let key = text(name, argument(1))?;
            object(name, argument(0))?.get(key).cloned().or_else(|| optional(2).cloned()).unwrap_or_else(Value::null)
        }
        F::Has => Value::bool(object(name, argument(0))?.contains_key(text(name, argument(1))?)),

        // Comparison helpers.
        F::Nullif => if equals(argument(0), argument(1)).unwrap_or(false) { Value::null() } else { argument(0).clone() },
        F::Between => {
            let ordered = |low: &Value, high: &Value| -> ExecutionResult<bool> {
                let compared = |left: &Value, right: &Value| compare(left, right)
                    .map_err(|failure| error(format!("`between` cannot compare {left:?} and {right:?}: {failure}")));
                Ok(compared(low, high)? != Ordering::Greater)
            };
            let (value, low, high) = (argument(0), argument(1), argument(2));
            Value::bool(ordered(low, value)? && ordered(value, high)?)
        }
        F::Bucket => {
            let bounds = array(name, argument(1))?;
            if bounds.len() < 2 {
                return Err(error("`bucket` expects at least two boundaries"));
            }
            for pair in bounds.windows(2) {
                let ascending = compare(&pair[0], &pair[1]).map_err(|failure| error(format!("`bucket` boundaries must be comparable: {failure}")))?;
                if ascending != Ordering::Less {
                    return Err(error("`bucket` boundaries must be strictly ascending"));
                }
            }
            // The value falls in the range [bounds[i], bounds[i + 1]) holding
            // it; a comparison that fails puts it in no range starting or
            // ending there. Bounds are ascending, so while every comparison
            // succeeds a binary search finds that range.
            let value = argument(0);
            let not_below = |bound: &Value| compare(value, bound).map(|comparison| comparison != Ordering::Less);
            let failed = std::cell::Cell::new(false);
            let above = bounds.partition_point(|bound| not_below(bound).unwrap_or_else(|_| { failed.set(true); false }));
            let found = if failed.get() {
                bounds.windows(2).find(|pair| not_below(&pair[0]).unwrap_or(false) && not_below(&pair[1]).is_ok_and(|not_below| !not_below)).map(|pair| pair[0].clone())
            } else {
                (above > 0 && above < bounds.len()).then(|| bounds[above - 1].clone())
            };
            match (found, optional(2)) {
                (Some(bound), _) => bound,
                (None, Some(default)) => default.clone(),
                (None, None) => Value::null(),
            }
        }

        // Dates.
        F::Now => Value::signed(crate::helpers::now_millis()),
        F::ParseDate => Value::signed(timestamp(name, argument(0))?),
        F::DateTrunc => Value::signed(dates::trunc(timestamp(name, argument(0))?, unit(name, argument(1))?).map_err(error)?),
        F::DateAdd => Value::signed(dates::add(timestamp(name, argument(0))?, integer(name, argument(1))?, unit(name, argument(2))?).map_err(error)?),
        F::DateDiff => Value::signed(dates::diff(timestamp(name, argument(0))?, timestamp(name, argument(1))?, unit(name, argument(2))?).map_err(error)?),
        F::DatePart => Value::signed(dates::part(timestamp(name, argument(0))?, text(name, argument(1))?).map_err(error)?),
        F::FiscalYear | F::FiscalMonth | F::FiscalStart | F::FiscalEnd => {
            let fields = dates::fiscal(timestamp(name, argument(0))?, timestamp(name, argument(1))?).map_err(|message| error(format!("`{name}`: {message}")))?;
            Value::signed(fields[function.fiscal_field().expect("a fiscal function")])
        }
        F::MonthEnd => Value::signed(dates::span(timestamp(name, argument(0))?, DateUnit::Month).map_err(error)?.0),
        F::DaysIn => Value::signed(dates::span(timestamp(name, argument(0))?, unit(name, argument(1))?).map_err(error)?.1),
        F::DateFormat => {
            let millis = timestamp(name, argument(0))?;
            Value::string(match optional(1) {
                Some(pattern) => dates::format(millis, text(name, pattern)?).map_err(error)?,
                None => dates::to_iso(millis),
            })
        }

        lazy => return Err(error(format!("function `{lazy}` evaluates its own arguments"))),
    })
}

fn to_int(value: &Value) -> ExecutionResult<Value> {
    let failure = || error(format!("`to_int` cannot convert {value:?}"));
    Ok(match value {
        Value::Null => Value::null(),
        Value::Bool(flag) => Value::signed(i64::from(*flag)),
        Value::Number(number) => match number.to_i64() {
            Some(integer) => Value::signed(integer),
            None if number.is_integer() => Value::Number(*number),
            None => integral(number.to_f64().trunc()).map_err(|_| failure())?,
        },
        Value::String(text) => {
            let text = text.trim();
            match text.parse::<i64>() {
                Ok(integer) => Value::signed(integer),
                Err(_) => {
                    let parsed = text.parse::<f64>().ok().filter(|value| value.is_finite()).ok_or_else(failure)?;
                    integral(parsed.trunc())?
                }
            }
        }
        Value::Array(_) | Value::Object(_) | Value::Date(_) | Value::Timestamp(_) => return Err(failure()),
    })
}

fn to_float(value: &Value) -> ExecutionResult<Value> {
    match value {
        Value::Null => Ok(Value::null()),
        Value::Bool(flag) => float(if *flag { 1.0 } else { 0.0 }),
        Value::Number(number) => float(number.to_f64()),
        Value::String(text) => match text.trim().parse::<f64>() {
            Ok(parsed) if parsed.is_finite() => float(parsed),
            _ => Err(error(format!("`to_float` cannot convert {text:?}"))),
        },
        other => Err(error(format!("`to_float` cannot convert {other:?}"))),
    }
}

fn to_bool(value: &Value) -> ExecutionResult<Value> {
    Ok(match value {
        Value::Null => Value::null(),
        Value::Bool(flag) => Value::bool(*flag),
        Value::Number(number) => Value::bool(number.to_f64() != 0.0),
        Value::String(text) => match text.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Value::bool(true),
            "false" | "0" | "no" => Value::bool(false),
            _ => return Err(error(format!("`to_bool` cannot convert {text:?}; expected true/false, 1/0 or yes/no"))),
        },
        other => return Err(error(format!("`to_bool` cannot convert {other:?}"))),
    })
}

/// Sums numbers exactly ([`super::total::Total`]): an integer while every term is one and the total fits in i64.
pub(super) fn sum<'a>(values: impl Iterator<Item = &'a Value>) -> ExecutionResult<Value> {
    let mut total = super::total::Total::ZERO;
    for value in values {
        total.add(number("sum", value)?);
    }
    match total.number() {
        Number::Float(total) => float(total),
        number => Ok(Value::Number(number)),
    }
}

/// One array argument aggregates its elements; several arguments are the values.
fn numbers_or_array(arguments: &[Value]) -> Vec<Value> {
    match arguments {
        [Value::Array(items)] => items.to_vec(),
        _ => arguments.to_vec(),
    }
}

fn integer(name: &str, value: &Value) -> ExecutionResult<i64> {
    number(name, value)?.to_i64().ok_or_else(|| error(format!("`{name}` expects an integer, found {value:?}")))
}

fn count(name: &str, value: &Value) -> ExecutionResult<usize> {
    usize::try_from(integer(name, value)?).map_err(|_| error(format!("`{name}` expects a non-negative integer, found {value:?}")))
}

fn array<'a>(name: &str, value: &'a Value) -> ExecutionResult<&'a [Value]> {
    value.as_array().ok_or_else(|| error(format!("`{name}` expects an array, found {value:?}")))
}

fn object<'a>(name: &str, value: &'a Value) -> ExecutionResult<&'a Document> {
    value.as_object().ok_or_else(|| error(format!("`{name}` expects an object, found {value:?}")))
}

/// Resolves `start` (negative counts from the end) and an optional `length`
/// into a clamped `[start, end)` window over `len` items.
fn window(name: &str, len: usize, start: &Value, length: Option<&Value>) -> ExecutionResult<(usize, usize)> {
    let len = len as i64;
    let start = integer(name, start)?;
    let start = if start < 0 { (len + start).max(0) } else { start.min(len) };
    let end = match length {
        Some(length) => start.saturating_add(count(name, length)? as i64).min(len),
        None => len,
    };
    Ok((start as usize, end as usize))
}

/// Whether `function` works on texts, a date or a timestamp given as its
/// canonical text.
const fn reads_text(function: Function) -> bool {
    matches!(function, F::Len | F::Lower | F::Upper | F::Trim | F::Ltrim | F::Rtrim | F::Concat | F::Contains | F::StartsWith | F::EndsWith | F::Substr | F::Left | F::Right | F::Split | F::Replace | F::IndexOf | F::PadLeft | F::PadRight)
}

/// Reads a timestamp: a date (its midnight), a timestamp, epoch milliseconds
/// (a number) or an ISO-8601 string.
fn timestamp(name: &str, value: &Value) -> ExecutionResult<i64> {
    match value {
        Value::Date(_) | Value::Timestamp(_) => Ok(value.instant().unwrap_or_default()),
        Value::Number(number) => match number.to_i64() {
            Some(millis) => Ok(millis),
            None => {
                let millis = number.to_f64().floor();
                if millis.is_finite() && millis.abs() < 9.0e15 {
                    Ok(millis as i64)
                } else {
                    Err(error(format!("`{name}` timestamp {millis} is out of range")))
                }
            }
        },
        // `date_trunc("month", date)`, as SQL writes it.
        Value::String(text) if DateUnit::parse(text).is_ok() => Err(error(format!("`{name}` takes the date first, then the unit: {name}(date, \"{text}\")"))),
        Value::String(text) => dates::parse_iso(text).map_err(|message| error(format!("`{name}`: {message}"))),
        other => Err(error(format!("`{name}` expects a date, a timestamp, epoch milliseconds or an ISO-8601 string, found {other:?}"))),
    }
}

/// Rounds a scaled value to an integer, a half away from zero (or to even):
/// a value within a few ulps of a half counts as one, so `2.675` scaled by
/// 100 (`267.49999999999997`) rounds as the decimal it was written as.
pub(super) fn round_half(scaled: f64, even: bool) -> f64 {
    let floor = scaled.floor();
    if (scaled - floor - 0.5).abs() > scaled.abs().max(1.0) * 4.0 * f64::EPSILON {
        return scaled.round();
    }
    if if even { floor.rem_euclid(2.0) == 1.0 } else { scaled > 0.0 } { floor + 1.0 } else { floor }
}

fn unit(name: &str, value: &Value) -> ExecutionResult<DateUnit> {
    DateUnit::parse(text(name, value)?).map_err(|message| error(format!("`{name}`: {message}")))
}

