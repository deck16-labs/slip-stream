//! Postgres's text form of a value, to and from what a batch holds. A Postgres source
//! and destination speak it, and the change file and `::text` have it.

use std::borrow::Cow;

use arrow_buffer::i256;

use crate::change::{DecimalSize, ValueKind, ValueRef};
use crate::value::ValueError;
use crate::value::float::Float;
use crate::value::numeric;
use crate::value::time;

/// Why a text gives no value. It never holds the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unreadable {
    /// It is not of its kind; this says what it should be.
    Not(&'static str),
    /// It is, and a batch has no place for it; this says what it is.
    NoPlace(&'static str),
}

/// Reads what Postgres writes under `pg::OPTIONS`.
pub fn read(
    text: &str,
    kind: ValueKind,
    size: Option<DecimalSize>,
) -> Result<ValueRef<'_>, Unreadable> {
    use Unreadable::{NoPlace, Not};
    let int = |parsed: Option<i64>, what| parsed.map(ValueRef::Int).ok_or(Not(what));
    // A `timestamp` in Postgres reaches 30 years further than one in Arrow.
    let timestamp = |zoned| {
        time::read_timestamp(text, zoned).map_err(|error| match error {
            ValueError::OutOfRange => NoPlace("a timestamp past 294247-01-10 04:00:54"),
            _ => Not("a timestamp"),
        })
    };
    match kind {
        ValueKind::Int16 => int(text.parse::<i16>().ok().map(i64::from), "a 16-bit integer"),
        ValueKind::Int32 => int(text.parse::<i32>().ok().map(i64::from), "a 32-bit integer"),
        ValueKind::Int64 => int(text.parse::<i64>().ok(), "a 64-bit integer"),
        ValueKind::Boolean => match text {
            "t" => Ok(ValueRef::Bool(true)),
            "f" => Ok(ValueRef::Bool(false)),
            _ => Err(Not("a boolean (t or f)")),
        },
        ValueKind::Float32 => match f32::read(text) {
            Ok(value) => Ok(ValueRef::Float32(value)),
            Err(_) => Err(Not("a real")),
        },
        ValueKind::Float64 => match f64::read(text) {
            Ok(value) => Ok(ValueRef::Float64(value)),
            Err(_) => Err(Not("a double precision")),
        },
        ValueKind::Numeric => match size {
            None => Ok(ValueRef::Text(text)),
            Some(_) if text == "NaN" => Err(NoPlace("NaN in a numeric with a size")),
            Some(size) => match digits(text, size) {
                Some(digits) => Ok(ValueRef::Decimal(digits, size.scale)),
                None => Err(Not("a numeric of its size")),
            },
        },
        ValueKind::Date => match time::read_date(text) {
            Ok(date) => Ok(ValueRef::Date(date)),
            Err(_) => Err(Not("a date")),
        },
        ValueKind::Time => match time::read_time_of_day(text) {
            Ok(time) => Ok(ValueRef::Time(time)),
            Err(_) => Err(Not("a time")),
        },
        ValueKind::Timestamp => timestamp(false).map(ValueRef::Timestamp),
        ValueKind::TimestampTz => timestamp(true).map(ValueRef::TimestampTz),
        ValueKind::Uuid => match uuid(text) {
            Some(uuid) => Ok(ValueRef::Uuid(uuid)),
            None => Err(Not("a uuid")),
        },
        ValueKind::Bytes => match text.strip_prefix("\\x").and_then(hex) {
            Some(bytes) => Ok(ValueRef::Bytes(bytes.into())),
            None => Err(Not("a bytea in hex")),
        },
        ValueKind::Text
        | ValueKind::Char
        | ValueKind::Enum
        | ValueKind::Json
        | ValueKind::Other => Ok(ValueRef::Text(text)),
    }
}

/// The text of a value; `None` for a NULL.
pub fn write<'a>(value: &ValueRef<'a>) -> Option<Cow<'a, str>> {
    Some(Cow::Owned(match value {
        ValueRef::Null => return None,
        ValueRef::Text(text) => return Some(Cow::Borrowed(text)),
        ValueRef::Int(value) => value.to_string(),
        ValueRef::Bool(value) => value.to_string(),
        ValueRef::Float32(value) => value.write(),
        ValueRef::Float64(value) => value.write(),
        ValueRef::Decimal(digits, scale) => {
            let digits = digits.to_string();
            let (sign, digits) = match digits.strip_prefix('-') {
                Some(digits) => ("-", digits),
                None => ("", &digits[..]),
            };
            format!("{sign}{}", numeric::with_point(digits, (*scale).into()))
        }
        ValueRef::Bytes(bytes) => {
            let mut text = String::with_capacity(2 + 2 * bytes.len());
            text.push_str("\\x");
            push_hex(bytes, &mut text);
            text
        }
        ValueRef::Uuid(uuid) => {
            let mut text = String::with_capacity(36);
            for (group, bytes) in [0..4, 4..6, 6..8, 8..10, 10..16].into_iter().enumerate() {
                if group > 0 {
                    text.push('-');
                }
                push_hex(&uuid[bytes], &mut text);
            }
            text
        }
        ValueRef::Date(date) => time::write_date(*date),
        ValueRef::Time(time) => time::write_time(*time),
        ValueRef::Timestamp(timestamp) => time::write_timestamp(*timestamp, false),
        ValueRef::TimestampTz(timestamp) => time::write_timestamp(*timestamp, true),
    }))
}

/// The digits of a finite numeric with `size.scale` of them after the point, which is
/// how many Postgres writes for a column of that size. `None` too for one with more
/// digits than that, as a column has that was made wider meanwhile.
fn digits(text: &str, size: DecimalSize) -> Option<i256> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let digits = whole.strip_prefix('-').unwrap_or(whole);
    let is_digits = |text: &str| text.bytes().all(|b| b.is_ascii_digit());
    if fraction.len() != usize::from(size.scale)
        || digits.is_empty()
        || !is_digits(digits)
        || !is_digits(fraction)
    {
        return None;
    }
    let all = format!("{whole}{fraction}");
    let significant = all.trim_start_matches(['-', '0']).len();
    if significant > size.precision.into() {
        return None;
    }
    // An i128 holds any 38 digits, and reads faster.
    match all.len() <= 38 {
        true => all.parse::<i128>().ok().map(i256::from_i128),
        false => i256::from_string(&all),
    }
}

fn uuid(text: &str) -> Option<[u8; 16]> {
    let is_laid_out = text.len() == 36
        && text
            .bytes()
            .enumerate()
            .all(|(at, b)| (b == b'-') == matches!(at, 8 | 13 | 18 | 23));
    let bytes = hex(&text.replace('-', "")).filter(|_| is_laid_out)?;
    bytes.try_into().ok()
}

fn hex(text: &str) -> Option<Vec<u8>> {
    let digit = |b: u8| char::from(b).to_digit(16);
    let pairs = text.as_bytes().chunks(2).map(|pair| match pair {
        [high, low] => Some((digit(*high)? * 16 + digit(*low)?) as u8),
        _ => None,
    });
    pairs.collect()
}

fn push_hex(bytes: &[u8], text: &mut String) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes {
        text.push(DIGITS[usize::from(byte >> 4)].into());
        text.push(DIGITS[usize::from(byte & 15)].into());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sized(precision: u32, scale: i32) -> Option<DecimalSize> {
        Some(DecimalSize::of(precision, scale).unwrap())
    }

    #[test]
    fn what_postgres_writes_comes_back_the_same() {
        use ValueKind::*;
        for (kind, size, texts) in [
            (Int16, None, &["-32768", "0", "32767"][..]),
            (
                Int64,
                None,
                &["-9223372036854775808", "9223372036854775807"],
            ),
            (
                Float32,
                None,
                &[
                    "0",
                    "-0",
                    "0.1",
                    "1e-40",
                    "3.4028235e+38",
                    "NaN",
                    "Infinity",
                ],
            ),
            (
                Float64,
                None,
                &[
                    "-0",
                    "19.99",
                    "5e-324",
                    "1.7976931348623157e+308",
                    "-Infinity",
                ],
            ),
            (Numeric, None, &["1.10", "1.1", "NaN", "-Infinity", "0.00"]),
            (
                Numeric,
                sized(10, 2),
                &["0.00", "-0.05", "19.99", "-99999999.99"],
            ),
            (Numeric, sized(3, 0), &["0", "-7", "999"]),
            // `numeric(3,-2)` and `numeric(2,4)`.
            (Numeric, sized(3, -2), &["0", "99900", "-100"]),
            (Numeric, sized(2, 4), &["0.0000", "-0.0099"]),
            (
                Numeric,
                sized(76, 10),
                &[
                    "-999999999999999999999999999999999999999999999999999999999999999999.9999999999",
                    "0.0000000001",
                ],
            ),
            (
                Date,
                None,
                &["1970-01-01", "4714-11-24 BC", "5874897-12-31", "infinity"],
            ),
            (
                Time,
                None,
                &["00:00:00", "13:14:15.5", "23:59:59.999999", "24:00:00"],
            ),
            (
                Timestamp,
                None,
                &[
                    "1970-01-01 00:00:00",
                    "294247-01-10 04:00:54.775805",
                    "-infinity",
                ],
            ),
            (
                TimestampTz,
                None,
                &["2026-12-28 13:14:15.678901+00", "infinity"],
            ),
            (Uuid, None, &["0b6bd1b6-3d0c-4b7c-8a4a-0c4a1f0f3f10"]),
            (Bytes, None, &["\\x", "\\x00ff10"]),
            (Json, None, &["{\"a\": 1}"]),
            (Char, None, &["ab  "]),
        ] {
            for text in texts {
                let value = read(text, kind, size).unwrap();
                assert_eq!(write(&value).as_deref(), Some(*text), "{kind:?}");
            }
        }
        assert_eq!(write(&ValueRef::Null), None);
    }

    #[test]
    fn what_is_wrong_and_what_has_no_place_are_told_apart() {
        use Unreadable::{NoPlace, Not};
        for (text, kind, size, why) in [
            ("70000", ValueKind::Int16, None, Not("a 16-bit integer")),
            ("true", ValueKind::Boolean, None, Not("a boolean (t or f)")),
            ("inf", ValueKind::Float64, None, Not("a double precision")),
            (
                "1.1",
                ValueKind::Numeric,
                sized(5, 2),
                Not("a numeric of its size"),
            ),
            (
                "+1",
                ValueKind::Numeric,
                sized(5, 0),
                Not("a numeric of its size"),
            ),
            (
                "-",
                ValueKind::Numeric,
                sized(5, 0),
                Not("a numeric of its size"),
            ),
            // As a column that was made wider has them.
            (
                "1000.00",
                ValueKind::Numeric,
                sized(5, 2),
                Not("a numeric of its size"),
            ),
            (
                "NaN",
                ValueKind::Numeric,
                sized(5, 2),
                NoPlace("NaN in a numeric with a size"),
            ),
            ("01/02/2026", ValueKind::Date, None, Not("a date")),
            ("24:00:01", ValueKind::Time, None, Not("a time")),
            ("now", ValueKind::Timestamp, None, Not("a timestamp")),
            (
                "294247-01-10 04:00:54.775806",
                ValueKind::Timestamp,
                None,
                NoPlace("a timestamp past 294247-01-10 04:00:54"),
            ),
            (
                "294276-12-31 23:59:59+00",
                ValueKind::TimestampTz,
                None,
                NoPlace("a timestamp past 294247-01-10 04:00:54"),
            ),
            (
                "0b6bd1b63d0c4b7c8a4a0c4a1f0f3f10",
                ValueKind::Uuid,
                None,
                Not("a uuid"),
            ),
            ("\\x0", ValueKind::Bytes, None, Not("a bytea in hex")),
            ("abc", ValueKind::Bytes, None, Not("a bytea in hex")),
        ] {
            assert_eq!(read(text, kind, size), Err(why), "{text}");
        }
    }

    #[test]
    fn a_size_is_widened_to_one_that_arrow_has() {
        let of =
            |precision, scale| DecimalSize::of(precision, scale).map(|s| (s.precision, s.scale));
        assert_eq!(of(10, 2), Some((10, 2)));
        assert_eq!(of(3, -2), Some((5, 0)));
        assert_eq!(of(2, 4), Some((4, 4)));
        assert_eq!(of(76, 76), Some((76, 76)));
        assert_eq!(of(77, 0), None);
        assert_eq!(of(70, -10), None);
        assert_eq!(of(1000, 1000), None);
    }
}
