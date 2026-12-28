//! `real` and `double precision` as Postgres computes with them and writes them.

use num_bigint::BigInt;

use super::ValueError;
use super::numeric::Numeric;

/// A float of either size. The methods are Postgres's: a result that is too large
/// or too small for its size is an error, and not an infinity or a zero.
pub trait Float: Copy + PartialEq + PartialOrd {
    fn read(text: &str) -> Result<Self, ValueError>;
    fn write(self) -> String;
    fn add(self, other: Self) -> Result<Self, ValueError>;
    fn subtract(self, other: Self) -> Result<Self, ValueError>;
    fn multiply(self, other: Self) -> Result<Self, ValueError>;
    fn divide(self, other: Self) -> Result<Self, ValueError>;
    /// Its value as Postgres casts it to `numeric`: 15 significant digits of a
    /// `double precision`, and 6 of a `real`.
    fn to_numeric(self) -> Result<Numeric, ValueError>;
    /// The form that compares as Postgres does under a total order: one NaN, which
    /// is above all else, and one zero.
    fn comparable(self) -> Self;
}

macro_rules! float {
    ($float:ty, $significant:literal, $fixed_below:literal, $boundary:ident) => {
        impl Float for $float {
            fn read(text: &str) -> Result<Self, ValueError> {
                match text {
                    "NaN" => return Ok(<$float>::NAN),
                    "Infinity" => return Ok(<$float>::INFINITY),
                    "-Infinity" => return Ok(<$float>::NEG_INFINITY),
                    _ => {}
                }
                // Rust reads words such as `inf` too.
                let is_number = text
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'));
                let value: $float = match is_number {
                    true => text.parse().map_err(|_| ValueError::Other)?,
                    false => return Err(ValueError::Other),
                };
                let mantissa = text.split(['e', 'E']).next().unwrap_or(text);
                let is_zero = !mantissa.bytes().any(|b| matches!(b, b'1'..=b'9'));
                if value.is_infinite() || (value == 0.0 && !is_zero) {
                    return Err(ValueError::OutOfRange);
                }
                Ok(value)
            }

            fn write(self) -> String {
                if self.is_nan() {
                    return "NaN".into();
                }
                if self.is_infinite() {
                    return if self > 0.0 { "Infinity" } else { "-Infinity" }.into();
                }
                if self == 0.0 {
                    return if self.is_sign_negative() { "-0" } else { "0" }.into();
                }
                let value = self.abs();
                // Postgres takes no number that lies halfway to the next float, though
                // reading it back would give this one.
                let is_it = |text: &String| text.parse() == Ok(value) && !$boundary(value, text);
                let shortest = format!("{value:e}");
                let exact = |digits: usize| format!("{:.*e}", digits - 1, value);
                // Of two that are as short and as near, Rust takes the greater and
                // Postgres the even one, which is how `exact` rounds.
                let fewest = significant(&shortest);
                let shortest = Some(exact(fewest))
                    .filter(is_it)
                    .or_else(|| Some(shortest).filter(is_it))
                    .or_else(|| (fewest + 1..).map(exact).find(is_it))
                    .expect("enough digits are exact");
                let sign = if self < 0.0 { "-" } else { "" };
                format!("{sign}{}", laid_out(&shortest, $fixed_below))
            }

            fn add(self, other: Self) -> Result<Self, ValueError> {
                let result = self + other;
                overflow(result.is_infinite() && !self.is_infinite() && !other.is_infinite())?;
                Ok(result)
            }

            fn subtract(self, other: Self) -> Result<Self, ValueError> {
                self.add(-other)
            }

            fn multiply(self, other: Self) -> Result<Self, ValueError> {
                let result = self * other;
                overflow(result.is_infinite() && !self.is_infinite() && !other.is_infinite())?;
                overflow(result == 0.0 && self != 0.0 && other != 0.0)?;
                Ok(result)
            }

            fn divide(self, other: Self) -> Result<Self, ValueError> {
                if other == 0.0 && !self.is_nan() {
                    return Err(ValueError::DivisionByZero);
                }
                let result = self / other;
                overflow(result.is_infinite() && !self.is_infinite())?;
                overflow(result == 0.0 && self != 0.0 && !other.is_infinite())?;
                Ok(result)
            }

            fn to_numeric(self) -> Result<Numeric, ValueError> {
                if self.is_nan() {
                    return Ok(Numeric::NaN);
                }
                if self.is_infinite() {
                    return self.write().parse();
                }
                let digits = format!("{:.*e}", $significant - 1, self);
                let (mantissa, exponent) = digits.split_once('e').expect("it has an exponent");
                let mantissa = match mantissa.contains('.') {
                    true => mantissa.trim_end_matches('0').trim_end_matches('.'),
                    false => mantissa,
                };
                format!("{mantissa}e{exponent}").parse()
            }

            fn comparable(self) -> Self {
                if self.is_nan() {
                    <$float>::NAN.abs()
                } else if self == 0.0 {
                    0.0
                } else {
                    self
                }
            }
        }
    };
}

float!(f32, 6, 6, is_boundary_f32);
float!(f64, 15, 15, is_boundary_f64);

fn overflow(is_past: bool) -> Result<(), ValueError> {
    match is_past {
        true => Err(ValueError::OutOfRange),
        false => Ok(()),
    }
}

/// How many significant digits `d.ddde5` has.
fn significant(scientific: &str) -> usize {
    let mantissa = scientific.split('e').next().unwrap_or(scientific);
    mantissa.bytes().filter(u8::is_ascii_digit).count()
}

/// `d.ddde5` as Postgres writes it: with an exponent below -4 and from
/// `fixed_below` on, and without one in between.
fn laid_out(scientific: &str, fixed_below: i32) -> String {
    let (mantissa, exponent) = scientific.split_once('e').expect("it has an exponent");
    let exponent: i32 = exponent.parse().expect("Rust wrote it");
    let mantissa = match mantissa.contains('.') {
        true => mantissa.trim_end_matches('0').trim_end_matches('.'),
        false => mantissa,
    };
    if exponent < -4 || exponent >= fixed_below {
        let sign = if exponent < 0 { '-' } else { '+' };
        return format!("{mantissa}e{sign}{:02}", exponent.abs());
    }
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    if exponent < 0 {
        let zeros = "0".repeat(exponent.unsigned_abs() as usize - 1);
        return format!("0.{zeros}{digits}");
    }
    let whole = exponent as usize + 1;
    match digits.len() > whole {
        true => format!("{}.{}", &digits[..whole], &digits[whole..]),
        false => format!("{digits:0<whole$}"),
    }
}

fn is_boundary_f64(value: f64, text: &str) -> bool {
    let bits = value.to_bits();
    let (fraction, exponent) = (bits & ((1 << 52) - 1), (bits >> 52 & 0x7FF) as i32);
    is_boundary(fraction, exponent, 52, 1075, text)
}

fn is_boundary_f32(value: f32, text: &str) -> bool {
    let bits = value.to_bits();
    let (fraction, exponent) = (bits & ((1 << 23) - 1), (bits >> 23 & 0xFF) as i32);
    is_boundary(fraction.into(), exponent, 23, 150, text)
}

/// Whether `text` lies exactly halfway between the positive float of these bits
/// and one next to it.
fn is_boundary(fraction: u64, exponent: i32, bits: u32, bias: i32, text: &str) -> bool {
    let (mantissa, exponent) = match exponent {
        0 => (fraction, 1 - bias),
        _ => (fraction | 1 << bits, exponent - bias),
    };
    let (digits, power) = text.split_once('e').expect("it has an exponent");
    let after_point = digits.split_once('.').map_or(0, |(_, rest)| rest.len()) as i32;
    let power = power.parse::<i32>().expect("Rust wrote it") - after_point;
    let digits: BigInt = digits.replace('.', "").parse().expect("Rust wrote it");
    // Four times the value has whole numbers halfway to both neighbors, of which
    // the lower is nearer for a power of two. Far from 1 a halfway number has more
    // digits than any `text`.
    if !(-60..=100).contains(&exponent) {
        return false;
    }
    let four_times = BigInt::from(mantissa) * 4;
    let below = if fraction == 0 { 1 } else { 2 };
    [&four_times - below, &four_times + 2]
        .iter()
        .any(|halfway: &BigInt| {
            // halfway * 2^(exponent - 2) = digits * 10^power
            let (mut left, mut right) = (halfway.clone(), digits.clone());
            match exponent - 2 {
                shift @ 0.. => left <<= shift,
                shift => right <<= -shift,
            }
            let ten = BigInt::from(10).pow(power.unsigned_abs());
            match power >= 0 {
                true => right *= ten,
                false => left *= ten,
            }
            left == right
        })
}

/// To a whole number, half to even, if it is from `least` to `greatest`.
pub fn to_integer(value: f64, least: i64, greatest: i64) -> Result<i64, ValueError> {
    let rounded = value.round_ties_even();
    // `greatest as f64` rounds up for a bigint, and 2^63 is already too large.
    if rounded >= least as f64 && rounded < greatest as f64 + 1.0 {
        Ok(rounded as i64)
    } else {
        Err(ValueError::OutOfRange)
    }
}

pub fn narrowed(value: f64) -> Result<f32, ValueError> {
    let narrow = value as f32;
    overflow(narrow.is_infinite() && !value.is_infinite())?;
    overflow(narrow == 0.0 && value != 0.0)?;
    Ok(narrow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_double_is_written_as_postgres_writes_it() {
        for (value, text) in [
            (0.0, "0"),
            (-0.0, "-0"),
            (1.0, "1"),
            (0.1, "0.1"),
            (-1.5, "-1.5"),
            (100000.0, "100000"),
            (123456789012345.0, "123456789012345"),
            (1e14, "100000000000000"),
            (1e15, "1e+15"),
            (1.5e300, "1.5e+300"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1e-100, "1e-100"),
            (f64::MAX, "1.7976931348623157e+308"),
            (5e-324, "5e-324"),
            (f64::NAN, "NaN"),
            (f64::NEG_INFINITY, "-Infinity"),
            (0.1 + 0.2, "0.30000000000000004"),
            (2f64.powi(53) / 10.0 + 0.05, "900719925474099.2"),
            (2f64.powi(53) / 10.0 + 0.55, "900719925474099.8"),
        ] {
            assert_eq!(value.write(), text);
        }
    }

    #[test]
    fn a_real_is_written_as_postgres_writes_it() {
        for (value, text) in [
            (0.1_f32, "0.1"),
            (123456.0, "123456"),
            (1234567.0, "1.234567e+06"),
            (1e6, "1e+06"),
            (f32::MAX, "3.4028235e+38"),
            (1e-45, "1e-45"),
        ] {
            assert_eq!(value.write(), text);
        }
    }

    #[test]
    fn a_number_halfway_to_the_next_float_is_not_used() {
        // 9007199254740992 is 2^53 and lies between two floats two apart, so that
        // 9007199254740993 reads back as it.
        assert!(is_boundary_f64(9007199254740992.0, "9.007199254740993e15"));
        assert!(!is_boundary_f64(9007199254740992.0, "9.007199254740992e15"));
        assert!(is_boundary_f32(16777216.0, "1.6777217e7"));
        for value in [
            9007199254740992.0,
            2f64.powi(60),
            2f64.powi(-20),
            1e22,
            1e23,
        ] {
            assert_eq!(value.write().parse::<f64>(), Ok(value));
        }
    }

    #[test]
    fn a_result_past_its_size_is_an_error() {
        assert_eq!(f64::MAX.add(f64::MAX), Err(ValueError::OutOfRange));
        assert_eq!(f64::MAX.multiply(2.0), Err(ValueError::OutOfRange));
        assert_eq!(1e-300.multiply(1e-300), Err(ValueError::OutOfRange));
        assert_eq!(1.0.divide(0.0), Err(ValueError::DivisionByZero));
        assert!(f64::NAN.divide(0.0).unwrap().is_nan());
        assert_eq!(f64::INFINITY.add(1.0), Ok(f64::INFINITY));
        assert_eq!(1.0.divide(f64::INFINITY), Ok(0.0));
        assert_eq!(narrowed(1e300), Err(ValueError::OutOfRange));
        assert_eq!(narrowed(1e-300), Err(ValueError::OutOfRange));
        assert_eq!(f64::read("1e400"), Err(ValueError::OutOfRange));
        assert_eq!(f64::read("1e-400"), Err(ValueError::OutOfRange));
        assert_eq!(f64::read("0e-400"), Ok(0.0));
        assert_eq!(f64::read("inf"), Err(ValueError::Other));
    }

    #[test]
    fn a_whole_number_is_rounded_to_even() {
        let int = |value| to_integer(value, i32::MIN.into(), i32::MAX.into());
        assert_eq!(int(2.5), Ok(2));
        assert_eq!(int(3.5), Ok(4));
        assert_eq!(int(2147483647.4), Ok(2147483647));
        assert_eq!(int(2147483647.5), Err(ValueError::OutOfRange));
        assert_eq!(int(f64::NAN), Err(ValueError::OutOfRange));
        let long = |value| to_integer(value, i64::MIN, i64::MAX);
        assert_eq!(long(9223372036854775808.0), Err(ValueError::OutOfRange));
        assert_eq!(long(-9223372036854775808.0), Ok(i64::MIN));
    }

    #[test]
    fn a_numeric_gets_the_digits_that_are_sure() {
        let numeric = |value: f64| value.to_numeric().unwrap().to_string();
        assert_eq!(numeric(0.1), "0.1");
        assert_eq!(numeric(0.1 + 0.2), "0.3");
        assert_eq!(numeric(1e20), "100000000000000000000");
        assert_eq!(numeric(1.5e-7), "0.00000015");
        assert_eq!(numeric(123456789.0), "123456789");
        assert_eq!(numeric(f64::NAN), "NaN");
        assert_eq!(numeric(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(0.1_f32.to_numeric().unwrap().to_string(), "0.1");
        assert_eq!(1234567.0_f32.to_numeric().unwrap().to_string(), "1234570");
    }

    #[test]
    fn there_is_one_nan_and_one_zero_to_compare() {
        let compare = |a: f64, b: f64| a.comparable().total_cmp(&b.comparable());
        assert!(compare(-f64::NAN, f64::NAN).is_eq());
        assert!(compare(f64::NAN, f64::INFINITY).is_gt());
        assert!(compare(-0.0, 0.0).is_eq());
    }
}
