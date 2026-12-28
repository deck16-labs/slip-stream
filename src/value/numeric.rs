//! Postgres's `numeric`: exact decimals that carry how many digits they show
//! after the point, and `NaN` and the infinities. Every result has the digits
//! Postgres's has.

use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

use arrow_buffer::i256;
use num_bigint::{BigInt, Sign};

use super::ValueError;

/// The most digits before the point.
const MAX_WHOLE_DIGITS: usize = 131_072;
/// The most digits after the point.
const MAX_SCALE: u32 = 16_383;
/// The fewest significant digits of a quotient, and the most digits it gets
/// after the point for their sake.
const QUOTIENT_DIGITS: i64 = 16;
const MAX_QUOTIENT_SCALE: i64 = 1000;
/// How many decimal digits one digit of Postgres's own holds. A quotient's
/// scale depends on where these begin.
const GROUP: i64 = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Numeric {
    NegativeInfinity,
    Finite(Decimal),
    Infinity,
    NaN,
}

/// `digits` with the point `scale` digits from the right.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decimal {
    digits: BigInt,
    scale: u32,
}

fn power_of_ten(exponent: u32) -> BigInt {
    BigInt::from(10).pow(exponent)
}

/// `value / divisor`, rounded half away from zero, as Postgres rounds.
fn divide_rounded(value: &BigInt, divisor: &BigInt) -> BigInt {
    let quotient = value / divisor;
    let twice = (value % divisor).magnitude() * 2u32;
    if twice < *divisor.magnitude() {
        return quotient;
    }
    match (value.sign() == Sign::Minus) == (divisor.sign() == Sign::Minus) {
        true => quotient + 1,
        false => quotient - 1,
    }
}

impl Decimal {
    fn new(digits: BigInt, scale: u32) -> Decimal {
        Decimal { digits, scale }
    }

    /// Its digits with the point `scale` digits from the right, for a `scale`
    /// that is no less than its own.
    fn at_scale(&self, scale: u32) -> BigInt {
        &self.digits * power_of_ten(scale - self.scale)
    }

    /// Itself with `scale` digits after the point, or, for one below zero, with
    /// that many zeros before it. `round` says whether to round or to cut.
    fn rescaled(&self, scale: i64, round: bool) -> Decimal {
        let shown = u32::try_from(scale.max(0)).unwrap_or(u32::MAX);
        let dropped = i64::from(self.scale) - scale;
        if dropped <= 0 {
            return Decimal::new(self.at_scale(shown), shown);
        }
        // Nothing is left of a number that loses more digits than it has.
        let length = self.digits.magnitude().to_string().len() as i64;
        if dropped > length {
            return Decimal::new(BigInt::ZERO, shown);
        }
        let divisor = power_of_ten(u32::try_from(dropped).expect("it is at most a length"));
        let kept = match round {
            true => divide_rounded(&self.digits, &divisor),
            false => &self.digits / &divisor,
        };
        let zeros = u32::try_from((-scale).max(0)).expect("it is less than a length");
        Decimal::new(kept * power_of_ten(zeros), shown)
    }

    fn is_zero(&self) -> bool {
        self.digits.sign() == Sign::NoSign
    }

    fn whole_digits(&self) -> usize {
        let length = self.digits.magnitude().to_string().len();
        length.saturating_sub(self.scale as usize)
    }

    /// Itself, unless it is past what a `numeric` holds.
    fn checked(self) -> Result<Numeric, ValueError> {
        // Two bits a digit are fewer than any number has, which spares most
        // numbers the count.
        let may_be_long = self.digits.bits() > 2 * MAX_WHOLE_DIGITS as u64;
        if may_be_long && self.whole_digits() > MAX_WHOLE_DIGITS {
            return Err(ValueError::OutOfRange);
        }
        if self.scale > MAX_SCALE {
            return Ok(Numeric::Finite(self.rescaled(MAX_SCALE.into(), true)));
        }
        Ok(Numeric::Finite(self))
    }

    /// The place of its first group of `GROUP` digits, counted from the point,
    /// and that group. Zero has neither, and Postgres takes 0 for both.
    fn first_group(&self) -> (i64, u32) {
        if self.is_zero() {
            return (0, 0);
        }
        let digits = self.digits.magnitude().to_string();
        // Where the first digit stands: 0 for ones, -1 for tenths.
        let first = digits.len() as i64 - 1 - i64::from(self.scale);
        let group = first.div_euclid(GROUP);
        let length = first.rem_euclid(GROUP) as usize + 1;
        let shown = digits.bytes().chain(std::iter::repeat(b'0')).take(length);
        let value = shown.fold(0, |value, digit| value * 10 + u32::from(digit - b'0'));
        (group, value)
    }

    fn compare(&self, other: &Decimal) -> Ordering {
        let scale = self.scale.max(other.scale);
        self.at_scale(scale).cmp(&other.at_scale(scale))
    }
}

impl From<i64> for Numeric {
    fn from(value: i64) -> Numeric {
        Numeric::Finite(Decimal::new(value.into(), 0))
    }
}

impl Numeric {
    /// `value` in units of the last of `scale` digits after the point.
    pub fn scaled(value: i64, scale: u32) -> Numeric {
        Numeric::Finite(Decimal::new(value.into(), scale))
    }

    /// The value of an Arrow decimal.
    pub fn from_decimal(digits: i256, scale: u8) -> Numeric {
        let digits = BigInt::from_signed_bytes_le(&digits.to_le_bytes());
        Numeric::Finite(Decimal::new(digits, scale.into()))
    }

    /// Its digits with `scale` of them after the point, if it has no more there than
    /// that and an Arrow decimal holds it.
    pub fn to_decimal(&self, scale: u8) -> Result<i256, ValueError> {
        let Numeric::Finite(value) = self else {
            return Err(ValueError::OutOfRange);
        };
        if value.scale > scale.into() {
            return Err(ValueError::OutOfRange);
        }
        let digits = value.at_scale(scale.into());
        i256::from_string(&digits.to_string()).ok_or(ValueError::OutOfRange)
    }

    /// -1, 0, or 1; of `NaN`, `None`.
    fn signum(&self) -> Option<i8> {
        match self {
            Numeric::NaN => None,
            Numeric::Infinity => Some(1),
            Numeric::NegativeInfinity => Some(-1),
            Numeric::Finite(value) => Some(match value.digits.sign() {
                Sign::Minus => -1,
                Sign::NoSign => 0,
                Sign::Plus => 1,
            }),
        }
    }

    /// An infinity, or `NaN` for a `sign` of 0 or none.
    fn infinite(sign: Option<i8>) -> Numeric {
        match sign {
            Some(1) => Numeric::Infinity,
            Some(-1) => Numeric::NegativeInfinity,
            _ => Numeric::NaN,
        }
    }

    pub fn add(&self, other: &Numeric) -> Result<Numeric, ValueError> {
        match (self, other) {
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                let scale = a.scale.max(b.scale);
                Decimal::new(a.at_scale(scale) + b.at_scale(scale), scale).checked()
            }
            (Numeric::NaN, _) | (_, Numeric::NaN) => Ok(Numeric::NaN),
            (Numeric::Finite(_), infinite) | (infinite, Numeric::Finite(_)) => Ok(infinite.clone()),
            (a, b) if a == b => Ok(a.clone()),
            _ => Ok(Numeric::NaN),
        }
    }

    pub fn subtract(&self, other: &Numeric) -> Result<Numeric, ValueError> {
        self.add(&other.negated())
    }

    pub fn multiply(&self, other: &Numeric) -> Result<Numeric, ValueError> {
        match (self, other) {
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                Decimal::new(&a.digits * &b.digits, a.scale + b.scale).checked()
            }
            // `infinity * 0` is NaN.
            (a, b) => Ok(Numeric::infinite(
                a.signum().zip(b.signum()).map(|(a, b)| a * b),
            )),
        }
    }

    pub fn divide(&self, other: &Numeric) -> Result<Numeric, ValueError> {
        match (self, other) {
            (Numeric::NaN, _) | (_, Numeric::NaN) => Ok(Numeric::NaN),
            (_, Numeric::Finite(b)) if b.is_zero() => Err(ValueError::DivisionByZero),
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                let scale = quotient_scale(a, b);
                // a / b with the point `scale` digits from the right.
                let shift = i64::from(scale) - i64::from(a.scale) + i64::from(b.scale);
                let power = power_of_ten(shift.unsigned_abs() as u32);
                let quotient = match shift >= 0 {
                    true => divide_rounded(&(&a.digits * power), &b.digits),
                    false => divide_rounded(&a.digits, &(&b.digits * power)),
                };
                Decimal::new(quotient, scale).checked()
            }
            (Numeric::Finite(_), _) => Ok(Numeric::from(0)),
            (a, Numeric::Finite(_)) => Ok(Numeric::infinite(
                a.signum().zip(other.signum()).map(|(a, b)| a * b),
            )),
            _ => Ok(Numeric::NaN),
        }
    }

    pub fn remainder(&self, other: &Numeric) -> Result<Numeric, ValueError> {
        match (self, other) {
            (Numeric::NaN, _) | (_, Numeric::NaN) => Ok(Numeric::NaN),
            (_, Numeric::Finite(b)) if b.is_zero() => Err(ValueError::DivisionByZero),
            (Numeric::Finite(a), Numeric::Finite(b)) => {
                let scale = a.scale.max(b.scale);
                Decimal::new(a.at_scale(scale) % b.at_scale(scale), scale).checked()
            }
            (Numeric::Finite(_), _) => Ok(self.clone()),
            _ => Ok(Numeric::NaN),
        }
    }

    pub fn negated(&self) -> Numeric {
        match self {
            Numeric::NaN => Numeric::NaN,
            Numeric::Infinity => Numeric::NegativeInfinity,
            Numeric::NegativeInfinity => Numeric::Infinity,
            Numeric::Finite(value) => Numeric::Finite(Decimal::new(-&value.digits, value.scale)),
        }
    }

    pub fn abs(&self) -> Numeric {
        match self.signum() {
            Some(-1) => self.negated(),
            _ => self.clone(),
        }
    }

    pub fn sign(&self) -> Numeric {
        self.signum()
            .map_or(Numeric::NaN, |sign| Numeric::from(i64::from(sign)))
    }

    /// Rounded half away from zero to `scale` digits after the point.
    pub fn round(&self, scale: i64) -> Result<Numeric, ValueError> {
        self.rescaled(scale, true)
    }

    /// Cut to `scale` digits after the point.
    pub fn trunc(&self, scale: i64) -> Result<Numeric, ValueError> {
        self.rescaled(scale, false)
    }

    fn rescaled(&self, scale: i64, round: bool) -> Result<Numeric, ValueError> {
        match self {
            Numeric::Finite(value) => {
                let least = -(MAX_WHOLE_DIGITS as i64);
                let scale = scale.clamp(least, MAX_SCALE.into());
                value.rescaled(scale, round).checked()
            }
            other => Ok(other.clone()),
        }
    }

    pub fn floor(&self) -> Result<Numeric, ValueError> {
        self.to_whole(-1)
    }

    pub fn ceil(&self) -> Result<Numeric, ValueError> {
        self.to_whole(1)
    }

    /// The nearest whole number in the direction of `sign`.
    fn to_whole(&self, sign: i8) -> Result<Numeric, ValueError> {
        let cut = self.trunc(0)?;
        let is_whole = self.compare(&cut) == Ordering::Equal;
        match is_whole || self.signum() != Some(sign) {
            true => Ok(cut),
            false => cut.add(&Numeric::from(i64::from(sign))),
        }
    }

    /// As a `numeric(precision, scale)` holds it.
    pub fn fitted(&self, precision: u32, scale: i32) -> Result<Numeric, ValueError> {
        let Numeric::Finite(value) = self else {
            return match self {
                Numeric::NaN => Ok(Numeric::NaN),
                _ => Err(ValueError::OutOfRange),
            };
        };
        let rounded = value.rescaled(scale.into(), true);
        let whole = i64::from(precision) - i64::from(scale);
        // For a scale past the precision, the first digits after the point must
        // be zeros.
        let limit = whole + i64::from(rounded.scale);
        let fits = match u32::try_from(limit) {
            Ok(limit) => *rounded.digits.magnitude() < *power_of_ten(limit).magnitude(),
            Err(_) => rounded.is_zero(),
        };
        match fits {
            true => Ok(Numeric::Finite(rounded)),
            false => Err(ValueError::OutOfRange),
        }
    }

    /// Rounded half away from zero.
    pub fn to_i64(&self) -> Result<i64, ValueError> {
        let Numeric::Finite(value) = self else {
            return Err(ValueError::Other);
        };
        let whole = value.rescaled(0, true).digits;
        i64::try_from(whole).map_err(|_| ValueError::OutOfRange)
    }

    /// `NaN` is equal to itself and greater than all else.
    pub fn compare(&self, other: &Numeric) -> Ordering {
        let class = |value: &Numeric| match value {
            Numeric::NegativeInfinity => 0,
            Numeric::Finite(_) => 1,
            Numeric::Infinity => 2,
            Numeric::NaN => 3,
        };
        match (self, other) {
            (Numeric::Finite(a), Numeric::Finite(b)) => a.compare(b),
            _ => class(self).cmp(&class(other)),
        }
    }
}

/// How many digits `a / b` shows after the point: Postgres's `select_div_scale`.
fn quotient_scale(a: &Decimal, b: &Decimal) -> u32 {
    let ((place_a, first_a), (place_b, first_b)) = (a.first_group(), b.first_group());
    let mut place = place_a - place_b;
    if first_a <= first_b {
        place -= 1;
    }
    let scale = (QUOTIENT_DIGITS - place * GROUP)
        .max(a.scale.into())
        .max(b.scale.into())
        .clamp(0, MAX_QUOTIENT_SCALE);
    u32::try_from(scale).expect("it was clamped")
}

impl FromStr for Numeric {
    type Err = ValueError;

    /// Reads what Postgres writes, and a literal with an exponent. No spaces, and
    /// neither `0x` nor `_`, which only later versions read.
    fn from_str(text: &str) -> Result<Numeric, ValueError> {
        match text {
            "NaN" => return Ok(Numeric::NaN),
            "Infinity" => return Ok(Numeric::Infinity),
            "-Infinity" => return Ok(Numeric::NegativeInfinity),
            _ => {}
        }
        let (number, exponent) = match text.split_once(['e', 'E']) {
            Some((number, exponent)) => {
                let exponent = exponent.parse::<i32>().map_err(|_| ValueError::Other)?;
                (number, i64::from(exponent))
            }
            None => (text, 0),
        };
        let (negative, number) = match number.as_bytes().first() {
            Some(b'-') => (true, &number[1..]),
            Some(b'+') => (false, &number[1..]),
            _ => (false, number),
        };
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        let digits = format!("{whole}{fraction}");
        if digits.is_empty() || !digits.bytes().all(|digit| digit.is_ascii_digit()) {
            return Err(ValueError::Other);
        }
        let mut value: BigInt = digits.parse().map_err(|_| ValueError::Other)?;
        if negative {
            value = -value;
        }
        let scale = fraction.len() as i64 - exponent;
        // Postgres refuses an exponent this far out for any digits.
        if exponent.abs() > i64::from(i32::MAX / 2) || scale > i64::from(MAX_SCALE) {
            return Err(ValueError::OutOfRange);
        }
        if scale >= 0 {
            return Decimal::new(value, scale as u32).checked();
        }
        if value.sign() == Sign::NoSign {
            return Ok(Numeric::from(0));
        }
        if scale < -(MAX_WHOLE_DIGITS as i64) {
            return Err(ValueError::OutOfRange);
        }
        Decimal::new(value * power_of_ten(scale.unsigned_abs() as u32), 0).checked()
    }
}

impl fmt::Display for Numeric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            Numeric::NaN => return f.write_str("NaN"),
            Numeric::Infinity => return f.write_str("Infinity"),
            Numeric::NegativeInfinity => return f.write_str("-Infinity"),
            Numeric::Finite(value) => value,
        };
        if value.digits.sign() == Sign::Minus {
            f.write_str("-")?;
        }
        let digits = value.digits.magnitude().to_string();
        f.write_str(&with_point(&digits, value.scale as usize))
    }
}

/// `digits` with the last `scale` of them after a point.
pub fn with_point(digits: &str, scale: usize) -> String {
    if scale == 0 {
        return digits.to_string();
    }
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    format!("{whole}.{fraction}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_arrow_decimal_holds_what_fits() {
        for text in [
            "0.00",
            "-0.05",
            "12345678901234567890123456789012345678901.10",
        ] {
            let value: Numeric = text.parse().unwrap();
            let digits = value.to_decimal(2).unwrap();
            assert_eq!(Numeric::from_decimal(digits, 2).to_string(), text);
        }
        let to = |text: &str, scale| text.parse::<Numeric>().unwrap().to_decimal(scale);
        assert_eq!(to("1.5", 3), Ok(i256::from_i128(1500)));
        assert_eq!(to("1.5", 0), Err(ValueError::OutOfRange));
        assert_eq!(to("NaN", 2), Err(ValueError::OutOfRange));
        assert_eq!(to(&"9".repeat(80), 0), Err(ValueError::OutOfRange));
    }

    fn n(text: &str) -> Numeric {
        text.parse().unwrap()
    }

    fn show(result: Result<Numeric, ValueError>) -> String {
        match result {
            Ok(value) => value.to_string(),
            Err(error) => format!("{error:?}"),
        }
    }

    #[test]
    fn a_number_keeps_the_digits_it_was_written_with() {
        for text in [
            "0",
            "0.00",
            "-1.10",
            "0.001",
            "123456789012345678901234567890.1",
            "NaN",
            "Infinity",
            "-Infinity",
        ] {
            assert_eq!(n(text).to_string(), text);
        }
        for (written, read) in [
            ("1.5e3", "1500"),
            ("1.5e-3", "0.0015"),
            ("1e20", "100000000000000000000"),
            (".5", "0.5"),
            ("5.", "5"),
            ("-0.0", "0.0"),
            ("007", "7"),
        ] {
            assert_eq!(n(written).to_string(), read, "{written}");
        }
        for wrong in [
            "", ".", "-", "1_000", "0x1F", " 1", "1 ", "abc", "1.2.3", "--1", "1e",
        ] {
            assert!(wrong.parse::<Numeric>().is_err(), "{wrong}");
        }
    }

    #[test]
    fn arithmetic_shows_postgres_digits() {
        assert_eq!(show(n("1.10").add(&n("2.2"))), "3.30");
        assert_eq!(show(n("1.10").subtract(&n("1.1"))), "0.00");
        assert_eq!(show(n("1.10").multiply(&n("2.20"))), "2.4200");
        assert_eq!(show(n("7.5").remainder(&n("-2"))), "1.5");
        assert_eq!(show(n("-7.5").remainder(&n("2.00"))), "-1.50");
        for (a, b, quotient) in [
            ("1", "3", "0.33333333333333333333"),
            ("10", "3", "3.3333333333333333"),
            ("2", "3", "0.66666666666666666667"),
            ("100", "3", "33.3333333333333333"),
            ("1", "7000", "0.00014285714285714286"),
            ("10000", "3", "3333.3333333333333333"),
            ("6.000000000000000000000", "3", "2.000000000000000000000"),
            ("0", "3", "0.00000000000000000000"),
            ("-1", "8", "-0.12500000000000000000"),
        ] {
            assert_eq!(show(n(a).divide(&n(b))), quotient, "{a} / {b}");
        }
    }

    #[test]
    fn what_is_not_finite_follows_postgres() {
        let (nan, inf, minus) = (n("NaN"), n("Infinity"), n("-Infinity"));
        assert_eq!(show(inf.add(&minus)), "NaN");
        assert_eq!(show(inf.add(&n("1"))), "Infinity");
        assert_eq!(show(n("1").subtract(&inf)), "-Infinity");
        assert_eq!(show(inf.multiply(&n("0"))), "NaN");
        assert_eq!(show(minus.multiply(&n("-2"))), "Infinity");
        assert_eq!(show(n("5.5").divide(&inf)), "0");
        assert_eq!(show(inf.divide(&n("-1"))), "-Infinity");
        assert_eq!(show(inf.divide(&inf)), "NaN");
        assert_eq!(show(inf.divide(&n("0"))), "DivisionByZero");
        assert_eq!(show(nan.divide(&n("0"))), "NaN");
        assert_eq!(show(inf.remainder(&n("0"))), "DivisionByZero");
        assert_eq!(show(inf.remainder(&n("2"))), "NaN");
        assert_eq!(show(n("5.50").remainder(&minus)), "5.50");
        assert_eq!(nan.compare(&nan), Ordering::Equal);
        assert_eq!(nan.compare(&inf), Ordering::Greater);
        assert_eq!(minus.compare(&n("-1e100")), Ordering::Less);
    }

    #[test]
    fn rounding_goes_away_from_zero() {
        for (value, scale, rounded, cut) in [
            ("2.5", 0, "3", "2"),
            ("-2.5", 0, "-3", "-2"),
            ("1.005", 2, "1.01", "1.00"),
            ("1.5", 4, "1.5000", "1.5000"),
            ("1250", -2, "1300", "1200"),
            ("50", -2, "100", "0"),
            ("49", -2, "0", "0"),
            ("5", -5, "0", "0"),
        ] {
            assert_eq!(show(n(value).round(scale)), rounded, "round {value}");
            assert_eq!(show(n(value).trunc(scale)), cut, "trunc {value}");
        }
        for (value, floor, ceil) in [
            ("1.5", "1", "2"),
            ("-1.5", "-2", "-1"),
            ("2.00", "2", "2"),
            ("-0.5", "-1", "0"),
            ("NaN", "NaN", "NaN"),
        ] {
            assert_eq!(show(n(value).floor()), floor, "floor {value}");
            assert_eq!(show(n(value).ceil()), ceil, "ceil {value}");
        }
    }

    #[test]
    fn a_declared_size_rounds_and_limits() {
        assert_eq!(show(n("123.455").fitted(5, 2)), "123.46");
        assert_eq!(show(n("999.995").fitted(5, 2)), "OutOfRange");
        assert_eq!(show(n("999.994").fitted(5, 2)), "999.99");
        assert_eq!(show(n("12345").fitted(3, -2)), "12300");
        assert_eq!(show(n("99999").fitted(3, -2)), "OutOfRange");
        assert_eq!(show(n("0.0012").fitted(2, 4)), "0.0012");
        assert_eq!(show(n("0.012").fitted(2, 4)), "OutOfRange");
        assert_eq!(show(n("NaN").fitted(5, 2)), "NaN");
        assert_eq!(show(n("Infinity").fitted(5, 2)), "OutOfRange");
    }

    #[test]
    fn an_integer_is_rounded_and_limited() {
        assert_eq!(n("2.5").to_i64(), Ok(3));
        assert_eq!(n("-2.5").to_i64(), Ok(-3));
        assert_eq!(n("9223372036854775807.4").to_i64(), Ok(i64::MAX));
        assert_eq!(
            n("9223372036854775807.5").to_i64(),
            Err(ValueError::OutOfRange)
        );
        assert_eq!(n("NaN").to_i64(), Err(ValueError::Other));
    }

    #[test]
    fn a_number_past_what_postgres_holds_is_out_of_range() {
        assert!("1e131071".parse::<Numeric>().is_ok());
        assert_eq!("1e131072".parse::<Numeric>(), Err(ValueError::OutOfRange));
        let most = n("1e131071");
        assert_eq!(most.multiply(&n("10")), Err(ValueError::OutOfRange));
        assert_eq!(most.multiply(&n("9.9")).map(|_| ()), Ok(()));
        let least = n("1e-16383");
        assert_eq!(show(least.multiply(&n("0.1"))), n("0e-16383").to_string());
    }

    #[test]
    fn numbers_compare_by_value() {
        assert_eq!(n("1.0").compare(&n("1.00")), Ordering::Equal);
        assert_eq!(n("9").compare(&n("10")), Ordering::Less);
        assert_eq!(n("-9").compare(&n("-10")), Ordering::Greater);
        assert_eq!(n("0.09").compare(&n("0.1")), Ordering::Less);
    }
}
