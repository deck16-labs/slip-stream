//! `date`, `time`, `timestamp`, and `timestamptz` as Arrow counts them: days and
//! microseconds since 1970-01-01, with the greatest and the least value for `infinity`
//! and `-infinity`, and microseconds since midnight. A `timestamptz` is counted and
//! written in UTC.

use super::ValueError;
use super::numeric::Numeric;

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
const MICROS_PER_DAY: i64 = SECONDS_PER_DAY * MICROS_PER_SECOND;
/// 4714-11-24 BC, the first day of a `date` and of a timestamp.
const FIRST_DAY: i64 = -2_440_588;
/// The day after the last of a `date`. Timestamps go as far as an `i64` does, which is
/// 30 years less than in Postgres, where they count from 2000.
const DATE_END: i64 = 2_147_483_494 - 2_440_588;
/// Later than every timestamp, and earlier than `infinity`.
const BEYOND: i64 = i64::MAX - 1;

/// A length of time. Months and days are kept apart, because not all are of one
/// length.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct Interval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

/// A part of a date or a timestamp, for `extract` and `date_trunc`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Field {
    Microseconds,
    Milliseconds,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
    Decade,
    Century,
    Millennium,
    IsoYear,
    DayOfWeek,
    IsoDayOfWeek,
    DayOfYear,
    Epoch,
}

impl Field {
    pub fn named(name: &str) -> Option<Field> {
        Some(match name.to_ascii_lowercase().as_str() {
            "microseconds" => Field::Microseconds,
            "milliseconds" => Field::Milliseconds,
            "second" => Field::Second,
            "minute" => Field::Minute,
            "hour" => Field::Hour,
            "day" => Field::Day,
            "week" => Field::Week,
            "month" => Field::Month,
            "quarter" => Field::Quarter,
            "year" => Field::Year,
            "decade" => Field::Decade,
            "century" => Field::Century,
            "millennium" => Field::Millennium,
            "isoyear" => Field::IsoYear,
            "dow" => Field::DayOfWeek,
            "isodow" => Field::IsoDayOfWeek,
            "doy" => Field::DayOfYear,
            "epoch" => Field::Epoch,
            _ => return None,
        })
    }

    /// Whether `date_trunc` takes it.
    pub fn truncates(self) -> bool {
        !matches!(
            self,
            Field::IsoYear
                | Field::DayOfWeek
                | Field::IsoDayOfWeek
                | Field::DayOfYear
                | Field::Epoch
        )
    }

    /// Whether it is a part of a day, which a `date` does not have.
    pub fn is_of_a_day(self) -> bool {
        matches!(
            self,
            Field::Microseconds | Field::Milliseconds | Field::Second | Field::Minute | Field::Hour
        )
    }

    /// Whether it only grows with time, so that it is infinite for an infinite
    /// time. The others are NULL there.
    fn grows(self) -> bool {
        matches!(
            self,
            Field::Year
                | Field::Decade
                | Field::Century
                | Field::Millennium
                | Field::IsoYear
                | Field::Epoch
        )
    }
}

/// A day of the calendar. The year before 1 is 0, which is 1 BC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Day {
    year: i64,
    month: i64,
    day: i64,
}

impl Day {
    /// The day that is `days` after 1970-01-01.
    fn at(days: i64) -> Day {
        // Years here begin in March, so that a leap day is the last of one.
        let days = days + 719_468;
        let era = days.div_euclid(146_097);
        let of_era = days.rem_euclid(146_097);
        let year = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
        let of_year = of_era - (365 * year + year / 4 - year / 100);
        let month = (5 * of_year + 2) / 153;
        let day = of_year - (153 * month + 2) / 5 + 1;
        let month = if month < 10 { month + 3 } else { month - 9 };
        Day {
            year: year + era * 400 + i64::from(month <= 2),
            month,
            day,
        }
    }

    /// Its days after 1970-01-01.
    fn days(self) -> i64 {
        let year = self.year - i64::from(self.month <= 2);
        let era = year.div_euclid(400);
        let of_era = year.rem_euclid(400);
        let month = if self.month > 2 {
            self.month - 3
        } else {
            self.month + 9
        };
        let of_year = (153 * month + 2) / 5 + self.day - 1;
        let of_era = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
        era * 146_097 + of_era - 719_468
    }

    fn first_of_year(year: i64) -> Day {
        Day {
            year,
            month: 1,
            day: 1,
        }
    }

    fn write(self) -> String {
        let year = if self.year > 0 {
            self.year
        } else {
            1 - self.year
        };
        format!("{year:04}-{:02}-{:02}", self.month, self.day)
    }

    fn is_before_christ(self) -> bool {
        self.year <= 0
    }
}

fn days_in_month(year: i64, month: i64) -> i64 {
    let first = |year, month| Day {
        year,
        month,
        day: 1,
    };
    let next = match month {
        12 => first(year + 1, 1),
        _ => first(year, month + 1),
    };
    next.days() - first(year, month).days()
}

/// Reads `2026-01-31`, with ` BC` cut off already.
fn read_day(text: &str, before_christ: bool) -> Result<Day, ValueError> {
    let mut parts = text.split('-');
    let mut part = |least: usize, most: usize| {
        let part = parts.next().ok_or(ValueError::Other)?;
        let is_number = part.bytes().all(|b| b.is_ascii_digit());
        match is_number && (least..=most).contains(&part.len()) {
            true => part.parse::<i64>().map_err(|_| ValueError::Other),
            false => Err(ValueError::Other),
        }
    };
    let (year, month, day) = (part(4, 7)?, part(2, 2)?, part(2, 2)?);
    if parts.next().is_some() {
        return Err(ValueError::Other);
    }
    let year = if before_christ { 1 - year } else { year };
    let is_day = (1..=12).contains(&month) && (1..=days_in_month(year, month)).contains(&day);
    // There is no year 0 to write.
    if !is_day || text.starts_with("0000-") {
        return Err(ValueError::OutOfRange);
    }
    Ok(Day { year, month, day })
}

fn without_era(text: &str) -> (&str, bool) {
    match text.strip_suffix(" BC") {
        Some(text) => (text, true),
        None => (text, false),
    }
}

/// Reads a date in the ISO form that Postgres writes.
pub fn read_date(text: &str) -> Result<i32, ValueError> {
    match text {
        "infinity" => return Ok(i32::MAX),
        "-infinity" => return Ok(i32::MIN),
        _ => {}
    }
    let (text, before_christ) = without_era(text);
    checked_date(read_day(text, before_christ)?.days())
}

pub fn write_date(date: i32) -> String {
    match date {
        i32::MAX => "infinity".into(),
        i32::MIN => "-infinity".into(),
        days => {
            let day = Day::at(days.into());
            let era = if day.is_before_christ() { " BC" } else { "" };
            format!("{}{era}", day.write())
        }
    }
}

fn checked_date(days: i64) -> Result<i32, ValueError> {
    match (FIRST_DAY..DATE_END).contains(&days) {
        true => Ok(i32::try_from(days).expect("its range is narrower")),
        false => Err(ValueError::OutOfRange),
    }
}

fn checked_timestamp(micros: i128) -> Result<i64, ValueError> {
    let first = i128::from(FIRST_DAY) * i128::from(MICROS_PER_DAY);
    match (first..BEYOND.into()).contains(&micros) {
        true => Ok(i64::try_from(micros).expect("its range is narrower")),
        false => Err(ValueError::OutOfRange),
    }
}

/// Reads `HH:MM:SS` with up to six digits of a second, in microseconds.
fn read_time(text: &str) -> Result<i64, ValueError> {
    let (time, fraction) = text.split_once('.').unwrap_or((text, "0"));
    let mut parts = time.split(':');
    let mut part = |below: i64| {
        let part = parts.next().ok_or(ValueError::Other)?;
        if part.len() != 2 || !part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ValueError::Other);
        }
        match part.parse::<i64>() {
            Ok(value) if value < below => Ok(value),
            _ => Err(ValueError::OutOfRange),
        }
    };
    let (hours, minutes) = (part(24)?, part(60)?);
    // A literal may leave the seconds out.
    let seconds = if time.len() == 5 { 0 } else { part(60)? };
    let is_fraction = (1..=6).contains(&fraction.len())
        && fraction.bytes().all(|b| b.is_ascii_digit())
        && (time.len() == 8 || !text.contains('.'));
    if parts.next().is_some() || !is_fraction {
        return Err(ValueError::Other);
    }
    let fraction: i64 = format!("{fraction:0<6}").parse().expect("six digits");
    Ok(((hours * 60 + minutes) * 60 + seconds) * MICROS_PER_SECOND + fraction)
}

/// Reads a `time`, which may be the midnight that ends a day.
pub fn read_time_of_day(text: &str) -> Result<i64, ValueError> {
    match text {
        "24:00:00" => Ok(MICROS_PER_DAY),
        _ => read_time(text),
    }
}

pub fn write_time(micros: i64) -> String {
    let (seconds, fraction) = (micros / MICROS_PER_SECOND, micros % MICROS_PER_SECOND);
    let fraction = match fraction {
        0 => String::new(),
        _ => format!(".{fraction:06}").trim_end_matches('0').to_string(),
    };
    let (hours, minutes) = (seconds / 3600, seconds / 60 % 60);
    format!("{hours:02}:{minutes:02}:{:02}{fraction}", seconds % 60)
}

/// `+HH`, `-HH:MM`, or `Z` at the end of `text`, in microseconds east of UTC, and
/// what stands before it.
fn read_offset(text: &str) -> Result<(&str, i64), ValueError> {
    if let Some(rest) = text.strip_suffix('Z') {
        return Ok((rest, 0));
    }
    // The date has dashes too.
    let time = text.find(':').ok_or(ValueError::Other)?;
    let at = text[time..].find(['+', '-']).ok_or(ValueError::Other)? + time;
    let (rest, offset) = text.split_at(at);
    let (sign, offset) = offset.split_at(1);
    let (hours, minutes) = offset.split_once(':').unwrap_or((offset, "00"));
    let two_digits = |text: &str| match text.len() == 2 && text.bytes().all(|b| b.is_ascii_digit())
    {
        true => text.parse::<i64>().map_err(|_| ValueError::Other),
        false => Err(ValueError::Other),
    };
    let (hours, minutes) = (two_digits(hours)?, two_digits(minutes)?);
    if hours > 15 || minutes > 59 {
        return Err(ValueError::OutOfRange);
    }
    let offset = (hours * 60 + minutes) * 60 * MICROS_PER_SECOND;
    Ok((rest, if sign == "-" { -offset } else { offset }))
}

/// Reads a timestamp in the ISO form that Postgres writes; `zoned` says whether it
/// has an offset from UTC, as a `timestamptz` must. A literal may be a date alone.
pub fn read_timestamp(text: &str, zoned: bool) -> Result<i64, ValueError> {
    match text {
        "infinity" => return Ok(i64::MAX),
        "-infinity" => return Ok(i64::MIN),
        _ => {}
    }
    let (text, before_christ) = without_era(text);
    let (text, offset) = match zoned {
        true => read_offset(text)?,
        false => (text, 0),
    };
    let text = text.trim_end_matches(' ');
    let (day, time) = match text.split_once([' ', 'T']) {
        Some((day, time)) => (day, read_time(time)?),
        None => (text, 0),
    };
    let days = i128::from(read_day(day, before_christ)?.days());
    checked_timestamp(days * i128::from(MICROS_PER_DAY) + i128::from(time) - i128::from(offset))
}

pub fn write_timestamp(timestamp: i64, zoned: bool) -> String {
    match timestamp {
        i64::MAX => return "infinity".into(),
        i64::MIN => return "-infinity".into(),
        _ => {}
    }
    let day = Day::at(timestamp.div_euclid(MICROS_PER_DAY));
    format!(
        "{} {}{}{}",
        day.write(),
        write_time(timestamp.rem_euclid(MICROS_PER_DAY)),
        if zoned { "+00" } else { "" },
        if day.is_before_christ() { " BC" } else { "" }
    )
}

/// Reads an interval of numbers with units, such as `1 year -2 days`, and a time
/// such as `04:05:06`. Only what every version and `IntervalStyle` reads alike.
pub fn read_interval(text: &str) -> Result<Interval, ValueError> {
    let mut words = text.split_ascii_whitespace().peekable();
    let (mut months, mut days, mut micros) = (0i64, 0i64, 0i64);
    let mut had_time = false;
    if words.peek().is_none() {
        return Err(ValueError::Other);
    }
    while let Some(word) = words.next() {
        let (negative, number) = match word.strip_prefix('-') {
            Some(number) => (true, number),
            None => (false, word.strip_prefix('+').unwrap_or(word)),
        };
        let sign = if negative { -1 } else { 1 };
        if number.contains(':') {
            if had_time || words.peek().is_some() {
                return Err(ValueError::Other);
            }
            had_time = true;
            micros += sign * read_time(number)?;
            continue;
        }
        if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ValueError::Other);
        }
        let number = sign * number.parse::<i64>().map_err(|_| ValueError::OutOfRange)?;
        let unit = words.next().ok_or(ValueError::Other)?.to_ascii_lowercase();
        let (total, each) = match unit.strip_suffix('s').unwrap_or(&unit) {
            "year" => (&mut months, 12),
            "month" | "mon" => (&mut months, 1),
            "week" => (&mut days, 7),
            "day" => (&mut days, 1),
            "hour" => (&mut micros, 3600 * MICROS_PER_SECOND),
            "minute" | "min" => (&mut micros, 60 * MICROS_PER_SECOND),
            "second" | "sec" => (&mut micros, MICROS_PER_SECOND),
            "millisecond" => (&mut micros, 1000),
            "microsecond" => (&mut micros, 1),
            _ => return Err(ValueError::Other),
        };
        *total = number
            .checked_mul(each)
            .and_then(|more| total.checked_add(more))
            .ok_or(ValueError::OutOfRange)?;
    }
    Ok(Interval {
        months: i32::try_from(months).map_err(|_| ValueError::OutOfRange)?,
        days: i32::try_from(days).map_err(|_| ValueError::OutOfRange)?,
        micros,
    })
}

impl Interval {
    pub fn negated(self) -> Result<Interval, ValueError> {
        let negated = || {
            Some(Interval {
                months: self.months.checked_neg()?,
                days: self.days.checked_neg()?,
                micros: self.micros.checked_neg()?,
            })
        };
        negated().ok_or(ValueError::OutOfRange)
    }
}

/// Adds months, then days, then time, as Postgres does. A day that its new month
/// lacks becomes that month's last.
pub fn add_interval(timestamp: i64, interval: Interval) -> Result<i64, ValueError> {
    if matches!(timestamp, i64::MAX | i64::MIN) {
        return Ok(timestamp);
    }
    let time = timestamp.rem_euclid(MICROS_PER_DAY);
    let mut days = timestamp.div_euclid(MICROS_PER_DAY);
    let micros = |days: i64, more: i64| {
        checked_timestamp(
            i128::from(days) * i128::from(MICROS_PER_DAY) + i128::from(time) + i128::from(more),
        )
    };
    if interval.months != 0 {
        let day = Day::at(days);
        let months = day.year * 12 + day.month - 1 + i64::from(interval.months);
        let (year, month) = (months.div_euclid(12), months.rem_euclid(12) + 1);
        let day = day.day.min(days_in_month(year, month));
        days = Day { year, month, day }.days();
        micros(days, 0)?;
    }
    if interval.days != 0 {
        days += i64::from(interval.days);
        micros(days, 0)?;
    }
    micros(days, interval.micros)
}

pub fn add_days(date: i32, days: i64) -> Result<i32, ValueError> {
    match date {
        i32::MAX | i32::MIN => Ok(date),
        _ => checked_date(i64::from(date) + days),
    }
}

pub fn days_between(date: i32, earlier: i32) -> Result<i32, ValueError> {
    if [date, earlier]
        .iter()
        .any(|d| matches!(*d, i32::MAX | i32::MIN))
    {
        return Err(ValueError::OutOfRange);
    }
    date.checked_sub(earlier).ok_or(ValueError::OutOfRange)
}

pub fn date_to_timestamp(date: i32) -> Result<i64, ValueError> {
    match date {
        i32::MAX => Ok(i64::MAX),
        i32::MIN => Ok(i64::MIN),
        _ => checked_timestamp(i128::from(date) * i128::from(MICROS_PER_DAY)),
    }
}

/// What a date compares as next to timestamps: one past them all is below
/// `infinity` still.
pub fn date_among_timestamps(date: i32) -> i64 {
    date_to_timestamp(date).unwrap_or(BEYOND)
}

pub fn timestamp_to_date(timestamp: i64) -> i32 {
    match timestamp {
        i64::MAX => i32::MAX,
        i64::MIN => i32::MIN,
        _ => i32::try_from(timestamp.div_euclid(MICROS_PER_DAY))
            .expect("the days of timestamps are dates"),
    }
}

pub fn truncate(field: Field, timestamp: i64) -> Result<i64, ValueError> {
    if matches!(timestamp, i64::MAX | i64::MIN) {
        return Ok(timestamp);
    }
    let to = |unit: i64| Ok(timestamp - timestamp.rem_euclid(unit));
    let days = timestamp.div_euclid(MICROS_PER_DAY);
    let day = Day::at(days);
    let start = |day: Day| checked_timestamp(i128::from(day.days()) * i128::from(MICROS_PER_DAY));
    match field {
        Field::Microseconds => Ok(timestamp),
        Field::Milliseconds => to(1000),
        Field::Second => to(MICROS_PER_SECOND),
        Field::Minute => to(60 * MICROS_PER_SECOND),
        Field::Hour => to(3600 * MICROS_PER_SECOND),
        Field::Day => to(MICROS_PER_DAY),
        Field::Week => {
            let monday = days - (iso_day_of_week(days) - 1);
            checked_timestamp(i128::from(monday) * i128::from(MICROS_PER_DAY))
        }
        Field::Month => start(Day { day: 1, ..day }),
        Field::Quarter => start(Day {
            month: (day.month - 1) / 3 * 3 + 1,
            day: 1,
            ..day
        }),
        Field::Year => start(Day::first_of_year(day.year)),
        Field::Decade => start(Day::first_of_year(day.year.div_euclid(10) * 10)),
        // Centuries and millennia begin in the year 1.
        Field::Century => start(Day::first_of_year((day.year - 1).div_euclid(100) * 100 + 1)),
        Field::Millennium => start(Day::first_of_year(
            (day.year - 1).div_euclid(1000) * 1000 + 1,
        )),
        _ => Err(ValueError::Other),
    }
}

/// 1 for a Monday to 7 for a Sunday. 1970-01-01 was a Thursday.
fn iso_day_of_week(days: i64) -> i64 {
    (days + 3).rem_euclid(7) + 1
}

/// The ISO week of a day, and the year that week belongs to.
fn iso_week(days: i64) -> (i64, i64) {
    // The year of a week is that of its Thursday.
    let thursday = days - iso_day_of_week(days) + 4;
    let year = Day::at(thursday).year;
    let week = (thursday - Day::first_of_year(year).days()) / 7 + 1;
    (year, week)
}

/// The year as Postgres shows it: 1 BC is -1.
fn shown_year(year: i64) -> i64 {
    if year > 0 { year } else { year - 1 }
}

/// Which `length` years a year is in, counted from 1, and from -1 backwards.
fn nth(year: i64, length: i64) -> i64 {
    match year > 0 {
        true => (year + length - 1) / length,
        false => -((length - 1 - (year - 1)) / length),
    }
}

/// What `extract` gives. `None` is NULL.
pub fn extract(field: Field, timestamp: i64) -> Option<Numeric> {
    match (timestamp, field.grows()) {
        (i64::MAX | i64::MIN, false) => return None,
        (i64::MAX, true) => return Some(Numeric::Infinity),
        (i64::MIN, true) => return Some(Numeric::NegativeInfinity),
        _ => {}
    }
    let days = timestamp.div_euclid(MICROS_PER_DAY);
    let micros = timestamp.rem_euclid(MICROS_PER_DAY);
    let day = Day::at(days);
    let of_minute = micros % (60 * MICROS_PER_SECOND);
    Some(match field {
        Field::Microseconds => Numeric::from(of_minute),
        Field::Milliseconds => Numeric::scaled(of_minute, 3),
        Field::Second => Numeric::scaled(of_minute, 6),
        Field::Epoch => Numeric::scaled(timestamp, 6),
        _ => Numeric::from(whole(field, day, days, micros)),
    })
}

/// What `extract` gives of a date. `None` is NULL.
pub fn extract_from_date(field: Field, date: i32) -> Option<Numeric> {
    match (field, date) {
        (_, i32::MAX) => extract(field, i64::MAX),
        (_, i32::MIN) => extract(field, i64::MIN),
        // Without the digits after the point that a timestamp's has.
        (Field::Epoch, _) => Some(Numeric::from(i64::from(date) * SECONDS_PER_DAY)),
        _ => {
            let days = i64::from(date);
            Some(Numeric::from(whole(field, Day::at(days), days, 0)))
        }
    }
}

/// What `date_part` gives: `extract`, computed in floats. `None` is NULL.
pub fn date_part(field: Field, timestamp: i64) -> Option<f64> {
    match (timestamp, field.grows()) {
        (i64::MAX | i64::MIN, false) => return None,
        (i64::MAX, true) => return Some(f64::INFINITY),
        (i64::MIN, true) => return Some(f64::NEG_INFINITY),
        _ => {}
    }
    let days = timestamp.div_euclid(MICROS_PER_DAY);
    let micros = timestamp.rem_euclid(MICROS_PER_DAY);
    let of_minute = micros % (60 * MICROS_PER_SECOND);
    let (seconds, fraction) = (
        (of_minute / MICROS_PER_SECOND) as f64,
        (of_minute % MICROS_PER_SECOND) as f64,
    );
    Some(match field {
        Field::Microseconds => of_minute as f64,
        Field::Milliseconds => seconds * 1000.0 + fraction / 1000.0,
        Field::Second => seconds + fraction / 1_000_000.0,
        Field::Epoch => timestamp as f64 / 1_000_000.0,
        _ => whole(field, Day::at(days), days, micros) as f64,
    })
}

fn whole(field: Field, day: Day, days: i64, micros: i64) -> i64 {
    match field {
        Field::Hour => micros / (3600 * MICROS_PER_SECOND),
        Field::Minute => micros / (60 * MICROS_PER_SECOND) % 60,
        Field::Day => day.day,
        Field::Month => day.month,
        Field::Quarter => (day.month - 1) / 3 + 1,
        Field::Week => iso_week(days).1,
        Field::IsoYear => shown_year(iso_week(days).0),
        Field::Year => shown_year(day.year),
        Field::Decade => day.year.div_euclid(10),
        Field::Century => nth(day.year, 100),
        Field::Millennium => nth(day.year, 1000),
        Field::DayOfWeek => iso_day_of_week(days) % 7,
        Field::IsoDayOfWeek => iso_day_of_week(days),
        Field::DayOfYear => days - Day::first_of_year(day.year).days() + 1,
        Field::Microseconds | Field::Milliseconds | Field::Second | Field::Epoch => {
            unreachable!("they are not whole numbers")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(text: &str) -> i64 {
        read_timestamp(text, false).unwrap()
    }

    #[test]
    fn dates_are_read_and_written() {
        for (text, days) in [
            ("2000-01-01", 10957),
            ("1999-12-31", 10956),
            ("2000-02-29", 11016),
            ("1970-01-01", 0),
            ("0001-01-01", -719162),
            ("0001-12-31 BC", -719163),
            ("4714-11-24 BC", -2440588),
            ("5874897-12-31", 2145042905),
            ("infinity", i32::MAX),
            ("-infinity", i32::MIN),
        ] {
            assert_eq!(read_date(text), Ok(days), "{text}");
            assert_eq!(write_date(days), text);
        }
        for wrong in [
            "2026-02-29",
            "2026-13-01",
            "2026-00-01",
            "0000-01-01",
            "4714-11-23 BC",
            "5874898-01-01",
        ] {
            assert_eq!(read_date(wrong), Err(ValueError::OutOfRange), "{wrong}");
        }
        for wrong in [
            "",
            "today",
            "01/02/2026",
            "2026-1-2",
            "26-01-02",
            "2026-01-02 BCE",
        ] {
            assert_eq!(read_date(wrong), Err(ValueError::Other), "{wrong}");
        }
    }

    #[test]
    fn every_day_is_its_own() {
        for days in (-2_440_588..2_000_000).step_by(997) {
            assert_eq!(read_date(&write_date(days)), Ok(days));
        }
    }

    #[test]
    fn timestamps_are_read_and_written() {
        for (text, zoned, micros) in [
            ("1970-01-01 00:00:00", false, 0),
            ("1970-01-01 00:00:00.000001", false, 1),
            ("1969-12-31 23:59:59.5", false, -500_000),
            ("2000-01-01 00:00:00+00", true, 946_684_800_000_000),
            ("0044-03-15 12:00:00+00 BC", true, -63517780800000000),
            ("4714-11-24 00:00:00 BC", false, -210866803200000000),
            ("294247-01-10 04:00:54.775805", false, i64::MAX - 2),
            ("infinity", true, i64::MAX),
        ] {
            assert_eq!(read_timestamp(text, zoned), Ok(micros), "{text}");
            assert_eq!(write_timestamp(micros, zoned), text);
        }
        assert_eq!(ts("1970-01-02"), MICROS_PER_DAY);
        assert_eq!(ts("1970-01-01T00:01"), 60_000_000);
        let zoned = |text| read_timestamp(text, true);
        assert_eq!(zoned("1970-01-01 05:30:00+05:30"), Ok(0));
        assert_eq!(zoned("1969-12-31T16:00:00-08"), Ok(0));
        assert_eq!(zoned("1970-01-01 00:00:00Z"), Ok(0));
        assert_eq!(zoned("2000-01-01 00:00:00"), Err(ValueError::Other));
        assert_eq!(zoned("2000-01-01"), Err(ValueError::Other));
        // The last two that an `i64` holds stand for something else.
        for late in ["294247-01-10 04:00:54.775807", "294276-12-31 23:59:59"] {
            assert_eq!(read_timestamp(late, false), Err(ValueError::OutOfRange));
        }
        for wrong in [
            "2000-01-01 1:00",
            "2000-01-01 00:00:00+00",
            "now",
            "2000-01-01 00:00.5",
        ] {
            assert_eq!(
                read_timestamp(wrong, false),
                Err(ValueError::Other),
                "{wrong}"
            );
        }
    }

    #[test]
    fn times_of_day_are_read_and_written() {
        for (text, micros) in [
            ("00:00:00", 0),
            ("13:14:15.6789", 47_655_678_900),
            ("23:59:59.999999", MICROS_PER_DAY - 1),
            ("24:00:00", MICROS_PER_DAY),
        ] {
            assert_eq!(read_time_of_day(text), Ok(micros), "{text}");
            assert_eq!(write_time(micros), text);
        }
        assert_eq!(read_time_of_day("24:00:01"), Err(ValueError::OutOfRange));
    }

    #[test]
    fn intervals_are_read() {
        let of = |months, days, micros| {
            Ok(Interval {
                months,
                days,
                micros,
            })
        };
        assert_eq!(read_interval("1 day"), of(0, 1, 0));
        assert_eq!(read_interval("1 year 2 mons -3 days"), of(14, -3, 0));
        assert_eq!(
            read_interval("2 weeks 04:05:06.5"),
            of(0, 14, 14_706_500_000)
        );
        assert_eq!(read_interval("90 minutes"), of(0, 0, 5_400_000_000));
        for wrong in [
            "",
            "1",
            "day",
            "1.5 days",
            "1 day ago",
            "P1D",
            "1 fortnight",
            "1-2",
        ] {
            assert_eq!(read_interval(wrong), Err(ValueError::Other), "{wrong}");
        }
    }

    #[test]
    fn an_interval_adds_months_then_days_then_time() {
        let add = |text: &str, interval: &str| {
            add_interval(ts(text), read_interval(interval).unwrap())
                .map(|t| write_timestamp(t, false))
        };
        assert_eq!(
            add("2024-01-31", "1 month"),
            Ok("2024-02-29 00:00:00".into())
        );
        assert_eq!(
            add("2024-01-31", "1 month 1 day -1 second"),
            Ok("2024-02-29 23:59:59".into())
        );
        assert_eq!(
            add("0001-01-01", "-1 year"),
            Ok("0001-01-01 00:00:00 BC".into())
        );
        assert_eq!(add("infinity", "1 day"), Ok("infinity".into()));
        assert_eq!(add("294247-01-10", "1 day"), Err(ValueError::OutOfRange));
    }

    #[test]
    fn dates_and_timestamps_turn_into_each_other() {
        assert_eq!(date_to_timestamp(1), Ok(MICROS_PER_DAY));
        assert_eq!(date_to_timestamp(i32::MAX), Ok(i64::MAX));
        let last = read_date("5874897-12-31").unwrap();
        assert_eq!(date_to_timestamp(last), Err(ValueError::OutOfRange));
        // Past every timestamp, the last one too, and below `infinity`.
        let beyond = date_among_timestamps(last);
        assert!(beyond < i64::MAX);
        assert!(ts("294247-01-10 04:00:54.775805") < beyond);
        assert_eq!(
            read_timestamp("294247-01-10 04:00:54.775806", false),
            Err(ValueError::OutOfRange)
        );
        assert_eq!(timestamp_to_date(-1), -1);
        assert_eq!(timestamp_to_date(i64::MIN), i32::MIN);
        assert_eq!(add_days(i32::MAX, 5), Ok(i32::MAX));
        assert_eq!(add_days(last, 1), Err(ValueError::OutOfRange));
        assert_eq!(days_between(5, 7), Ok(-2));
        assert_eq!(days_between(i32::MAX, 0), Err(ValueError::OutOfRange));
    }

    #[test]
    fn fields_are_cut_and_taken_out() {
        let at = "2026-12-28 13:14:15.678901";
        for (field, cut, part) in [
            (Field::Microseconds, at, "15678901"),
            (Field::Milliseconds, "2026-12-28 13:14:15.678", "15678.901"),
            (Field::Second, "2026-12-28 13:14:15", "15.678901"),
            (Field::Minute, "2026-12-28 13:14:00", "14"),
            (Field::Hour, "2026-12-28 13:00:00", "13"),
            (Field::Day, "2026-12-28 00:00:00", "28"),
            (Field::Week, "2026-12-28 00:00:00", "53"),
            (Field::Month, "2026-12-01 00:00:00", "12"),
            (Field::Quarter, "2026-10-01 00:00:00", "4"),
            (Field::Year, "2026-01-01 00:00:00", "2026"),
            (Field::Decade, "2020-01-01 00:00:00", "202"),
            (Field::Century, "2001-01-01 00:00:00", "21"),
            (Field::Millennium, "2001-01-01 00:00:00", "3"),
        ] {
            let truncated = truncate(field, ts(at)).unwrap();
            assert_eq!(write_timestamp(truncated, false), cut, "{field:?}");
            assert_eq!(
                extract(field, ts(at)).unwrap().to_string(),
                part,
                "{field:?}"
            );
        }
        for (field, part) in [
            (Field::IsoYear, "2026"),
            (Field::DayOfWeek, "1"),
            (Field::IsoDayOfWeek, "1"),
            (Field::DayOfYear, "362"),
            (Field::Epoch, "1798463655.678901"),
        ] {
            assert_eq!(
                extract(field, ts(at)).unwrap().to_string(),
                part,
                "{field:?}"
            );
        }
        let bc = "0044-03-15 00:00:00 BC";
        assert_eq!(extract(Field::Year, ts(bc)), Some(Numeric::from(-44)));
        assert_eq!(extract(Field::Century, ts(bc)), Some(Numeric::from(-1)));
        assert_eq!(extract(Field::Year, i64::MAX), Some(Numeric::Infinity));
        assert_eq!(extract(Field::Month, i64::MAX), None);
        assert_eq!(
            extract_from_date(Field::Epoch, 10957).unwrap().to_string(),
            "946684800"
        );
        assert_eq!(date_part(Field::Second, ts(at)), Some(15.678901));
        let last = ts("294246-12-31 23:59:59.999999");
        let epoch = extract(Field::Epoch, last).unwrap();
        assert_eq!(epoch.to_string(), "9223371244799.999999");
    }
}
