// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Date-time text from sources, read once and written per insert path.
//!
//! [`parse`] reads `YYYY-MM-DD[T| ]HH:MM:SS[.fraction][Z|±HH:MM]`. Text with no
//! zone is read as UTC, and text that names one is moved to UTC. The extractor
//! and transformer write it as RFC 3339 UTC text ending in `Z`
//! ([`normalise_zoned`]), which keeps the zone for the insert: the `RowBinary`
//! encoder writes ticks, and the `JSONEachRow` shaping step epoch text, because
//! `ClickHouse` reads zone-less text in the column's timezone, else the
//! server's.

use jiff::tz::Offset;
use jiff::{RoundMode, Timestamp, TimestampRound, Unit};
use serde_json::Value;

/// An instant read from date-time text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtcInstant {
    /// Whole seconds since the Unix epoch, floored.
    pub secs: i64,
    /// Nanoseconds past `secs`.
    pub nanos: u32,
    /// Whether the text named its zone.
    pub zoned: bool,
}

/// Byte length of `YYYY-MM-DD HH:MM:SS`.
const WHOLE_SECONDS_LEN: usize = 19;

/// Seconds from the Unix epoch to 0000-01-01T00:00:00Z.
const YEAR_ZERO_SECS: i64 = -62_167_219_200;

/// Read date-time text in the form the module doc names.
///
/// Fraction digits past nine are dropped, as `ClickHouse` drops them.
///
/// # Errors
///
/// What is wrong with text that is not that form, names a date or time that
/// does not exist, carries an offset past 23:59, or names an instant before
/// 0000-01-01T00:00:00Z.
pub fn parse(text: &str) -> Result<UtcInstant, &'static str> {
    const INVALID: &str = "invalid DateTime string";
    let b = text.as_bytes();
    if b.len() < WHOLE_SECONDS_LEN
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't' | b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return Err(INVALID);
    }
    let (Some(year), Some(month), Some(day), Some(hour), Some(min), Some(sec)) = (
        digits(b, 0, 4),
        digits(b, 5, 2),
        digits(b, 8, 2),
        digits(b, 11, 2),
        digits(b, 14, 2),
        digits(b, 17, 2),
    ) else {
        return Err(INVALID);
    };
    if !(1..=12).contains(&month)
        || day == 0
        || day > days_in_month(year, month)
        || hour > 23
        || min > 59
        || sec > 59
    {
        return Err(INVALID);
    }

    let mut pos = WHOLE_SECONDS_LEN;
    let mut nanos = 0_u32;
    if b.get(pos) == Some(&b'.') {
        let start = pos + 1;
        let len = b[start..].iter().take_while(|c| c.is_ascii_digit()).count();
        if len == 0 {
            return Err("invalid fractional seconds");
        }
        for (place, &c) in (0_u32..).zip(&b[start..start + len.min(9)]) {
            nanos += u32::from(c - b'0') * 10_u32.pow(8 - place);
        }
        pos = start + len;
    }

    let offset = match b.get(pos) {
        None => None,
        Some(b'Z' | b'z') => {
            pos += 1;
            Some(0)
        }
        Some(&sign @ (b'+' | b'-')) => {
            let (hh, mm, len) = match b.len() - pos - 1 {
                5 if b[pos + 3] == b':' => (digits(b, pos + 1, 2), digits(b, pos + 4, 2), 6),
                4 => (digits(b, pos + 1, 2), digits(b, pos + 3, 2), 5),
                2 => (digits(b, pos + 1, 2), Some(0), 3),
                _ => return Err("invalid timezone offset"),
            };
            let (Some(hh), Some(mm)) = (hh, mm) else {
                return Err("invalid timezone offset");
            };
            if hh > 23 || mm > 59 {
                return Err("invalid timezone offset");
            }
            pos += len;
            let magnitude = i64::from(hh * 3600 + mm * 60);
            Some(if sign == b'-' { -magnitude } else { magnitude })
        }
        Some(_) => return Err(INVALID),
    };
    if pos != b.len() {
        return Err(INVALID);
    }

    // Four digits, so the year always fits.
    let year = i32::try_from(year).map_err(|_| INVALID)?;
    let local =
        civil_days_from_epoch(year, month, day) * 86_400 + i64::from(hour * 3600 + min * 60 + sec);
    let secs = local - offset.unwrap_or(0);
    // Before year 0 the instant renders as a signed year, which the insert cannot read.
    if secs < YEAR_ZERO_SECS {
        return Err(INVALID);
    }
    Ok(UtcInstant {
        secs,
        nanos,
        zoned: offset.is_some(),
    })
}

impl UtcInstant {
    /// The instant as UTC text. `None` outside the instants `jiff::Timestamp` holds.
    #[must_use]
    pub fn utc_text(self) -> Option<String> {
        let nanos = i32::try_from(self.nanos).ok()?;
        Timestamp::new(self.secs, nanos)
            .ok()
            .map(|ts| utc_text(&ts))
    }
}

/// Whether an instant is in year 0 or later, the range `utc_fields` renders without a sign.
///
/// `jiff::Timestamp` already refuses years past 9999, so only the lower bound is checked here.
#[must_use]
pub fn is_text_year(at: &Timestamp) -> bool {
    *at >= Timestamp::constant(YEAR_ZERO_SECS, 0)
}

/// The ingest time, cut to the millisecond.
#[must_use]
pub fn ingest_now() -> Timestamp {
    let now = Timestamp::now();
    let to_millis = TimestampRound::new()
        .smallest(Unit::Millisecond)
        .mode(RoundMode::Trunc);
    // Truncation never leaves the range, so the fallback is never taken.
    now.round(to_millis).unwrap_or(now)
}

/// `YYYY-MM-DDTHH:MM:SS.fffZ` in UTC, widened to six or nine fraction digits
/// where the instant carries them.
#[must_use]
pub fn utc_text(ts: &Timestamp) -> String {
    utc_fields(ts, 'T', true, "Z")
}

/// `YYYY-MM-DD{sep}HH:MM:SS` in UTC, the fraction three, six or nine digits
/// wide, the fewest that hold it, left out when zero unless `always_fraction`,
/// then `suffix`. A year outside 0..=9999 is signed (`-0001`).
#[must_use]
pub fn utc_fields(ts: &Timestamp, sep: char, always_fraction: bool, suffix: &str) -> String {
    use std::fmt::Write as _;

    let civil = Offset::UTC.to_datetime(*ts);
    let year = civil.year();
    let mut out = String::with_capacity(32);
    // Writing to a String never fails.
    let _ = if (0..=9999).contains(&year) {
        write!(out, "{year:04}")
    } else {
        write!(out, "{year:+05}")
    };
    let _ = write!(
        out,
        "-{:02}-{:02}{sep}{:02}:{:02}:{:02}",
        civil.month(),
        civil.day(),
        civil.hour(),
        civil.minute(),
        civil.second()
    );
    let nanos = civil.subsec_nanosecond();
    let _ = if nanos == 0 && !always_fraction {
        Ok(())
    } else if nanos % 1_000_000 == 0 {
        write!(out, ".{:03}", nanos / 1_000_000)
    } else if nanos % 1_000 == 0 {
        write!(out, ".{:06}", nanos / 1_000)
    } else {
        write!(out, ".{nanos:09}")
    };
    out.push_str(suffix);
    out
}

/// Whether text could end in a zone: a `Z`, or a sign in the last six bytes.
#[must_use]
pub fn may_name_zone(text: &str) -> bool {
    let b = text.as_bytes();
    b.len() > WHOLE_SECONDS_LEN
        && (matches!(b[b.len() - 1], b'Z' | b'z')
            || b[b.len() - 6..].iter().any(|c| matches!(c, b'+' | b'-')))
}

/// Rewrite a string value that names its zone as UTC text, keeping every
/// fraction digit, and leave every other value as it is.
pub fn normalise_zoned(value: &mut Value) {
    let Value::String(text) = value else {
        return;
    };
    if !may_name_zone(text) {
        return;
    }
    if let Some(utc) = parse(text)
        .ok()
        .filter(|instant| instant.zoned)
        .and_then(UtcInstant::utc_text)
    {
        *text = utc;
    }
}

/// A numeric epoch as an instant, its unit told by magnitude as the encoder
/// tells it: seconds, then milliseconds past 10^12, microseconds past 10^15 and
/// nanoseconds past 10^18. A whole float is told the same way, and a fractional
/// number is seconds. An instant before year 0 is `None`, as text cannot hold it.
#[must_use]
pub fn epoch_instant(n: &serde_json::Number) -> Option<Timestamp> {
    if let Some(ts) = whole_epoch(n) {
        let per_second: i64 = match ts.unsigned_abs() {
            m if m > 1_000_000_000_000_000_000 => 1_000_000_000,
            m if m > 1_000_000_000_000_000 => 1_000_000,
            m if m > 1_000_000_000_000 => 1_000,
            _ => 1,
        };
        let nanos = ts.rem_euclid(per_second) * (1_000_000_000 / per_second);
        return Timestamp::new(ts.div_euclid(per_second), i32::try_from(nanos).ok()?)
            .ok()
            .filter(is_text_year);
    }
    let secs = n.as_f64().filter(|f| f.is_finite())?;
    let whole = secs.floor();
    // A tiny negative fraction rounds `secs - whole` up to exactly 1.0, one past the last nanosecond.
    #[allow(
        clippy::cast_possible_truncation,
        reason = "the whole part is range-checked by Timestamp::new, the fraction is in [0, 1]"
    )]
    let (whole_secs, nanos) = (
        whole as i64,
        (((secs - whole) * 1e9) as i32).min(999_999_999),
    );
    Timestamp::new(whole_secs, nanos).ok().filter(is_text_year)
}

/// The number as the encoder takes an epoch: an integer, or a whole float in `i64` range.
#[must_use]
pub fn whole_epoch(n: &serde_json::Number) -> Option<i64> {
    n.as_i64().or_else(|| {
        n.as_f64()
            .filter(|f| f.fract() == 0.0 && *f >= i64::MIN as f64 && *f < -(i64::MIN as f64))
            .map(|f| f as i64)
    })
}

/// The ASCII digits at `b[at..at + n]` as a number.
fn digits(b: &[u8], at: usize, n: usize) -> Option<u32> {
    b.get(at..at + n)?.iter().try_fold(0_u32, |acc, &c| {
        c.is_ascii_digit().then(|| acc * 10 + u32::from(c - b'0'))
    })
}

fn days_in_month(year: u32, month: u32) -> u32 {
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
#[must_use]
fn civil_days_from_epoch(year: i32, month: u32, day: u32) -> i64 {
    let y = i64::from(if month <= 2 { year - 1 } else { year });
    let m = i64::from(if month <= 2 { month + 9 } else { month - 3 });
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * m + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-04-07 07:03:00 UTC.
    const SECS: i64 = 1_775_545_380;

    fn instant(text: &str) -> UtcInstant {
        parse(text).unwrap_or_else(|e| panic!("{text}: {e}"))
    }

    #[test]
    fn every_zone_form_reads_as_the_same_instant() {
        for text in [
            "2026-04-07T17:03:00.123456789+10:00",
            "2026-04-07T17:03:00.123456789+1000",
            "2026-04-07T17:03:00.123456789+10",
            "2026-04-07T01:33:00.123456789-05:30",
            "2026-04-07 07:03:00.123456789Z",
            "2026-04-07t07:03:00.123456789z",
            "2026-04-07T07:03:00.123456789+00:00",
            "2026-04-07T07:03:00.123456789-00:00",
        ] {
            assert_eq!(
                instant(text),
                UtcInstant {
                    secs: SECS,
                    nanos: 123_456_789,
                    zoned: true
                },
                "{text}"
            );
        }
    }

    #[test]
    fn zone_less_text_reads_as_utc_and_says_so() {
        for text in ["2026-04-07 07:03:00", "2026-04-07T07:03:00"] {
            assert_eq!(
                instant(text),
                UtcInstant {
                    secs: SECS,
                    nanos: 0,
                    zoned: false
                },
                "{text}"
            );
        }
    }

    #[test]
    fn an_offset_that_crosses_midnight_or_a_year_moves_the_date() {
        // 2026-04-06 16:00:00 UTC.
        assert_eq!(instant("2026-04-07 02:00:00+10:00").secs, 1_775_491_200);
        // 2026-01-01 00:30:00 UTC.
        assert_eq!(instant("2025-12-31T23:30:00-01:00").secs, 1_767_227_400);
    }

    #[test]
    fn fraction_digits_past_nine_are_dropped() {
        assert_eq!(
            instant("2026-04-07 07:03:00.1234567891234Z").nanos,
            123_456_789
        );
        assert_eq!(instant("2026-04-07 07:03:00.1Z").nanos, 100_000_000);
    }

    #[test]
    fn malformed_text_is_refused() {
        for text in [
            "",
            "2026-04-07",
            "2026-04-07X07:03:00",
            "2026-13-07 07:03:00",
            "2026-02-29 07:03:00",
            "2026-04-31 07:03:00",
            "2026-04-07 24:00:00",
            "2026-04-07 07:03:60",
            "2026-04-07 07:03:00.",
            "2026-04-07 07:03:00+24:00",
            "2026-04-07 07:03:00+10:60",
            "2026-04-07 07:03:00+1",
            "2026-04-07 07:03:00+10:00 ",
            "2026-04-07 07:03:00 UTC",
            "0000-01-01T00:30:00+01:00",
            "2026-1\u{e9}-7 07:03:00",
            "\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}",
        ] {
            assert!(parse(text).is_err(), "{text:?} must be refused");
        }
        assert!(parse("2024-02-29 07:03:00").is_ok(), "2024 is a leap year");
    }

    #[test]
    fn utc_text_keeps_every_digit_the_instant_carries() {
        for (text, utc) in [
            ("2026-04-07T17:03:00+10:00", "2026-04-07T07:03:00.000Z"),
            ("2026-04-07T17:03:00.12+10:00", "2026-04-07T07:03:00.120Z"),
            (
                "2026-04-07T17:03:00.1234+10:00",
                "2026-04-07T07:03:00.123400Z",
            ),
            (
                "2026-04-07T17:03:00.123456789+10:00",
                "2026-04-07T07:03:00.123456789Z",
            ),
            ("0000-01-01T01:00:00+01:00", "0000-01-01T00:00:00.000Z"),
            ("0000-01-01T12:00:00-05:00", "0000-01-01T17:00:00.000Z"),
        ] {
            assert_eq!(instant(text).utc_text().as_deref(), Some(utc), "{text}");
        }
    }

    #[test]
    fn the_zone_guard_admits_only_text_that_can_end_in_a_zone() {
        assert!(may_name_zone("2026-09-07T05:53:53.385Z"));
        assert!(may_name_zone("2026-09-07t05:53:53z"));
        assert!(may_name_zone("2026-09-07 05:53:53.385+10:00"));
        assert!(may_name_zone("2026-09-07 05:53:53-0530"));
        assert!(!may_name_zone("2026-09-07 05:53:53.385"));
        assert!(!may_name_zone("2026-09-07T05:53:53"));
        assert!(!may_name_zone("2026-09-07"));
        assert!(!may_name_zone(""));
    }

    #[test]
    fn normalise_zoned_rewrites_only_a_zoned_string() {
        let mut zoned = Value::from("2026-04-07T01:33:00.5-05:30");
        normalise_zoned(&mut zoned);
        assert_eq!(zoned, Value::from("2026-04-07T07:03:00.500Z"));

        for unchanged in [
            Value::from("2026-04-07T07:03:00.123Z"),
            Value::from("not a time at all Z"),
            Value::from(1_775_545_380_123_i64),
            Value::Null,
        ] {
            let mut value = unchanged.clone();
            normalise_zoned(&mut value);
            assert_eq!(value, unchanged);
        }
    }

    /// What `parse` makes of `text`: seconds, nanoseconds, and whether it named a zone.
    fn read(text: &str) -> Result<(i64, u32, bool), &'static str> {
        parse(text).map(|at| (at.secs, at.nanos, at.zoned))
    }

    #[test]
    fn parse_holds_every_offset_form_fraction_width_and_year_edge() {
        const BAD: &str = "invalid DateTime string";
        const OFFSET: &str = "invalid timezone offset";
        const FRACTION: &str = "invalid fractional seconds";
        /// 0001-01-01T00:00:00Z.
        const YEAR_ONE_SECS: i64 = -62_135_596_800;

        for (text, expected) in [
            ("2026-04-07T07:03:00", Ok((SECS, 0, false))),
            ("2026-04-07T07:03:00Z", Ok((SECS, 0, true))),
            ("2026-04-07T07:03:00z", Ok((SECS, 0, true))),
            ("2026-04-07T07:03:00+00:00", Ok((SECS, 0, true))),
            ("2026-04-07T07:03:00-0000", Ok((SECS, 0, true))),
            ("2026-04-07T07:03:00+00", Ok((SECS, 0, true))),
            ("2026-04-07T17:03:00+10:00", Ok((SECS, 0, true))),
            ("2026-04-07T17:03:00+1000", Ok((SECS, 0, true))),
            ("2026-04-07T17:03:00+10", Ok((SECS, 0, true))),
            ("2026-04-07T01:33:00-05:30", Ok((SECS, 0, true))),
            ("2026-04-07T07:03:00+23:59", Ok((SECS - 86_340, 0, true))),
            ("2026-04-07T07:03:00-23:59", Ok((SECS + 86_340, 0, true))),
            ("2026-04-07T07:03:00+24:00", Err(OFFSET)),
            ("2026-04-07T07:03:00+99:99", Err(OFFSET)),
            ("2026-04-07T07:03:00+10:60", Err(OFFSET)),
            ("2026-04-07T07:03:00+1", Err(OFFSET)),
            ("2026-04-07T07:03:00+10:0", Err(OFFSET)),
            ("2026-04-07T07:03:00+1000 ", Err(OFFSET)),
            ("2026-04-07T07:03:00ZZ", Err(BAD)),
            ("2026-04-07T07:03:00 UTC", Err(BAD)),
            ("2026-04-07T07:03:00.1Z", Ok((SECS, 100_000_000, true))),
            ("2026-04-07T07:03:00.000000001Z", Ok((SECS, 1, true))),
            (
                "2026-04-07T07:03:00.123456789Z",
                Ok((SECS, 123_456_789, true)),
            ),
            (
                "2026-04-07T07:03:00.1234567891Z",
                Ok((SECS, 123_456_789, true)),
            ),
            (
                "2026-04-07T07:03:00.1234567899Z",
                Ok((SECS, 123_456_789, true)),
            ),
            (
                "2026-04-07T07:03:00.999999999999999999999999999999Z",
                Ok((SECS, 999_999_999, true)),
            ),
            ("2026-04-07T07:03:00.", Err(FRACTION)),
            ("2026-04-07T07:03:00.Z", Err(FRACTION)),
            ("2026-04-07T07:03:00.+10:00", Err(FRACTION)),
            ("0000-01-01T00:00:00Z", Ok((YEAR_ZERO_SECS, 0, true))),
            ("0000-01-01 00:00:00", Ok((YEAR_ZERO_SECS, 0, false))),
            (
                "0000-01-01T00:00:00-01:00",
                Ok((YEAR_ZERO_SECS + 3_600, 0, true)),
            ),
            ("0000-01-01T00:00:00+01:00", Err(BAD)),
            (
                "0000-02-29T00:00:00Z",
                Ok((YEAR_ZERO_SECS + 59 * 86_400, 0, true)),
            ),
            ("0000-12-31T23:59:59Z", Ok((YEAR_ONE_SECS - 1, 0, true))),
            ("0001-01-01T00:00:00Z", Ok((YEAR_ONE_SECS, 0, true))),
            ("0001-02-29T00:00:00Z", Err(BAD)),
            ("-001-01-01T00:00:00Z", Err(BAD)),
            ("00000-01-01T00:00:00Z", Err(BAD)),
            (
                "9999-12-31T23:59:59.999999999Z",
                Ok((253_402_300_799, 999_999_999, true)),
            ),
        ] {
            assert_eq!(read(text), expected, "{text}");
        }
    }

    #[test]
    fn epoch_instant_tells_the_unit_by_size_and_refuses_what_text_cannot_hold() {
        use serde_json::Number;

        let int = |n: i64| Some(Number::from(n));
        // NaN and the infinities are not JSON numbers, so they never become one here.
        let float = Number::from_f64;

        for (number, expected) in [
            (int(i64::MIN), Some("1677-09-21T00:12:43.145224192Z")),
            (int(i64::MAX), Some("2262-04-11T23:47:16.854775807Z")),
            (
                float(i64::MIN as f64),
                Some("1677-09-21T00:12:43.145224192Z"),
            ),
            (float(i64::MAX as f64), None),
            (float(f64::NAN), None),
            (float(f64::INFINITY), None),
            (float(1e308), None),
            (float(-1e308), None),
            (float(9.3e18), None),
            (float(-0.0), Some("1970-01-01T00:00:00.000Z")),
            (int(0), Some("1970-01-01T00:00:00.000Z")),
            (float(1.5), Some("1970-01-01T00:00:01.500Z")),
            (float(-0.5), Some("1969-12-31T23:59:59.500Z")),
            (float(-1e-17), Some("1969-12-31T23:59:59.999999999Z")),
            (int(1_775_545_380), Some("2026-04-07T07:03:00.000Z")),
            (int(1_000_000_000_000), None),
            (int(1_000_000_000_001), Some("2001-09-09T01:46:40.001Z")),
            (
                int(1_775_545_380_123_456),
                Some("2026-04-07T07:03:00.123456Z"),
            ),
            (
                int(1_775_545_380_123_456_789),
                Some("2026-04-07T07:03:00.123456789Z"),
            ),
            (int(YEAR_ZERO_SECS), Some("0000-01-01T00:00:00.000Z")),
            (int(YEAR_ZERO_SECS - 1), None),
        ] {
            let got = number
                .as_ref()
                .and_then(epoch_instant)
                .map(|at| utc_text(&at));
            assert_eq!(got.as_deref(), expected, "{number:?}");
        }
    }
}
