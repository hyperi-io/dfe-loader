// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Timestamp validation and correction
//!
//! Validates timestamps and corrects known bad values.

use jiff::Timestamp;
use jiff::fmt::strtime;
use jiff::tz::Offset;

use crate::datetime::{is_text_year, utc_fields};

use crate::config::TimestampDqConfig;

/// Timestamp validation result
#[derive(Debug, Clone, PartialEq)]
pub enum TimestampResult {
    /// Valid timestamp
    Valid(Timestamp),
    /// Invalid but corrected
    Corrected(Timestamp, String),
    /// Invalid and rejected
    Invalid(String),
}

/// Timestamp validator with configurable rules
pub struct TimestampValidator {
    max_future_seconds: i64,
    max_past_seconds: i64,
    correct_known_bad: bool,
}

impl TimestampValidator {
    pub fn new(config: &TimestampDqConfig) -> Self {
        Self {
            max_future_seconds: config.max_future_seconds,
            max_past_seconds: config.max_past_seconds,
            correct_known_bad: config.correct_known_bad,
        }
    }

    /// Validate and potentially correct a timestamp string
    pub fn validate(&self, ts: &str) -> TimestampResult {
        self.validate_with_now(ts, Timestamp::now())
    }

    /// Validate with a pre-cached current time (avoids syscall in hot path)
    #[inline]
    pub fn validate_with_now(&self, ts: &str, now: Timestamp) -> TimestampResult {
        // Try to parse as various formats
        let parsed = self.parse_timestamp(ts);

        if let Some(dt) = parsed {
            self.check_bounds_with_now(dt, now)
        } else {
            // Check for known bad formats
            if self.correct_known_bad
                && let Some(corrected) = self.correct_known_bad_format(ts)
            {
                return TimestampResult::Corrected(corrected, format!("Corrected from: {ts}"));
            }
            TimestampResult::Invalid(format!("Failed to parse: {ts}"))
        }
    }

    /// Validate a Unix timestamp, its unit told by size
    pub fn validate_unix(&self, ts: i64) -> TimestampResult {
        self.validate_unix_with_now(ts, Timestamp::now())
    }

    /// Validate Unix timestamp with a pre-cached current time (avoids syscall in hot path)
    ///
    /// The unit is told by size, as [`crate::datetime::epoch_instant`] tells it.
    #[inline]
    pub fn validate_unix_with_now(&self, ts: i64, now: Timestamp) -> TimestampResult {
        match crate::datetime::epoch_instant(&ts.into()) {
            Some(dt) => self.check_bounds_with_now(dt, now),
            None => TimestampResult::Invalid(format!("Invalid Unix timestamp: {ts}")),
        }
    }

    /// Text with a `Z` or a numeric offset, as jiff reads it, else zone-less
    /// `YYYY-MM-DD HH:MM:SS[.f]` read as UTC. An instant before year 0 is `None`.
    fn parse_timestamp(&self, ts: &str) -> Option<Timestamp> {
        if let Ok(at) = ts.parse::<Timestamp>() {
            return Some(at).filter(is_text_year);
        }
        let civil = strtime::parse("%Y-%m-%d %H:%M:%S%.f", ts)
            .ok()?
            .to_datetime()
            .ok()?;
        Offset::UTC.to_timestamp(civil).ok().filter(is_text_year)
    }

    /// Check bounds with a pre-cached current time (avoids syscall in hot path)
    #[inline]
    pub fn check_bounds_with_now(&self, dt: Timestamp, now: Timestamp) -> TimestampResult {
        let diff_secs = dt.duration_since(now).as_secs();

        // Check future bound
        if self.max_future_seconds > 0 && diff_secs > self.max_future_seconds {
            return TimestampResult::Invalid(format!(
                "Timestamp {} is {} seconds in the future (max: {})",
                utc_display(&dt),
                diff_secs,
                self.max_future_seconds
            ));
        }

        // Check past bound
        if self.max_past_seconds > 0 && -diff_secs > self.max_past_seconds {
            return TimestampResult::Invalid(format!(
                "Timestamp {} is {} seconds in the past (max: {})",
                utc_display(&dt),
                -diff_secs,
                self.max_past_seconds
            ));
        }

        TimestampResult::Valid(dt)
    }

    fn correct_known_bad_format(&self, ts: &str) -> Option<Timestamp> {
        // Known bad: an epoch number as text, its unit told by size
        if let Ok(epoch) = ts.parse::<i64>()
            && epoch > 1_000_000_000
        {
            return crate::datetime::epoch_instant(&epoch.into());
        }

        // Known bad: space instead of T separator with timezone
        if ts.contains(' ') && !ts.contains('T') {
            let fixed = ts.replacen(' ', "T", 1);
            return fixed.parse::<Timestamp>().ok().filter(is_text_year);
        }

        None
    }
}

/// `YYYY-MM-DD HH:MM:SS[.f] UTC`, the fraction left out when zero.
fn utc_display(ts: &Timestamp) -> String {
    utc_fields(ts, ' ', false, " UTC")
}

impl Default for TimestampValidator {
    fn default() -> Self {
        Self {
            max_future_seconds: 600, // 10 minutes
            max_past_seconds: 0,     // No limit
            correct_known_bad: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::SignedDuration;

    /// `ts` as RFC 3339 text with a `+00:00` offset.
    fn rfc3339_text(ts: Timestamp) -> String {
        ts.display_with_offset(Offset::UTC).to_string()
    }

    #[test]
    fn test_valid_rfc3339() {
        let ts = "2024-12-24T10:30:00Z";
        let validator = TimestampValidator {
            max_future_seconds: 0,
            max_past_seconds: 0,
            correct_known_bad: true,
        };
        match validator.validate(ts) {
            TimestampResult::Valid(dt) => {
                let dt = Offset::UTC.to_datetime(dt);
                assert_eq!(dt.year(), 2024);
                assert_eq!(dt.month(), 12);
            }
            _ => panic!("Expected valid timestamp"),
        }
    }

    #[test]
    fn test_valid_with_millis() {
        let ts = "2024-12-24T10:30:00.123Z";
        let validator = TimestampValidator::default();
        match validator.validate(ts) {
            TimestampResult::Valid(_) | TimestampResult::Corrected(_, _) => {}
            TimestampResult::Invalid(e) => panic!("Expected valid: {e}"),
        }
    }

    #[test]
    fn test_unix_milliseconds() {
        let validator = TimestampValidator::default();
        let result = validator.validate_unix(1703412600000); // Dec 24, 2024
        match result {
            TimestampResult::Valid(_) | TimestampResult::Corrected(_, _) => {}
            TimestampResult::Invalid(e) => panic!("Expected valid: {e}"),
        }
    }

    #[test]
    fn test_unix_seconds() {
        let validator = TimestampValidator::default();
        let result = validator.validate_unix(1703412600);
        match result {
            TimestampResult::Valid(_) | TimestampResult::Corrected(_, _) => {}
            TimestampResult::Invalid(e) => panic!("Expected valid: {e}"),
        }
    }

    #[test]
    fn test_future_rejection() {
        let validator = TimestampValidator {
            max_future_seconds: 60,
            max_past_seconds: 0,
            correct_known_bad: false,
        };

        // 1 hour in future
        let future = Timestamp::now() + SignedDuration::from_hours(1);
        let ts = rfc3339_text(future);

        match validator.validate(&ts) {
            TimestampResult::Invalid(_) => {} // Expected
            _ => panic!("Expected rejection of future timestamp"),
        }
    }

    #[test]
    fn test_correct_numeric_string() {
        let validator = TimestampValidator::default();
        // Milliseconds as string
        let result = validator.validate("1703412600000");
        match result {
            TimestampResult::Corrected(_, reason) => {
                assert!(reason.contains("Corrected"));
            }
            _ => panic!("Expected correction"),
        }
    }

    #[test]
    fn test_invalid_format() {
        let result = TimestampValidator::default().validate("not-a-timestamp");
        assert!(matches!(result, TimestampResult::Invalid(_)), "{result:?}");
    }

    #[test]
    fn test_space_separator_correction() {
        let validator = TimestampValidator::default();
        // Space instead of T (common in some systems)
        let result = validator.validate("2024-12-24 10:30:00Z");
        match result {
            TimestampResult::Valid(_) | TimestampResult::Corrected(_, _) => {}
            TimestampResult::Invalid(e) => panic!("Expected valid or corrected: {e}"),
        }
    }

    /// The reason names the instant as `YYYY-MM-DD HH:MM:SS[.f] UTC`.
    #[test]
    fn out_of_bounds_reasons_keep_their_text() {
        let validator = TimestampValidator {
            max_future_seconds: 60,
            max_past_seconds: 60,
            correct_known_bad: false,
        };
        let now: Timestamp = "2026-04-07T07:03:00Z".parse().unwrap();
        for (text, reason) in [
            (
                "2026-04-07T08:03:00.12Z",
                "Timestamp 2026-04-07 08:03:00.120 UTC is 3600 seconds in the future (max: 60)",
            ),
            (
                "2026-04-07 06:03:00",
                "Timestamp 2026-04-07 06:03:00 UTC is 3600 seconds in the past (max: 60)",
            ),
            (
                "2026-04-07T06:03:00.000001+00:00",
                "Timestamp 2026-04-07 06:03:00.000001 UTC is 3599 seconds in the past (max: 60)",
            ),
        ] {
            match validator.validate_with_now(text, now) {
                TimestampResult::Invalid(got) => assert_eq!(got, reason, "{text}"),
                other => panic!("{text}: expected Invalid, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_past_rejection_with_specific_max_past() {
        // max_past_seconds = 60 -- timestamps 1 hour in the past are rejected
        let validator = TimestampValidator {
            max_future_seconds: 0,
            max_past_seconds: 60,
            correct_known_bad: false,
        };
        let past = Timestamp::now() - SignedDuration::from_hours(1);
        let ts = rfc3339_text(past);
        match validator.validate(&ts) {
            TimestampResult::Invalid(reason) => {
                assert!(reason.contains("past"));
            }
            other => panic!("Expected Invalid past, got {other:?}"),
        }
    }

    #[test]
    fn test_unix_seconds_correction_reason() {
        // Seconds timestamp (>1e9, <1e12) via numeric string
        // After correction, should produce Corrected variant
        let validator = TimestampValidator::default();
        let ts = "1703412600"; // seconds epoch
        match validator.validate(ts) {
            TimestampResult::Corrected(_, reason) => {
                assert!(
                    reason.contains("Corrected") || !reason.is_empty(),
                    "Reason: {reason}"
                );
            }
            TimestampResult::Valid(_) => {} // Also acceptable if parser handled it directly
            TimestampResult::Invalid(e) => panic!("unexpected invalid: {e}"),
        }
    }

    #[test]
    fn test_correction_disabled_returns_invalid() {
        // correct_known_bad=false means unparseable strings stay Invalid
        let validator = TimestampValidator {
            max_future_seconds: 0,
            max_past_seconds: 0,
            correct_known_bad: false,
        };
        let result = validator.validate("not-parseable-at-all");
        match result {
            TimestampResult::Invalid(_) => {} // Expected
            other => panic!("Expected Invalid, got {other:?}"),
        }
    }

    /// Seconds, milliseconds, microseconds and nanoseconds, told apart by size
    /// as the extractor and the insert tell them.
    #[test]
    fn an_epoch_reads_in_the_unit_its_size_names() {
        let validator = TimestampValidator {
            max_future_seconds: 0,
            max_past_seconds: 0,
            correct_known_bad: false,
        };
        let now: Timestamp = "2026-04-07T07:03:00Z".parse().unwrap();
        let at: Timestamp = "2025-11-30T00:00:00Z".parse().unwrap();
        let correcting = TimestampValidator {
            correct_known_bad: true,
            ..validator
        };
        for epoch in [
            1_764_460_800_i64,
            1_764_460_800_000,
            1_764_460_800_000_000,
            1_764_460_800_000_000_000,
        ] {
            assert_eq!(
                validator.validate_unix_with_now(epoch, now),
                TimestampResult::Valid(at),
                "{epoch}"
            );
            let text = epoch.to_string();
            assert_eq!(
                correcting.validate_with_now(&text, now),
                TimestampResult::Corrected(at, format!("Corrected from: {text}")),
                "{text}"
            );
        }
    }

    #[test]
    fn test_space_separator_no_tz_does_not_correct() {
        // Space separator WITHOUT timezone — correct_known_bad_format only
        // handles space-with-TZ cases. Without Z or +offset, space→T replacement
        // fails rfc3339 parsing.
        let validator = TimestampValidator {
            max_future_seconds: 0,
            max_past_seconds: 0,
            correct_known_bad: true,
        };
        // This parses via the format list ("%Y-%m-%d %H:%M:%S"), so it's Valid
        let result = validator.validate("2024-12-24 10:30:00");
        match result {
            TimestampResult::Valid(_) | TimestampResult::Corrected(_, _) => {}
            TimestampResult::Invalid(e) => panic!("should parse: {e}"),
        }
    }

    #[test]
    fn test_parse_timestamp_iso_with_offset() {
        let validator = TimestampValidator {
            max_future_seconds: 0,
            max_past_seconds: 0,
            correct_known_bad: false,
        };
        // ISO 8601 with offset
        let result = validator.validate("2024-12-24T10:30:00+00:00");
        match result {
            TimestampResult::Valid(_) => {}
            other => panic!("Expected Valid, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_timestamp_naive_with_millis() {
        let validator = TimestampValidator {
            max_future_seconds: 0,
            max_past_seconds: 0,
            correct_known_bad: false,
        };
        // Naive datetime with milliseconds (no timezone)
        let result = validator.validate("2024-12-24 10:30:00.123");
        match result {
            TimestampResult::Valid(_) => {}
            other => panic!("Expected Valid, got {other:?}"),
        }
    }

    #[test]
    fn test_unix_seconds_helper() {
        // validate_unix with small epoch (seconds)
        let validator = TimestampValidator::default();
        // Seconds epoch for 2024-01-01
        let r = validator.validate_unix(1704067200);
        assert!(
            matches!(
                r,
                TimestampResult::Valid(_) | TimestampResult::Corrected(_, _)
            ),
            "{r:?}"
        );
    }

    #[test]
    fn test_validate_with_strict_future_and_past() {
        // Both bounds set — test both paths are reachable
        let validator = TimestampValidator {
            max_future_seconds: 30,
            max_past_seconds: 30,
            correct_known_bad: false,
        };
        // Current time should be valid
        let now = Timestamp::now();
        let r = validator.validate(&rfc3339_text(now));
        assert!(matches!(r, TimestampResult::Valid(_)), "{r:?}");

        // 5 min future → invalid
        let future = now + SignedDuration::from_mins(5);
        let r = validator.validate(&rfc3339_text(future));
        assert!(matches!(r, TimestampResult::Invalid(_)), "{r:?}");

        // 5 min past → invalid
        let past = now - SignedDuration::from_mins(5);
        let r = validator.validate(&rfc3339_text(past));
        assert!(matches!(r, TimestampResult::Invalid(_)), "{r:?}");
    }
}
