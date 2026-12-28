// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-loader
// File:      src/clickhouse/error.rs
// Purpose:   ClickHouse error types with severity classification
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! ClickHouse-specific error types with severity classification.
//!
//! ## Error Classification
//!
//! Errors are classified by severity to determine retry strategy:
//!
//! - **Transient** (Server/Protocol): Backoff and retry, never DLQ
//!   - Server overloaded, memory limits, network timeouts
//! - **Data**: Salvage to isolate bad rows, DLQ those rows only
//!   - Type mismatches, corrupt data, value out of range
//! - **Fatal**: Don't retry, hand the batch back to be held
//!   - A column type the client cannot represent

use std::borrow::Cow;

use dfe_clickhouse::ServerException;
use dfe_clickhouse::dynamic::DynamicError;
use thiserror::Error;

/// Errors from `ClickHouse` operations.
#[derive(Error, Debug)]
pub enum ClickHouseError {
    /// Connection error.
    #[error("connection error: {0}")]
    Connection(String),

    /// Query execution error.
    #[error("query error: {0}")]
    Query(String),

    /// Insert operation error.
    #[error("insert error: {0}")]
    Insert(String),

    /// Schema introspection error — the query itself failed, so whether the
    /// table exists is unknown.
    #[error("schema error: {0}")]
    Schema(String),

    /// The table is genuinely absent: the introspection query succeeded and
    /// returned no columns. Callers must not conflate this with `Schema`, which
    /// a transient outage also produces.
    #[error("table not found: {0}")]
    TableNotFound(String),
}

/// Error category for retry/DLQ decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCategory {
    /// Transient server/network error - backoff and retry, never DLQ.
    Transient,

    /// Data error - salvage to isolate bad rows, DLQ those rows.
    Data,

    /// Fatal error - don't retry, fail immediately.
    Fatal,
}

/// Returns true if the error indicates ClickHouse JSON column hit `max_dynamic_paths` limit.
///
/// Data is NOT lost — paths exceeding the limit are stored in shared data (slower queries).
/// The warning should be debounced (5 min) since this fires on every affected row.
pub fn is_max_dynamic_paths_error(err: &str) -> bool {
    err.contains("max_dynamic_paths")
        || err.contains("Cannot add new dynamic path")
        || (err.contains("LOGICAL_ERROR") && err.contains("dynamic path"))
}

/// Classify a dynamic-insert (`RowBinary` encode) failure by its variant, never
/// its words.
///
/// Permanent means one thing only: this payload can never encode. Of the
/// variants, only [`EncodingError`](DynamicError::EncodingError) is a
/// payload verdict -- the encoder held a schema, read the value against it,
/// and could not represent it, which the next delivery repeats exactly. Every
/// other variant clears without the payload changing:
///
/// - `SchemaFetch` -- the `system.columns` query never landed. A ClickHouse
///   blip during the first flush after a restart hits this on a cold cache.
/// - `UnsupportedType` -- THIS BUILD has no encoder for the column type. A
///   new `Variant` or nested `Tuple` column is a loader gap, not bad data.
/// - `EmptySchema` -- the table has no columns yet, i.e. it is mid-creation.
/// - `SchemaMismatch` -- the cached schema is stale. A re-fetch fixes it.
/// - `Transport` -- a timeout, a dropped connection or a server code worth
///   retrying. Nothing is wrong with the rows.
///
/// A schema read the client cannot represent (`Error::Unsupported`) is fatal:
/// every retry of that request fails the same way.
#[must_use]
pub fn classify_dynamic_error(err: &DynamicError) -> ErrorCategory {
    match err {
        DynamicError::SchemaFetch { source, .. }
            if matches!(**source, dfe_clickhouse::Error::Unsupported(_)) =>
        {
            ErrorCategory::Fatal
        }
        DynamicError::EncodingError { .. } => ErrorCategory::Data,
        _ => ErrorCategory::Transient,
    }
}

/// Whether a dynamic-insert error is the server rejecting the rows rather than
/// the encoder: the crate reports both as `EncodingError`, and only the
/// server's has a code.
#[must_use]
pub fn is_server_refusal(err: &DynamicError) -> bool {
    matches!(err, DynamicError::EncodingError { code: Some(_), .. })
}

/// `UNKNOWN_TABLE` and `UNKNOWN_DATABASE`: the server has no such table.
#[must_use]
pub fn is_missing_table_code(code: i32) -> bool {
    matches!(code, 60 | 81)
}

/// Whether a failure carrying the server code `code` and the server's own
/// `message` leaves the rows retryable, by the driver's list of codes.
///
/// The list has the codes about the server and not the rows, so the same batch
/// can land at a later attempt. The message matters for
/// `TOO_MANY_PARTS` alone: a batch over the partition limit is rejected with it
/// on every retry and lands once salvage splits it.
#[must_use]
pub fn retries(code: i32, message: &str) -> bool {
    dfe_clickhouse::Error::ServerException {
        code,
        name: None,
        message: message.to_owned(),
        stack_trace: None,
    }
    .is_retriable()
}

/// Classify a `JSONEachRow` insert failure from the client's own error type.
///
/// This path reads the server's STATUS, never the words it chose, because on
/// this format the words are not ours to trust:
///
/// 1. **A parse rejection echoes the offending row back.** The server answers
///    ``Cannot parse input: expected ',' before: '{"nested":"bad"},"name":
///    "connection reset by peer",...'``. Sniffing that hands the
///    classification to customer data: a payload holding "connection",
///    "timeout" or "socket" reads as a transport fault under transient-first
///    and comes back forever, holding the partition on one poison row.
/// 2. **`JSONEachRow` is matched by column NAME, so no schema was held.** The
///    `RowBinary` path re-reads the schema before taking a refusal as the
///    rows' own, because a positional encode against a stale schema really
///    is refused and a re-fetch really does fix it. Here the loader encoded
///    against nothing, so a re-fetch changes not one byte.
///
/// Unknown columns need no gate on this path: the server accepts and ignores
/// them (`input_format_skip_unknown_fields` defaults on), so the window
/// between promoting a JSON path and its `ALTER` landing never surfaces as an
/// insert failure at all.
///
/// A server code decides: one the driver retries, any other is the
/// server's refusal of the rows. A failure with no code -- a transport fault, a
/// proxy's page, an unreadable body -- decided nothing about them, so it retries.
#[must_use]
pub fn classify_json_insert_error(err: &clickhouse::error::Error) -> ErrorCategory {
    match ServerException::parse(err) {
        Some(exception) if !exception.is_retriable() => ErrorCategory::Data,
        _ => ErrorCategory::Transient,
    }
}

/// Longest error text the loader keeps. A proxy page or a server rejection that
/// quotes a record would otherwise ride whole into every log line and dead-letter
/// reason.
pub(crate) const ERROR_TEXT_CAP: usize = 1024;

/// `text`, or where it is longer than `max` bytes its head and its full length.
///
/// The cut falls on the last white space, so no part of a longer value is left
/// for the log scrubber to miss.
pub(crate) fn cut_text(text: &str, max: usize) -> Cow<'_, str> {
    if text.len() <= max {
        return Cow::Borrowed(text);
    }
    let head = &text[..text.floor_char_boundary(max)];
    let kept = head.rfind(char::is_whitespace).unwrap_or(0);
    Cow::Owned(format!("{}... ({} bytes)", &head[..kept], text.len()))
}

/// The text a client error is classified, logged and dead-lettered by, cut to
/// `ERROR_TEXT_CAP`. A server rejection reads
/// `server error code {code}: {message}`, which [`server_code`] reads back.
#[must_use]
pub fn error_text(err: &clickhouse::error::Error) -> String {
    capped(match ServerException::parse(err) {
        Some(exception) => server_text(exception.code, &exception.message),
        None => with_causes(err),
    })
}

/// `err` and each cause beneath it, joined by `: `. The client wraps a failed
/// connect as `network error: client error (Connect)` and keeps what the
/// transport said -- a failed lookup, a refusal, a certificate fault -- only
/// as the error's source, so `to_string()` alone drops it.
fn with_causes(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut cause = err.source();
    while let Some(next) = cause {
        let part = next.to_string();
        // An error that spells its source into its own message (`{0}` beside
        // `#[source]`) must not print it twice.
        if !text.contains(&part) {
            text.push_str(": ");
            text.push_str(&part);
        }
        cause = next.source();
    }
    text
}

/// [`error_text`] for an error off the native protocol, which carries the
/// server's code structurally.
#[must_use]
pub fn native_error_text(err: &dfe_clickhouse::Error) -> String {
    capped(match err {
        dfe_clickhouse::Error::ServerException { code, message, .. } => server_text(*code, message),
        dfe_clickhouse::Error::BadResponse(body) => {
            return error_text(&clickhouse::error::Error::BadResponse(body.clone()));
        }
        other => with_causes(other),
    })
}

fn server_text(code: i32, message: &str) -> String {
    format!("server error code {code}: {message}")
}

/// `text` cut to `ERROR_TEXT_CAP`.
fn capped(text: String) -> String {
    match cut_text(&text, ERROR_TEXT_CAP) {
        Cow::Borrowed(_) => text,
        Cow::Owned(cut) => cut,
    }
}

/// The server's exception code in error text, wherever it is nested: the
/// `server error code N` [`error_text`] and the native client write, or the
/// `Code: N.` head of an HTTP exception body. The code precedes the message,
/// so the first marker is the server's and not one a row echoed back.
#[must_use]
pub fn server_code(msg: &str) -> Option<i32> {
    let after = ["server error code ", "Code: "]
        .iter()
        .filter_map(|marker| msg.find(marker).map(|at| at + marker.len()))
        .min()
        .map(|at| &msg[at..])?;
    let end = after
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(after.len());
    after[..end].parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_text_keeps_a_cause_the_message_leaves_out_and_prints_one_it_repeats() {
        // `Network` spells its source into its own message, so the chain
        // must not print it twice.
        let repeated = clickhouse::error::Error::Network("socket closed".into());
        assert_eq!(error_text(&repeated), "network error: socket closed");

        let layered = clickhouse::error::Error::Network(Box::new(std::io::Error::other("outer")));
        assert_eq!(error_text(&layered), "network error: outer");

        #[derive(Debug)]
        struct Wrapper(std::io::Error);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("client error (Connect)")
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let hidden = clickhouse::error::Error::Network(Box::new(Wrapper(std::io::Error::other(
            "tcp connect error",
        ))));
        assert_eq!(
            error_text(&hidden),
            "network error: client error (Connect): tcp connect error"
        );
    }

    #[test]
    fn test_table_not_found_is_distinct_from_schema() {
        // The two must never collapse: a failed query says nothing about
        // whether the table exists.
        let absent = ClickHouseError::TableNotFound("dfe.acme_widgets".into());
        let failed = ClickHouseError::Schema("Failed to fetch schema: connection reset".into());

        assert!(matches!(absent, ClickHouseError::TableNotFound(_)));
        assert!(!matches!(failed, ClickHouseError::TableNotFound(_)));
        assert!(absent.to_string().contains("dfe.acme_widgets"));
    }

    // ========================================================================
    // Transient-first classification -- nothing reaches a permanent verdict
    // without passing through here.
    // ========================================================================

    fn fetch_failure(message: &str) -> DynamicError {
        DynamicError::SchemaFetch {
            table: "dfe.filebeat".to_string(),
            source: Box::new(dfe_clickhouse::Error::Custom(message.to_string())),
        }
    }

    #[test]
    fn schema_fetch_failure_is_transient_not_permanent() {
        // A cold cache issues a live system.columns query on the first flush
        // after a restart. A ClickHouse blip there must not destroy the batch.
        assert_eq!(
            classify_dynamic_error(&fetch_failure("connection reset by peer")),
            ErrorCategory::Transient
        );
        // Even with no transient keyword in the message, the VARIANT decides.
        assert_eq!(
            classify_dynamic_error(&fetch_failure("boom")),
            ErrorCategory::Transient
        );
    }

    #[test]
    fn unsupported_type_is_transient_not_permanent() {
        // This says the LOADER cannot encode the type, not that the payload is
        // bad -- a new Variant or nested Tuple column must not turn its table
        // into a permanent shredder.
        let err = DynamicError::UnsupportedType {
            column: "attributes".to_string(),
            type_str: "Variant(String, UInt64)".to_string(),
        };
        assert_eq!(classify_dynamic_error(&err), ErrorCategory::Transient);
    }

    #[test]
    fn a_column_the_client_cannot_represent_is_fatal_whatever_its_wording() {
        let err = DynamicError::SchemaFetch {
            table: "dfe.filebeat".to_string(),
            source: Box::new(dfe_clickhouse::Error::Unsupported(
                "column 'connection_timeout': JSON typed paths".to_string(),
            )),
        };
        assert_eq!(classify_dynamic_error(&err), ErrorCategory::Fatal);
    }

    #[test]
    fn empty_and_mismatched_schema_are_transient() {
        assert_eq!(
            classify_dynamic_error(&DynamicError::EmptySchema {
                table: "dfe.brand_new".to_string(),
            }),
            ErrorCategory::Transient
        );
        assert_eq!(
            classify_dynamic_error(&DynamicError::SchemaMismatch {
                code: None,
                table: "dfe.filebeat".to_string(),
                message: "column count changed".to_string(),
            }),
            ErrorCategory::Transient
        );
    }

    #[test]
    fn only_an_encoding_failure_is_a_payload_verdict() {
        let err = DynamicError::EncodingError {
            code: None,
            column: "source_ip".to_string(),
            message: "expected an IPv4 string, got an object".to_string(),
        };
        assert_eq!(classify_dynamic_error(&err), ErrorCategory::Data);
    }

    #[test]
    fn a_column_named_like_a_network_fault_does_not_hold_its_bad_rows() {
        for column in ["timeout_ms", "connection_id", "socket_state"] {
            let err = DynamicError::EncodingError {
                code: None,
                column: column.to_string(),
                message: "enum value is not one of the column's members".to_string(),
            };
            assert_eq!(
                classify_dynamic_error(&err),
                ErrorCategory::Data,
                "{column}"
            );
        }
    }

    #[test]
    fn a_row_binary_failure_is_read_by_its_code_wherever_it_is_nested() {
        // What the RowBinary end() hands back for the overflow in a JSON
        // column: the server names no exception, and the body echoes the row,
        // including a marker of its own.
        let refusal = format!(
            "RowBinary insert: encoding error for column '': {}",
            error_text(&server_exception(
                117,
                "Cannot parse JSON object here: {\"reason\":\"server error code 241\",\"big\":1}"
            ))
        );
        assert_eq!(server_code(&refusal), Some(117));
        assert_eq!(
            server_code("bad response: Cannot parse input: INCORRECT_DATA"),
            None
        );
        assert_eq!(server_code("server error code : empty"), None);
        // An HTTP exception body as the crate reports it, with a row that
        // echoes a code of its own after the server's.
        assert_eq!(
            server_code("bad response: Code: 469. DB::Exception: row {\"Code: 5\"}"),
            Some(469)
        );
        assert!(is_server_refusal(&DynamicError::EncodingError {
            code: Some(469),
            column: String::new(),
            message: "bad response: Code: 469. DB::Exception".into(),
        }));
        for column in ["v", ""] {
            assert!(!is_server_refusal(&DynamicError::EncodingError {
                code: None,
                column: column.into(),
                message: "UInt8 value out of range".into(),
            }));
        }
    }

    /// Every code that holds a batch, the driver's among them.
    #[rustfmt::skip]
    const HELD: &[i32] = &[
        23, 24, 40, 60, 74, 75, 76, 77, 81, 83, 84, 87, 88, 91, 95, 96, 99, 100, 101, 102, 109, 110,
        111, 112, 113, 114, 115, 137, 138, 139, 156, 159, 164, 172, 173, 180, 192, 193, 194, 195,
        198, 199, 201, 202, 203, 204, 209, 210, 214, 216, 217, 218, 221, 224, 225, 226, 227, 228,
        230, 231, 232, 234, 235, 236, 239, 240, 241, 242, 243, 244, 251, 252, 254, 255, 263, 265,
        266, 271, 272, 273, 274, 275, 279, 281, 285, 286, 289, 294, 295, 297, 298, 299, 300, 301,
        303, 304, 308, 318, 319, 341, 342, 344, 345, 347, 361, 363, 364, 369, 371, 372, 373, 380,
        384, 392, 394, 400, 402, 410, 411, 412, 413, 415, 416, 423, 424, 425, 429, 430, 439, 445,
        452, 458, 459, 460, 461, 463, 466, 468, 471, 472, 473, 478, 481, 482, 483, 484, 492, 495,
        496, 497, 499, 500, 502, 504, 511, 512, 516, 519, 521, 523, 525, 529, 530, 531, 532, 548,
        555, 564, 566, 568, 571, 573, 574, 576, 581, 586, 587, 588, 589, 590, 592, 593, 614, 615,
        620, 625, 629, 631, 635, 641, 659, 660, 661, 662, 665, 667, 668, 669, 673, 674, 678, 679,
        692, 693, 694, 695, 696, 700, 701, 702, 706, 707, 709, 710, 711, 713, 714, 720, 722, 733,
        734, 735, 736, 738, 740, 741, 745, 747, 749, 751, 757, 762, 763, 764, 767, 771, 774, 775,
        776, 777, 778, 780, 900, 901, 902, 903, 904, 905, 999, 1003, 1004, 1008, 1009, 1010, 1015,
        1021,
    ];

    #[test]
    fn only_a_named_code_holds_the_batch_on_both_formats() {
        // Worded like a payload fault, so only the code can keep the rows.
        let message = "Cannot parse input: incorrect data";
        for code in 0..=2000 {
            let holds = HELD.contains(&code);
            let row_binary = format!(
                "RowBinary insert: {}",
                error_text(&server_exception(code, message))
            );
            assert_eq!(server_code(&row_binary), Some(code));
            assert_eq!(
                retries(code, &row_binary),
                holds,
                "code {code} on RowBinary"
            );
            assert_eq!(
                classify_json_insert_error(&server_exception(code, message))
                    == ErrorCategory::Transient,
                holds,
                "code {code} on JSONEachRow"
            );
        }
    }

    // ========================================================================
    // JSONEachRow classification -- the server's STATUS decides, never the
    // words it chose, because a parse rejection quotes the row back at us.
    // ========================================================================

    /// A rejection as the HTTP client hands it over: the server's body, verbatim.
    fn server_exception(code: i32, message: &str) -> clickhouse::error::Error {
        clickhouse::error::Error::BadResponse(format!(
            "Code: {code}. DB::Exception: {message} (version 26.3.42.3 (official build))"
        ))
    }

    // Bodies a ClickHouse server returned over HTTP, captured by
    // scripts/capture-clickhouse-fixtures.py, except 319, which needs a lost
    // Keeper session to produce and is written in the same shape.
    const BODY_117: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/incorrect_data_117.txt");
    const BODY_60: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/unknown_table_60.txt");
    const BODY_192: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/unknown_user_192.txt");
    const BODY_241: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/memory_limit_exceeded_241.txt");
    const BODY_252_PARTS: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/too_many_parts_252.txt");
    const BODY_252_PARTITIONS: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/too_many_partitions_252.txt");
    const BODY_319: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/unknown_status_of_insert_319.txt");

    /// Each body reaches the verdict by its code on both insert paths:
    /// `JSONEachRow` reads the client error, `RowBinary` the text it was kept as.
    #[test_case::test_case(BODY_117, 117, ErrorCategory::Data ; "incorrect_data")]
    #[test_case::test_case(BODY_60, 60, ErrorCategory::Transient ; "unknown_table")]
    #[test_case::test_case(BODY_192, 192, ErrorCategory::Transient ; "unknown_user")]
    #[test_case::test_case(BODY_241, 241, ErrorCategory::Transient ; "memory_limit_exceeded")]
    #[test_case::test_case(BODY_252_PARTS, 252, ErrorCategory::Transient ; "too_many_parts")]
    #[test_case::test_case(BODY_252_PARTITIONS, 252, ErrorCategory::Data ; "too_many_partitions")]
    #[test_case::test_case(BODY_319, 319, ErrorCategory::Transient ; "unknown_status_of_insert")]
    #[test_case::test_case("Code: 117", 117, ErrorCategory::Data ; "code_only_incorrect_data")]
    #[test_case::test_case(" Code: 241 ", 241, ErrorCategory::Transient ; "code_only_memory_limit")]
    fn a_server_body_is_classified_by_its_code(body: &str, code: i32, expected: ErrorCategory) {
        let err = clickhouse::error::Error::BadResponse(body.to_string());
        assert_eq!(classify_json_insert_error(&err), expected, "JSONEachRow");

        let row_binary = format!(
            "RowBinary insert: encoding error for column '': {}",
            error_text(&err)
        );
        assert_eq!(server_code(&row_binary), Some(code), "{row_binary}");
        assert_eq!(
            retries(code, &row_binary),
            expected == ErrorCategory::Transient,
            "RowBinary"
        );
    }

    #[test]
    fn cut_text_keeps_whole_words_and_names_the_length() {
        for (text, max, expected) in [
            ("short", 5, "short"),
            ("", 0, ""),
            ("path a.b.c twice", 10, "path... (16 bytes)"),
            ("onelongtoken", 4, "... (12 bytes)"),
            ("a \u{e9}\u{e9}\u{e9}", 5, "a... (8 bytes)"),
        ] {
            assert_eq!(cut_text(text, max), expected, "{text:?} at {max}");
        }
    }

    #[test]
    fn a_rejection_that_quotes_a_record_keeps_its_code_and_verdict() {
        let path = "\u{e9}k".repeat(1 << 18);
        let err = clickhouse::error::Error::BadResponse(format!(
            "Code: 117. DB::Exception: Cannot insert data into JSON column: Duplicate path \
             found during parsing JSON object: {path}. (INCORRECT_DATA)"
        ));
        let text = error_text(&err);
        assert!(text.len() < ERROR_TEXT_CAP + 32, "{}", text.len());
        assert!(!text.contains('\u{e9}'), "part of the path is left: {text}");
        assert_eq!(server_code(&text), Some(117));
        assert_eq!(classify_json_insert_error(&err), ErrorCategory::Data);
    }

    #[test]
    fn an_observed_json_parse_rejection_is_a_payload_verdict() {
        // Verbatim from a live ClickHouse against a UInt64 column fed an
        // object. Same bytes, same rejection, every redelivery.
        assert_eq!(
            classify_json_insert_error(&server_exception(
                27,
                "Cannot parse input: expected ',' before: \
                 '{\"nested\":\"bad\"},\"name\":\"bad\",\"value\":3.0}': (at row 4)"
            )),
            ErrorCategory::Data
        );
        // A negative into an unsigned column, and a truncated row.
        assert_eq!(
            classify_json_insert_error(&server_exception(
                72,
                "Unsigned type must not contain '-' symbol"
            )),
            ErrorCategory::Data
        );
        assert_eq!(
            classify_json_insert_error(&server_exception(
                33,
                "Unexpected end of stream while parsing JSONEachRow format"
            )),
            ErrorCategory::Data
        );
    }

    #[test]
    fn too_many_partitions_in_one_insert_is_a_refusal_and_too_many_parts_is_not() {
        assert!(retries(
            252,
            "Too many parts (300 with average size of 1.00 KiB)"
        ));
        assert!(!retries(
            252,
            "Too many partitions for single INSERT block (more than 100)."
        ));
        assert!(!retries(691, "Unknown element 'timeout' for enum"));
    }

    #[test]
    fn an_unlisted_code_refuses_the_rows_whatever_the_words() {
        // Codes a per-row data fault raises beyond the parse errors, one of
        // them worded like a transport fault.
        for err in [
            server_exception(70, "Cannot convert type"),
            server_exception(
                349,
                "Cannot insert NULL value into a column of type 'String' at: {\"detail\":\"timeout\"}",
            ),
            server_exception(691, "Unknown element 'z' for enum"),
        ] {
            assert_eq!(
                classify_json_insert_error(&err),
                ErrorCategory::Data,
                "{err} would be retried for ever"
            );
        }
    }

    #[test]
    fn an_echoed_payload_cannot_talk_its_way_out_of_a_rejection() {
        // ClickHouse quotes the offending row into its message, and a payload
        // carrying a transport keyword read as retryable would come back for
        // ever. The code is 27 either way.
        let err = server_exception(
            27,
            "Cannot parse input: expected ',' before: \
             '{\"bad\":1},\"name\":\"connection reset by peer\",\"value\":1.0}': (at row 1)",
        );
        assert_eq!(classify_json_insert_error(&err), ErrorCategory::Data);
    }

    #[test]
    fn a_transient_server_code_wins_over_data_wording() {
        // The mirror case: the code says the server was struggling, so the
        // wording must not promote it to a payload verdict.
        assert_eq!(
            classify_json_insert_error(&server_exception(
                210,
                "Cannot parse input from the replica: incorrect data"
            )),
            ErrorCategory::Transient
        );
        for code in [159, 209, 241, 252, 319, 999] {
            assert_eq!(
                classify_json_insert_error(&server_exception(code, "boom")),
                ErrorCategory::Transient,
                "code {code} is in the client's retriable table"
            );
        }
    }

    #[test]
    fn an_operator_fix_withholds_instead_of_shredding_the_table() {
        // A missing table or a missing GRANT is true of every row, and those
        // same rows land once it is fixed, so neither may reach the DLQ.
        for err in [
            server_exception(
                60,
                "Table default.events does not exist. Maybe you meant default.event?",
            ),
            server_exception(497, "Not enough privileges"),
            server_exception(516, "authentication failed"),
        ] {
            assert_ne!(
                classify_json_insert_error(&err),
                ErrorCategory::Data,
                "an operator fix must never DLQ the rows: {err}"
            );
        }
    }

    #[test]
    fn a_transport_fault_is_never_a_verdict_on_the_payload() {
        let network = clickhouse::error::Error::Network("connection reset by peer".into());
        assert_eq!(
            classify_json_insert_error(&network),
            ErrorCategory::Transient
        );
        assert_eq!(
            classify_json_insert_error(&clickhouse::error::Error::TimedOut),
            ErrorCategory::Transient
        );
    }

    #[test]
    fn an_unparseable_response_never_reaches_a_payload_verdict() {
        // A proxy mangled the body, or the server predates the structured
        // exception. Nothing was decided about the rows, so none may be DLQ'd.
        assert_eq!(
            classify_json_insert_error(&clickhouse::error::Error::BadResponse(
                "500 Internal Server Error: cannot parse input".to_string()
            )),
            ErrorCategory::Transient
        );
        assert_eq!(
            classify_json_insert_error(&clickhouse::error::Error::BadResponse(
                "403 Forbidden: authentication failed".to_string()
            )),
            ErrorCategory::Transient
        );
        // A bare number is a proxy or status body, not the server's code.
        let bare = clickhouse::error::Error::BadResponse("117".to_string());
        assert_ne!(classify_json_insert_error(&bare), ErrorCategory::Data);
        assert_eq!(server_code(&error_text(&bare)), None);
        // A server code no release has used yet is still the server's verdict:
        // only the listed codes retry.
        assert_eq!(
            classify_json_insert_error(&server_exception(9999, "something new")),
            ErrorCategory::Data
        );
    }
}
