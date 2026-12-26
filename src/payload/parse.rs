// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! JSON payload parsing, and the split of a message carrying several records.

use std::ops::Range;

use scalo::framing::{DecodeLimits, Decoded, Framing, JsonArray, JsonConcat};

use crate::Result;
use crate::payload::LeadingBytes;
use crate::payload::depth::{MAX_BATCH_DEPTH, json_depth_within};

/// Parse a JSON payload into a `serde_json::Value`.
///
/// # Errors
///
/// [`crate::Error::NotJson`] when the payload does not open a JSON object or
/// array, [`crate::Error::Json`] when it does but does not parse.
#[inline]
pub fn parse_payload(payload: &[u8]) -> Result<serde_json::Value> {
    if !opens_json_document(payload) {
        return Err(crate::Error::NotJson {
            leading: LeadingBytes::of(payload),
        });
    }
    parse_json(payload)
}

/// True when the first non-whitespace byte opens a JSON object or array.
///
/// The gate every record passes before a parse, so bytes in any other
/// encoding are refused by name rather than reported as a parse error.
#[inline]
#[must_use]
pub fn opens_json_document(payload: &[u8]) -> bool {
    payload
        .iter()
        .find(|b| !b.is_ascii_whitespace())
        .is_some_and(|b| matches!(b, b'{' | b'['))
}

/// Parse JSON using sonic-rs (SIMD-accelerated)
///
/// sonic-rs uses SIMD instructions for fast JSON parsing. The result is directly
/// deserialized to `serde_json::Value` for compatibility with downstream processing.
#[inline]
fn parse_json(payload: &[u8]) -> Result<serde_json::Value> {
    // Use sonic-rs's SIMD-accelerated parsing directly to serde_json::Value
    // This is efficient because sonic_rs::from_slice can deserialize into any
    // type implementing serde::Deserialize, including serde_json::Value
    sonic_rs::from_slice(payload).map_err(crate::Error::from)
}

/// True when the first non-whitespace byte opens a JSON array.
///
/// One byte on the hot path, so a message that is not batched pays nothing.
#[inline]
pub fn opens_json_array(payload: &[u8]) -> bool {
    payload
        .iter()
        .find(|b| !b.is_ascii_whitespace())
        .is_some_and(|b| *b == b'[')
}

/// Split a batch of records carried as a top-level JSON array into the raw
/// bytes of each element, each a subslice of `payload`.
///
/// Every stage below this takes one message to be one record, so an array
/// reaching the encoder is handed whole to a per-row JSON column (#128). Only
/// a non-empty array of objects with nothing after its closing bracket is a
/// batch of records: a scalar array, an empty one, or a body that does not
/// parse is left untouched, so the format check and the DLQ still see exactly
/// what arrived. A body with an item the framing can't read is one that does
/// not parse.
pub fn split_json_array(payload: &[u8]) -> Option<Vec<&[u8]>> {
    if !opens_json_array(payload) {
        return None;
    }
    // Too deep to split stays whole, and the depth check after the split dead-letters it.
    if !json_depth_within(payload, MAX_BATCH_DEPTH) {
        return None;
    }

    let records = well_formed(JsonArray.decode(payload, &DecodeLimits::UNBOUNDED).ok()?)?;
    let is_batch = !records.is_empty()
        && records.iter().all(|r| r.first() == Some(&b'{'))
        && comma_separated(payload, &records);
    is_batch.then_some(records)
}

/// True when one comma and only whitespace sits between each pair of
/// neighbouring `records`, each a subslice of `payload`.
///
/// The array framing reads two values with no comma between them as two
/// records, so a body missing one would split rather than stay whole.
fn comma_separated(payload: &[u8], records: &[&[u8]]) -> bool {
    let start = payload.as_ptr().addr();
    records.windows(2).all(|pair| {
        let gap = pair[0].as_ptr().addr() + pair[0].len() - start..pair[1].as_ptr().addr() - start;
        payload.get(gap).is_some_and(|gap| {
            gap.iter()
                .filter(|b| !b.is_ascii_whitespace())
                .eq(b",".iter())
        })
    })
}

/// The records of a unit that holds no item the framing could not read.
///
/// The framing decodes the values around a bad item, and splitting the unit
/// would leave the bad item's bytes behind, so a unit holding one stays whole.
fn well_formed(decoded: Decoded<'_>) -> Option<Vec<&[u8]>> {
    decoded.malformed.is_empty().then_some(decoded.records)
}

/// True when the payload carries a record boundary -- a closing brace meeting
/// the next record's opening brace with only whitespace between.
///
/// Inside one JSON value a closing brace is always followed by a comma, a
/// bracket or the end, so the shape occurs only between concatenated records or
/// inside a string; [`split_ndjson`] decides which.
#[must_use]
pub fn has_ndjson_boundary(payload: &[u8]) -> bool {
    // A raw newline is illegal inside a JSON string, so a compact single record
    // carries none and stops here without the scan below.
    if memchr::memchr(b'\n', payload).is_none() {
        return false;
    }

    let mut closed = false;
    for &b in payload {
        match b {
            b'}' => closed = true,
            b'{' if closed => return true,
            b if b.is_ascii_whitespace() => {}
            _ => closed = false,
        }
    }
    false
}

/// Split a batch of records carried as newline-separated JSON objects into the
/// raw bytes of each record, each a subslice of `payload`.
///
/// A producer may batch its output this way, as dfe-transform-elastic did, and
/// every stage below the split takes one message to be one record, so a
/// single-value parser meets the second object and the whole message is lost
/// (#184). Only a body that is two
/// or more objects with nothing but whitespace between them is a batch: one
/// object, a truncated tail, or a value that is not an object is left untouched
/// so the format check and the DLQ see exactly what arrived. Records are split
/// by brackets and quotes, so a malformed record is its own message and the
/// parse dead-letters it alone while the rest load.
pub fn split_ndjson(payload: &[u8]) -> Option<Vec<&[u8]>> {
    if !has_ndjson_boundary(payload) {
        return None;
    }
    let records = well_formed(JsonConcat.decode(payload, &DecodeLimits::UNBOUNDED).ok()?)?;
    (records.len() > 1 && records.iter().all(|r| r.first() == Some(&b'{'))).then_some(records)
}

/// Where one dead-lettered part lies in its message, and the records it holds.
pub(crate) struct Part {
    pub(crate) span: Range<usize>,
    pub(crate) records: usize,
}

/// Where to cut a batch into parts of at most `limit` bytes, between records.
///
/// `records` are subslices of `payload`, in order. For newline-separated
/// records the parts join back to `payload`. For an `array` each part spans its
/// records and the commas between them, with room left for the brackets. A
/// record longer than `limit` is a part of its own.
pub(crate) fn part_spans(
    payload: &[u8],
    records: &[&[u8]],
    array: bool,
    limit: usize,
) -> Vec<Part> {
    let start_of = |i: usize| records[i].as_ptr().addr() - payload.as_ptr().addr();
    let limit = if array {
        limit.saturating_sub(2)
    } else {
        limit
    };
    let mut spans = Vec::new();
    let mut from = if array && !records.is_empty() {
        start_of(0)
    } else {
        0
    };
    let mut to = from;
    let mut first = 0;
    for i in 0..records.len() {
        let end = if array {
            start_of(i) + records[i].len()
        } else if i + 1 < records.len() {
            start_of(i + 1)
        } else {
            payload.len()
        };
        if to > from && end - from > limit {
            spans.push(Part {
                span: from..to,
                records: i - first,
            });
            from = start_of(i);
            first = i;
        }
        to = end;
    }
    if to > from {
        spans.push(Part {
            span: from..to,
            records: records.len() - first,
        });
    }
    spans
}

/// Cut `bytes` at [`part_spans`], taking each part off the end, so the message
/// and its parts are never both held whole.
pub(crate) fn cut_parts(mut bytes: Vec<u8>, spans: &[Part], array: bool) -> Vec<Vec<u8>> {
    let mut parts: Vec<Vec<u8>> = spans
        .iter()
        .rev()
        .map(|Part { span, .. }| {
            let part = if array {
                let mut part = Vec::with_capacity(span.len() + 2);
                part.push(b'[');
                part.extend_from_slice(&bytes[span.clone()]);
                part.push(b']');
                bytes.truncate(span.start);
                part
            } else {
                bytes.split_off(span.start)
            };
            bytes.shrink_to_fit();
            part
        })
        .collect();
    parts.reverse();
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A refused payload's reason says why and where, never what it held.
    #[test]
    fn a_syntax_error_never_quotes_the_payload() {
        let cases: [(&[u8], usize); 4] = [
            (br#"{"password":"hunter2" "x":1}"#, 1),
            (b"{\"password\":\"hunter2\",\n\"c\":hunter2}", 2),
            (br#"{"password":"hunter2"#, 1),
            (br#"{"password":hunter2}"#, 1),
        ];
        for (payload, at) in cases {
            let error = parse_payload(payload).expect_err("not JSON");
            let reason = error.to_string();
            assert!(
                matches!(error, crate::Error::Json { line, .. } if line == at),
                "{reason}"
            );
            assert!(
                reason.contains(&format!("at line {at} column ")),
                "{reason}"
            );
            assert!(!reason.contains("unter"), "{reason}");
            assert!(!reason.contains('\n'), "{reason}");
        }
    }

    #[test]
    fn a_batch_cut_into_parts_keeps_every_record_in_parts_the_split_accepts() {
        let ndjson: &[u8] = b"{\"a\":1}\n\n{\"a\":2}\r\n{\"a\":3} {\"a\":4}\n";
        let array: &[u8] = br#" [{"a":1}, {"a":2},{"a":3},{"a":4}] "#;
        for limit in [1, 9, 12, 20, 1000] {
            for (payload, is_array) in [(ndjson, false), (array, true)] {
                let split = |bytes: &[u8]| -> Vec<Vec<u8>> {
                    let records = if is_array {
                        split_json_array(bytes)
                    } else {
                        split_ndjson(bytes)
                    };
                    records.map_or_else(
                        || vec![bytes.trim_ascii().to_vec()],
                        |records| records.into_iter().map(<[u8]>::to_vec).collect(),
                    )
                };
                let records = split(payload);
                let spans = part_spans(
                    payload,
                    &if is_array {
                        split_json_array(payload).unwrap()
                    } else {
                        split_ndjson(payload).unwrap()
                    },
                    is_array,
                    limit,
                );
                let counted: usize = spans.iter().map(|part| part.records).sum();
                assert_eq!(counted, records.len(), "limit {limit}");
                let parts = cut_parts(payload.to_vec(), &spans, is_array);
                for (part, span) in parts.iter().zip(&spans) {
                    assert_eq!(split(part).len(), span.records, "limit {limit}");
                }

                let read: Vec<Vec<u8>> = parts.iter().flat_map(|part| split(part)).collect();
                assert_eq!(read, records, "limit {limit}, array {is_array}");
                if !is_array {
                    assert_eq!(parts.concat(), payload, "limit {limit}");
                }
                for part in &parts {
                    assert!(
                        part.len() <= limit || split(part).len() == 1,
                        "a part of several records is over {limit}: {part:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_parse_json() {
        let payload = br#"{"event_category": "auth", "user_id": 123}"#;
        let value = parse_payload(payload).unwrap();

        assert_eq!(value["event_category"], "auth");
        assert_eq!(value["user_id"], 123);
    }

    #[test]
    fn test_parse_invalid() {
        let payload = b"not valid json";
        assert!(parse_payload(payload).is_err());
    }

    #[test]
    fn only_an_object_or_array_opens_a_json_document() {
        assert!(opens_json_document(br#"{"a": 1}"#));
        assert!(opens_json_document(b"[1]"));
        assert!(
            opens_json_document(b"  \n\t{\"a\": 1}"),
            "leading whitespace does not hide the object"
        );
        for refused in [
            b"".as_slice(),
            b"   \n\t  ",
            b"42",
            br#""text""#,
            b"null",
            b"\x00\x00\x02",
        ] {
            assert!(
                !opens_json_document(refused),
                "{refused:?} must not pass the JSON gate"
            );
        }
    }

    #[test]
    fn test_parse_invalid_json_returns_json_error() {
        let payload = b"{not valid";
        let err = parse_payload(payload).unwrap_err();
        match err {
            crate::Error::Json { .. } => {}
            other => panic!("Expected Json error, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_binary_bytes_is_not_json() {
        let err = parse_payload(b"\x00\x00\x02\x00").unwrap_err();
        assert!(matches!(err, crate::Error::NotJson { .. }), "got {err:?}");
        assert!(
            err.to_string()
                .contains("payload is not JSON, leading bytes 00 00 02 00"),
            "got: {err}"
        );
    }

    #[test]
    fn test_parse_empty_payload_errors() {
        let err = parse_payload(b"").unwrap_err();
        assert!(
            matches!(err, crate::Error::NotJson { .. }),
            "empty payload should fail the JSON gate, got {err:?}"
        );
    }

    #[test]
    fn test_parse_json_array_at_top_level() {
        // Top-level array
        let payload = br"[1, 2, 3]";
        let value = parse_payload(payload).unwrap();
        assert!(value.is_array());
        assert_eq!(value.as_array().unwrap().len(), 3);
    }

    // ---- batched-array split (#128) ----

    #[test]
    fn a_batch_array_splits_into_one_payload_per_element() {
        let payload = br#"[{"a": 1}, {"b": [2, 3]}, {"c": {"d": "e"}}]"#;
        let elements = split_json_array(payload).expect("an array of objects is a batch");

        assert_eq!(elements.len(), 3);
        assert_eq!(elements[0], br#"{"a": 1}"#.to_vec());
        assert_eq!(elements[1], br#"{"b": [2, 3]}"#.to_vec());
        assert_eq!(elements[2], br#"{"c": {"d": "e"}}"#.to_vec());
        for element in &elements {
            let value = parse_payload(element).expect("each element parses on its own");
            assert!(value.is_object(), "each element is a record, not an array");
        }
    }

    #[test]
    fn leading_whitespace_and_one_element_still_split() {
        let payload = b"  \n\t[{\"a\": 1}]  \n";
        let elements = split_json_array(payload).expect("whitespace does not hide the array");
        assert_eq!(elements, vec![br#"{"a": 1}"#.to_vec()]);
    }

    #[test]
    fn an_object_payload_is_not_a_batch() {
        assert!(split_json_array(br#"{"a": 1}"#).is_none());
        assert!(!opens_json_array(br#"{"a": 1}"#));
    }

    #[test]
    fn a_scalar_array_is_left_for_the_existing_path() {
        // Not a batch of records: splitting it would turn one DLQ entry into
        // three, so it goes through untouched.
        assert!(split_json_array(br"[1, 2, 3]").is_none());
        assert!(split_json_array(br#"["a", "b"]"#).is_none());
        assert!(split_json_array(br#"[{"a": 1}, 2]"#).is_none());
    }

    #[test]
    fn an_empty_array_is_left_for_the_existing_path() {
        // Splitting it to nothing would drop the message with no DLQ entry.
        assert!(split_json_array(br"[]").is_none());
        assert!(split_json_array(br"  [ ]  ").is_none());
    }

    #[test]
    fn a_truncated_or_trailing_body_is_left_untouched() {
        assert!(
            split_json_array(br#"[{"a": 1}, {"b":"#).is_none(),
            "a truncated array must still reach the format check and the DLQ"
        );
        for trailing in [
            br#"[{"a": 1}] junk"#.as_slice(),
            br#"[{"a":1}], {"b":2}]"#,
            br#"[{"a":1}]]"#,
            br#"[{"a":1},, {"b":2}]"#,
            br#"[{"a":1} {"b":2}]"#,
            br"[{}{]]",
            br#"[{"a":1}, junk, {"b":2}]"#,
        ] {
            assert!(
                split_json_array(trailing).is_none(),
                "bytes the framing can't read keep {} whole for the DLQ",
                String::from_utf8_lossy(trailing)
            );
        }
    }

    // ---- newline-separated records (#184) ----

    /// The shape dfe-transform-elastic put on `cisco-ios_load`: whole ECS
    /// records, one per line, in one Kafka message.
    const NDJSON_BATCH: &[u8] =
        br#"{"event":{"code":"IPACCESSLOGRP"},"source":{"ip":"192.168.100.197"}}
{"event":{"code":"IPACCESSLOGP"},"source":{"ip":"192.168.100.198"}}
{"event":{"code":"IPACCESSLOGDP"},"source":{"ip":"192.168.100.199"}}
"#;

    #[test]
    fn newline_separated_records_split_into_one_payload_each() {
        let elements = split_ndjson(NDJSON_BATCH).expect("three records is a batch");

        assert_eq!(
            elements.len(),
            3,
            "every record, not the first and not zero"
        );
        for element in &elements {
            let value = parse_payload(element).expect("each record parses on its own");
            assert!(
                value.is_object(),
                "each element is a record, not a fragment"
            );
        }
        assert_eq!(
            parse_payload(elements[2]).expect("third record")["event"]["code"],
            "IPACCESSLOGDP",
            "the last record survives the split as itself"
        );
    }

    #[test]
    fn the_whole_batch_is_what_a_single_value_parser_rejects() {
        // sonic-rs reads the first object and calls the second
        // one trailing characters, so all three records are lost at once.
        let err = parse_payload(NDJSON_BATCH)
            .expect_err("a single-value parser cannot read a batch")
            .to_string();
        assert!(
            err.contains("trailing characters"),
            "the split is what stops this reaching the parser, got: {err}"
        );
    }

    #[test]
    fn separator_whitespace_is_not_carried_into_a_record() {
        let elements = split_ndjson(b"  {\"a\": 1}\r\n\r\n  {\"b\": 2}  \n").expect("a batch");
        assert_eq!(
            elements,
            vec![br#"{"a": 1}"#.to_vec(), br#"{"b": 2}"#.to_vec()],
            "_raw and _json capture the record, never the separators around it"
        );
    }

    #[test]
    fn a_single_record_is_not_a_batch() {
        assert!(split_ndjson(br#"{"a": 1}"#).is_none());
        assert!(
            split_ndjson(b"{\n  \"a\": 1\n}\n").is_none(),
            "a pretty-printed record is one record"
        );
        assert!(!has_ndjson_boundary(br#"{"a": 1}"#));
    }

    #[test]
    fn a_batched_array_stays_with_the_array_split() {
        // Between array elements a closing brace meets a comma, so the array
        // never reads as a record boundary and keeps its own counters.
        assert!(!has_ndjson_boundary(b"[{\"a\": 1},\n{\"b\": 2}]"));
        assert!(split_ndjson(b"[{\"a\": 1},\n{\"b\": 2}]").is_none());
    }

    #[test]
    fn a_truncated_or_non_object_batch_is_left_untouched() {
        assert!(
            split_ndjson(b"{\"a\": 1}\n{\"b\":").is_none(),
            "a truncated tail must still reach the format check and the DLQ"
        );
        assert!(
            split_ndjson(b"{\"a\": 1}\n{\"b\": 2}\njunk").is_none(),
            "a body the stream stops short of is not a batch of records"
        );
        assert!(
            split_ndjson(b"{\"a\": 1}\njunk\n{\"b\": 2}").is_none(),
            "bytes between records keep the body whole for the DLQ"
        );
        assert!(
            split_ndjson(b"{\"a\": 1}\n[2]\n{\"b\": 3}").is_none(),
            "splitting a mixed body would turn one DLQ entry into three"
        );
    }

    #[test]
    fn a_malformed_record_is_split_out_on_its_own() {
        let elements = split_ndjson(b"{\"a\":1}\n{\"b\":tru}\n{\"c\":3}\n").expect("a batch");
        assert_eq!(
            elements,
            vec![
                br#"{"a":1}"#.to_vec(),
                br#"{"b":tru}"#.to_vec(),
                br#"{"c":3}"#.to_vec()
            ],
            "the bad record keeps its bytes for the DLQ and its neighbours load"
        );
    }

    #[test]
    fn a_brace_pair_inside_a_string_is_not_a_batch() {
        // The scan is string-unaware, so the stream parse is what decides.
        let payload = b"{\"msg\": \"}\n{\"}";
        assert!(has_ndjson_boundary(payload), "the cheap scan cannot tell");
        assert!(
            split_ndjson(payload).is_none(),
            "one value parsed means one record"
        );
    }
}
