// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! What a record takes in memory once it is parsed, counted before it is, and
//! what its row still takes after.
//!
//! A record is held to a share of the memory limit by what it costs parsed, not
//! by its length, and one past that share is refused before any parse.

use serde_json::{Map, Value};

use crate::payload::depth::MAX_PARSE_DEPTH;

const VALUE: u64 = size_of::<Value>() as u64;

/// One field in an object: its name, its value and the name's hash.
const FIELD: u64 = (size_of::<(String, Value)>() + size_of::<usize>()) as u64;

/// Copies of a record's bytes held at once: the message, the row's payload and
/// the insert body, or a long string the parse copies out.
const COPIES: u64 = 3;

/// The values an array's first allocation has room for.
const FIRST_VALUES: u64 = 4;

/// Bytes one record costs between the split and its insert, for a record with
/// no fields: the message, its row and the columns the loader fills itself.
/// Measured as resident memory, and a record's own fields come on top.
pub const RECORD: u64 = 1_300;

/// The most memory a byte of JSON costs.
const MAX_PER_BYTE: u64 = rounded(FIRST_VALUES * VALUE) / 2 + COPIES;

/// `bytes` with what the allocator's size classes add to a request, at most an
/// eighth here.
const fn rounded(bytes: u64) -> u64 {
    bytes + bytes / 8
}

/// Whether `payload` would take more than `limit` bytes of memory parsed.
///
/// A payload too short to reach `limit` whatever it holds is answered from its
/// length, which is every record under a few hundred KiB at the default limit.
/// Reads a payload already held to [`MAX_PARSE_DEPTH`].
#[inline]
#[must_use]
pub fn costs_more_than(payload: &[u8], limit: u64) -> bool {
    at_most(payload) > limit && parsed_cost(payload) > limit
}

/// The most memory `payload` could take parsed, from its length alone.
#[inline]
#[must_use]
pub fn at_most(payload: &[u8]) -> u64 {
    (payload.len() as u64).saturating_mul(MAX_PER_BYTE)
}

/// The memory `row` keeps until its insert.
#[inline]
#[must_use]
pub fn row_cost(row: &Map<String, Value>) -> u64 {
    RECORD + fields_cost(row)
}

/// The memory `rows` keep between them until their insert.
#[must_use]
pub fn rows_cost(rows: &[Map<String, Value>]) -> u64 {
    rows.iter().map(row_cost).sum()
}

/// The memory `value` takes beyond the slot it sits in.
fn value_cost(value: &Value) -> u64 {
    match value {
        Value::String(text) => text.len() as u64,
        Value::Array(values) if !values.is_empty() => {
            Container::holding(false, values.len()).cost()
                + values.iter().map(value_cost).sum::<u64>()
        }
        Value::Object(fields) => fields_cost(fields),
        _ => 0,
    }
}

/// The memory `fields` take, with their names.
fn fields_cost(fields: &Map<String, Value>) -> u64 {
    if fields.is_empty() {
        return 0;
    }
    Container::holding(true, fields.len()).cost()
        + fields
            .iter()
            .map(|(name, value)| name.len() as u64 + value_cost(value))
            .sum::<u64>()
}

/// The reason a record refused for its cost carries into the DLQ.
#[must_use]
pub fn too_costly_reason(limit: u64) -> String {
    format!("payload would take more than the {limit} bytes of memory one record may")
}

/// An object or an array the scan is inside.
#[derive(Clone, Copy, Default)]
struct Container {
    object: bool,
    commas: u64,
}

impl Container {
    /// One holding `values`, which is at least 1.
    const fn holding(object: bool, values: usize) -> Self {
        Self {
            object,
            commas: values as u64 - 1,
        }
    }

    /// The memory its values take, given it holds any.
    const fn cost(self) -> u64 {
        let held = self.commas + 1;
        if self.object {
            // The hash table's buckets double, and the fields grow with the
            // seven eighths of them it fills.
            let (buckets, fields) = match held {
                0..=3 => (4, 3),
                4..=7 => (8, 7),
                _ => {
                    let buckets = (held * 8 / 7 + 1).next_power_of_two();
                    (buckets, buckets / 8 * 7)
                }
            };
            // An index and a control byte a bucket, and one control group over.
            rounded(fields * FIELD) + rounded(buckets * 9 + 16)
        } else {
            let values = held.next_power_of_two();
            let values = if values < FIRST_VALUES {
                FIRST_VALUES
            } else {
                values
            };
            rounded(values * VALUE)
        }
    }
}

/// The memory `payload` takes parsed into a [`Value`], with the copies of its
/// bytes held beside that. Validates nothing, and reads a container left open
/// at the end as closed there.
fn parsed_cost(payload: &[u8]) -> u64 {
    let mut open = [Container::default(); MAX_PARSE_DEPTH + 1];
    let mut depth = 0;
    let mut cost = payload.len() as u64 * COPIES;
    // The last byte outside a string and not whitespace, which tells an empty
    // container from one holding a value.
    let mut last = 0;
    let mut at = 0;
    while let Some(&byte) = payload.get(at) {
        at += 1;
        match byte {
            b'"' => at = past_string(payload, at),
            b',' => open[depth].commas += 1,
            b'{' | b'[' => {
                depth = (depth + 1).min(MAX_PARSE_DEPTH);
                open[depth] = Container {
                    object: byte == b'{',
                    commas: 0,
                };
            }
            b'}' | b']' => {
                if !matches!(last, b'{' | b'[') {
                    cost += open[depth].cost();
                }
                depth = depth.saturating_sub(1);
            }
            b' ' | b'\n' | b'\r' | b'\t' => continue,
            _ => {}
        }
        last = byte;
    }
    let left: u64 = open[1..=depth].iter().map(|c| c.cost()).sum();
    cost + left
}

/// The index past the string that opened before `at`, or the payload's end.
fn past_string(payload: &[u8], mut at: usize) -> usize {
    while let Some(found) = memchr::memchr2(b'"', b'\\', &payload[at.min(payload.len())..]) {
        at += found;
        if payload[at] == b'"' {
            return at + 1;
        }
        at += 2;
    }
    payload.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An array under one field holding `item` `n` times.
    fn list(item: &str, n: usize) -> String {
        format!(r#"{{"f":[{}]}}"#, vec![item; n].join(","))
    }

    /// Bytes an item measured live on the release build's allocator, `Value`
    /// at 72 bytes, 1,048,577 to a list so its array has just doubled.
    #[test]
    fn the_cost_covers_what_a_parse_was_measured_to_take() {
        const ITEMS: usize = 1_048_577;
        assert_eq!((VALUE, FIELD), (72, 104), "measure the figures below again");
        for (item, measured) in [
            ("1", 144),
            ("[]", 144),
            ("{}", 144),
            (r#""a""#, 152),
            ("[1]", 464),
            (r#"{"a":1}"#, 536),
            ("[1,1,1,1,1]", 784),
            (r#"{"a":1,"b":1,"c":1,"d":1,"e":1}"#, 1048),
        ] {
            let per_item = parsed_cost(list(item, ITEMS).as_bytes()) / ITEMS as u64;
            assert!(per_item >= measured, "{item}: {per_item} under {measured}");
            assert!(
                per_item <= measured * 5 / 4 + COPIES * (item.len() as u64 + 1),
                "{item}: {per_item} is far over {measured}"
            );
        }
        let keys: Vec<String> = (0..917_505).map(|n| format!(r#""{n:x}":1"#)).collect();
        let per_key = parsed_cost(format!("{{{}}}", keys.join(",")).as_bytes()) / 917_505;
        assert!((237..300).contains(&per_key), "{per_key}");
    }

    #[test]
    fn a_long_string_costs_its_copies() {
        // Brackets, commas and escaped quotes in a string are text.
        let text = r#"[{,\"}],\\"#.repeat(100_000);
        let payload = format!(r#"{{"message":"{text}"}}"#);
        let one_field = parsed_cost(br#"{"message":""}"#);
        let cost = parsed_cost(payload.as_bytes());
        assert_eq!(cost - one_field, text.len() as u64 * COPIES);
    }

    #[test]
    fn whitespace_changes_only_the_bytes_counted() {
        for (compact, spaced) in [
            (r#"{"a":[],"b":{}}"#, "{ \"a\" : [ \n] , \"b\" : {\t} }"),
            (r#"{"a":[1,2]}"#, "{\r\n\"a\": [ 1 , 2 ]\r\n}"),
        ] {
            let tree = |text: &str| parsed_cost(text.as_bytes()) - text.len() as u64 * COPIES;
            assert_eq!(tree(compact), tree(spaced), "{compact}");
        }
    }

    /// What a row keeps is what its parse was counted at, less the bytes, with
    /// its names and what every record costs.
    #[test]
    fn a_row_costs_what_its_parsed_values_do() {
        for text in [
            r#"{"a":[[1],[2,3],[],{}],"b":{"c":1,"d":[1,2,3,4,5]}}"#,
            r#"{"a":1,"b":null,"c":true}"#,
        ] {
            let row: Map<String, Value> = serde_json::from_str(text).expect("an object");
            // Each name is one letter, and the nested object has two.
            let names = row.len() as u64 + if text.contains("[[") { 2 } else { 0 };
            assert_eq!(
                row_cost(&row) - RECORD - names,
                parsed_cost(text.as_bytes()) - text.len() as u64 * COPIES,
                "{text}"
            );
        }
        let row = |text: &str| serde_json::from_str(text).expect("an object");
        assert_eq!(row_cost(&row("{}")), RECORD);
        let (long, short) = (r#"{"message":"twelve bytes"}"#, r#"{"m":""}"#);
        assert_eq!(row_cost(&row(long)) - row_cost(&row(short)), 12 + 6);
    }

    /// No shape costs more a byte than the length test allows for.
    #[test]
    fn a_payload_let_through_on_its_length_is_under_the_limit() {
        let nested = |open: &str, close: &str| {
            format!(
                "{}1{}",
                open.repeat(MAX_PARSE_DEPTH - 2),
                close.repeat(MAX_PARSE_DEPTH - 2)
            )
        };
        for item in [
            "1".to_string(),
            "[1]".to_string(),
            r#"{"":1}"#.to_string(),
            "[1,1,1,1,1]".to_string(),
            nested("[", "]"),
            nested(r#"{"":"#, "}"),
        ] {
            let payload = list(&item, 10_000);
            let most = payload.len() as u64 * MAX_PER_BYTE;
            assert!(parsed_cost(payload.as_bytes()) <= most, "{item}");
        }
    }

    #[test]
    fn a_record_is_refused_past_its_limit_and_not_at_it() {
        let payload = list("[1]", 1000);
        let cost = parsed_cost(payload.as_bytes());
        assert!(!costs_more_than(payload.as_bytes(), cost));
        assert!(costs_more_than(payload.as_bytes(), cost - 1));
    }

    #[test]
    fn a_malformed_payload_gets_an_answer() {
        for payload in [
            "",
            "}}}]",
            "[1,2",
            r#"{"a"#,
            r#"{"a\"#,
            ",,,",
            "\"",
            &"[".repeat(200),
        ] {
            let _ = parsed_cost(payload.as_bytes());
        }
        // Left open, the array still costs what its values do.
        assert!(parsed_cost(b"[1,2,3") >= FIRST_VALUES * VALUE);
    }
}
