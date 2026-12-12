// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! The batch splits held against their old code.
//!
//! The NDJSON split reads through scalo's framing, and the array split keeps
//! bytes after its closing bracket whole. Both agree with the old split on
//! every body serde_json reads. On any other body, a split keeps every byte
//! but whitespace, so no record is lost.

use dfe_loader::payload::{split_json_array, split_ndjson};
use proptest::prelude::*;
use serde_json::Value;

/// The pre-swap code, kept only to compare against.
mod oracle {
    pub fn split_json_array(payload: &[u8]) -> Option<Vec<Vec<u8>>> {
        if !dfe_loader::payload::opens_json_array(payload) {
            return None;
        }
        if payload.iter().rfind(|b| !b.is_ascii_whitespace()) != Some(&b']') {
            return None;
        }
        if !dfe_loader::payload::depth::json_depth_within(
            payload,
            dfe_loader::payload::depth::MAX_BATCH_DEPTH,
        ) {
            return None;
        }
        let mut elements: Vec<Vec<u8>> = Vec::new();
        for item in sonic_rs::to_array_iter(payload) {
            let raw = item.ok()?;
            let bytes = raw.as_raw_str().as_bytes();
            if bytes.first() != Some(&b'{') {
                return None;
            }
            elements.push(bytes.to_vec());
        }
        if elements.is_empty() {
            return None;
        }
        Some(elements)
    }

    pub fn split_ndjson(payload: &[u8]) -> Option<Vec<Vec<u8>>> {
        if !dfe_loader::payload::has_ndjson_boundary(payload) {
            return None;
        }
        let mut elements: Vec<Vec<u8>> = Vec::new();
        let mut consumed = 0usize;
        let mut stream =
            serde_json::Deserializer::from_slice(payload).into_iter::<serde::de::IgnoredAny>();
        while let Some(item) = stream.next() {
            item.ok()?;
            let end = stream.byte_offset();
            let record = payload.get(consumed..end)?.trim_ascii();
            if record.first() != Some(&b'{') {
                return None;
            }
            elements.push(record.to_vec());
            consumed = end;
        }
        if payload[consumed..].iter().any(|b| !b.is_ascii_whitespace()) {
            return None;
        }
        (elements.len() > 1).then_some(elements)
    }
}

/// Cases per generated property.
const CASES: u32 = 8192;

/// Whether serde_json reads the bytes as one JSON value, UTF-8 checked.
fn is_json(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(|text| serde_json::from_str::<Value>(text).is_ok())
}

/// The bytes with every ASCII whitespace byte removed.
fn squeezed(bytes: &[u8]) -> Vec<u8> {
    bytes
        .iter()
        .copied()
        .filter(|b| !b.is_ascii_whitespace())
        .collect()
}

fn key() -> impl Strategy<Value = &'static str> {
    prop::sample::select(vec!["_org_id", "_source", "a", "b", "tags", "x.y"])
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        (-1e6f64..1e6).prop_map(Value::from),
        "[a-z_\"\\\\{}\\[\\]\u{e9}\n ]{0,8}".prop_map(Value::from),
    ];
    leaf.prop_recursive(3, 16, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..3).prop_map(Value::from),
            prop::collection::vec((key(), inner), 0..4).prop_map(|kv| {
                Value::Object(kv.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
            }),
        ]
    })
}

/// An object written member by member, so keys repeat and some are escaped.
fn record() -> impl Strategy<Value = Vec<u8>> {
    let member =
        (key(), any::<bool>(), json_value(), any::<bool>()).prop_map(|(k, escape, v, pretty)| {
            let k = if escape {
                k.replacen('_', "\\u005f", 1)
            } else {
                k.to_string()
            };
            let v = if pretty {
                serde_json::to_string_pretty(&v).unwrap()
            } else {
                v.to_string()
            };
            format!("\"{k}\":{v}")
        });
    prop::collection::vec(member, 0..5)
        .prop_map(|members| format!("{{{}}}", members.join(",")).into_bytes())
}

/// A record cut short, a byte added or removed, or bytes left after it.
fn damaged() -> impl Strategy<Value = Vec<u8>> {
    let edit = (
        0..4u8,
        any::<prop::sample::Index>(),
        prop::sample::select(b"{}[]\",:\\ \n0atn-".to_vec()),
    );
    (record(), prop::collection::vec(edit, 1..3)).prop_map(|(mut r, edits)| {
        for (op, at, byte) in edits {
            if r.is_empty() {
                break;
            }
            let i = at.index(r.len());
            match op {
                0 => r.truncate(i),
                1 => r.insert(i, byte),
                2 => r.push(byte),
                _ => {
                    r.remove(i);
                }
            }
        }
        r
    })
}

fn any_record() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![record(), damaged()]
}

fn joined(parts: &[Vec<u8>], open: &str, sep: &str, close: &str) -> Vec<u8> {
    let parts: Vec<String> = parts
        .iter()
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect();
    format!("{open}{}{close}", parts.join(sep)).into_bytes()
}

// ---- batch splits ----

/// The split cases of the loader's own tests, and the two that dropped records.
const ARRAY_BODIES: &[&[u8]] = &[
    br#"[{"a": 1}, {"b": [2, 3]}, {"c": {"d": "e"}}]"#,
    b"  \n\t[{\"a\": 1}]  \n",
    br#"{"a": 1}"#,
    br"[1, 2, 3]",
    br#"["a", "b"]"#,
    br#"[{"a": 1}, 2]"#,
    br"[]",
    br"  [ ]  ",
    br#"[{"a": 1}, {"b":"#,
    br#"[{"a": 1}] junk"#,
    br#"[{"a":1}], {"b":2}]"#,
    br#"[{"a":1}]]"#,
    b"[{\"a\": 1},\n{\"b\": 2}]",
];

const NDJSON_BODIES: &[&[u8]] = &[
    b"{\"event\":{\"code\":\"A\"}}\n{\"event\":{\"code\":\"B\"}}\n{\"event\":{\"code\":\"C\"}}\n",
    b"  {\"a\": 1}\r\n\r\n  {\"b\": 2}  \n",
    br#"{"a": 1}"#,
    b"{\n  \"a\": 1\n}\n",
    b"[{\"a\": 1},\n{\"b\": 2}]",
    b"{\"a\": 1}\n{\"b\":",
    b"{\"a\": 1}\n{\"b\": 2}\njunk",
    b"{\"a\": 1}\n[2]\n{\"b\": 3}",
    b"{\"msg\": \"}\n{\"}",
    b"{\"a\":1}\n{\"b\":tru}\n{\"c\":3}\n",
];

/// On a body serde_json reads, both splits give the same records. On any
/// other, grippo's split, when it makes one, keeps every byte but whitespace,
/// in order, so a record is never lost: a broken one reaches the DLQ alone.
fn splits_agree(
    body: &[u8],
    old: Option<Vec<Vec<u8>>>,
    new: Option<Vec<Vec<u8>>>,
    framed: impl Fn(&[Vec<u8>]) -> Vec<u8>,
    whole_json: bool,
) -> Result<(), TestCaseError> {
    let text = String::from_utf8_lossy(body);
    if whole_json {
        prop_assert_eq!(&new, &old, "{}", text);
    }
    if let Some(records) = &new {
        prop_assert_eq!(squeezed(&framed(records)), squeezed(body), "{}", text);
    }
    Ok(())
}

/// Whether serde_json reads every value in a body of values back to back.
fn is_json_stream(body: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(body) else {
        return false;
    };
    let mut stream = serde_json::Deserializer::from_str(text).into_iter::<Value>();
    let mut values = 0;
    for item in stream.by_ref() {
        if item.is_err() {
            return false;
        }
        values += 1;
    }
    values > 0
}

/// The production split's subslices as owned records, the oracle's shape.
fn owned(records: Vec<&[u8]>) -> Vec<Vec<u8>> {
    records.into_iter().map(<[u8]>::to_vec).collect()
}

fn array_split_agrees(body: &[u8]) -> Result<(), TestCaseError> {
    splits_agree(
        body,
        oracle::split_json_array(body),
        split_json_array(body).map(owned),
        |r| joined(r, "[", ",", "]"),
        is_json(body),
    )
}

fn ndjson_split_agrees(body: &[u8]) -> Result<(), TestCaseError> {
    splits_agree(
        body,
        oracle::split_ndjson(body),
        split_ndjson(body).map(owned),
        |r| joined(r, "", "\n", ""),
        is_json_stream(body),
    )
}

#[test]
fn splits_agree_on_the_loaders_cases() {
    for body in ARRAY_BODIES {
        array_split_agrees(body).unwrap();
    }
    for body in NDJSON_BODIES {
        ndjson_split_agrees(body).unwrap();
    }
}

#[test]
fn bytes_after_the_closing_bracket_keep_the_body_whole() {
    for body in [br#"[{"a":1}], {"b":2}]"#.as_slice(), br#"[{"a":1}]]"#] {
        assert_eq!(
            oracle::split_json_array(body),
            Some(vec![br#"{"a":1}"#.to_vec()]),
            "the pre-swap split kept the first record and dropped the rest"
        );
        assert_eq!(split_json_array(body), None, "dead-lettered whole");
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(CASES))]

    #[test]
    fn array_splits_agree_on_generated_bodies(
        elements in prop::collection::vec(prop_oneof![4 => any_record(), 1 => Just(b"1".to_vec())], 0..4),
        tail in prop::sample::select(vec!["", " ", "]", ", {}]", "x"]),
    ) {
        let mut body = joined(&elements, "[", ", ", "]");
        body.extend_from_slice(tail.as_bytes());
        array_split_agrees(&body)?;
    }

    #[test]
    fn ndjson_splits_agree_on_generated_bodies(
        records in prop::collection::vec(prop_oneof![3 => record(), 1 => damaged()], 1..4),
    ) {
        ndjson_split_agrees(&joined(&records, "", "\n", "\n"))?;
    }
}
