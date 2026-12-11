// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Common-header keys a record must carry at most once.
//!
//! JSON readers disagree on which of two repeated keys wins, and ClickHouse
//! refuses the row under `full` capture. A record naming its tenant or source
//! twice is refused before any stage reads it, so no reader gets to pick.

use std::sync::LazyLock;

use memchr::memmem::Finder;
use scalo::grippo::json::read_keys;

/// The header keys a record may carry once, as they decode.
const HEADER_KEYS: [&str; 2] = ["_org_id", "_source"];

/// Each header key as it appears quoted in the raw bytes.
static QUOTED: LazyLock<[Finder<'static>; 2]> =
    LazyLock::new(|| [Finder::new(b"\"_org_id\""), Finder::new(b"\"_source\"")]);

/// The first header key the record's top-level object repeats, in record
/// order, once escapes are decoded. A record whose top level doesn't read as
/// one JSON object has none.
///
/// A record with no `\` byte and at most one quoted spelling of each key is
/// answered without scanning it.
#[must_use]
pub fn duplicated_header_key(payload: &[u8]) -> Option<&'static str> {
    let escaped = memchr::memchr(b'\\', payload).is_some();
    if !escaped && QUOTED.iter().all(|f| f.find_iter(payload).nth(1).is_none()) {
        return None;
    }
    read_keys(payload, |members| {
        let mut seen = [false; HEADER_KEYS.len()];
        members.iter().find_map(|member| {
            let name = member.name();
            let k = HEADER_KEYS.iter().position(|key| *key == name)?;
            std::mem::replace(&mut seen[k], true).then_some(HEADER_KEYS[k])
        })
    })
    .ok()
    .flatten()
}

/// The reason a record refused for a repeated header key carries into the DLQ.
#[must_use]
pub fn duplicate_header_reason(key: &str) -> String {
    format!("payload carries the {key} header key more than once")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_tenant_or_source_is_found() {
        for (payload, key) in [
            (br#"{"_org_id":"a","_org_id":"b"}"#.as_slice(), "_org_id"),
            (br#"{"_org_id":"a","\u005forg_id":"b"}"#, "_org_id"),
            (br#"{"\u005f\u006frg_id":"a","_org_id":"b"}"#, "_org_id"),
            (br#"{"_source":"x","n":1,"_source":"y"}"#, "_source"),
            (
                br#"{"_source":1,"_org_id":1,"_source":2,"_org_id":2}"#,
                "_source",
            ),
            (
                br#"{"_org_id":1,"_source":1,"_source":2,"_org_id":2}"#,
                "_source",
            ),
            (
                br#"{"_source":1,"_org_id":1,"_org_id":2,"_source":2}"#,
                "_org_id",
            ),
            (b"\r\n{\"_org_id\" :\t1 ,\n\"_org_id\":2}\n", "_org_id"),
            (br#" {"_source":"x","\u005fsource":null}"#, "_source"),
        ] {
            assert_eq!(
                duplicated_header_key(payload),
                Some(key),
                "{}",
                String::from_utf8_lossy(payload)
            );
        }
    }

    #[test]
    fn one_of_each_is_not_a_duplicate() {
        for payload in [
            br#"{"_org_id":"a","_source":"x"}"#.as_slice(),
            br#"{"\u005forg_id":"a"}"#,
            br#"{"msg":"C:\\temp\\x","_org_id":"a"}"#,
            br#"{"_org_id":"a","note":"\"_org_id\" again"}"#,
            br#"{"field":"_org_id","_org_id":"a"}"#,
            br#"{"a":{"_org_id":1},"b":{"_org_id":2},"_org_id":3}"#,
            br#"{"a":[{"_source":1},{"_source":2}],"_source":"x"}"#,
            br#"["_org_id","_org_id"]"#,
            br#"{"_org_id":"a"}{"_org_id":"b"}"#,
            br#"{"_org_id":"unterminated"#,
            b"",
        ] {
            assert_eq!(
                duplicated_header_key(payload),
                None,
                "{}",
                String::from_utf8_lossy(payload)
            );
        }
    }

    /// The record parse refuses each of these, so they reach the DLQ as
    /// malformed JSON rather than as a repeated key.
    #[test]
    fn a_record_that_does_not_read_as_one_object_has_none() {
        for payload in [
            br#"{"_org_id":1,"_org_id":2} x"#.as_slice(),
            br#"{"_org_id":1,"_org_id":2,"#,
            br#"{"\x41":1,"_org_id":1,"_org_id":2}"#,
            br#"{"\ud800":1,"_org_id":1,"_org_id":2}"#,
            b"\x0c{\"_org_id\":1,\"_org_id\":2}",
            b"{\"_org_id\":1,\"\xff\":0,\"_org_id\":2}",
        ] {
            assert_eq!(
                duplicated_header_key(payload),
                None,
                "{}",
                String::from_utf8_lossy(payload)
            );
        }
    }

    #[test]
    fn an_escape_in_a_value_does_not_hide_a_repeated_key() {
        let payload = br#"{"_org_id":"a\"b","msg":"\\","_org_id":"c"}"#;
        assert_eq!(duplicated_header_key(payload), Some("_org_id"));
    }

    #[test]
    fn the_reason_names_the_key() {
        assert_eq!(
            duplicate_header_reason("_org_id"),
            "payload carries the _org_id header key more than once"
        );
    }
}
