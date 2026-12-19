// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! JSON flattening (nested objects → dot notation)
//!
//! Converts nested JSON objects like:
//!   {"tags": {"category": "auth"}}
//! To flattened form:
//!   {"tags.category": "auth"}
//!
//! Arrays become their JSON text. [`flatten_value_owned`] takes ownership, so
//! top-level keys and leaf values move rather than clone.

use serde_json::{Map, Value};

/// Flatten a nested JSON value into a flat map, taking ownership to avoid clones.
///
/// This is the preferred method in the hot path when you already own the Value.
/// Arrays are converted to JSON string representation.
#[inline]
pub fn flatten_value_owned(value: Value) -> Map<String, Value> {
    let mut result = Map::new();
    // Estimate depth of 4 with average key length of 16 chars
    let mut prefix_buf = String::with_capacity(64);
    flatten_recursive_owned_buffered(value, &mut prefix_buf, &mut result);
    result
}

/// Optimized owned version using a reusable prefix buffer
///
/// Reduces allocations by reusing a single String buffer for building prefixes.
/// The buffer is extended and truncated instead of creating new Strings.
/// For top-level fields (depth 0), takes ownership of key directly without cloning.
fn flatten_recursive_owned_buffered(
    value: Value,
    prefix_buf: &mut String,
    result: &mut Map<String, Value>,
) {
    match value {
        Value::Object(map) => {
            let base_len = prefix_buf.len();
            let is_top_level = base_len == 0;

            for (key, val) in map {
                // Check if this is a leaf value we can optimize
                let is_leaf = !matches!(val, Value::Object(_));

                if is_top_level && is_leaf {
                    // Top-level leaf: use key directly without building prefix (zero copy)
                    match val {
                        Value::Array(arr) => {
                            result.insert(
                                key,
                                Value::String(serde_json::to_string(&arr).unwrap_or_default()),
                            );
                        }
                        _ => {
                            result.insert(key, val);
                        }
                    }
                } else {
                    // Build key in buffer for recursion
                    if base_len > 0 {
                        prefix_buf.push('.');
                    }
                    prefix_buf.push_str(&key);

                    flatten_recursive_owned_buffered(val, prefix_buf, result);

                    // Restore buffer to original length for next iteration
                    prefix_buf.truncate(base_len);
                }
            }
        }
        Value::Array(arr) => {
            // Convert arrays to JSON string representation
            // Must clone prefix since we may need it for sibling keys
            let key = prefix_buf.clone();
            result.insert(
                key,
                Value::String(serde_json::to_string(&arr).unwrap_or_default()),
            );
        }
        _ => {
            // Leaf value - must clone prefix since we may need it for sibling keys
            let key = prefix_buf.clone();
            result.insert(key, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn flat(value: Value) -> Value {
        Value::Object(flatten_value_owned(value))
    }

    #[test]
    fn test_flatten_simple() {
        assert_eq!(flat(json!({"key": "value"}))["key"], "value");
    }

    #[test]
    fn test_flatten_nested() {
        let parsed = flat(json!({"tags": {"category": "auth", "level": "info"}}));
        assert_eq!(parsed["tags.category"], "auth");
        assert_eq!(parsed["tags.level"], "info");
    }

    #[test]
    fn test_flatten_deeply_nested() {
        assert_eq!(flat(json!({"a": {"b": {"c": "deep"}}}))["a.b.c"], "deep");
    }

    #[test]
    fn test_flatten_array() {
        // Arrays become JSON strings, at the top level and nested.
        let parsed = flat(json!({"items": [1, 2, 3], "n": {"list": [4, 5]}}));
        assert_eq!(parsed["items"], "[1,2,3]");
        assert_eq!(parsed["n.list"], "[4,5]");
    }

    #[test]
    fn test_flatten_mixed() {
        let parsed = flat(json!({"event": "login", "user": {"id": 123, "name": "test"}}));
        assert_eq!(parsed["event"], "login");
        assert_eq!(parsed["user.id"], 123);
        assert_eq!(parsed["user.name"], "test");
    }

    #[test]
    fn test_flatten_preserves_types() {
        let parsed = flat(json!({"str": "text", "num": 42, "bool": true, "null": null}));
        assert_eq!(parsed["str"], "text");
        assert_eq!(parsed["num"], 42);
        assert_eq!(parsed["bool"], true);
        assert_eq!(parsed["null"], Value::Null);
    }
}
