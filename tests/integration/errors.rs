// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Error Handling Integration Tests
//!
//! Tests for error conditions, edge cases, and recovery scenarios

use serde_json::json;

use dfe_loader::buffer::BufferManager;
use dfe_loader::config::{BufferConfig, DlqConfig, RoutingConfig};
use dfe_loader::payload::parse_payload;
use dfe_loader::routing::{RouteResult, Router};
use dfe_loader::transform::Transformer;

use crate::common::clickhouse_client::ClickHouseTestExt;

#[test]
fn test_error_invalid_json() {
    let invalid_payloads = vec![
        b"not json at all".as_slice(),
        b"{incomplete".as_slice(),
        b"[1, 2, 3".as_slice(),
        b"{'single': 'quotes'}".as_slice(),
        b"".as_slice(),
        b"null".as_slice(),
    ];

    for payload in invalid_payloads {
        assert!(
            parse_payload(payload).is_err(),
            "{:?} must be refused, not loaded",
            String::from_utf8_lossy(payload)
        );
    }
}

#[test]
fn test_error_missing_routing_fields() {
    let routing_config = RoutingConfig {
        table_fields: vec!["category".to_string()],
        default_db: String::new(),
        default_table: String::new(),
        org_routes: vec![],
        source_to_table: Default::default(),
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let router = Router::new(&routing_config);

    let msg = json!({
        "id": 1,
        "data": "test",
        "other_field": "value"
    });

    let result = router.route_value_on_topic(&msg, "").0;
    assert!(
        matches!(&result, RouteResult::Dlq(reason) if reason == "empty_db_or_table"),
        "{result:?}"
    );
}

#[test]
fn test_error_null_routing_fields() {
    let routing_config = RoutingConfig {
        table_fields: vec!["category".to_string()],
        default_db: "default".to_string(),
        default_table: "common".to_string(),
        org_routes: vec![],
        source_to_table: Default::default(),
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let router = Router::new(&routing_config);

    let msg = json!({
        "org_id": null,
        "category": null,
        "data": "test"
    });

    let result = router.route_value_on_topic(&msg, "").0;
    assert!(
        matches!(&result, RouteResult::Table(t) if t == "default.common"),
        "{result:?}"
    );
}

#[test]
fn test_error_non_string_routing_fields() {
    let routing_config = RoutingConfig {
        table_fields: vec!["category".to_string()],
        default_db: "default".to_string(),
        default_table: "common".to_string(),
        org_routes: vec![],
        source_to_table: Default::default(),
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let router = Router::new(&routing_config);

    let msg = json!({
        "org_id": 12345,
        "category": 67890,
        "data": "test"
    });

    let result = router.route_value_on_topic(&msg, "").0;
    assert!(
        matches!(&result, RouteResult::Table(t) if t == "default.common"),
        "{result:?}"
    );
}

#[test]
fn test_error_deeply_nested_json() {
    let transformer = Transformer::default();

    let mut nested = json!({"leaf": "value"});
    for i in 0..10 {
        nested = json!({ format!("level_{}", i): nested });
    }

    let result = transformer.transform_with_raw(nested, None, None);
    assert!(result.is_ok());

    let output = result.unwrap();
    eprintln!(
        "✓ Deep nesting handled, keys: {:?}",
        output.data.keys().collect::<Vec<_>>()
    );
}

#[test]
fn test_error_array_in_value() {
    let transformer = Transformer::default();

    let msg = json!({
        "id": 1,
        "tags": ["tag1", "tag2", "tag3"],
        "nested": {
            "items": [1, 2, 3]
        }
    });

    let result = transformer.transform_with_raw(msg, None, None);
    assert!(result.is_ok());

    let output = result.unwrap();
    eprintln!("✓ Arrays handled: {:?}", output.data);
}

#[test]
fn test_error_special_characters_in_keys() {
    let transformer = Transformer::default();

    let msg = json!({
        "normal_key": "value",
        "key-with-dash": "value",
        "key.with.dots": "value",
        "key with spaces": "value",
        "key/with/slashes": "value"
    });

    let result = transformer.transform_with_raw(msg, None, None);
    assert!(result.is_ok());

    let output = result.unwrap();
    eprintln!(
        "✓ Special characters in keys: {:?}",
        output.data.keys().collect::<Vec<_>>()
    );
}

#[test]
fn test_error_empty_buffer_flush() {
    let mut buffer_manager = BufferManager::new(&BufferConfig {
        flush_rows: 100,
        flush_bytes: 102400,
        flush_age_secs: 60,
    });

    let batches = buffer_manager.get_ready_for_flush();
    assert!(batches.is_empty());

    let batches = buffer_manager.flush_all();
    assert!(batches.is_empty());

    eprintln!("✓ Empty buffer flush handled");
}

#[test]
fn test_error_inconsistent_schema_in_batch() {
    let mut buffer_manager = BufferManager::new(&BufferConfig {
        flush_rows: 10,
        flush_bytes: 102400,
        flush_age_secs: 60,
    });

    let messages = vec![
        json!({"id": 1, "name": "alice"}),
        json!({"id": 2, "age": 30}),
        json!({"id": 3, "name": "bob", "extra": true}),
    ];

    for msg in messages {
        buffer_manager.push("test.events", msg.as_object().unwrap().clone(), None, None);
    }

    let batches = buffer_manager.flush_all();
    assert_eq!(batches.len(), 1);

    assert_eq!(batches[0].rows.len(), 3);
}

#[tokio::test]
async fn test_error_invalid_clickhouse_host() {
    use dfe_loader::clickhouse::{ClickHouseConfig, ClickHouseQueryClient};

    let ch_config = ClickHouseConfig {
        hosts: vec!["invalid-host-12345.example.com:8123".to_string()],
        database: "default".to_string(),
        username: "default".to_string(),
        password: Default::default(),
        ..Default::default()
    };

    let client = ClickHouseQueryClient::new(&ch_config);
    assert!(
        client.is_ok(),
        "Client creation should succeed (lazy connect)"
    );

    // Health check should fail
    let result = client.unwrap().health_check().await;
    assert!(result.is_err());
    eprintln!("✓ Invalid host error: {:?}", result.err().unwrap());
}

#[test]
fn test_edge_unicode_in_data() {
    let transformer = Transformer::default();

    let msg = json!({
        "日本語キー": "日本語値",
        "emoji": "Hello 👋 World 🌍",
        "chinese": "中文测试",
        "arabic": "مرحبا بالعالم",
        "mixed": "ASCII and 中文 and 🎉"
    });

    let result = transformer.transform_with_raw(msg, None, None);
    assert!(result.is_ok());

    let output = result.unwrap();
    eprintln!(
        "✓ Unicode handled: {:?}",
        output.data.keys().collect::<Vec<_>>()
    );
}

#[test]
fn test_edge_very_long_strings() {
    let transformer = Transformer::default();

    let long_string = "x".repeat(100_000);

    let msg = json!({
        "id": 1,
        "long_data": long_string
    });

    let result = transformer.transform_with_raw(msg, None, None);
    assert!(result.is_ok());

    let output = result.unwrap();
    let data_len = output
        .data
        .get("long_data")
        .map_or(0, |v| v.as_str().map_or(0, str::len));

    assert_eq!(data_len, 100_000);
    eprintln!("✓ Long strings handled: {data_len} chars");
}

#[test]
fn test_edge_numeric_precision() {
    let transformer = Transformer::default();

    let msg = json!({
        "max_i64": i64::MAX,
        "min_i64": i64::MIN,
        "large_float": 1.7976931348623157e308_f64,
        "small_float": 2.2250738585072014e-308_f64,
        "zero": 0,
        "negative_zero": -0.0_f64,
        "infinity_check": f64::MAX
    });

    let result = transformer.transform_with_raw(msg, None, None);
    assert!(result.is_ok());

    let output = result.unwrap();
    eprintln!("✓ Numeric precision handled: {:?}", output.data);
}
