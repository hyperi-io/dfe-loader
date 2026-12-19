// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Unit tests for pipeline components over records built in memory.
//!
//! These tests verify message processing and buffer management without
//! requiring Kafka or ClickHouse infrastructure.

use std::sync::Arc;

use serde_json::json;

use dfe_loader::buffer::{BufferManager, KafkaOffset};
use dfe_loader::config::{
    BufferConfig, FieldSanitizationConfig, MetadataConfig, RoutingConfig, TimestampDqConfig,
};
use dfe_loader::kafka::KafkaMessage;
use dfe_loader::payload::opens_json_document;
use dfe_loader::routing::{RouteResult, Router};
use dfe_loader::transform::Transformer;

/// One record per event, as the transport hands them to the pipeline: one
/// partition, offsets counting up from 0.
fn received(topic: &str, events: &[serde_json::Value]) -> Vec<KafkaMessage> {
    events
        .iter()
        .zip(0_i64..)
        .map(|(event, offset)| KafkaMessage {
            payload: serde_json::to_vec(event).unwrap().into(),
            topic: Arc::from(topic),
            partition: 0,
            offset,
            key: None,
            timestamp_ms: None,
            token: None,
        })
        .collect()
}

// ============================================================================
// Message Processing Tests (JSON Gate + Routing + Transform)
// ============================================================================

#[test]
fn test_json_message_processing() {
    // Create a JSON event
    let event = json!({
        "org_id": "acme",
        "event_category": "auth",
        "user_id": 12345,
        "action": "login",
        "timestamp": "2025-01-01T00:00:00Z"
    });

    let messages = received("json-events", &[event]);
    assert_eq!(messages.len(), 1);

    let msg = &messages[0];

    assert!(opens_json_document(&msg.payload));

    // Parse the payload
    let value: serde_json::Value = sonic_rs::from_slice(&msg.payload).unwrap();
    assert_eq!(value["org_id"], "acme");
    assert_eq!(value["event_category"], "auth");
}

#[test]
fn test_routing_from_json() {
    // Events with different destinations
    let events = vec![
        json!({ "_org_id": "org1", "event_category": "auth", "data": "a" }),
        json!({ "_org_id": "org2", "event_category": "network", "data": "b" }),
        json!({ "_org_id": "org1", "event_category": "file", "data": "c" }),
    ];

    // Configure router with explicit org_routes for per-org database routing
    let routing_config = RoutingConfig {
        table_fields: vec!["event_category".to_string()],
        default_db: "common".to_string(),
        default_table: "events".to_string(),
        org_routes: vec![
            dfe_loader::config::OrgRoute {
                org_id: "org1".to_string(),
                database: None,
            },
            dfe_loader::config::OrgRoute {
                org_id: "org2".to_string(),
                database: None,
            },
        ],
        ..Default::default()
    };
    let router = Router::new(&routing_config);

    let messages = received("routing-events", &events);
    assert_eq!(messages.len(), 3);

    let routes: Vec<_> = messages
        .iter()
        .map(|msg| {
            let value: serde_json::Value = sonic_rs::from_slice(&msg.payload).unwrap();
            router.route_value(&value)
        })
        .collect();

    // Verify routing
    assert!(matches!(&routes[0], RouteResult::Table(t) if t == "org1.auth"));
    assert!(matches!(&routes[1], RouteResult::Table(t) if t == "org2.network"));
    assert!(matches!(&routes[2], RouteResult::Table(t) if t == "org1.file"));
}

#[test]
fn test_routing_with_nested_fields() {
    // Event with nested routing fields
    let event = json!({
        "tags": {
            "event": {
                "org_id": "nested_org",
                "category": "nested_cat"
            }
        },
        "payload": "test"
    });

    // Configure router with nested field paths and explicit org_route
    let routing_config = RoutingConfig {
        org_id_field: Some("tags.event.org_id".to_string()),
        table_fields: vec![
            "event_category".to_string(),
            "tags.event.category".to_string(),
        ],
        default_db: "common".to_string(),
        default_table: "events".to_string(),
        org_routes: vec![dfe_loader::config::OrgRoute {
            org_id: "nested_org".to_string(),
            database: None,
        }],
        ..Default::default()
    };
    let router = Router::new(&routing_config);

    let messages = received("nested-routing", &[event]);
    let value: serde_json::Value = sonic_rs::from_slice(&messages[0].payload).unwrap();
    let route = router.route_value(&value);

    // Should find org_id and category in nested tags
    assert!(matches!(route, RouteResult::Table(t) if t == "nested_org.nested_cat"));
}

#[test]
fn test_routing_fallback_to_defaults() {
    // Event without routing fields
    let event = json!({
        "some_field": "value",
        "other_field": 123
    });

    let routing_config = RoutingConfig {
        table_fields: vec!["event_category".to_string()],
        default_db: "fallback_db".to_string(),
        default_table: "fallback_table".to_string(),
        ..Default::default()
    };
    let router = Router::new(&routing_config);

    let messages = received("default-routing", &[event]);
    let value: serde_json::Value = sonic_rs::from_slice(&messages[0].payload).unwrap();
    let route = router.route_value(&value);

    // Should use defaults
    assert!(matches!(route, RouteResult::Table(t) if t == "fallback_db.fallback_table"));
}

// ============================================================================
// Transform Tests
// ============================================================================

#[test]
fn test_transform_flattens_nested() {
    let event = json!({
        "org_id": "test",
        "event_category": "test",
        "user": {
            "id": 123,
            "name": "Alice",
            "profile": {
                "email": "alice@example.com"
            }
        },
        "timestamp": "2025-01-01T00:00:00Z"
    });

    let transformer = Transformer::new(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
    );

    let messages = received("transform-test", &[event]);
    let value: serde_json::Value = sonic_rs::from_slice(&messages[0].payload).unwrap();

    let result = transformer.transform_with_raw(value, None, None).unwrap();

    // Nested fields should be flattened with "." separator
    let data = result.data;
    assert_eq!(
        data.get("user.id").and_then(serde_json::Value::as_i64),
        Some(123)
    );
    assert_eq!(
        data.get("user.name").and_then(|v| v.as_str()),
        Some("Alice")
    );
    assert_eq!(
        data.get("user.profile.email").and_then(|v| v.as_str()),
        Some("alice@example.com")
    );
}

#[test]
fn test_transform_removes_routing_fields() {
    let event = json!({
        "org_id": "a sender field, kept",
        "event_category": "should_be_removed",
        "keep_this": "value",
        "timestamp": "2025-01-01T00:00:00Z"
    });

    let routing_config = RoutingConfig {
        table_fields: vec!["event_category".to_string()],
        ..Default::default()
    };

    let transformer = Transformer::with_routing(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
        &routing_config,
    );

    let messages = received("routing-removal-test", &[event]);
    let value: serde_json::Value = sonic_rs::from_slice(&messages[0].payload).unwrap();

    let result = transformer.transform_with_raw(value, None, None).unwrap();
    let data = result.data;

    // The routing field is removed, and a sender's org_id stays as data.
    assert!(data.get("event_category").is_none());
    assert_eq!(
        data.get("org_id").and_then(|v| v.as_str()),
        Some("a sender field, kept")
    );

    // Other fields should remain
    assert_eq!(
        data.get("keep_this").and_then(|v| v.as_str()),
        Some("value")
    );
}

// ============================================================================
// Buffer Manager Tests
// ============================================================================

#[test]
fn test_buffer_accumulates_messages() {
    let events: Vec<_> = (0..5)
        .map(|i| {
            json!({
                "org_id": "test",
                "event_category": "events",
                "id": i,
                "timestamp": "2025-01-01T00:00:00Z"
            })
        })
        .collect();

    let buffer_config = BufferConfig {
        flush_rows: 100, // High threshold so we don't flush
        flush_bytes: 1_000_000,
        flush_age_secs: 3600,
    };
    let mut buffer_manager = BufferManager::new(&buffer_config);

    let routing_config = RoutingConfig::default();
    let transformer = Transformer::with_routing(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
        &routing_config,
    );
    let router = Router::new(&routing_config);

    // Process messages through the pipeline
    let messages = received("buffer-test", &events);
    for msg in &messages {
        let value: serde_json::Value = sonic_rs::from_slice(&msg.payload).unwrap();

        let route = match router.route_value(&value) {
            RouteResult::Table(t) => t,
            RouteResult::Dlq(_) => panic!("Unexpected DLQ"),
        };

        let result = transformer.transform_with_raw(value, None, None).unwrap();

        let offset = KafkaOffset::with_shared_topic(msg.topic.clone(), msg.partition, msg.offset);

        let raw = msg.payload.clone();
        buffer_manager.push(&route, result.data, Some(offset), Some(raw));
    }

    // Check buffer stats: the bytes are the payloads the rows came from
    let stats = buffer_manager.stats();
    assert_eq!(stats.pending_rows, 5);
    let payload_bytes: usize = messages.iter().map(|m| m.payload.len()).sum();
    assert_eq!(stats.pending_bytes, payload_bytes);
    assert_eq!(buffer_manager.pending_bytes(), payload_bytes);
}

#[test]
fn test_buffer_flush_on_threshold() {
    let events: Vec<_> = (0..10)
        .map(|i| {
            json!({
                "org_id": "test",
                "event_category": "events",
                "id": i,
                "timestamp": "2025-01-01T00:00:00Z"
            })
        })
        .collect();

    let buffer_config = BufferConfig {
        flush_rows: 5, // Low threshold
        flush_bytes: 1_000_000,
        flush_age_secs: 3600,
    };
    let mut buffer_manager = BufferManager::new(&buffer_config);

    let routing_config = RoutingConfig::default();
    let transformer = Transformer::with_routing(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
        &routing_config,
    );
    let router = Router::new(&routing_config);

    // Process all messages
    let messages = received("flush-test", &events);
    for msg in &messages {
        let value: serde_json::Value = sonic_rs::from_slice(&msg.payload).unwrap();
        let route = match router.route_value(&value) {
            RouteResult::Table(t) => t,
            RouteResult::Dlq(_) => panic!("Unexpected DLQ"),
        };
        let result = transformer.transform_with_raw(value, None, None).unwrap();
        let offset = KafkaOffset::with_shared_topic(msg.topic.clone(), msg.partition, msg.offset);
        buffer_manager.push(&route, result.data, Some(offset), None);
    }

    // Should have triggered flush condition
    assert!(buffer_manager.should_flush());

    // Get ready batches
    let batches = buffer_manager.get_ready_for_flush();

    // Should have at least one batch ready
    assert!(!batches.is_empty());

    // Total rows should be >= 5 (flush threshold)
    let total_rows: usize = batches.iter().map(|b| b.rows.len()).sum();
    assert!(total_rows >= 5);
}

// ============================================================================
// End-to-End Message Flow Tests
// ============================================================================

#[test]
fn test_full_message_flow_without_clickhouse() {
    // This test simulates the full pipeline flow without ClickHouse
    // It verifies: parse -> route -> transform -> buffer

    // Create realistic events
    let events = vec![
        json!({
            "_org_id": "acme",
            "event_category": "auth",
            "action": "login",
            "user": { "id": 1, "name": "Alice" },
            "ip": "192.168.1.1",
            "timestamp": "2025-01-01T00:00:00Z"
        }),
        json!({
            "_org_id": "acme",
            "event_category": "network",
            "action": "connection",
            "source": { "ip": "10.0.0.1", "port": 443 },
            "timestamp": "2025-01-01T00:00:01Z"
        }),
        json!({
            "_org_id": "globex",
            "event_category": "file",
            "action": "create",
            "path": "/tmp/test.txt",
            "timestamp": "2025-01-01T00:00:02Z"
        }),
    ];

    // Setup pipeline components with explicit org_routes for per-org database routing
    let routing_config = RoutingConfig {
        table_fields: vec!["event_category".to_string()],
        default_db: "common".to_string(),
        default_table: "events".to_string(),
        org_routes: vec![
            dfe_loader::config::OrgRoute {
                org_id: "acme".to_string(),
                database: None,
            },
            dfe_loader::config::OrgRoute {
                org_id: "globex".to_string(),
                database: None,
            },
        ],
        ..Default::default()
    };
    let router = Router::new(&routing_config);

    let transformer = Transformer::with_routing(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
        &routing_config,
    );

    let buffer_config = BufferConfig {
        flush_rows: 1000,
        flush_bytes: 1_000_000,
        flush_age_secs: 3600,
    };
    let mut buffer_manager = BufferManager::new(&buffer_config);

    // Process all messages
    let messages = received("full-flow-test", &events);
    assert_eq!(messages.len(), 3);

    let mut routed_tables = Vec::new();

    for msg in &messages {
        // Parse
        let value: serde_json::Value = sonic_rs::from_slice(&msg.payload).unwrap();

        // Route
        let table = match router.route_value(&value) {
            RouteResult::Table(t) => t,
            RouteResult::Dlq(reason) => panic!("Unexpected DLQ: {reason}"),
        };
        routed_tables.push(table.clone());

        // Transform
        let result = transformer.transform_with_raw(value, None, None).unwrap();

        // Buffer
        let offset = KafkaOffset::with_shared_topic(msg.topic.clone(), msg.partition, msg.offset);
        buffer_manager.push(&table, result.data, Some(offset), None);
    }

    // Verify routing
    assert_eq!(
        routed_tables,
        vec!["acme.auth", "acme.network", "globex.file"]
    );

    // Verify buffer state
    let stats = buffer_manager.stats();
    assert_eq!(stats.pending_rows, 3);

    // Flush all and verify batches
    let batches = buffer_manager.flush_all();

    // Should have 3 tables: acme.auth, acme.network, globex.file
    assert_eq!(batches.len(), 3);

    // Verify each batch has 1 row
    for batch in &batches {
        assert_eq!(batch.rows.len(), 1);
        assert!(!batch.offsets.is_empty());
    }
}

#[test]
fn test_high_volume_message_processing() {
    const MESSAGE_COUNT: usize = 1000;

    let events: Vec<_> = (0..MESSAGE_COUNT)
        .map(|i| {
            json!({
                "org_id": "test_org",
                "event_category": "events",
                "id": i,
                "value": i as f64 * 1.5,
                "timestamp": "2025-01-01T00:00:00Z"
            })
        })
        .collect();

    // Process in batches
    let routing_config = RoutingConfig::default();
    let router = Router::new(&routing_config);
    let transformer = Transformer::with_routing(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
        &routing_config,
    );

    let buffer_config = BufferConfig {
        flush_rows: 100,
        flush_bytes: 1_000_000,
        flush_age_secs: 3600,
    };
    let mut buffer_manager = BufferManager::new(&buffer_config);

    let mut total_processed = 0;
    let mut flush_count = 0;

    // Process in batches of 100
    for messages in received("high-volume-test", &events).chunks(100) {
        for msg in messages {
            let value: serde_json::Value = sonic_rs::from_slice(&msg.payload).unwrap();
            let table = match router.route_value(&value) {
                RouteResult::Table(t) => t,
                RouteResult::Dlq(_) => continue,
            };
            let result = transformer.transform_with_raw(value, None, None).unwrap();
            let offset =
                KafkaOffset::with_shared_topic(msg.topic.clone(), msg.partition, msg.offset);
            buffer_manager.push(&table, result.data, Some(offset), None);
            total_processed += 1;
        }

        // Check for flush
        if buffer_manager.should_flush() {
            let batches = buffer_manager.get_ready_for_flush();
            flush_count += batches.len();
        }
    }

    // Final flush
    let final_batches = buffer_manager.flush_all();
    flush_count += final_batches.len();

    assert_eq!(total_processed, MESSAGE_COUNT);
    assert!(flush_count > 0); // Should have flushed multiple times
}
