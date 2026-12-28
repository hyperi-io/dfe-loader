// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Full E2E Pipeline Tests
//!
//! Tests the complete Kafka → Transform → Buffer → `ClickHouse` flow

use std::sync::Arc;

use serde_json::json;

use dfe_loader::buffer::{BufferManager, KafkaOffset};
use dfe_loader::config::{
    BufferConfig, DlqConfig, FieldSanitizationConfig, MetadataConfig, RoutingConfig,
    TimestampDqConfig,
};
use dfe_loader::metrics::Metrics;
use dfe_loader::routing::{RouteResult, Router};
use dfe_loader::transform::Transformer;
use scalo::metrics::MetricsManager;

use crate::common::clickhouse_client::ClickHouseTestExt;
use crate::common::{
    create_http_test_client, drop_http_test_table, require_e2e_services, unique_table_name,
};

/// The query client for the e2e ClickHouse, failing the test when there is none.
async fn e2e_client() -> dfe_loader::clickhouse::ClickHouseQueryClient {
    require_e2e_services(false).await;
    create_http_test_client().expect("a query client for the e2e ClickHouse")
}

#[tokio::test]
#[ignore = "requires infrastructure"]
async fn test_full_pipeline_e2e() {
    let client = e2e_client().await;

    let oc = crate::common::on_cluster_clause();
    let table_name = unique_table_name("e2e_pipeline");
    let ddl = format!(
        "CREATE TABLE {table_name}{oc} (
            id UInt64,
            action String,
            `user.id` UInt64,
            `user.name` String,
            value Float64,
            category String
        ) ENGINE = MergeTree() ORDER BY tuple()"
    );
    client.execute(&ddl).await.expect("Failed to create table");

    let routing_config = RoutingConfig {
        table_fields: vec!["category".to_string()],
        default_db: "default".to_string(),
        default_table: table_name.clone(),
        source_to_table: Default::default(),
        org_routes: vec![],
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let router = Router::new(&routing_config);
    let transformer = Transformer::with_routing(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
        &routing_config,
    );

    let mut buffer_manager = BufferManager::new(&BufferConfig {
        flush_rows: 100,
        flush_bytes: 102400,
        flush_age_secs: 60,
    });

    let messages = [
        json!({
            "id": 1,
            "org_id": "default",
            "category": &table_name,
            "action": "login",
            "user": {"id": 100, "name": "alice"},
            "value": 1.5
        }),
        json!({
            "id": 2,
            "org_id": "default",
            "category": &table_name,
            "action": "purchase",
            "user": {"id": 200, "name": "bob"},
            "value": 25.99
        }),
        json!({
            "id": 3,
            "org_id": "default",
            "category": &table_name,
            "action": "logout",
            "user": {"id": 100, "name": "alice"},
            "value": 0.0
        }),
    ];

    for (idx, msg) in messages.iter().enumerate() {
        let payload = serde_json::to_vec(msg).unwrap();

        let parsed: serde_json::Value = sonic_rs::from_slice(&payload).unwrap();

        let destination = match router.route_value_on_topic(&parsed, "").0 {
            RouteResult::Table(t) => t,
            RouteResult::Dlq(reason) => {
                panic!("Unexpected DLQ routing: {reason}");
            }
        };
        assert_eq!(destination, format!("default.{table_name}"));

        let result = transformer.transform_with_raw(parsed, None, None);
        assert!(result.is_ok(), "Transform failed: {:?}", result.err());
        let output = result.unwrap();

        let offset = KafkaOffset {
            topic: Arc::from("test-topic"),
            partition: 0,
            offset: idx as i64,
            token: None,
        };
        buffer_manager.push(&destination, output.data, Some(offset), None);
    }

    assert_eq!(buffer_manager.pending_rows(), 3);

    let batches = buffer_manager.flush_all();
    assert_eq!(batches.len(), 1);
    client
        .insert_json_rows(&table_name, &batches[0].rows)
        .await
        .expect("insert the flushed rows");
    for (id, action, user_id, user, value) in [
        (1, "login", 100, "alice", "1.5"),
        (2, "purchase", 200, "bob", "25.99"),
        (3, "logout", 100, "alice", "0"),
    ] {
        let row = format!(
            "id = {id} AND action = '{action}' AND value = {value} \
             AND user.id = {user_id} AND user.name = '{user}'"
        );
        let landed = client.query_count(&table_name, Some(&row)).await;
        assert_eq!(landed.expect("count"), 1, "row {id}");
    }

    drop_http_test_table(&client, &table_name).await;
}

#[tokio::test]
#[ignore = "requires infrastructure"]
async fn test_pipeline_multi_table_routing() {
    let client = e2e_client().await;

    let oc = crate::common::on_cluster_clause();
    let table1 = unique_table_name("e2e_auth");
    let table2 = unique_table_name("e2e_api");

    let ddl_template = |name: &str| {
        format!(
            "CREATE TABLE {name}{oc} (
                id UInt64,
                event String,
                value Float64
            ) ENGINE = MergeTree() ORDER BY tuple()"
        )
    };

    client
        .execute(&ddl_template(&table1))
        .await
        .expect("Failed to create table1");
    client
        .execute(&ddl_template(&table2))
        .await
        .expect("Failed to create table2");

    let routing_config = RoutingConfig {
        table_fields: vec!["category".to_string()],
        default_db: "default".to_string(),
        default_table: "common".to_string(),
        source_to_table: [
            ("auth".to_string(), table1.clone()),
            ("api".to_string(), table2.clone()),
        ]
        .into_iter()
        .collect(),
        org_routes: vec![],
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let router = Router::new(&routing_config);

    let mut buffer_manager = BufferManager::new(&BufferConfig {
        flush_rows: 100,
        flush_bytes: 102400,
        flush_age_secs: 60,
    });

    let messages = vec![
        (
            json!({"id": 1, "org_id": "default", "category": "auth", "event": "login", "value": 1.0}),
            format!("default.{table1}"),
        ),
        (
            json!({"id": 2, "org_id": "default", "category": "api", "event": "request", "value": 2.0}),
            format!("default.{table2}"),
        ),
        (
            json!({"id": 3, "org_id": "default", "category": "auth", "event": "logout", "value": 3.0}),
            format!("default.{table1}"),
        ),
        (
            json!({"id": 4, "org_id": "default", "category": "api", "event": "response", "value": 4.0}),
            format!("default.{table2}"),
        ),
    ];

    for (msg, expected_dest) in &messages {
        let destination = match router.route_value_on_topic(msg, "").0 {
            RouteResult::Table(t) => t,
            RouteResult::Dlq(reason) => {
                panic!("Unexpected DLQ: {reason}");
            }
        };
        assert_eq!(&destination, expected_dest);

        buffer_manager.push(&destination, msg.as_object().unwrap().clone(), None, None);
    }

    let stats = buffer_manager.stats();
    assert_eq!(stats.table_count, 2);
    assert_eq!(stats.pending_rows, 4);

    for batch in buffer_manager.flush_all() {
        client
            .insert_json_rows(&batch.table, &batch.rows)
            .await
            .expect("insert the flushed rows");
    }
    for (table, ids) in [(&table1, [1, 3]), (&table2, [2, 4])] {
        let named = format!("id = {} OR id = {}", ids[0], ids[1]);
        for rows in [None, Some(named.as_str())] {
            let landed = client.query_count(table, rows).await;
            assert_eq!(landed.expect("count"), 2, "{table} {rows:?}");
        }
    }

    drop_http_test_table(&client, &table1).await;
    drop_http_test_table(&client, &table2).await;
}

#[tokio::test]
#[ignore = "requires infrastructure"]
async fn test_pipeline_with_flattening() {
    let client = e2e_client().await;

    let oc = crate::common::on_cluster_clause();
    let table_name = unique_table_name("e2e_flat");
    let ddl = format!(
        "CREATE TABLE {table_name}{oc} (
            id UInt64,
            `user.id` UInt64,
            `user.email` String,
            `metadata.source` String,
            `metadata.version` String
        ) ENGINE = MergeTree() ORDER BY tuple()"
    );
    client.execute(&ddl).await.expect("Failed to create table");

    let routing_config = RoutingConfig {
        table_fields: vec![],
        default_db: "default".to_string(),
        default_table: table_name.clone(),
        source_to_table: Default::default(),
        org_routes: vec![],
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let transformer = Transformer::with_routing(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
        &routing_config,
    );

    let nested_msg = json!({
        "id": 42,
        "user": {
            "id": 1001,
            "email": "test.example.com"
        },
        "metadata": {
            "source": "integration_test",
            "version": "1.0.0"
        }
    });

    let result = transformer.transform_with_raw(nested_msg, None, None);
    assert!(result.is_ok());
    let output = result.unwrap();

    client
        .insert_json_rows(&table_name, &[output.data])
        .await
        .expect("insert the flattened row");
    let row = "id = 42 AND user.id = 1001 AND user.email = 'test.example.com' \
               AND metadata.source = 'integration_test' AND metadata.version = '1.0.0'";
    let landed = client.query_count(&table_name, Some(row)).await;
    assert_eq!(landed.expect("count"), 1);

    drop_http_test_table(&client, &table_name).await;
}

#[tokio::test]
async fn test_pipeline_buffer_flush_thresholds() {
    let mut buffer_manager = BufferManager::new(&BufferConfig {
        flush_rows: 5,
        flush_bytes: 102400,
        flush_age_secs: 60,
    });

    for i in 0..4 {
        let data = json!({"id": i}).as_object().unwrap().clone();
        buffer_manager.push("test.events", data, None, None);
    }

    let batches = buffer_manager.get_ready_for_flush();
    assert!(batches.is_empty(), "Should not flush with only 4 rows");
    assert_eq!(buffer_manager.pending_rows(), 4);

    let data = json!({"id": 4}).as_object().unwrap().clone();
    buffer_manager.push("test.events", data, None, None);

    let batches = buffer_manager.get_ready_for_flush();
    assert_eq!(batches.len(), 1, "Should flush at 5 rows");
    assert_eq!(batches[0].rows.len(), 5);

    eprintln!("✓ Buffer flush threshold test passed");
}

#[tokio::test]
async fn test_pipeline_metrics() {
    let manager = MetricsManager::new("loader_test_full");
    let metrics = Metrics::new(&manager);

    for _ in 0..10 {
        metrics.record_received();
    }

    for _ in 0..8 {
        metrics.record_processed("test.events");
    }

    metrics.record_dlq();
    metrics.record_error();

    // Reaching here means metrics recording did not panic

    eprintln!("✓ Metrics tracking test passed");
}
