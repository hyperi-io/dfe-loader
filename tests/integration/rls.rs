// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

// Row-Level Security (RLS) integration tests
//
// Tests that _org_id field is correctly populated for RLS

use std::collections::HashMap;

use serde_json::json;

use dfe_loader::buffer::BufferManager;
use dfe_loader::config::{BufferConfig, DlqConfig, RoutingConfig};
use dfe_loader::routing::Router;
use dfe_loader::transform::Transformer;

use crate::common::clickhouse_client::ClickHouseTestExt;
use crate::common::{create_http_test_client, drop_http_test_table};

/// Test that _`org_id` field is populated from the common-header tenant
#[tokio::test]
async fn test_org_id_field_population() {
    let routing_config = RoutingConfig {
        table_fields: vec!["category".to_string()],
        default_db: "common".to_string(),
        default_table: "events".to_string(),
        org_routes: vec![],
        source_to_table: HashMap::new(),
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let router = Router::new(&routing_config);
    let transformer = Transformer::default();

    // The tenant stamp beside a sender's own org_id field
    let msg = json!({
        "_org_id": "acme",
        "org_id": "a sender field",
        "category": "auth",
        "action": "login",
        "user_id": 12345
    });

    let payload = serde_json::to_vec(&msg).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&payload).unwrap();

    // Route the message
    let route = router.route_value_on_topic(&value, "").0;
    assert!(matches!(route, dfe_loader::routing::RouteResult::Table(_)));

    // Extract org_id before transform
    let org_id_owned = router.org_id_or_default(&value).to_string();
    assert_eq!(org_id_owned, "acme");

    // Transform with org_id
    let result = transformer
        .transform_with_raw(value, Some(&org_id_owned), None)
        .unwrap();

    // Verify _org_id field is present
    assert_eq!(
        result.data.get("_org_id").unwrap().as_str().unwrap(),
        "acme"
    );

    // The sender's field is data and lands as itself
    assert_eq!(
        result.data.get("org_id").and_then(|v| v.as_str()),
        Some("a sender field")
    );
}

/// A record with no tenant of its own lands in the default org
#[tokio::test]
async fn test_org_id_defaults_when_absent() {
    let router = Router::new(&RoutingConfig::default());
    let transformer = Transformer::default();

    for msg in [
        json!({"org_id": "a sender field", "action": "login"}),
        json!({"_org_id": null, "action": "login"}),
        json!({"_org_id": "", "action": "login"}),
    ] {
        let org_id_owned = router.org_id_or_default(&msg).to_string();
        let result = transformer
            .transform_with_raw(msg, Some(&org_id_owned), None)
            .unwrap();
        assert_eq!(
            result.data.get("_org_id").and_then(|v| v.as_str()),
            Some("default")
        );
    }
}

/// Test that _`org_id` field works with different field names
#[tokio::test]
async fn test_org_id_custom_field_name() {
    let routing_config = RoutingConfig {
        table_fields: vec!["event_type".to_string()],
        default_db: "common".to_string(),
        default_table: "events".to_string(),
        org_id_field: Some("tenant_id".to_string()), // Custom field name
        org_routes: vec![],
        source_to_table: HashMap::new(),
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let router = Router::new(&routing_config);
    let transformer = Transformer::default();

    let msg = json!({
        "tenant_id": "bigcorp",
        "event_type": "api_call",
        "endpoint": "/users"
    });

    let payload = serde_json::to_vec(&msg).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&payload).unwrap();

    let org_id_owned = router
        .extract_org_id_from_value(&value)
        .map(std::string::ToString::to_string);
    assert_eq!(org_id_owned.as_deref(), Some("bigcorp"));

    let result = transformer
        .transform_with_raw(value, org_id_owned.as_deref(), None)
        .unwrap();

    // _org_id should be populated from tenant_id
    assert_eq!(
        result.data.get("_org_id").unwrap().as_str().unwrap(),
        "bigcorp"
    );
}

/// Test shared schema routing with multiple orgs
#[tokio::test]
async fn test_shared_schema_multiple_orgs() {
    let routing_config = RoutingConfig {
        table_fields: vec!["category".to_string()],
        default_db: "common".to_string(),
        default_table: "events".to_string(),
        org_routes: vec![], // Empty = shared schema
        source_to_table: [("auth".to_string(), "events_auth".to_string())]
            .into_iter()
            .collect(),
        topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
        dlq: DlqConfig::default(),
        ..RoutingConfig::default()
    };

    let router = Router::new(&routing_config);
    let transformer = Transformer::default();
    let mut buffer = BufferManager::new(&BufferConfig {
        flush_rows: 10,
        flush_bytes: 10240,
        flush_age_secs: 60,
    });

    // Messages from different orgs, same category
    let messages = vec![
        json!({"_org_id": "acme", "category": "auth", "action": "login"}),
        json!({"_org_id": "bigcorp", "category": "auth", "action": "logout"}),
        json!({"_org_id": "startup", "category": "auth", "action": "register"}),
    ];

    for msg in messages {
        let payload = serde_json::to_vec(&msg).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&payload).unwrap();

        let route = router.route_value_on_topic(&value, "").0;
        if let dfe_loader::routing::RouteResult::Table(table) = route {
            // All should route to same table (shared schema)
            assert_eq!(table, "common.events_auth");

            let org_id_owned = router
                .extract_org_id_from_value(&value)
                .map(std::string::ToString::to_string);
            let result = transformer
                .transform_with_raw(value, org_id_owned.as_deref(), None)
                .unwrap();

            // Each should have its own org_id
            assert!(result.data.contains_key("_org_id"));

            buffer.push(&table, result.data, None, None);
        }
    }

    // All messages buffered to same table
    assert_eq!(buffer.pending_rows(), 3);
    assert_eq!(buffer.stats().table_count, 1); // Single table
}

/// The cases above through the running loader on its default `json_primary` path,
/// read back from `ClickHouse`.
#[cfg(feature = "testcontainers")]
mod production_path {
    use std::collections::{BTreeMap, BTreeSet};
    use std::time::Duration;

    use super::super::grpc_outage::{clickhouse_address, query_client, wait_landed};
    use super::super::kafka_offset_floor::{kafka_bootstrap, kafka_loader, produce, start_loader};
    use super::super::kafka_transport_e2e::{ensure_topic, make_producer};
    use super::super::tenancy::landed_orgs;
    use crate::common::clickhouse_client::ClickHouseTestExt;
    use crate::common::containers::TestInfrastructure;
    use crate::common::unique_table_name;

    /// How long the records have to land.
    const BUDGET: Duration = Duration::from_secs(90);

    /// Each record's fields after its id, and the tenant its row must carry. Every
    /// one names the source the shared table takes.
    type Cases = &'static [(&'static str, &'static str)];

    const STAMPED: Cases = &[
        (r#""_org_id":"acme","org_id":"a sender field""#, "acme"),
        (r#""_org_id":"bigcorp""#, "bigcorp"),
        (r#""_org_id":"startup""#, "startup"),
        (r#""org_id":"a sender field""#, "default"),
        (r#""_org_id":null"#, "default"),
        (r#""_org_id":"""#, "default"),
    ];

    const CUSTOM_FIELD: Cases = &[
        (r#""tenant_id":"bigcorp""#, "bigcorp"),
        (r#""tenant_id":"acme","_org_id":"bigcorp""#, "acme"),
        (
            r#""_org_id":"bigcorp","org_id":"a sender field""#,
            "default",
        ),
        (r#""tenant_id":null"#, "default"),
    ];

    #[test_case::test_case("_org_id", STAMPED ; "the stamped field")]
    #[test_case::test_case("tenant_id", CUSTOM_FIELD ; "a custom field")]
    #[tokio::test(flavor = "multi_thread")]
    async fn every_row_carries_the_tenant_its_record_names(org_id_field: &str, cases: Cases) {
        let test = format!("rls_production_{org_id_field}");
        let infra = TestInfrastructure::new(&test, true, true).await;
        let clickhouse = clickhouse_address(&infra).await;
        let bootstrap = kafka_bootstrap(&infra).await;
        let direct = query_client(&clickhouse);
        let shared = unique_table_name("rls_shared");
        let landing = unique_table_name("rls_landing");
        for table in [&shared, &landing] {
            direct
                .execute(&format!(
                    "CREATE TABLE default.{table} (id UInt64, \
                       `_org_id` LowCardinality(String), org_id Nullable(String)\
                     ) ENGINE = MergeTree() ORDER BY id"
                ))
                .await
                .expect("create table");
        }
        let topic = format!("rls-{shared}");
        ensure_topic(&bootstrap, &topic).await;

        let group = format!("dfe-{shared}");
        let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
        assert_eq!(config.payload.pipeline_mode, "json_primary");
        config.routing.org_id_field = Some(org_id_field.to_string());
        config.routing.table_fields = vec!["category".to_string()];
        config
            .routing
            .source_to_table
            .insert("auth".to_string(), shared.clone());
        let (shutdown, loader) = start_loader(config);
        let producer = make_producer(&bootstrap);
        let mut want = BTreeMap::new();
        for (id, (fields, org)) in (0_u64..).zip(cases) {
            let payload = format!(r#"{{"id":{id},"category":"auth",{fields}}}"#);
            produce(&producer, &topic, &payload).await;
            want.insert(id, (*org).to_string());
        }
        let ids: BTreeSet<u64> = want.keys().copied().collect();
        let landed = wait_landed(&clickhouse, &shared, &ids, BUDGET).await;
        let orgs = landed_orgs(&clickhouse, &shared).await;
        let sender = direct
            .query_count(
                &format!("default.{shared}"),
                Some("org_id = 'a sender field'"),
            )
            .await
            .expect("count the sender's own field");

        shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
        for table in [&shared, &landing] {
            let _ = direct
                .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
                .await;
        }
        assert_eq!(landed, ids, "a record missed the shared table");
        assert_eq!(orgs, want);
        let sent = cases
            .iter()
            .filter(|(fields, _)| fields.contains("a sender field"))
            .count();
        assert_eq!(sender, sent, "the sender's own org_id lands as itself");
    }
}

/// Integration test: Insert data with _`org_id` and verify storage
///
/// Tests that _`org_id` field is correctly populated and stored in `ClickHouse`.
#[tokio::test]
async fn test_org_id_insert_to_clickhouse() {
    use crate::common::unique_table_name;
    use crate::{require_clickhouse, require_replicated};

    require_clickhouse!();
    require_replicated!();

    let client = create_http_test_client().expect("a client for the ClickHouse just acquired");
    let oc = crate::common::on_cluster_clause();

    // A Replicated database propagates its own DDL, so no ON CLUSTER.
    let table_name = unique_table_name("rls_test");
    let full_name = format!("{}.{table_name}", crate::common::REPLICATED_DATABASE);

    // Create table with _org_id field (Common Header v2 schema).
    // ReplicatedMergeTree() with no args lets the Replicated DB fill the Keeper paths.
    let create_ddl = format!(
        "CREATE TABLE {full_name} (
            _timestamp DateTime64(3),
            _timestamp_load DateTime64(3) DEFAULT now64(3),
            _uuid UUID DEFAULT generateUUIDv7(),
            _org_id String,
            action String,
            user_id UInt32
        )
        ENGINE = ReplicatedMergeTree()
        ORDER BY (_timestamp, _org_id, _uuid)
        PARTITION BY _org_id"
    );

    client
        .execute(&create_ddl)
        .await
        .expect("Failed to create table");

    // Brief wait for Replicated DB to propagate DDL to all 3 nodes.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // Insert rows via JSONEachRow
    let rows: Vec<serde_json::Map<String, serde_json::Value>> = vec![
        json!({"_timestamp": "2024-01-15 10:00:00.000", "_org_id": "acme", "action": "login", "user_id": 1001}).as_object().unwrap().clone(),
        json!({"_timestamp": "2024-01-15 10:05:00.000", "_org_id": "bigcorp", "action": "logout", "user_id": 2002}).as_object().unwrap().clone(),
        json!({"_timestamp": "2024-01-15 10:10:00.000", "_org_id": "acme", "action": "view", "user_id": 1003}).as_object().unwrap().clone(),
    ];

    let inserted = client
        .insert_json_rows(&full_name, &rows)
        .await
        .expect("Failed to insert rows");

    assert_eq!(inserted, 3, "Should insert 3 rows");

    // Sync all replicas — the table is ReplicatedMergeTree (auto-converted by Replicated DB),
    // so SYSTEM SYNC REPLICA forces all nodes to catch up before we query back.
    client
        .execute(&format!("SYSTEM SYNC REPLICA{oc} {full_name}"))
        .await
        .expect("Failed to sync replicas");

    // Query back to verify data was inserted correctly
    let total_count = client
        .query_count(&full_name, None)
        .await
        .expect("Failed to query total count");
    assert_eq!(total_count, 3, "Total row count should be 3");

    // Verify org-specific counts
    let acme_count = client
        .query_count(&full_name, Some("_org_id = 'acme'"))
        .await
        .expect("Failed to query acme count");
    assert_eq!(acme_count, 2, "ACME should have 2 rows");

    let bigcorp_count = client
        .query_count(&full_name, Some("_org_id = 'bigcorp'"))
        .await
        .expect("Failed to query bigcorp count");
    assert_eq!(bigcorp_count, 1, "BigCorp should have 1 row");

    // Verify specific actions
    let acme_login_count = client
        .query_count(&full_name, Some("_org_id = 'acme' AND action = 'login'"))
        .await
        .expect("Failed to query acme login count");
    assert_eq!(acme_login_count, 1, "ACME should have 1 login");

    eprintln!("✓ Successfully inserted and verified 3 rows with _org_id field");
    eprintln!("✓ Query-back verification passed (acme: 2 rows, bigcorp: 1 row)");
    eprintln!("✓ Data is ready for row-level security policies");

    // Cleanup
    drop_http_test_table(&client, &full_name).await;
}
