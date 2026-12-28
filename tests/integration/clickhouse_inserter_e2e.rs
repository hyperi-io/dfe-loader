// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! End-to-end integration tests for `Inserter` and `ClickHouseQueryClient`
//! using scope-local testcontainers.
//!
//! Each test spins up its own isolated `ClickHouse` container via
//! `TestInfrastructure`. Containers drop automatically at end of scope
//! (`ContainerAsync` has a blocking-drop that stops & removes the container).
//!
//! Gated behind `#[cfg(feature = "testcontainers")]` — enable with:
//! ```bash
//! cargo test --features testcontainers --test integration_tests
//! ```

#![cfg(feature = "testcontainers")]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use compact_str::CompactString;
use serde_json::{Map, Value, json};

use dfe_loader::buffer::{FlushBatch, KafkaOffset};
use dfe_loader::clickhouse::client_http::build_client;
use dfe_loader::clickhouse::config::{ClickHouseConfig, InsertFormat, Transport};
use dfe_loader::clickhouse::{
    BatchDisposition, ChClient, ClickHouseQueryClient, Inserter, InserterConfig, SchemaCache,
};

use crate::common::clickhouse_client::ClickHouseTestExt;
use crate::common::containers::TestInfrastructure;
use crate::common::unique_table_name;
use crate::test_name;

// ============================================================================
// Helpers
// ============================================================================

/// Bring up a single-node ClickHouse container and build HTTP-based clients
/// wired to it.
///
/// Returns `(infra, http_query_client, unified_client)`. Keep `infra` in scope
/// until the end of the test — dropping it stops/removes the container.
///
/// `test` names the container. Pass `test_name!()` from the calling test: each
/// of these tests gets its own container (nextest runs them in separate
/// processes), so they must not share a name.
async fn spin_up(
    test: &str,
) -> (
    TestInfrastructure,
    Arc<ClickHouseQueryClient>,
    clickhouse::Client,
) {
    let infra = TestInfrastructure::new(test, true, false).await;
    let container = infra
        .clickhouse
        .as_ref()
        .expect("ClickHouse container must be running");

    let host = container.host();
    let http_port = container.port(8123);

    // HTTP-based ClickHouseQueryClient (for DDL/queries).
    let cfg = ClickHouseConfig {
        hosts: vec![format!("{host}:{http_port}")],
        transport: Transport::Http,
        database: "default".to_string(),
        username: "default".to_string(),
        password: crate::common::containers::clickhouse_password().into(),
        tls: false,
        ..Default::default()
    };
    let query_client = Arc::new(
        ClickHouseQueryClient::new(&cfg).expect("ClickHouseQueryClient must build for HTTP"),
    );

    let ChClient::Http(unified) = build_client(&cfg).expect("HTTP insert client") else {
        unreachable!("the config names the HTTP transport");
    };

    // Wait briefly for the server to be fully responsive (the image reports
    // ready before the default user is fully usable on some builds).
    for _ in 0..50 {
        if query_client.health_check().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    (infra, query_client, unified)
}

/// [`spin_up`], with the query client and the insert client both speaking
/// `transport`: HTTP on the mapped 8123, native on the mapped 9000.
async fn spin_up_over(
    test: &str,
    transport: Transport,
) -> (TestInfrastructure, Arc<ClickHouseQueryClient>, ChClient) {
    let (infra, http_client, http) = spin_up(test).await;
    if transport == Transport::Http {
        return (infra, http_client, http.into());
    }
    let (query_client, insert_client) = native_clients(&infra).await;
    (infra, query_client, insert_client)
}

/// The query and insert clients over the native protocol, on the mapped 9000.
async fn native_clients(infra: &TestInfrastructure) -> (Arc<ClickHouseQueryClient>, ChClient) {
    let container = infra
        .clickhouse
        .as_ref()
        .expect("ClickHouse container must be running");
    let host = container.host();
    let native_port = container.port(9000);
    let cfg = ClickHouseConfig {
        hosts: vec![format!("{host}:{native_port}")],
        transport: Transport::Native,
        database: "default".to_string(),
        username: "default".to_string(),
        password: crate::common::containers::clickhouse_password().into(),
        tls: false,
        ..Default::default()
    };
    let query_client = Arc::new(
        ClickHouseQueryClient::new(&cfg).expect("ClickHouseQueryClient must build for native"),
    );
    query_client
        .health_check()
        .await
        .expect("the native port answers once HTTP does");
    let insert_client = build_client(&cfg).expect("native insert client");
    (query_client, insert_client)
}

/// Create a simple `(id, name, value)` MergeTree test table.
async fn create_simple_table(client: &ClickHouseQueryClient, table: &str) {
    let ddl = format!(
        "CREATE TABLE {table} (
            id UInt64,
            name String,
            value Float64
        ) ENGINE = MergeTree() ORDER BY tuple()"
    );
    client
        .execute(&ddl)
        .await
        .expect("simple table create must succeed");
}

/// Build a batch of simple rows.
fn simple_rows(count: usize) -> Vec<Map<String, Value>> {
    (0..count)
        .map(|i| {
            json!({
                "id": i as u64,
                "name": format!("row_{i}"),
                "value": i as f64 * 1.5
            })
            .as_object()
            .unwrap()
            .clone()
        })
        .collect()
}

/// Default inserter config with small retry budget (tests should fail fast).
fn fast_fail_config() -> InserterConfig {
    InserterConfig {
        max_retries: 1,
        base_retry_delay_ms: 10,
        max_retry_delay_ms: 100,
        max_salvage_depth: 20,
        max_concurrent_inserts: 8,
    }
}

// ============================================================================
// Inserter: JSONEachRow path
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_basic_insert() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_basic");
    create_simple_table(&client, &table).await;

    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::JsonEachRow);

    let rows = simple_rows(5);
    let inserted = inserter
        .insert_rows(&table, &rows, &[])
        .await
        .expect("basic insert should succeed");

    assert_eq!(inserted, 5, "insert_rows should report 5 rows written");

    let count = client.query_count(&table, None).await.expect("count query");
    assert_eq!(count, 5, "table should contain 5 rows after insert");

    let sum_count = client
        .query_count(&table, Some("value >= 0"))
        .await
        .expect("predicate count");
    assert_eq!(sum_count, 5, "all 5 rows should match value >= 0");
}

// ============================================================================
// Inserter: RowBinary path (DynamicInsert)
// ============================================================================

/// Schema fetch and insert, over each protocol: DDL, the count and the
/// inserter's `system.columns` read all go through `transport`.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_rowbinary_insert(transport: Transport) {
    let (_infra, client, ch) =
        spin_up_over(&format!("rowbinary_insert_{transport}"), transport).await;
    let table = unique_table_name("tc_rowbin");
    create_simple_table(&client, &table).await;

    let schema = client
        .fetch_table_schema(&table)
        .await
        .expect("schema fetch");
    let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "name", "value"]);
    assert_eq!(schema.columns[0].type_name, "UInt64");

    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::RowBinary);

    let rows = simple_rows(7);
    let inserted = inserter
        .insert_rows(&table, &rows, &[])
        .await
        .expect("RowBinary insert should succeed");

    assert_eq!(inserted, 7);

    let count = client.query_count(&table, None).await.expect("count");
    assert_eq!(count, 7, "RowBinary insert must land all rows");
}

// ============================================================================
// Inserter: zoned ISO 8601 timestamps on both formats (#259)
// ============================================================================

/// One row's stored instants as epoch values, so the server's timezone cannot
/// change what is compared, plus what its `_json` column holds.
#[derive(clickhouse::Row, serde::Deserialize)]
struct StoredInstants {
    k: String,
    t: u32,
    n0: i64,
    n3: i64,
    n6: i64,
    n9: i64,
    ntz: i64,
    at_type: String,
    at_text: String,
    sql_type: String,
}

/// The one text form `ClickHouse` infers as a DateTime inside JSON on every release.
const SQL_TIME: &str = "2026-04-07 07:03:00";

#[tokio::test(flavor = "multi_thread")]
async fn test_zoned_timestamps_land_at_their_utc_instant_on_both_formats() {
    let (infra, client, ch) = spin_up(test_name!()).await;
    let reader = ch.clone();
    let (native_client, native) = native_clients(&infra).await;
    // The server's `best_effort` default would read the zone itself, so the
    // text insert runs under the reader that cannot.
    let ch = ch.with_setting("date_time_input_format", "basic");
    let in_force: String = ch
        .query("SELECT getSetting('date_time_input_format')")
        .fetch_one()
        .await
        .expect("read the setting");
    assert_eq!(in_force, "basic");

    let table = unique_table_name("tc_zoned_ts");
    client
        .execute(&format!(
            "CREATE TABLE {table} (
                k String,
                t DateTime,
                t0 DateTime64(0),
                t3 DateTime64(3),
                t6 DateTime64(6),
                t9 DateTime64(9),
                tz DateTime64(3, 'Asia/Tokyo'),
                _json JSON
            ) ENGINE = MergeTree() ORDER BY k"
        ))
        .await
        .expect("create table");

    // 2026-04-07 07:03:00.123456789 UTC in each zone form a source sends.
    let forms = [
        "2026-04-07T17:03:00.123456789+10:00",
        "2026-04-07T01:33:00.123456789-05:30",
        "2026-04-07T07:03:00.123456789Z",
    ];
    let paths = [
        ("jsoneachrow", InsertFormat::JsonEachRow, &client, ch.into()),
        (
            "rowbinary",
            InsertFormat::RowBinary,
            &client,
            reader.clone().into(),
        ),
        ("native", InsertFormat::RowBinary, &native_client, native),
    ];
    let path_count = paths.len();
    for (label, format, client, ch) in paths {
        let ch: ChClient = ch;
        let rows: Vec<Map<String, Value>> = forms
            .iter()
            .enumerate()
            .map(|(i, text)| {
                json!({"k": format!("{label}-{i}"), "t": text, "t0": text, "t3": text,
                       "t6": text, "t9": text, "tz": text})
                .as_object()
                .unwrap()
                .clone()
            })
            .collect();
        let raw: Vec<Bytes> = forms
            .iter()
            .map(|text| {
                Bytes::from(format!(r#"{{"at":"{text}","sql":"{SQL_TIME}"}}"#).into_bytes())
            })
            .collect();

        let inserter =
            Inserter::new(client.clone(), ch, fast_fail_config()).with_insert_format(format);
        let inserted = inserter
            .insert_rows(&table, &rows, &raw)
            .await
            .unwrap_or_else(|e| panic!("{label}: zoned timestamps must insert: {e}"));
        assert_eq!(inserted, forms.len(), "{label}");
    }

    let stored: Vec<StoredInstants> = reader
        .query(&format!(
            "SELECT k, toUnixTimestamp(t) AS t, toUnixTimestamp64Nano(t0) AS n0,
                    toUnixTimestamp64Nano(t3) AS n3, toUnixTimestamp64Nano(t6) AS n6,
                    toUnixTimestamp64Nano(t9) AS n9, toUnixTimestamp64Nano(tz) AS ntz,
                    dynamicType(_json.at) AS at_type, toString(_json.at) AS at_text,
                    dynamicType(_json.sql) AS sql_type
             FROM {table} ORDER BY k"
        ))
        .fetch_all()
        .await
        .expect("read stored instants");
    assert_eq!(stored.len(), path_count * forms.len());

    const SECS: i64 = 1_775_545_380;
    for row in &stored {
        let k = &row.k;
        assert_eq!(i64::from(row.t), SECS, "{k}: DateTime");
        assert_eq!(row.n0, SECS * 1_000_000_000, "{k}: DateTime64(0)");
        assert_eq!(
            row.n3,
            SECS * 1_000_000_000 + 123_000_000,
            "{k}: DateTime64(3)"
        );
        assert_eq!(
            row.n6,
            SECS * 1_000_000_000 + 123_456_000,
            "{k}: DateTime64(6)"
        );
        assert_eq!(
            row.n9,
            SECS * 1_000_000_000 + 123_456_789,
            "{k}: DateTime64(9)"
        );
        assert_eq!(
            row.ntz,
            SECS * 1_000_000_000 + 123_000_000,
            "{k}: a column's own timezone must not move the instant"
        );

        // `_json` keeps the source's text: no inference into a DateTime, on any path.
        let index: usize = k.rsplit('-').next().unwrap().parse().unwrap();
        assert_eq!(row.at_type, "String", "{k}: _json.at type");
        assert_eq!(row.at_text, forms[index], "{k}: _json.at text");
        // The cast a native insert runs has no switch for the space-separated form.
        let sql_type = if k.starts_with("native") {
            "DateTime"
        } else {
            "String"
        };
        assert_eq!(row.sql_type, sql_type, "{k}: _json.sql type");
    }
}

// ============================================================================
// Inserter: the typed meta-schema table over RowBinary (#134)
// ============================================================================

/// One JSON column read back as text.
#[derive(clickhouse::Row, serde::Deserialize)]
struct JsonText {
    json: String,
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rowbinary_parameterised_json_column_lands() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let reader = ch.clone();
    let table = unique_table_name("tc_metajson");

    // The shipped filebeat meta schema in miniature: typed columns plus the
    // parameterised `_json` that `system.columns` reports with its parameters.
    let ddl = format!(
        "CREATE TABLE {table} (
            _timestamp DateTime64(3),
            _timestamp_load DateTime64(3) DEFAULT now64(3),
            _uuid UUID DEFAULT generateUUIDv7(),
            _org_id String,
            _source LowCardinality(String),
            message String,
            log_file_path String,
            _json JSON(max_dynamic_paths=2048)
        ) ENGINE = MergeTree() ORDER BY (_org_id, _timestamp)"
    );
    client.execute(&ddl).await.expect("create table");

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config())
        .with_insert_format(InsertFormat::RowBinary);

    let rows: Vec<Map<String, Value>> = vec![
        json!({
            "_timestamp": "2026-09-03 10:00:00.000",
            "_org_id": "acme",
            "_source": "filebeat",
            "message": "Accepted publickey for derek",
            "log_file_path": "/var/log/auth.log"
        })
        .as_object()
        .unwrap()
        .clone(),
    ];
    let raw: Vec<Bytes> = vec![Bytes::from_static(
        br#"{"message":"Accepted publickey for derek","source":{"ip":"172.17.3.4"}}"#,
    )];

    let inserted = inserter
        .insert_rows(&table, &rows, &raw)
        .await
        .expect("a parameterised JSON column must not fail the RowBinary insert");
    assert_eq!(inserted, 1);

    let stored: Vec<String> = reader
        .query(&format!("SELECT toString(_json) AS json FROM {table}"))
        .fetch_all::<JsonText>()
        .await
        .expect("read back")
        .into_iter()
        .map(|r| r.json)
        .collect();

    assert_eq!(stored.len(), 1, "the row must land");
    assert!(
        stored[0].contains("172.17.3.4") && stored[0].contains("Accepted publickey"),
        "_json must hold the payload as a JSON value, got: {}",
        stored[0]
    );
}

// ============================================================================
// Inserter: an IPv6 column takes an IPv4 literal (#127)
// ============================================================================

/// One `toString(ip)` per row, for reading a `Nullable(IPv6)` back as text.
#[derive(clickhouse::Row, serde::Deserialize)]
struct IpText {
    ip: Option<String>,
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rowbinary_ipv6_column_takes_an_ipv4_literal() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let reader = ch.clone();
    let table = unique_table_name("tc_ipv6");

    let ddl = format!(
        "CREATE TABLE {table} (
            id UInt64,
            source_ip Nullable(IPv6)
        ) ENGINE = MergeTree() ORDER BY id"
    );
    client.execute(&ddl).await.expect("create table");

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config())
        .with_insert_format(InsertFormat::RowBinary);

    // The three forms a source.ip field arrives in.
    let rows: Vec<Map<String, Value>> = [
        json!({"id": 1u64, "source_ip": "172.17.3.4"}),
        json!({"id": 2u64, "source_ip": "2001:db8::1"}),
        json!({"id": 3u64, "source_ip": "::ffff:172.17.3.4"}),
    ]
    .into_iter()
    .map(|v| v.as_object().unwrap().clone())
    .collect();

    let inserted = inserter
        .insert_rows(&table, &rows, &[])
        .await
        .expect("an IPv4 literal must not be rejected by an IPv6 column");
    assert_eq!(inserted, 3);

    let stored: Vec<String> = reader
        .query(&format!(
            "SELECT toString(source_ip) AS ip FROM {table} ORDER BY id"
        ))
        .fetch_all::<IpText>()
        .await
        .expect("read back")
        .into_iter()
        .map(|r| r.ip.unwrap_or_default())
        .collect();

    assert_eq!(
        stored,
        vec!["::ffff:172.17.3.4", "2001:db8::1", "::ffff:172.17.3.4"],
        "the v4 literal must store the same address ClickHouse's toIPv6 gives it"
    );
}

// ============================================================================
// Inserter: an ECS tags array lands in the JSON _tags column (#139)
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_rowbinary_ecs_tags_array_lands_in_the_json_tags_column() {
    use dfe_loader::config::{FieldSanitizationConfig, MetadataConfig, TimestampDqConfig};
    use dfe_loader::transform::Transformer;

    let (_infra, client, ch) = spin_up(test_name!()).await;
    let reader = ch.clone();
    let table = unique_table_name("tc_ecstags");

    let ddl = format!(
        "CREATE TABLE {table} (
            _timestamp DateTime64(3),
            _org_id String,
            _source LowCardinality(String),
            message String,
            _tags JSON
        ) ENGINE = MergeTree() ORDER BY (_org_id, _timestamp)"
    );
    client.execute(&ddl).await.expect("create table");

    // The shape the bundled filebeat pipeline emits: ECS `tags` is an array of
    // keywords, and the `tags_fields` hoist puts it in the JSON `_tags` column.
    let transformer = Transformer::new(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
    );
    let event = json!({
        "timestamp": "2026-09-03 10:00:00.000",
        "message": "Accepted publickey for derek",
        "tags": ["preserve_original_event", "forwarded"]
    });
    let row = transformer
        .transform_with_raw(event, Some("acme"), Some("filebeat"))
        .expect("transform must succeed")
        .data;

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config())
        .with_insert_format(InsertFormat::RowBinary);

    let inserted = inserter
        .insert_rows(&table, &[row], &[])
        .await
        .expect("an ECS tags array must not be rejected by the JSON _tags column");
    assert_eq!(inserted, 1, "the row must land, not fail the batch");

    let stored: Vec<String> = reader
        .query(&format!("SELECT toString(_tags) AS json FROM {table}"))
        .fetch_all::<JsonText>()
        .await
        .expect("read back")
        .into_iter()
        .map(|r| r.json)
        .collect();

    assert_eq!(stored.len(), 1, "the row must be readable back");
    let tags: Value = serde_json::from_str(&stored[0]).expect("_tags must read back as JSON");
    assert_eq!(
        tags,
        json!({"list": ["preserve_original_event", "forwarded"]}),
        "every tag must survive the hoist, in order"
    );
}

// ============================================================================
// Inserter: the JSONEachRow path shapes the JSON _tags column too (#139)
// ============================================================================

/// `insert_format = "json"` is a live config value, and this path serialises
/// the row map as it stands -- so a hoisted ECS `tags` array reaches the JSON
/// `_tags` column unshaped unless the inserter shapes it against the schema.
/// Backing `shape_row` out fails this test with `code 117: Cannot insert
/// data into JSON column`.
#[tokio::test(flavor = "multi_thread")]
async fn test_jsoneachrow_ecs_tags_array_lands_in_the_json_tags_column() {
    use dfe_loader::config::{FieldSanitizationConfig, MetadataConfig, TimestampDqConfig};
    use dfe_loader::transform::Transformer;

    let (_infra, client, ch) = spin_up(test_name!()).await;
    let reader = ch.clone();
    let table = unique_table_name("tc_jsontags");

    // The filebeat-shaped table, with the JSON _tags column the meta schemas
    // declare.
    let ddl = format!(
        "CREATE TABLE {table} (
            _timestamp DateTime64(3),
            _org_id String,
            _source LowCardinality(String),
            message String,
            _tags JSON
        ) ENGINE = MergeTree() ORDER BY (_org_id, _timestamp)"
    );
    client.execute(&ddl).await.expect("create table");

    let transformer = Transformer::new(
        &TimestampDqConfig::default(),
        &MetadataConfig::default(),
        &FieldSanitizationConfig::default(),
    );
    let event = json!({
        "timestamp": "2026-09-03 10:00:00.000",
        "message": "Accepted publickey for derek",
        "tags": ["preserve_original_event", "forwarded"]
    });
    let row = transformer
        .transform_with_raw(event, Some("acme"), Some("filebeat"))
        .expect("transform must succeed")
        .data;
    assert_eq!(
        row.get("_tags"),
        Some(&json!(["preserve_original_event", "forwarded"])),
        "the hoist carries the array verbatim — the insert path is what shapes it"
    );

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config())
        .with_insert_format(InsertFormat::JsonEachRow);

    let inserted = inserter
        .insert_rows(&table, &[row], &[])
        .await
        .expect("an ECS tags array must not be rejected by the JSON _tags column");
    assert_eq!(inserted, 1, "the row must land, not fail the batch");

    let stored: Vec<String> = reader
        .query(&format!("SELECT toString(_tags) AS json FROM {table}"))
        .fetch_all::<JsonText>()
        .await
        .expect("read back")
        .into_iter()
        .map(|r| r.json)
        .collect();

    assert_eq!(stored.len(), 1, "the row must be readable back");
    let tags: Value = serde_json::from_str(&stored[0]).expect("_tags must read back as JSON");
    assert_eq!(
        tags,
        json!({"list": ["preserve_original_event", "forwarded"]}),
        "JSONEachRow must store the shape RowBinary stores"
    );
}

// ============================================================================
// Inserter: the `@source` column comment fills _tags on the wire (#139)
// ============================================================================

/// The path the deployed filebeat table actually uses: `_tags` is filled from
/// the column's own `@source` comment, which the loader compiles into a
/// `FieldMapping` rule and the extractor reads directly. Both copy the source
/// value verbatim, so an ECS `tags` array only survives if the JSON column's
/// encoder shapes it. #140 shaped `Transformer::extract_tags` instead, which
/// this path never calls, and the array still failed with code 117.
#[tokio::test(flavor = "multi_thread")]
async fn test_rowbinary_tags_source_comment_lands_in_the_json_tags_column() {
    use dfe_loader::column_meta::{ColumnDirectivesConfig, ColumnMetaCache, parse_directives};
    use dfe_loader::config::{
        FieldMappingConfig, MetadataConfig, RoutingConfig, TimestampDqConfig,
    };
    use dfe_loader::transform::{HeaderExtractor, MappingBuilder};
    use rustc_hash::FxHashMap;

    let (_infra, client, ch) = spin_up(test_name!()).await;
    let reader = ch.clone();
    let table = unique_table_name("tc_tagsrc");

    // The filebeat meta schema in miniature: `_tags` carries the `@source`
    // comment dfe-schemas emits, verbatim.
    let ddl = format!(
        "CREATE TABLE {table} (
            _timestamp DateTime64(3),
            _org_id LowCardinality(String),
            _source LowCardinality(String),
            message String,
            _tags JSON COMMENT '@source: first(_tags/tags/meta/metadata.tags)'
        ) ENGINE = MergeTree() ORDER BY (_org_id, _timestamp)"
    );
    client.execute(&ddl).await.expect("create table");

    // Read the schema and the column comments back out of ClickHouse, exactly
    // as the background schema resolver does.
    let schema = client
        .fetch_table_schema(&table)
        .await
        .expect("fetch schema");
    let comments = schema.column_comments();
    assert!(
        comments
            .iter()
            .any(|(col, c)| col == "_tags" && c.contains("@source")),
        "ClickHouse must return the _tags @source comment, got {comments:?}"
    );

    // The directive cache is keyed by `db.table`, the form the pipeline routes
    // to; the bare name is what the DDL and the inserter use here.
    let qualified = format!("{}.{}", schema.database, schema.table);
    let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
    let directives: FxHashMap<String, _> = comments
        .into_iter()
        .map(|(col, comment)| (col, parse_directives(&comment)))
        .collect();
    col_meta.apply_ddl(&qualified, directives);

    // The comment compiles into a FieldMapping rule over the four sources.
    let mapping = MappingBuilder::from_config(&FieldMappingConfig::default())
        .expect("mapping builder must build")
        .build_for_table(&schema, &col_meta);
    let tags_rule = mapping
        .rules()
        .iter()
        .find(|r| r.destination == "_tags")
        .expect("the @source comment must compile into a _tags rule");
    assert_eq!(
        tags_rule.source_fields,
        vec!["_tags", "tags", "meta", "metadata.tags"]
    );

    let event = br#"{"timestamp":"2026-09-03 10:00:00.000","org_id":"acme","source":"filebeat","message":"Accepted publickey for derek","tags":["preserve_original_event","forwarded"]}"#;

    // Row 1: the json_primary extractor, which resolves @source itself.
    let extractor = HeaderExtractor::new(
        &MetadataConfig::default(),
        &RoutingConfig::default(),
        &TimestampDqConfig::default(),
    );
    let extracted = extractor
        .extract(event, &qualified, &schema, &col_meta, None)
        .fields;
    assert_eq!(
        extracted.get("_tags"),
        Some(&json!(["preserve_original_event", "forwarded"])),
        "the extractor copies the array verbatim — nothing shapes it before the write"
    );

    // Row 2: the FieldMapping rule, applied to a row that still carries `tags`.
    let mut mapped: Map<String, Value> = json!({
        "_timestamp": "2026-09-03 10:00:00.000",
        "_org_id": "acme",
        "_source": "filebeat",
        "message": "Accepted publickey for derek",
        "tags": ["preserve_original_event", "forwarded"]
    })
    .as_object()
    .unwrap()
    .clone();
    mapping.apply(&mut mapped);
    assert_eq!(
        mapped.get("_tags"),
        Some(&json!(["preserve_original_event", "forwarded"])),
        "FieldMapping::apply copies the array verbatim too"
    );

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config())
        .with_insert_format(InsertFormat::RowBinary);

    let inserted = inserter
        .insert_rows(&table, &[extracted, mapped], &[])
        .await
        .expect("an ECS tags array must not be rejected by the JSON _tags column");
    assert_eq!(inserted, 2, "both rows must land, not fail the batch");

    let stored: Vec<String> = reader
        .query(&format!("SELECT toString(_tags) AS json FROM {table}"))
        .fetch_all::<JsonText>()
        .await
        .expect("read back")
        .into_iter()
        .map(|r| r.json)
        .collect();

    assert_eq!(stored.len(), 2, "both rows must be readable back");
    for text in &stored {
        let tags: Value = serde_json::from_str(text).expect("_tags must read back as JSON");
        assert_eq!(
            tags,
            json!({"list": ["preserve_original_event", "forwarded"]}),
            "every tag must survive, in order"
        );
    }
}

// ============================================================================
// Inserter: geo points and single values bound for arrays
// ============================================================================

/// An ECS-shaped table in miniature: two geo_point columns, two Array columns
/// and the geo shapes `ch_override` allows.
async fn create_geo_table(client: &ClickHouseQueryClient, table: &str) {
    client
        .execute(&format!(
            "CREATE TABLE {table} (
                id UInt64,
                source_geo_location Point,
                destination_geo_location Point,
                related_ip Array(IPv6),
                tags Array(String),
                area Ring,
                zone Polygon,
                regions MultiPolygon,
                path LineString,
                paths MultiLineString
            ) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create the geo table");
}

/// Three rows carrying every geo_point form, a related_ip sent once as one
/// string and once as an array, and geo shapes both absent and present.
fn geo_rows() -> Vec<Map<String, Value>> {
    [
        json!({
            "id": 1u64,
            "source_geo_location": {"lat": 41.12, "lon": -71.34},
            "related_ip": "52.108.0.3",
            "tags": ["a", "b"],
        }),
        json!({
            "id": 2u64,
            "source_geo_location": "41.12,-71.34",
            "destination_geo_location": [-0.1278, 51.5074],
            "related_ip": ["10.0.0.1", "2001:db8::1"],
            "tags": "solo",
            "area": [[0, 0], [1, 0], [1, 1], [0, 0]],
            "zone": [[[0, 0], [2, 0], [2, 2], [0, 0]]],
        }),
        json!({
            "id": 3u64,
            "source_geo_location": "POINT (-71.34 41.12)",
            "destination_geo_location": {"type": "Point", "coordinates": [151.2093, -33.8688]},
            "related_ip": null,
        }),
    ]
    .into_iter()
    .map(|v| v.as_object().unwrap().clone())
    .collect()
}

/// One geo row read back: each point's x and y, the arrays as text, and each
/// shape's element count.
#[derive(clickhouse::Row, serde::Deserialize, Debug, PartialEq)]
struct GeoRow {
    id: u64,
    source_lon: f64,
    source_lat: f64,
    destination_lon: f64,
    destination_lat: f64,
    ips: Vec<String>,
    tags: Vec<String>,
    area: u64,
    zone: u64,
    regions: u64,
    path: u64,
    paths: u64,
}

/// What every insert format must store for [`geo_rows`].
fn expected_geo_rows() -> Vec<GeoRow> {
    vec![
        GeoRow {
            id: 1,
            source_lon: -71.34,
            source_lat: 41.12,
            destination_lon: 0.0,
            destination_lat: 0.0,
            ips: vec!["::ffff:52.108.0.3".into()],
            tags: vec!["a".into(), "b".into()],
            area: 0,
            zone: 0,
            regions: 0,
            path: 0,
            paths: 0,
        },
        GeoRow {
            id: 2,
            source_lon: -71.34,
            source_lat: 41.12,
            destination_lon: -0.1278,
            destination_lat: 51.5074,
            ips: vec!["::ffff:10.0.0.1".into(), "2001:db8::1".into()],
            tags: vec!["solo".into()],
            area: 4,
            zone: 1,
            regions: 0,
            path: 0,
            paths: 0,
        },
        GeoRow {
            id: 3,
            source_lon: -71.34,
            source_lat: 41.12,
            destination_lon: 151.2093,
            destination_lat: -33.8688,
            ips: vec![],
            tags: vec![],
            area: 0,
            zone: 0,
            regions: 0,
            path: 0,
            paths: 0,
        },
    ]
}

/// Insert [`geo_rows`] in `format` and read them back from the real server.
async fn geo_round_trip(test: &str, format: InsertFormat) {
    let (_infra, client, ch) = spin_up(test).await;
    let reader = ch.clone();
    let table = unique_table_name("tc_geo");
    create_geo_table(&client, &table).await;

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config()).with_insert_format(format);
    let inserted = inserter
        .insert_rows(&table, &geo_rows(), &[])
        .await
        .expect("geo points and single array values must land");
    assert_eq!(inserted, 3);

    let stored: Vec<GeoRow> = reader
        .query(&format!(
            "SELECT id, \
             tupleElement(source_geo_location, 1) AS source_lon, \
             tupleElement(source_geo_location, 2) AS source_lat, \
             tupleElement(destination_geo_location, 1) AS destination_lon, \
             tupleElement(destination_geo_location, 2) AS destination_lat, \
             arrayMap(ip -> toString(ip), related_ip) AS ips, tags, \
             length(area) AS area, length(zone) AS zone, length(regions) AS regions, \
             length(path) AS path, length(paths) AS paths \
             FROM {table} ORDER BY id"
        ))
        .fetch_all()
        .await
        .expect("read back");
    assert_eq!(stored, expected_geo_rows(), "{format}");
}

#[tokio::test(flavor = "multi_thread")]
async fn geo_points_and_single_array_values_land_over_rowbinary() {
    geo_round_trip(test_name!(), InsertFormat::RowBinary).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn geo_points_and_single_array_values_land_over_jsoneachrow() {
    geo_round_trip(test_name!(), InsertFormat::JsonEachRow).await;
}

/// The server refuses a nullable Point, so an absent Point always takes the
/// `(0, 0)` default and the encoder's `Nullable(Point)` arm is never reached
/// from a real table.
#[tokio::test(flavor = "multi_thread")]
async fn the_server_refuses_a_nullable_point_column() {
    let (_infra, client, _ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_nullable_point");
    let refused = client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64, p Nullable(Point)) ENGINE = MergeTree() ORDER BY id"
        ))
        .await;
    assert!(refused.is_err(), "Nullable(Point) was accepted");
}

/// A geo_point no form reads is the row's own fault: salvage isolates it with
/// the reason and the rows around it land at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_no_form_reads_is_dead_lettered_alone() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_bad_point");
    create_geo_table(&client, &table).await;
    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::RowBinary);
    let rows: Vec<Map<String, Value>> = (0..5u64)
        .map(|id| {
            let location = if id == 2 {
                json!("drm3btev3e86")
            } else {
                json!({"lat": 41.12, "lon": -71.34})
            };
            json!({ "id": id, "source_geo_location": location })
                .as_object()
                .unwrap()
                .clone()
        })
        .collect();

    let started = std::time::Instant::now();
    let result = inserter
        .insert_with_salvage(FlushBatch {
            table: CompactString::from(table.as_str()),
            rows,
            offsets: Vec::new(),
            raw_payloads: Vec::new(),
            reserved: Vec::new(),
        })
        .await;

    assert!(
        result.is_settled(),
        "a bad point held the batch: {:?}",
        result.disposition
    );
    assert_eq!(result.inserted, 4, "the good rows did not land");
    assert_eq!(result.failed.len(), 1, "failed: {:?}", result.failed);
    assert_eq!(result.failed[0].row_index, 2);
    assert!(
        result.failed[0].code.is_none() && result.failed[0].reason.contains("geohash"),
        "the reason does not say why: {}",
        result.failed[0].reason
    );
    // The default five retries with backoff take about 3 s per failing insert.
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "the bad point was retried: {:?}",
        started.elapsed()
    );
    assert_eq!(client.query_count(&table, None).await.expect("count"), 4);
}

// ============================================================================
// Inserter: salvage on bad row
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_batch_salvage() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_salvage");
    // id must be UInt64 — a non-numeric string will fail type coercion.
    create_simple_table(&client, &table).await;

    let config = InserterConfig {
        max_salvage_depth: 10,
        max_retries: 0, // fail fast so salvage kicks in immediately
        base_retry_delay_ms: 10,
        max_retry_delay_ms: 50,
        max_concurrent_inserts: 4,
    };
    let inserter =
        Inserter::new(client.clone(), ch, config).with_insert_format(InsertFormat::JsonEachRow);

    // Valid rows 0, 1, 2, 4, 5 and one bad row at index 3.
    let mut rows: Vec<Map<String, Value>> = Vec::new();
    for i in 0..6u64 {
        if i == 3 {
            // Deliberately bad row — id is an object not a UInt64.
            rows.push(
                json!({"id": {"nested": "bad"}, "name": "bad", "value": 3.0})
                    .as_object()
                    .unwrap()
                    .clone(),
            );
        } else {
            rows.push(
                json!({"id": i, "name": format!("row_{i}"), "value": i as f64})
                    .as_object()
                    .unwrap()
                    .clone(),
            );
        }
    }

    let batch = FlushBatch {
        table: CompactString::from(&table),
        rows,
        offsets: Vec::new(),
        raw_payloads: Vec::new(),
        reserved: Vec::new(),
    };

    let result = inserter.insert_with_salvage(batch).await;
    eprintln!(
        "salvage result: inserted={} failed={}",
        result.inserted,
        result.failed.len()
    );

    // Salvage should isolate at least the bad row.
    assert!(
        !result.failed.is_empty(),
        "expected at least one failed row from salvage; got inserted={} failed={}",
        result.inserted,
        result.failed.len()
    );
    // And still insert the good rows.
    assert!(
        result.inserted >= 1,
        "salvage should rescue at least one good row"
    );
    assert_eq!(
        result.inserted + result.failed.len(),
        6,
        "all rows must be accounted for"
    );
}

// ============================================================================
// Inserter: retry on missing table (should fail after retries exhausted)
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_retry_on_transient_error() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    // Deliberately do NOT create the table — insert must fail.
    let table = unique_table_name("tc_missing");

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config())
        .with_insert_format(InsertFormat::JsonEachRow);

    let rows = simple_rows(3);
    let err = inserter
        .insert_rows(&table, &rows, &[])
        .await
        .expect_err("insert into non-existent table must fail");

    // UNKNOWN_TABLE, held for another attempt rather than read as the rows' fault.
    assert!(
        matches!(&err, dfe_loader::Error::ClickHouse(reason) if reason.contains("server error code 60:")),
        "got: {err:?}"
    );
}

/// A loopback proxy to `ClickHouse` HTTP that answers a request naming
/// `system.tables` with code 241 and passes every other one on. A read's SQL
/// travels in the request body.
async fn refuse_comment_reads(upstream: String) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const BODY: &str = "Code: 241. DB::Exception: Memory limit exceeded";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let address = listener.local_addr().expect("proxy address").to_string();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let upstream = upstream.clone();
            tokio::spawn(async move {
                let mut server = tokio::net::TcpStream::connect(&upstream).await?;
                let (mut up, mut down) = (vec![0; 64 * 1024], vec![0; 64 * 1024]);
                loop {
                    tokio::select! {
                        read = client.read(&mut up) => {
                            let sent = &up[..read?];
                            if sent.is_empty() {
                                break;
                            }
                            if String::from_utf8_lossy(sent).contains("system.tables") {
                                let refusal = format!(
                                    "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\n\
                                     Connection: close\r\n\r\n{BODY}",
                                    BODY.len()
                                );
                                client.write_all(refusal.as_bytes()).await?;
                                break;
                            }
                            server.write_all(sent).await?;
                        }
                        read = server.read(&mut down) => {
                            let answered = &down[..read?];
                            if answered.is_empty() {
                                break;
                            }
                            client.write_all(answered).await?;
                        }
                    }
                }
                Ok::<_, std::io::Error>(())
            });
        }
    });
    address
}

/// A table COMMENT that could not be read fails the schema read, because an
/// empty one in its place would drop the table's capture mode.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_comment_read_fails_the_schema_read() {
    let (infra, client, _ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_comment_read");
    create_simple_table(&client, &table).await;
    let container = infra.clickhouse.as_ref().expect("ClickHouse container");
    let upstream = format!("{}:{}", container.host(), container.port(8123));
    let refused = ClickHouseQueryClient::new(&ClickHouseConfig {
        hosts: vec![refuse_comment_reads(upstream).await],
        database: "default".to_string(),
        username: "default".to_string(),
        password: crate::common::containers::clickhouse_password().into(),
        ..Default::default()
    })
    .expect("a client through the proxy");

    let single = refused.fetch_table_schema(&table).await.map(|_| ());
    let bulk = refused.fetch_table_schemas(&[table]).await.map(|_| ());
    for (read, result) in [("single", single), ("bulk", bulk)] {
        assert!(
            matches!(
                &result,
                Err(dfe_loader::clickhouse::ClickHouseError::Schema(reason))
                    if reason.contains("server error code 241:")
            ),
            "{read}: {result:?}"
        );
    }
}

/// The bulk read gives each existing table what its single read gives, and
/// leaves an absent table out.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn a_bulk_schema_read_matches_the_single_reads(transport: Transport) {
    let (_infra, client, _ch) = spin_up_over(&format!("bulk_schema_{transport}"), transport).await;
    let first = unique_table_name("tc_bulk_a");
    let second = unique_table_name("tc_bulk_b");
    for ddl in [
        format!(
            "CREATE TABLE {first} (a UInt64, b String COMMENT 'the b column', \
             c String MATERIALIZED upper(b)) ENGINE = MergeTree() ORDER BY a \
             COMMENT 'first table'"
        ),
        format!("CREATE TABLE {second} (z Nullable(Float64)) ENGINE = Memory"),
    ] {
        client.execute(&ddl).await.expect("create table");
    }

    let schemas = client
        .fetch_table_schemas(&[
            second.clone(),
            unique_table_name("tc_bulk_absent"),
            format!("default.{first}"),
        ])
        .await
        .expect("bulk read");

    assert_eq!(schemas.len(), 2, "the absent table has no entry");
    for table in [&first, &second] {
        let bulk = schemas
            .iter()
            .find(|schema| &schema.table == table)
            .expect("an entry for each existing table");
        let single = client.fetch_table_schema(table).await.expect("single read");
        assert_eq!(format!("{bulk:?}"), format!("{single:?}"), "{table}");
    }
}

/// A table that does not exist is an operator fix: its schema reads as absent,
/// and a `RowBinary` batch for it is held whole, never dead-lettered.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_table_is_held_not_dead_lettered(transport: Transport) {
    let (_infra, client, ch) = spin_up_over(&format!("unknown_table_{transport}"), transport).await;
    let table = unique_table_name("tc_unknown");

    let absent = client.fetch_table_schema(&table).await;
    assert!(
        matches!(
            absent,
            Err(dfe_loader::clickhouse::ClickHouseError::TableNotFound(_))
        ),
        "an absent table must read as not found: {absent:?}"
    );

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config())
        .with_insert_format(InsertFormat::RowBinary);
    let result = inserter
        .insert_with_salvage(FlushBatch {
            table: CompactString::from(table.as_str()),
            rows: simple_rows(3),
            offsets: Vec::new(),
            raw_payloads: Vec::new(),
            reserved: Vec::new(),
        })
        .await;
    assert!(
        !result.is_settled() && result.table_missing(),
        "a batch for an absent table was not held for it: {:?}",
        result.disposition
    );
    assert!(
        result.failed.is_empty(),
        "rows were dead-lettered: {:?}",
        result.failed
    );
    assert_eq!(result.inserted, 0);
}

// ============================================================================
// Inserter: concurrent inserts via semaphore
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_concurrent_inserts() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_concurrent");
    let ddl = format!(
        "CREATE TABLE {table} (
            id UInt64,
            batch_id UInt64,
            value Float64
        ) ENGINE = MergeTree() ORDER BY tuple()"
    );
    client.execute(&ddl).await.expect("create table");

    let config = InserterConfig {
        max_concurrent_inserts: 4,
        ..InserterConfig::default()
    };
    let inserter = Arc::new(
        Inserter::new(client.clone(), ch, config).with_insert_format(InsertFormat::JsonEachRow),
    );

    let rows_per_batch = 25usize;
    let batches = 10u64;

    let mut handles = Vec::new();
    for batch_id in 0..batches {
        let inserter = inserter.clone();
        let table = table.clone();
        handles.push(tokio::spawn(async move {
            let rows: Vec<Map<String, Value>> = (0..rows_per_batch)
                .map(|i| {
                    json!({
                        "id": i as u64,
                        "batch_id": batch_id,
                        "value": (i as f64) + (batch_id as f64) * 100.0
                    })
                    .as_object()
                    .unwrap()
                    .clone()
                })
                .collect();
            inserter.insert_rows(&table, &rows, &[]).await
        }));
    }

    let mut total = 0usize;
    for h in handles {
        let count = h.await.expect("join").expect("concurrent insert");
        total += count;
    }

    let expected = rows_per_batch * batches as usize;
    assert_eq!(total, expected, "report-count must equal expected");

    let persisted = client.query_count(&table, None).await.expect("count");
    assert_eq!(
        persisted, expected,
        "all concurrent rows must land in the table"
    );
}

// ============================================================================
// Inserter: schema drift recovery -- a column dropped under both caches
// ============================================================================

/// Land a batch so both schema caches hold `table`, then drop `name` from the
/// table underneath them. The next `RowBinary` insert names a column the table
/// no longer has, which the server rejects as schema drift.
async fn stale_schema_after_a_dropped_column(
    client: &Arc<ClickHouseQueryClient>,
    ch: ChClient,
    table: &str,
    refresh_on_error: bool,
) -> (Inserter, Arc<SchemaCache>) {
    create_simple_table(client, table).await;
    let schema_cache = Arc::new(SchemaCache::new(300));
    let fetched = client
        .fetch_table_schema(table)
        .await
        .expect("fetch schema");
    schema_cache.insert(table.to_string(), fetched);

    let inserter = Inserter::new(Arc::clone(client), ch, fast_fail_config())
        .with_insert_format(InsertFormat::RowBinary)
        .with_schema_cache(Arc::clone(&schema_cache))
        .with_refresh_on_error(refresh_on_error);
    let first = inserter
        .insert_rows(table, &simple_rows(3), &[])
        .await
        .expect("insert against the original schema");
    assert_eq!(first, 3);

    client
        .execute(&format!("ALTER TABLE {table} DROP COLUMN name"))
        .await
        .expect("drop column");
    (inserter, schema_cache)
}

/// The insert after the drop is refused, and the inserter itself drops both
/// cached schemas and lands the batch against the table as it is now, far
/// inside the 300 s TTL either cache would otherwise serve the old one for.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_schema_drift_recovery(transport: Transport) {
    let (_infra, client, ch) = spin_up_over(&format!("schema_drift_{transport}"), transport).await;
    let table = unique_table_name("tc_drift");
    let (inserter, schema_cache) =
        stale_schema_after_a_dropped_column(&client, ch, &table, true).await;
    assert!(
        schema_cache
            .get(&table)
            .is_some_and(|s| s.columns.iter().any(|c| c.name == "name")),
        "the loader's cache holds the schema from before the drop"
    );

    let landed = tokio::time::timeout(
        Duration::from_secs(30),
        inserter.insert_rows(&table, &simple_rows(2), &[]),
    )
    .await
    .expect("the retry must finish well inside the schema TTL");

    assert_eq!(
        landed.expect("the retry must re-read the schema and land"),
        2
    );
    assert!(
        schema_cache.get(&table).is_none(),
        "the drift error must drop the loader's cached schema"
    );
    let count = client.query_count(&table, None).await.expect("count");
    assert_eq!(
        count, 5,
        "3 rows before the drop and 2 after it are readable"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drift_error_keeps_the_cached_schema_when_refresh_on_error_is_off() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_refresh_off");
    let (inserter, schema_cache) =
        stale_schema_after_a_dropped_column(&client, ch.into(), &table, false).await;

    let landed = inserter.insert_rows(&table, &simple_rows(2), &[]).await;

    assert!(
        landed.is_err(),
        "every retry must run against the stale schema: {landed:?}"
    );
    let kept = schema_cache
        .get(&table)
        .expect("the loader's cached schema must survive the drift error");
    assert!(
        kept.columns.iter().any(|c| c.name == "name"),
        "the kept schema is the one from before the drop"
    );
    let count = client.query_count(&table, None).await.expect("count");
    assert_eq!(count, 3, "nothing lands after the drop");
}

/// A batch whose third row names one JSON path twice, in the JSON column the
/// server parses: code 117 against an unchanged table
/// is the row's own, so salvage isolates it and the rest land at once. The
/// echoed row reads like a network fault, and that must not matter.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn a_row_the_server_refuses_against_a_current_schema_is_salvaged_not_retried(
    transport: Transport,
) {
    let (_infra, client, ch) = spin_up_over(&format!("data_refusal_{transport}"), transport).await;
    let table = unique_table_name("tc_data_refusal");
    client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64, _json JSON(max_dynamic_paths=2048)) \
             ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::RowBinary);

    let rows: Vec<Map<String, Value>> = (0..5u64)
        .map(|id| json!({ "id": id }).as_object().unwrap().clone())
        .collect();
    let raw_payloads: Vec<Bytes> = (0..5u64)
        .map(|id| {
            let body = if id == 2 {
                format!(
                    r#"{{"id":{id},"detail":"timeout: connection reset by peer","a.b":1,"a":{{"b":2}}}}"#
                )
            } else {
                format!(r#"{{"id":{id}}}"#)
            };
            Bytes::from(body.into_bytes())
        })
        .collect();

    let started = std::time::Instant::now();
    let result = inserter
        .insert_with_salvage(FlushBatch {
            table: CompactString::from(table.as_str()),
            rows,
            offsets: Vec::new(),
            raw_payloads,
            reserved: Vec::new(),
        })
        .await;

    assert!(
        result.is_settled(),
        "a refusal of the row's data was held for retry: {:?}",
        result.disposition
    );
    assert_eq!(result.inserted, 4, "the good rows did not land");
    assert_eq!(result.failed.len(), 1, "failed: {:?}", result.failed);
    assert_eq!(result.failed[0].row_index, 2);
    assert!(
        result.failed[0].reason.contains("117"),
        "the reason does not carry the server's code: {}",
        result.failed[0].reason
    );
    // The default five retries with backoff take about 3 s per failing insert.
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "the refusal was retried as drift: {:?}",
        started.elapsed()
    );
    let count = client.query_count(&table, None).await.expect("count");
    assert_eq!(count, 4);
}

/// A row the table's CHECK constraint refuses (469, on no retry list) is the
/// row's own on either protocol: salvage dead-letters it and the rest land.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn a_row_a_constraint_refuses_is_dead_lettered_alone(transport: Transport) {
    let (_infra, client, ch) =
        spin_up_over(&format!("constraint_refusal_{transport}"), transport).await;
    let table = unique_table_name("tc_constraint");
    client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64, name String, value Float64, \
             CONSTRAINT not_two CHECK id != 2) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::RowBinary);

    let result = inserter
        .insert_with_salvage(FlushBatch {
            table: CompactString::from(table.as_str()),
            rows: simple_rows(5),
            offsets: (40..45).map(|at| KafkaOffset::new("t", 0, at)).collect(),
            raw_payloads: Vec::new(),
            reserved: Vec::new(),
        })
        .await;

    assert!(
        result.is_settled(),
        "a constraint refusal was held for retry: {:?}",
        result.disposition
    );
    assert_eq!(result.inserted, 4, "the good rows did not land");
    assert_eq!(result.failed.len(), 1, "failed: {:?}", result.failed);
    assert_eq!(result.failed[0].row_index, 2);
    assert_eq!(result.failed[0].code, Some(469));
    assert_eq!(result.failed[0].offset.as_ref().map(|o| o.offset), Some(42));
    assert!(
        ["Code: 469", "server error code 469"]
            .iter()
            .any(|code| result.failed[0].reason.contains(code)),
        "the reason does not carry the server's code: {}",
        result.failed[0].reason
    );
    let count = client.query_count(&table, None).await.expect("count");
    assert_eq!(count, 4);
}

/// Inserts the server started for `table`, read from `system.query_log`.
async fn inserts_started(client: &ClickHouseQueryClient, table: &str) -> usize {
    client
        .execute("SYSTEM FLUSH LOGS")
        .await
        .expect("flush the query log");
    // The server logs its flush of an async INSERT as a query of another kind.
    let inserts = format!(
        "type = 'QueryStart' AND query_kind = 'Insert' AND query LIKE 'INSERT INTO %{table}%'"
    );
    client
        .query_count("system.query_log", Some(&inserts))
        .await
        .expect("read the query log")
}

/// Each row `ids` names is stored once, beside the `_json` of its own record, and
/// no other row is.
async fn assert_stored(client: &ClickHouseQueryClient, table: &str, ids: &[usize], case: &str) {
    let count = client.query_count(table, None).await.expect("count");
    assert_eq!(count, ids.len(), "{case}");
    // `query_count` takes no function in its filter.
    let pairs = format!("{table}_pairs");
    client
        .execute(&format!(
            "CREATE VIEW {pairs} AS SELECT id, toString(_json.id) AS json_id FROM {table}"
        ))
        .await
        .expect("create the view");
    for id in ids {
        let pair = format!("id = {id} AND json_id = '{id}'");
        let count = client
            .query_count(&pairs, Some(&pair))
            .await
            .expect("count");
        assert_eq!(count, 1, "{case}: row {id}");
    }
}

/// Rows holding a value their column can't are found in the one pass that
/// encodes the batch. The rest land with one INSERT, and each refused row comes
/// back with its own column, offset and payload.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn rows_a_column_cant_hold_are_found_in_one_pass(transport: Transport) {
    const ROWS: usize = 16;
    let (_infra, client, ch) =
        spin_up_over(&format!("refused_values_{transport}"), transport).await;
    // An open native INSERT is ended even when it carries no row.
    let when_none_land = usize::from(transport == Transport::Native);
    let cases: [(&str, Vec<usize>, usize); 5] = [
        ("none", vec![], 1),
        ("quarter", (0..ROWS).skip(1).step_by(4).collect(), 1),
        ("one", vec![7], 1),
        ("first_and_last", vec![0, ROWS - 1], 1),
        ("every", (0..ROWS).collect(), when_none_land),
    ];
    for (case, bad, inserts) in cases {
        let table = unique_table_name(&format!("tc_refused_{case}"));
        client
            .execute(&format!(
                "CREATE TABLE {table} (id UInt64, wide Nullable(Int64), narrow UInt8, \
                 _json JSON) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
        let refused_column = |id: usize| {
            if id.is_multiple_of(2) {
                "wide"
            } else {
                "narrow"
            }
        };
        let payloads: Vec<String> = (0..ROWS)
            .map(|id| {
                let mut row = json!({ "id": id, "wide": 1, "narrow": 1 });
                if bad.contains(&id) {
                    row[refused_column(id)] = "0x1f".into();
                }
                row.to_string()
            })
            .collect();
        let inserter = Inserter::new(client.clone(), ch.clone(), InserterConfig::default())
            .with_insert_format(InsertFormat::RowBinary);

        let result = inserter
            .insert_with_salvage(FlushBatch {
                table: CompactString::from(table.as_str()),
                rows: payloads
                    .iter()
                    .map(|row| serde_json::from_str(row).expect("a row"))
                    .collect(),
                offsets: (0..ROWS)
                    .map(|id| KafkaOffset::new("t", 0, 40 + id as i64))
                    .collect(),
                raw_payloads: payloads.iter().cloned().map(Bytes::from).collect(),
                reserved: Vec::new(),
            })
            .await;

        assert!(result.is_settled(), "{case}: {:?}", result.disposition);
        assert_eq!(result.inserted, ROWS - bad.len(), "{case}");
        let found: Vec<usize> = result.failed.iter().map(|row| row.row_index).collect();
        assert_eq!(found, bad, "{case}");
        for row in &result.failed {
            let id = row.row_index;
            let offset = row.offset.as_ref().map(|at| at.offset);
            assert_eq!(offset, Some(40 + id as i64), "{case}");
            assert_eq!(result.batch.raw_payloads[id], payloads[id], "{case}");
            assert!(
                row.reason.contains(refused_column(id)),
                "{case}: {}",
                row.reason
            );
        }
        let good: Vec<usize> = (0..ROWS).filter(|id| !bad.contains(id)).collect();
        assert_stored(&client, &table, &good, case).await;
        assert_eq!(inserts_started(&client, &table).await, inserts, "{case}");
    }
}

/// A row refused against the cached schema of a table since altered is encoded
/// again for the table as it is, by itself. A value the new column type holds
/// lands, one it can't hold fails, and the rows beside it are stored once.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn a_row_refused_for_an_old_schema_is_encoded_for_the_new_one(transport: Transport) {
    let (_infra, client, ch) = spin_up_over(&format!("retyped_{transport}"), transport).await;
    let retype = "MODIFY COLUMN v String";
    let widen = "ADD COLUMN extra String DEFAULT ''";
    let cases = [
        ("alone", retype, vec!["0x1f"], vec![]),
        ("in_a_batch", retype, vec!["2", "0x1f", "3"], vec![]),
        ("still_refused", widen, vec!["2", "0x1f", "3"], vec![1]),
    ];
    for (case, alter, values, bad) in cases {
        let table = unique_table_name(&format!("tc_retyped_{case}"));
        client
            .execute(&format!(
                "CREATE TABLE {table} (id UInt64, v Int64) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
        let inserter = Inserter::new(client.clone(), ch.clone(), fast_fail_config())
            .with_insert_format(InsertFormat::RowBinary);
        let row = |id: usize, v: &str| {
            let row = json!({ "id": id, "v": v });
            row.as_object().expect("an object").clone()
        };
        inserter
            .insert_rows(&table, &[row(0, "1")], &[])
            .await
            .expect("insert against the original schema");
        client
            .execute(&format!("ALTER TABLE {table} {alter}"))
            .await
            .expect("alter the table");

        let result = inserter
            .insert_with_salvage(FlushBatch {
                table: CompactString::from(table.as_str()),
                rows: (1..).zip(&values).map(|(id, v)| row(id, v)).collect(),
                offsets: Vec::new(),
                raw_payloads: Vec::new(),
                reserved: Vec::new(),
            })
            .await;

        assert!(result.is_settled(), "{case}: {:?}", result.disposition);
        let failed: Vec<usize> = result.failed.iter().map(|row| row.row_index).collect();
        assert_eq!(failed, bad, "{case}: {:?}", result.failed);
        assert_eq!(result.inserted, values.len() - bad.len(), "{case}");
        for (at, value) in values.iter().enumerate() {
            let id = at + 1;
            let (sent, stored) = if bad.contains(&at) {
                (format!("id = {id}"), 0)
            } else {
                (format!("id = {id} AND v = '{value}'"), 1)
            };
            let count = client.query_count(&table, Some(&sent)).await;
            assert_eq!(count.expect("count"), stored, "{case}: {value}");
        }
    }
}

/// Rows the server refuses are found over as many flushes as it takes: each
/// stops at its deadline, and hands back what is left as far split as it got.
/// Every good row lands once and every refused one fails once.
#[test_case::test_case(Transport::Http ; "http")]
#[test_case::test_case(Transport::Native ; "native")]
#[tokio::test(flavor = "multi_thread")]
async fn a_split_cut_short_by_its_deadline_finishes_over_later_flushes(transport: Transport) {
    const ROWS: i64 = 32;
    let (_infra, client, ch) = spin_up_over(&format!("cut_short_{transport}"), transport).await;
    let table = unique_table_name("tc_cut_short");
    client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64, _json JSON, CONSTRAINT kept CHECK id % 4 != 1) \
             ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::RowBinary);
    let mut held = vec![FlushBatch {
        table: CompactString::from(table.as_str()),
        rows: (0..ROWS)
            .map(|id| json!({ "id": id }).as_object().expect("an object").clone())
            .collect(),
        offsets: (0..ROWS).map(|id| KafkaOffset::new("t", 0, id)).collect(),
        raw_payloads: (0..ROWS)
            .map(|id| Bytes::from(json!({ "id": id }).to_string()))
            .collect(),
        reserved: Vec::new(),
    }];

    let mut flushes = 0;
    let mut inserted = 0;
    let mut refused = Vec::new();
    let give_up = std::time::Instant::now() + Duration::from_secs(60);
    while !held.is_empty() {
        assert!(std::time::Instant::now() < give_up, "{held:?} never landed");
        flushes += 1;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(5);
        let results = inserter
            .insert_batches_with_salvage(std::mem::take(&mut held), Some(deadline))
            .await;
        for result in results {
            inserted += result.inserted;
            for row in &result.failed {
                assert_eq!(row.code, Some(469), "{}", row.reason);
                let offset = row.offset.as_ref().expect("its offset").offset;
                assert_eq!(result.batch.offsets[row.row_index].offset, offset);
                refused.push(offset);
            }
            if !result.is_settled() {
                assert_eq!(result.disposition, BatchDisposition::Unfinished);
                held.push(result.batch);
            }
        }
    }

    assert!(flushes > 1, "no deadline passed before the split was done");
    refused.sort_unstable();
    let bad: Vec<i64> = (0..ROWS).filter(|id| id % 4 == 1).collect();
    assert_eq!(refused, bad);
    assert_eq!(inserted, 24);
    let good: Vec<usize> = (0..32).filter(|id| id % 4 != 1).collect();
    assert_stored(&client, &table, &good, "cut short").await;
}

/// A server code no list names refuses the row, whatever the server wrote
/// beside it: an enum member the type lacks draws 691, and its message echoes
/// "timeout", which the old message matcher took for a network fault.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_refused_with_an_unlisted_code_is_salvaged_not_retried() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_unlisted_code");
    client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64, e Enum8('a' = 1, 'b' = 2)) \
             ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::JsonEachRow);
    let rows: Vec<Map<String, Value>> = (0..6u64)
        .map(|id| {
            let e = if id == 2 { "timeout" } else { "a" };
            json!({ "id": id, "e": e }).as_object().unwrap().clone()
        })
        .collect();

    let started = std::time::Instant::now();
    let result = inserter
        .insert_with_salvage(FlushBatch {
            table: CompactString::from(table.as_str()),
            rows,
            offsets: Vec::new(),
            raw_payloads: Vec::new(),
            reserved: Vec::new(),
        })
        .await;

    assert!(
        result.is_settled(),
        "the refused row was held for retry: {:?}",
        result.disposition
    );
    assert_eq!(result.inserted, 5, "the good rows did not land");
    assert_eq!(result.failed.len(), 1, "failed: {:?}", result.failed);
    assert_eq!(result.failed[0].row_index, 2);
    assert!(
        result.failed[0].reason.contains("691"),
        "the reason does not carry the server's code: {}",
        result.failed[0].reason
    );
    // The default five retries with backoff take about 3 s per failing insert.
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "the refusal was retried: {:?}",
        started.elapsed()
    );
    assert_eq!(client.query_count(&table, None).await.expect("count"), 5);
}

/// One enum value read back as its number.
#[derive(clickhouse::Row, serde::Deserialize)]
struct EnumValue {
    v: i8,
}

/// ClickHouse stores an enum number no member declares when it arrives as
/// RowBinary, so the loader refuses it: the row carrying it is dead-lettered
/// with the reason, the rows around it land, and no undeclared value is
/// stored. The column is named like a network fault, which must not hold the
/// batch.
#[tokio::test(flavor = "multi_thread")]
async fn an_enum_value_no_member_declares_is_dead_lettered_not_stored() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let reader = ch.clone();
    let table = unique_table_name("tc_enum_range");
    client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64, timeout_kind Enum8('a' = 1, 'b' = 2), \
             state Nullable(Enum8('on' = 1, 'off' = 2))) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::RowBinary);
    let rows: Vec<Map<String, Value>> = (0..6u64)
        .map(|id| {
            let kind = match id {
                2 => json!(7),
                4 => json!("b"),
                _ => json!(1),
            };
            json!({ "id": id, "timeout_kind": kind, "state": "off" })
                .as_object()
                .unwrap()
                .clone()
        })
        .collect();

    let result = inserter
        .insert_with_salvage(FlushBatch {
            table: CompactString::from(table.as_str()),
            rows,
            offsets: Vec::new(),
            raw_payloads: Vec::new(),
            reserved: Vec::new(),
        })
        .await;
    let stored: Vec<EnumValue> = reader
        .query(&format!(
            "SELECT toInt8(timeout_kind) AS v FROM {table} ORDER BY id"
        ))
        .fetch_all()
        .await
        .expect("read back");

    assert!(
        result.is_settled(),
        "the refused row held the batch: {:?}",
        result.disposition
    );
    assert_eq!(result.failed.len(), 1, "failed: {:?}", result.failed);
    assert_eq!(result.failed[0].row_index, 2);
    assert!(
        result.failed[0]
            .reason
            .contains("enum value is not one of the column's members"),
        "the reason does not say why: {}",
        result.failed[0].reason
    );
    assert_eq!(result.inserted, 5, "the good rows did not land");
    let values: Vec<i8> = stored.iter().map(|row| row.v).collect();
    assert_eq!(
        values,
        vec![1, 1, 1, 2, 1],
        "an undeclared value was stored"
    );
}

/// One INSERT spanning more partitions than `max_partitions_per_insert_block`
/// (default 100) draws `TOO_MANY_PARTS` on every retry of the same batch, so
/// it is split, and every row lands with none dead-lettered.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_over_the_partition_limit_is_split_not_held() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_partition_limit");
    client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64) ENGINE = MergeTree() PARTITION BY id ORDER BY id"
        ))
        .await
        .expect("create table");
    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::RowBinary);

    let result = inserter
        .insert_with_salvage(FlushBatch {
            table: CompactString::from(table.as_str()),
            rows: (0..150u64)
                .map(|id| json!({ "id": id }).as_object().unwrap().clone())
                .collect(),
            offsets: Vec::new(),
            raw_payloads: Vec::new(),
            reserved: Vec::new(),
        })
        .await;

    assert!(
        result.is_settled(),
        "a batch over the partition limit was held: {:?}",
        result.disposition
    );
    assert!(
        result.failed.is_empty(),
        "rows were dead-lettered: {:?}",
        result.failed
    );
    assert_eq!(result.inserted, 150);
    assert_eq!(client.query_count(&table, None).await.expect("count"), 150);
}

/// A code on the retry list holds the batch: nothing is dead-lettered and
/// nothing lands while the table refuses more parts (252).
#[tokio::test(flavor = "multi_thread")]
async fn a_row_refused_with_a_retry_code_is_held_not_dead_lettered() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_too_many_parts");
    client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64) ENGINE = MergeTree() ORDER BY id \
             SETTINGS parts_to_throw_insert = 1"
        ))
        .await
        .expect("create table");
    client
        .execute(&format!("SYSTEM STOP MERGES {table}"))
        .await
        .expect("stop merges");
    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::RowBinary);
    let batch = |ids: std::ops::Range<u64>| FlushBatch {
        table: CompactString::from(table.as_str()),
        rows: ids
            .map(|id| json!({ "id": id }).as_object().unwrap().clone())
            .collect(),
        offsets: Vec::new(),
        raw_payloads: Vec::new(),
        reserved: Vec::new(),
    };
    let first = inserter.insert_with_salvage(batch(0..1)).await;
    assert_eq!(first.inserted, 1, "the first part did not land");

    let result = inserter.insert_with_salvage(batch(1..4)).await;

    assert!(
        matches!(&result.disposition, dfe_loader::clickhouse::BatchDisposition::Retry(reason) if reason.contains("252")),
        "too many parts did not hold the batch: {:?}",
        result.disposition
    );
    assert!(
        result.failed.is_empty(),
        "rows were dead-lettered: {:?}",
        result.failed
    );
    assert_eq!(client.query_count(&table, None).await.expect("count"), 1);
}

/// One `(id, v)` row read back.
#[derive(clickhouse::Row, serde::Deserialize, Debug, PartialEq)]
struct IdAndV {
    id: u64,
    v: u16,
}

/// A failed query's code and message, read from `system.query_log`.
#[derive(clickhouse::Row, serde::Deserialize, Debug)]
struct QueryException {
    exception_code: i32,
    exception: String,
}

/// Ten rows encoded for `v UInt8` do not fit a table since widened to
/// `v UInt16`. The server must refuse them, the retry must encode for the new
/// type under a table name with no database, and only the ten rows as sent may
/// land.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_encoded_for_an_old_column_type_is_refused_then_lands_as_sent() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let reader = ch.clone();
    let table = unique_table_name("tc_type_change_batch");
    client
        .execute(&format!(
            "CREATE TABLE {table} (id UInt64, v UInt8) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let inserter = Inserter::new(client.clone(), ch, fast_fail_config())
        .with_insert_format(InsertFormat::RowBinary);
    let rows = |ids: std::ops::Range<u64>| -> Vec<Map<String, Value>> {
        ids.map(|id| json!({ "id": id, "v": 5 }).as_object().unwrap().clone())
            .collect()
    };
    inserter
        .insert_rows(&table, &rows(0..1), &[])
        .await
        .expect("insert against the original schema");

    client
        .execute(&format!("ALTER TABLE {table} MODIFY COLUMN v UInt16"))
        .await
        .expect("widen the column");

    let second = inserter.insert_rows(&table, &rows(10..20), &[]).await;
    let stored: Vec<IdAndV> = reader
        .query(&format!("SELECT id, v FROM {table} ORDER BY id"))
        .fetch_all::<IdAndV>()
        .await
        .expect("read back");
    client
        .execute("SYSTEM FLUSH LOGS")
        .await
        .expect("flush the query log");
    let refused: Vec<QueryException> = reader
        .query(
            "SELECT exception_code, exception FROM system.query_log \
             WHERE type = 'ExceptionWhileProcessing' AND query LIKE ?",
        )
        .bind(format!("INSERT INTO %{table}%"))
        .fetch_all::<QueryException>()
        .await
        .expect("read the query log");

    assert_eq!(
        second.as_ref().ok(),
        Some(&10),
        "the retry did not land the batch: {second:?}"
    );
    let expected: Vec<IdAndV> = (0..1).chain(10..20).map(|id| IdAndV { id, v: 5 }).collect();
    assert_eq!(stored, expected, "the table holds rows nobody sent");
    assert!(
        refused
            .iter()
            .any(|q| q.exception_code != 0 && !q.exception.is_empty()),
        "the server never refused the bytes encoded for UInt8: {refused:?}"
    );
}

/// A JSONEachRow row that doesn't match its table lands with what fits.
#[tokio::test]
async fn a_jsoneachrow_row_of_another_shape_lands_with_what_fits() {
    let (_infra, client, unified) = spin_up(test_name!()).await;
    let table = unique_table_name("json_shape");
    create_simple_table(&client, &table).await;
    let inserter = Inserter::new(Arc::clone(&client), unified, InserterConfig::default())
        .with_insert_format(InsertFormat::JsonEachRow);
    let cases = [
        (json!({"id": 1, "name": 1.5}), "id = 1 AND name = '1.5'"),
        (json!({"id": 2}), "id = 2 AND name = ''"),
        (
            json!({"id": 3, "name": "x", "extra": "y"}),
            "id = 3 AND name = 'x'",
        ),
    ];
    for (row, landed) in cases {
        let row = row.as_object().expect("an object").clone();
        inserter
            .insert_rows(&table, std::slice::from_ref(&row), &[])
            .await
            .unwrap_or_else(|e| panic!("{row:?}: {e}"));
        let count = client.query_count(&table, Some(landed)).await;
        assert_eq!(count.expect("count"), 1, "{landed}");
    }
}

// ============================================================================
// Inserter: empty batch is a no-op
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_empty_batch() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_empty");
    create_simple_table(&client, &table).await;

    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::JsonEachRow);

    let empty: Vec<Map<String, Value>> = Vec::new();
    let n = inserter
        .insert_rows(&table, &empty, &[])
        .await
        .expect("empty insert must be a no-op");
    assert_eq!(n, 0, "empty batch reports 0 rows");

    let count = client.query_count(&table, None).await.expect("count");
    assert_eq!(count, 0, "no rows should have been written");
}

// ============================================================================
// Inserter: huge batch
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_huge_batch() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_huge");
    create_simple_table(&client, &table).await;

    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::JsonEachRow);

    let row_count: usize = 10_000;
    let rows = simple_rows(row_count);

    let start = std::time::Instant::now();
    let inserted = inserter
        .insert_rows(&table, &rows, &[])
        .await
        .expect("huge insert must succeed");
    let elapsed = start.elapsed();

    assert_eq!(inserted, row_count);
    eprintln!(
        "huge batch: {row_count} rows in {elapsed:?} ({:.0} rows/sec)",
        row_count as f64 / elapsed.as_secs_f64()
    );

    let count = client.query_count(&table, None).await.expect("count");
    assert_eq!(count, row_count, "all 10k rows must land");
}

// ============================================================================
// Inserter: offset accounting via FlushBatch
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_inserter_with_offset_commit() {
    let (_infra, client, ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_offsets");
    create_simple_table(&client, &table).await;

    let inserter = Inserter::new(client.clone(), ch, InserterConfig::default())
        .with_insert_format(InsertFormat::JsonEachRow);

    let rows = simple_rows(4);
    let offsets: Vec<KafkaOffset> = (0..4i64)
        .map(|i| KafkaOffset {
            topic: Arc::from("events"),
            partition: 0,
            offset: 1000 + i,
            token: None,
        })
        .collect();

    let batch = FlushBatch {
        table: CompactString::from(&table),
        rows,
        offsets: offsets.clone(),
        raw_payloads: Vec::new(),
        reserved: Vec::new(),
    };

    let result = inserter.insert_with_salvage(batch).await;
    assert_eq!(result.inserted, 4, "all rows should be inserted");
    assert!(
        result.failed.is_empty(),
        "no failures on a well-formed batch"
    );

    // The caller (BufferManager) uses `offsets` to commit — verify our batch
    // had the expected structure by reading back from CH.
    let count = client.query_count(&table, None).await.expect("count");
    assert_eq!(count, 4);
}

// ============================================================================
// ClickHouseQueryClient: DDL & query surface
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
async fn test_client_http_create_database() {
    let (_infra, client, _ch) = spin_up(test_name!()).await;
    let db = format!("testdb_{}", crate::common::epoch_millis());

    client
        .execute(&format!("CREATE DATABASE {db}"))
        .await
        .expect("CREATE DATABASE must succeed");

    // Sanity: creating again should fail without IF NOT EXISTS.
    let dup = client.execute(&format!("CREATE DATABASE {db}")).await;
    assert!(
        dup.is_err(),
        "duplicate CREATE DATABASE should error without IF NOT EXISTS"
    );

    client
        .execute(&format!("DROP DATABASE {db}"))
        .await
        .expect("DROP DATABASE must succeed");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_client_http_create_table() {
    let (_infra, client, _ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_ct");

    // Table with various ClickHouse types — covers the type parser path.
    let ddl = format!(
        "CREATE TABLE {table} (
            id UInt64,
            name String,
            count Int32,
            price Decimal(10, 2),
            tags Array(String),
            props Map(String, String),
            when DateTime64(3),
            maybe Nullable(Float64)
        ) ENGINE = MergeTree() ORDER BY id"
    );
    client.execute(&ddl).await.expect("create table");

    assert!(
        client.table_exists(&table).await.expect("exists"),
        "table_exists must return true"
    );

    let schema = client
        .fetch_table_schema(&table)
        .await
        .expect("fetch schema");
    assert_eq!(schema.columns.len(), 8, "all 8 columns must be reported");

    // Column names present and in order.
    let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "id", "name", "count", "price", "tags", "props", "when", "maybe"
        ]
    );

    // "id" is in the sorting key (ORDER BY id).
    let id_col = schema
        .columns
        .iter()
        .find(|c| c.name == "id")
        .expect("id column");
    assert!(
        id_col.is_in_sorting_key,
        "id must be flagged as sorting key member"
    );

    // Nullable detection.
    let maybe = schema
        .columns
        .iter()
        .find(|c| c.name == "maybe")
        .expect("maybe column");
    assert!(
        maybe.parsed_type.nullable,
        "Nullable(Float64) must be detected as nullable"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_client_http_query_system_columns() {
    let (_infra, client, _ch) = spin_up(test_name!()).await;
    let table = unique_table_name("tc_syscols");

    let ddl = format!(
        "CREATE TABLE {table} (
            a UInt64,
            b String COMMENT 'the b column',
            c Float64
        ) ENGINE = MergeTree() ORDER BY a"
    );
    client.execute(&ddl).await.expect("create table");

    // fetch_table_schema goes through system.columns and TableSchema parsing.
    let schema = client
        .fetch_table_schema(&table)
        .await
        .expect("schema fetch");
    assert_eq!(schema.database, "default");
    assert_eq!(schema.table, table);
    assert_eq!(schema.columns.len(), 3);

    // Positions should be 1-based and monotonic.
    let positions: Vec<u64> = schema.columns.iter().map(|c| c.position).collect();
    assert_eq!(positions, vec![1, 2, 3]);

    let comments = schema.column_comments();
    assert_eq!(
        comments.get("b").map(String::as_str),
        Some("the b column"),
        "b's comment must be returned"
    );

    // list_tables must include our fresh table.
    let tables = client.list_tables().await.expect("list");
    assert!(
        tables.iter().any(|t| t == &table),
        "list_tables should include {table}"
    );

    // query_count on an empty table.
    let empty = client.query_count(&table, None).await.expect("count");
    assert_eq!(empty, 0, "empty table count must be zero");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_client_http_invalid_query() {
    let (_infra, client, _ch) = spin_up(test_name!()).await;

    // Malformed SQL.
    let err = client
        .execute("SELECT not valid sql at all;;")
        .await
        .expect_err("invalid SQL must return an error");
    let msg = err.to_string();
    assert!(
        !msg.is_empty(),
        "error must carry a message from ClickHouse, got empty"
    );

    // Nonexistent table.
    let missing = unique_table_name("does_not_exist");
    let err2 = client
        .fetch_table_schema(&missing)
        .await
        .expect_err("fetch_table_schema on a missing table must return an error");
    let msg2 = err2.to_string().to_lowercase();
    assert!(
        msg2.contains("not found")
            || msg2.contains("no columns")
            || msg2.contains("doesn't exist")
            || msg2.contains("does not exist"),
        "error for missing table should mention not-found; got: {err2}"
    );

    // table_exists returns Ok(false), not Err, for missing tables.
    let exists = client
        .table_exists(&missing)
        .await
        .expect("table_exists must not propagate not-found as an error");
    assert!(!exists, "missing table exists() must be false");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_client_http_unicode_table_name() {
    let (_infra, client, _ch) = spin_up(test_name!()).await;
    // Backtick-quoted identifier with unicode characters.
    let table = "événements_тест";

    // Use backticks to quote unicode identifiers.
    let ddl = format!(
        "CREATE TABLE `{table}` (
            id UInt64,
            label String
        ) ENGINE = MergeTree() ORDER BY id"
    );
    client
        .execute(&ddl)
        .await
        .expect("unicode identifier DDL must work");

    // The query client accepts the bare name and will backtick-escape on its
    // end. table_exists internally parses db.table.
    assert!(
        client.table_exists(table).await.expect("exists lookup"),
        "unicode table must be detected as existing"
    );

    let schema = client
        .fetch_table_schema(table)
        .await
        .expect("unicode schema fetch");
    assert_eq!(schema.columns.len(), 2, "two columns on unicode table");

    // Cleanup.
    client
        .execute(&format!("DROP TABLE `{table}`"))
        .await
        .expect("drop unicode table");
}

// ============================================================================
// Inserter: the whole common header survives an RFC3339 event timestamp (#144)
// ============================================================================

/// The common header read back as text.
#[derive(clickhouse::Row, serde::Deserialize)]
struct CommonHeader {
    timestamp: String,
    source: String,
    raw: String,
    json: String,
    tags: String,
    message: String,
}

/// The per-source table dfe-engine builds: the timeseries header profile
/// verbatim (types, `@source` comments and all) plus two columns
/// off the filebeat meta schema. Hyphenated, because a source name is DNS-1123
/// and the table takes it verbatim.
async fn create_per_source_table(client: &ClickHouseQueryClient, table: &str) {
    let ddl = format!(
        "CREATE TABLE `{table}` (
            `_timestamp_load` DateTime64(3, 'UTC') DEFAULT now64(3) COMMENT '@generated: now64(3) - Insertion timestamp (ms precision)',
            `_timestamp` DateTime64(3, 'UTC') COMMENT '@source: first(timestamp/@timestamp/_timestamp) | now() - Event timestamp from source data',
            `_timestamp_received` DateTime64(3, 'UTC') COMMENT '@source: first(timestamp_received/received_at) - When the event was first received',
            `_uuid` Nullable(UUID) DEFAULT generateUUIDv7() COMMENT '@generated: generateUUIDv7() - Time-ordered unique event identifier',
            `_org_id` LowCardinality(String) COMMENT '@source: org_id - Tenant/organisation identifier',
            `_source` LowCardinality(Nullable(String)) COMMENT '@source: first(_source) | topic_name - Data source label',
            `_raw` Nullable(String) COMMENT 'Original event payload as text, when capture_mode writes one',
            `_json` JSON(max_dynamic_paths = 2048) COMMENT 'Original event payload as structured JSON, when capture_mode writes one',
            `_tags` JSON COMMENT '@source: first(_tags/tags/meta/metadata.tags) - Event metadata tags',
            `message` String COMMENT '@source: message - Log line content',
            `source_ip` Nullable(IPv6) COMMENT '@source: source.ip - Source address (ECS source.ip)'
        ) ENGINE = MergeTree() ORDER BY (_timestamp_load, _timestamp, _org_id)"
    );
    client
        .execute(&ddl)
        .await
        .expect("per-source table create must succeed");
}

/// Drive the real header pass over #144's event and assert every common-header
/// column lands. The event's `timestamp` is RFC3339 with a `Z`, which is what
/// both transforms and the receiver emit.
async fn common_header_survives(test: &str, format: InsertFormat) {
    use dfe_loader::column_meta::{ColumnDirectivesConfig, ColumnMetaCache, parse_directives};
    use dfe_loader::config::{MetadataConfig, RoutingConfig, TimestampDqConfig};
    use dfe_loader::transform::HeaderExtractor;
    use rustc_hash::FxHashMap;

    let (_infra, client, ch) = spin_up(test).await;
    let reader = ch.clone();
    // Hyphenated like a source name, and one per test on the shared server.
    let table = format!("filebeat-vector-{}", std::process::id());
    create_per_source_table(&client, &table).await;

    // Read the schema and comments back out of ClickHouse, as the background
    // schema resolver does.
    let schema = client
        .fetch_table_schema(&table)
        .await
        .expect("fetch schema");
    let comments = schema.column_comments();
    let qualified = format!("{}.{}", schema.database, schema.table);
    let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
    let directives: FxHashMap<String, _> = comments
        .into_iter()
        .map(|(col, comment)| (col, parse_directives(&comment)))
        .collect();
    col_meta.apply_ddl(&qualified, directives);

    // #144's event, verbatim off the topic.
    let payload = br#"{"_source":"filebeat-vector","_timestamp_receiver":1788760433385,"message":"ws21 probe: a line no filebeat module claims","tags":["filebeat_unmatched"],"timestamp":"2026-09-07T05:53:53.385Z","topic":"filebeat-vector_land"}"#;

    // The topic the processor derives the source from, so the `| topic_name`
    // fallback on `_source` is exercised the way production calls it.
    let extractor = HeaderExtractor::new(
        &MetadataConfig::default(),
        &RoutingConfig::default(),
        &TimestampDqConfig::default(),
    );
    let mut row = extractor
        .extract(
            payload,
            &qualified,
            &schema,
            &col_meta,
            Some("filebeat-vector"),
        )
        .fields;
    // The processor's capture step, which the extractor does not do.
    row.insert(
        "_raw".to_string(),
        Value::String(String::from_utf8(payload.to_vec()).expect("utf-8 payload")),
    );

    let inserter = Inserter::new(client.clone(), ch, fast_fail_config()).with_insert_format(format);
    let raw: Bytes = Bytes::copy_from_slice(payload);
    let inserted = inserter
        .insert_rows(&qualified, &[row], &[raw])
        .await
        .expect("an RFC3339 event timestamp must not reject the batch");
    assert_eq!(inserted, 1, "the row must land, not fail the batch");

    let stored = reader
        .query(&format!(
            "SELECT toString(_timestamp) AS timestamp, \
             ifNull(toString(_source), '') AS source, ifNull(toString(_raw), '') AS raw, \
             toString(_json) AS json, toString(_tags) AS tags, message FROM `{table}`"
        ))
        .fetch_all::<CommonHeader>()
        .await
        .expect("read back");

    assert_eq!(stored.len(), 1, "the row must be readable back");
    let got = &stored[0];
    assert_eq!(
        got.timestamp, "2026-09-07 05:53:53.385",
        "_timestamp must carry the event's own time, not epoch zero"
    );
    assert_eq!(
        got.source, "filebeat-vector",
        "_source must say where it came from"
    );
    assert_eq!(
        serde_json::from_str::<Value>(&got.tags).expect("_tags is JSON"),
        json!({"list": ["filebeat_unmatched"]}),
        "_tags must carry the ECS tags list"
    );
    assert_eq!(
        got.raw.as_bytes(),
        payload.as_slice(),
        "_raw must be the payload"
    );
    assert_eq!(
        serde_json::from_str::<Value>(&got.json).expect("_json is JSON"),
        serde_json::from_slice::<Value>(payload).expect("payload is JSON"),
        "_json must be the payload as structured JSON"
    );
    assert_eq!(got.message, "ws21 probe: a line no filebeat module claims");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_common_header_survives_rfc3339_timestamp_rowbinary_144() {
    common_header_survives(test_name!(), InsertFormat::RowBinary).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_common_header_survives_rfc3339_timestamp_jsoneachrow_144() {
    common_header_survives(test_name!(), InsertFormat::JsonEachRow).await;
}
