// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! A record an external pipeline writes as text lands as its fields when its
//! topic has autoparse on, and as it would without autoparse otherwise.
//!
//! Runs the real orchestrator on the Kafka transport against Kafka and
//! `ClickHouse` containers, with the DLQ on as it is by default.
//!
//! Gated behind `#[cfg(feature = "testcontainers")]`.

#![cfg(feature = "testcontainers")]

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use dfe_loader::config::{AutoparseConfig, ExternalTopic};

use super::grpc_outage::{clickhouse_address, dead_letters, query_client, with_file_dlq};
use super::kafka_offset_floor::{kafka_bootstrap, kafka_loader, produce, start_loader};
use super::kafka_transport_e2e::{ensure_topic, make_producer, wait_for_topics};
use crate::common::containers::TestInfrastructure;
use crate::common::unique_table_name;
use crate::test_name;

/// How long the records have to land.
const BUDGET: Duration = Duration::from_secs(90);

/// The landing table dfe-engine builds from the timeseries header profile,
/// with two of the fields a hit extracts as columns.
async fn create_landing_table(clickhouse: &str, table: &str) {
    let ddl = format!(
        "CREATE TABLE default.`{table}` (
            `_timestamp_load` DateTime64(3, 'UTC') DEFAULT now64(3) COMMENT '@generated: now64(3) - Insertion timestamp (ms precision)',
            `_timestamp` DateTime64(3, 'UTC') COMMENT '@source: first(timestamp/@timestamp/_timestamp) | now() - Event timestamp from source data',
            `_org_id` LowCardinality(String) COMMENT '@source: org_id - Tenant/organisation identifier',
            `_source` LowCardinality(Nullable(String)) COMMENT '@source: first(_source) | topic_name - Data source label',
            `_raw` Nullable(String) COMMENT '@captured: raw_payload - Original event payload as text (full-text indexed)',
            `_json` JSON(max_dynamic_paths = 2048) COMMENT '@captured: raw_payload as JSON - Original event payload as structured JSON',
            `marker` Nullable(String),
            `device_vendor` Nullable(String)
        ) ENGINE = MergeTree() ORDER BY (_timestamp_load, _org_id)"
    );
    query_client(clickhouse)
        .execute(&ddl)
        .await
        .expect("create the landing table");
}

/// What a landed row holds.
#[derive(Debug, PartialEq, Eq)]
struct Row {
    /// The `marker` column, `None` when the record sent no `marker`.
    marker: Option<String>,
    device_vendor: Option<String>,
    raw: Option<String>,
    source: Option<String>,
    org: String,
}

/// Every row of `table`, keyed by its `marker` column, else by `_marker` in
/// its `_json`.
async fn landed(clickhouse: &str, table: &str) -> BTreeMap<String, Row> {
    let sql = format!(
        "SELECT marker, device_vendor, _raw, _source, _org_id, _json \
         FROM default.`{table}` FORMAT JSONEachRow"
    );
    let Ok(response) = reqwest::Client::new()
        .get(format!("http://{clickhouse}/"))
        .basic_auth(
            "default",
            Some(crate::common::containers::clickhouse_password()),
        )
        .query(&[("query", sql.as_str())])
        .send()
        .await
    else {
        return BTreeMap::new();
    };
    let body = response.text().await.unwrap_or_default();
    let text = |row: &serde_json::Value, key: &str| row[key].as_str().map(str::to_string);
    body.lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter_map(|row| {
            let marker = text(&row, "marker");
            let key = marker.clone().or_else(|| text(&row["_json"], "_marker"))?;
            let landed = Row {
                marker,
                device_vendor: text(&row, "device_vendor"),
                raw: text(&row, "_raw"),
                source: text(&row, "_source"),
                org: text(&row, "_org_id").unwrap_or_default(),
            };
            Some((key, landed))
        })
        .collect()
}

fn external(topic: &str, source: &str, autoparse: AutoparseConfig) -> ExternalTopic {
    ExternalTopic {
        topic: topic.to_string(),
        org_id: "acme".to_string(),
        allowed_org_ids: vec![],
        source: source.to_string(),
        allowed_sources: vec![],
        autoparse,
    }
}

/// One loader reads three external topics: autoparse on with the default
/// candidates, on with `cef` alone, and off.
#[tokio::test(flavor = "multi_thread")]
async fn an_external_topic_loads_a_record_as_the_fields_its_format_holds() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;

    let landing = unique_table_name("autoparse");
    create_landing_table(&clickhouse, &landing).await;
    let on = format!("ap-on-{landing}");
    let cef_only = format!("ap-cef-{landing}");
    let off = format!("ap-off-{landing}");
    for topic in [&on, &cef_only, &off] {
        ensure_topic(&bootstrap, topic).await;
    }
    // A topic missing when the loader subscribes waits for librdkafka's next
    // metadata refresh, minutes past the budget.
    wait_for_topics(&bootstrap, &[&on, &cef_only, &off]).await;

    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let group = format!("dfe-{landing}");
    let mut config = kafka_loader(&bootstrap, &on, &group, clickhouse.clone(), &landing);
    config.kafka.topics = vec![on.clone(), cef_only.clone(), off.clone()];
    with_file_dlq(&mut config, dlq_dir.path());
    let enabled = |candidates: Option<&[&str]>| AutoparseConfig {
        enabled: true,
        candidates: candidates.map(|c| c.iter().map(ToString::to_string).collect()),
    };
    config.routing.external_topics = vec![
        external(&on, &landing, enabled(None)),
        external(&cef_only, &landing, enabled(Some(&["cef"]))),
        external(&off, &landing, AutoparseConfig::default()),
    ];
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);

    let cef = |marker: &str| {
        format!("CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1 marker={marker}")
    };
    let gelf = |marker: &str| {
        format!(
            r#"{{"version":"1.1","host":"web-1","short_message":"disk full","_marker":"{marker}"}}"#
        )
    };
    let free_text = "a line no format takes";
    let records = [
        (&on, cef("cef-on")),
        (&on, gelf("gelf-on")),
        (&on, r#"{"marker":"json-on","n":1}"#.to_string()),
        (&on, free_text.to_string()),
        (&cef_only, r#"{"marker":"json-cef","n":2}"#.to_string()),
        (&off, cef("cef-off")),
        (&off, gelf("gelf-off")),
    ];
    for (topic, payload) in &records {
        produce(&producer, topic, payload).await;
    }

    let landing_keys = ["cef-on", "gelf-on", "json-on", "json-cef", "gelf-off"];
    let refused: BTreeSet<String> = [free_text.to_string(), cef("cef-off")].into();
    let deadline = tokio::time::Instant::now() + BUDGET;
    let (rows, dead) = loop {
        let rows = landed(&clickhouse, &landing).await;
        let dead: BTreeSet<String> = dead_letters(dlq_dir.path())
            .into_iter()
            .map(|entry| String::from_utf8_lossy(&entry.payload).into_owned())
            .collect();
        let done = rows.len() >= landing_keys.len() && refused.is_subset(&dead);
        if done || tokio::time::Instant::now() >= deadline {
            break (rows, dead);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let reasons: Vec<String> = dead_letters(dlq_dir.path())
        .into_iter()
        .map(|entry| entry.reason)
        .collect();

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = query_client(&clickhouse)
        .execute(&format!("DROP TABLE IF EXISTS default.`{landing}`"))
        .await;

    let row = |marker: Option<&str>, device_vendor: Option<&str>| Row {
        marker: marker.map(str::to_string),
        device_vendor: device_vendor.map(str::to_string),
        raw: None,
        source: Some(landing.clone()),
        org: "acme".to_string(),
    };
    // (key, the row it lands as)
    let want: BTreeMap<String, Row> = [
        ("cef-on", row(Some("cef-on"), Some("Acme"))),
        ("gelf-on", row(Some("gelf-on"), None)),
        ("json-on", row(Some("json-on"), None)),
        ("json-cef", row(Some("json-cef"), None)),
        ("gelf-off", row(None, None)),
    ]
    .into_iter()
    .map(|(key, landed)| (key.to_string(), landed))
    .collect();
    assert_eq!(
        rows, want,
        "a hit lands its fields with _raw NULL, and a JSON miss or a topic with autoparse off lands as sent"
    );
    assert_eq!(
        dead, refused,
        "a text line no format takes, or on a topic with autoparse off, is refused as before"
    );
    assert!(
        reasons
            .iter()
            .all(|reason| reason.contains("payload is not JSON")),
        "{reasons:?}"
    );
}
