// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! One message's records are counted at what they cost in memory, so a message
//! at the record cap lands inside the pod's limit.
//!
//! Runs the real orchestrator on the Kafka transport against Kafka and
//! `ClickHouse` containers.
//!
//! Gated behind `#[cfg(feature = "testcontainers")]`.

#![cfg(feature = "testcontainers")]

use std::time::Duration;

use dfe_loader::config::Config;
use rdkafka::ClientConfig;
use rdkafka::producer::FutureProducer;
use scalo::deployment::test_support::{assert_peak_memory, memory_quantity_bytes};

use super::grpc_outage::{clickhouse_address, query_client};
use super::kafka_offset_floor::{kafka_bootstrap, kafka_loader, produce, start_loader};
use super::kafka_transport_e2e::ensure_topic;
use crate::common::clickhouse_client::ClickHouseTestExt;
use crate::common::containers::TestInfrastructure;
use crate::common::unique_table_name;
use crate::test_name;

/// The most records one message splits into at the contract's memory limit.
const RECORDS: usize = 200_000;

/// How long the message has to land.
const BUDGET: Duration = Duration::from_secs(120);

/// Needs process-per-test (nextest): the peak is the process's own.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_at_the_record_cap_lands_inside_the_pods_memory() {
    let resources = Config::deployment_contract().resources;
    let pod = memory_quantity_bytes(&resources.limits.memory).expect("the contract's limit");

    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let landing = unique_table_name("record_memory");
    let columns: Vec<String> = (0..50).map(|n| format!("f{n} Nullable(String)")).collect();
    direct
        .execute(&format!(
            "CREATE TABLE default.{landing} (\
               _timestamp DateTime64(3), _timestamp_received DateTime64(3), \
               _org_id LowCardinality(String), _source LowCardinality(String), \
               _json JSON, {}\
             ) ENGINE = MergeTree() ORDER BY _timestamp",
            columns.join(", ")
        ))
        .await
        .expect("create table");
    let topic = format!("record-memory-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    // What the guard takes for itself in a pod with that limit.
    config.memory.limit_bytes = usize::try_from(pod * 85 / 100).expect("fits");
    config.buffer.flush_rows = 20_000;
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("message.max.bytes", "10000000")
        .set("compression.type", "zstd")
        .create()
        .expect("producer");
    produce(&producer, &topic, &"{\"f0\":1}\n".repeat(RECORDS)).await;

    let (shutdown, loader) = start_loader(config);
    let table = format!("default.{landing}");
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut landed = 0;
    while landed < RECORDS && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        landed = direct.query_count(&table, None).await.expect("count");
    }

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await;

    assert_eq!(landed, RECORDS, "every record of the message lands");
    assert_peak_memory(test_name!(), &resources);
}
