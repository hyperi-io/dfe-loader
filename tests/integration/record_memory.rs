// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! A message's records are counted at what they cost in memory, and so is a
//! record alone, so neither takes the loader past its pod's limit.
//!
//! Runs the real orchestrator on the Kafka transport against Kafka and
//! `ClickHouse` containers. Each test needs a process of its own (nextest),
//! because the peak it checks is the process's.
//!
//! Gated behind `#[cfg(feature = "testcontainers")]`.

#![cfg(feature = "testcontainers")]

use std::time::Duration;

use dfe_loader::config::Config;
use rdkafka::ClientConfig;
use rdkafka::producer::FutureProducer;
use scalo::deployment::ResourcesContract;
use scalo::deployment::test_support::{assert_peak_memory, memory_quantity_bytes};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::grpc_outage::{clickhouse_address, dead_letters, query_client, with_file_dlq};
use super::kafka_offset_floor::{
    kafka_bootstrap, kafka_loader, produce, start_loader, wait_committed,
};
use super::kafka_transport_e2e::ensure_topic;
use crate::common::clickhouse_client::ClickHouseTestExt;
use crate::common::containers::TestInfrastructure;
use crate::common::unique_table_name;
use crate::test_name;

/// The most records one message splits into at the contract's memory limit.
const RECORDS: usize = 200_000;

/// How long the records have to land.
const BUDGET: Duration = Duration::from_secs(120);

/// A loader held to the contract's memory limit, reading one topic into one table.
struct Pod {
    infra: TestInfrastructure,
    resources: ResourcesContract,
    bootstrap: String,
    clickhouse: String,
    table: String,
    topic: String,
    group: String,
    producer: FutureProducer,
    dlq_dir: tempfile::TempDir,
}

impl Pod {
    async fn new(test: &str) -> Self {
        let infra = TestInfrastructure::new(test, true, true).await;
        let clickhouse = clickhouse_address(&infra).await;
        let bootstrap = kafka_bootstrap(&infra).await;
        let table = unique_table_name("record_memory");
        let columns: Vec<String> = (0..50).map(|n| format!("f{n} Nullable(String)")).collect();
        query_client(&clickhouse)
            .execute(&format!(
                "CREATE TABLE default.{table} (\
                   _timestamp DateTime64(3), _timestamp_received DateTime64(3), \
                   _org_id LowCardinality(String), _source LowCardinality(String), \
                   _json JSON, {}\
                 ) ENGINE = MergeTree() ORDER BY _timestamp",
                columns.join(", ")
            ))
            .await
            .expect("create table");
        let topic = format!("record-memory-{table}");
        ensure_topic(&bootstrap, &topic).await;
        let producer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("message.max.bytes", "20000000")
            .set("compression.type", "zstd")
            .create()
            .expect("producer");
        Self {
            infra,
            resources: Config::deployment_contract().resources,
            group: format!("dfe-{table}"),
            bootstrap,
            clickhouse,
            table,
            topic,
            producer,
            dlq_dir: tempfile::tempdir().expect("DLQ spool directory"),
        }
    }

    async fn send(&self, payload: &str) -> i64 {
        produce(&self.producer, &self.topic, payload).await
    }

    fn start(&self) -> (CancellationToken, JoinHandle<()>) {
        let mut config = kafka_loader(
            &self.bootstrap,
            &self.topic,
            &self.group,
            self.clickhouse.clone(),
            &self.table,
        );
        with_file_dlq(&mut config, self.dlq_dir.path());
        // What the guard takes for itself in a pod with that limit.
        let pod = memory_quantity_bytes(&self.resources.limits.memory).expect("the limit");
        config.memory.limit_bytes = usize::try_from(pod * 85 / 100).expect("fits");
        config.buffer.flush_rows = 20_000;
        start_loader(config)
    }

    /// The rows landed once there are `want`, or when the budget runs out.
    async fn landed(&self, want: usize) -> usize {
        let direct = query_client(&self.clickhouse);
        let table = format!("default.{}", self.table);
        let deadline = tokio::time::Instant::now() + BUDGET;
        loop {
            let landed = direct.query_count(&table, None).await.expect("count");
            if landed >= want || tokio::time::Instant::now() >= deadline {
                return landed;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn stop(self, loader: (CancellationToken, JoinHandle<()>)) {
        loader.0.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(30), loader.1).await;
        let _ = query_client(&self.clickhouse)
            .execute(&format!("DROP TABLE IF EXISTS default.{}", self.table))
            .await;
        drop(self.infra);
    }
}

/// A record holding a list of `n` lists.
fn lists(n: usize) -> String {
    format!(r#"{{"unmapped":[{}]}}"#, vec!["[1]"; n].join(","))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_at_the_record_cap_lands_inside_the_pods_memory() {
    let pod = Pod::new(test_name!()).await;
    pod.send(&"{\"f0\":1}\n".repeat(RECORDS)).await;

    let loader = pod.start();
    let landed = pod.landed(RECORDS).await;
    let resources = pod.resources.clone();
    pod.stop(loader).await;

    assert_eq!(landed, RECORDS, "every record of the message lands");
    assert_peak_memory(test_name!(), &resources);
}

/// Two records that would each take the pod's memory are dead-lettered with a
/// reason and committed past, and the record behind them lands.
#[tokio::test(flavor = "multi_thread")]
async fn records_past_their_memory_bound_are_dead_lettered_and_committed() {
    let pod = Pod::new(test_name!()).await;
    let record = lists(1_300_000);
    pod.send(&record).await;
    pod.send(&record).await;
    let last = pod.send(r#"{"f0":1}"#).await;

    let loader = pod.start();
    let landed = pod.landed(1).await;
    let committed = wait_committed(&pod.bootstrap, &pod.group, &pod.topic, last + 1).await;
    let refused = dead_letters(pod.dlq_dir.path());
    let resources = pod.resources.clone();
    pod.stop(loader).await;

    assert_peak_memory(test_name!(), &resources);
    assert_eq!(landed, 1, "only the record behind them lands");
    assert_eq!(committed, Some(last + 1), "the group never got past them");
    assert_eq!(refused.len(), 2);
    for entry in &refused {
        assert!(
            entry.reason.contains("bytes of memory one record may"),
            "{}",
            entry.reason
        );
        assert_eq!(entry.original_bytes, Some(record.len()));
    }
}

/// Two records just inside the bound, received together, both land inside the
/// pod's limit.
#[tokio::test(flavor = "multi_thread")]
async fn two_records_just_inside_their_memory_bound_land_together() {
    let pod = Pod::new(test_name!()).await;
    let record = lists(300_000);
    pod.send(&record).await;
    pod.send(&record).await;

    let loader = pod.start();
    let landed = pod.landed(2).await;
    let refused = dead_letters(pod.dlq_dir.path());
    let resources = pod.resources.clone();
    pod.stop(loader).await;

    assert_eq!(landed, 2, "{refused:?}");
    assert_peak_memory(test_name!(), &resources);
}
