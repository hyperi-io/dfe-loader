// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Records are counted at what they cost in memory, in one message, alone or
//! received together, so none of them takes the loader past its pod's limit.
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
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::grpc_outage::{
    OutageProxy, clickhouse_address, dead_letters, free_port, grpc_loader, push_until_accepted,
    query_client, start_loader as start_grpc_loader, with_file_dlq,
};
use super::kafka_offset_floor::{
    kafka_bootstrap, kafka_loader, members, produce, start_loader, wait_committed,
};
use super::kafka_tls_startup::LoaderProcess;
use super::kafka_transport_e2e::ensure_topic;
use crate::common::clickhouse_client::ClickHouseTestExt;
use crate::common::containers::{TestInfrastructure, clickhouse_password};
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
                   _json JSON, id Nullable(UInt64), labels JSON, {}\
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
        self.start_through(self.clickhouse.clone())
    }

    /// Start the loader with `clickhouse` as the address it reaches `ClickHouse` at.
    fn start_through(&self, clickhouse: String) -> (CancellationToken, JoinHandle<()>) {
        start_loader(self.config(clickhouse))
    }

    fn config(&self, clickhouse: String) -> Config {
        let mut config = kafka_loader(
            &self.bootstrap,
            &self.topic,
            &self.group,
            clickhouse,
            &self.table,
        );
        self.fit(&mut config);
        config
    }

    /// Hold `config`'s loader to the pod, with a file DLQ.
    fn fit(&self, config: &mut Config) {
        with_file_dlq(config, self.dlq_dir.path());
        // What the guard takes for itself in a pod with that limit.
        let pod = memory_quantity_bytes(&self.resources.limits.memory).expect("the limit");
        config.memory.limit_bytes = usize::try_from(pod * 85 / 100).expect("fits");
        config.buffer.flush_rows = 20_000;
    }

    /// Write `config` for the loader's own binary, which takes the `ClickHouse`
    /// password from `LOADER_PASSWORD`.
    fn write(&self, config: &Config) -> std::path::PathBuf {
        let mut config = serde_json::to_value(config).expect("config");
        config["clickhouse"]["password"] = "env:LOADER_PASSWORD".into();
        let file = self.dlq_dir.path().join("loader.yaml");
        std::fs::write(&file, config.to_string()).expect("write the config");
        file
    }

    /// How many rows landed for each of the first `ids` ids.
    async fn landed_by_id(&self, ids: u64) -> Vec<usize> {
        let direct = query_client(&self.clickhouse);
        let table = format!("default.{}", self.table);
        let mut landed = Vec::new();
        for id in 0..ids {
            let filter = format!("id = {id}");
            landed.push(
                direct
                    .query_count(&table, Some(&filter))
                    .await
                    .expect("count"),
            );
        }
        landed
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

/// A record holding a list of `n` lists under `field`, with an `id`.
fn keyed(id: u64, field: &str, n: usize) -> String {
    let list = vec!["[1]"; n].join(",");
    format!(r#"{{"id":{id},"{field}":{{"list":[{list}]}}}}"#)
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

/// Two records past their memory bound are dead-lettered with a reason and
/// committed past, and the record behind them lands.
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
        assert_eq!(
            entry.payload,
            record.as_bytes(),
            "the file keeps the whole record"
        );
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

/// Records just inside the bound in a promoted column and in `_json`, with two
/// past it among them, each reach one place once inside the pod's limit.
#[tokio::test(flavor = "multi_thread")]
async fn records_received_together_are_each_placed_once_inside_the_pods_memory() {
    let pod = Pod::new(test_name!()).await;
    for id in 0..5 {
        pod.send(&keyed(id, "labels", 300_000)).await;
    }
    for id in [5, 6] {
        pod.send(&keyed(id, "unmapped", 1_300_000)).await;
        pod.send(&keyed(id + 2, "unmapped", 300_000)).await;
    }
    let last = pod.send(r#"{"id":9}"#).await;

    let loader = pod.start();
    let landed = pod.landed(8).await;
    let committed = wait_committed(&pod.bootstrap, &pod.group, &pod.topic, last + 1).await;
    let by_id = pod.landed_by_id(10).await;
    let refused = dead_letters(pod.dlq_dir.path());
    let resources = pod.resources.clone();
    pod.stop(loader).await;

    assert_peak_memory(test_name!(), &resources);
    assert_eq!(landed, 8);
    assert_eq!(by_id, [1, 1, 1, 1, 1, 0, 0, 1, 1, 1]);
    assert_eq!(refused.len(), 2);
    assert_eq!(committed, Some(last + 1));
}

/// `ClickHouse` goes away before the inserts of records received together. The
/// commit stays below the first not stored, memory stays inside the pod's
/// limit, and every record lands once `ClickHouse` is back, in the same loader
/// or in the one that replaces it.
#[test_case::test_case(false ; "the same loader")]
#[test_case::test_case(true ; "a restarted loader")]
#[tokio::test(flavor = "multi_thread")]
async fn records_received_together_all_land_after_an_insert_fails(restart: bool) {
    const IDS: u64 = 6;
    let test = format!("insert_fails_{restart}");
    let pod = Pod::new(&test).await;
    let mut last = pod.send(&keyed(0, "labels", 300_000)).await;
    let proxy = OutageProxy::start(pod.clickhouse.clone()).await;

    let mut loader = pod.start_through(proxy.address());
    pod.landed(1).await;
    proxy.down();
    for id in 1..IDS {
        last = pod.send(&keyed(id, "labels", 300_000)).await;
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    let stored = pod.landed_by_id(IDS).await;
    let committed = wait_committed(&pod.bootstrap, &pod.group, &pod.topic, 1).await;
    if restart {
        loader.0.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(60), loader.1).await;
        loader = pod.start_through(proxy.address());
    }
    proxy.up();
    pod.landed(IDS as usize).await;
    let settled = wait_committed(&pod.bootstrap, &pod.group, &pod.topic, last + 1).await;
    let by_id = pod.landed_by_id(IDS).await;
    let refused = dead_letters(pod.dlq_dir.path());
    let resources = pod.resources.clone();
    pod.stop(loader).await;

    assert_peak_memory(&test, &resources);
    assert_eq!(stored, [1, 0, 0, 0, 0, 0], "the outage began late");
    assert!(
        committed <= Some(1),
        "committed {committed:?} past the first record not stored"
    );
    assert!(by_id.iter().all(|rows| *rows > 0), "{by_id:?}");
    assert_eq!(settled, Some(last + 1));
    assert!(refused.is_empty(), "{refused:?}");
}

/// Senders pushing at once are each answered once their record lands, inside
/// the pod's limit.
#[tokio::test(flavor = "multi_thread")]
async fn records_pushed_together_all_land_inside_the_pods_memory() {
    const IDS: u64 = 5;
    let pod = Pod::new(test_name!()).await;
    let port = free_port();
    let mut config = grpc_loader(port, pod.clickhouse.clone(), &pod.table);
    pod.fit(&mut config);
    let (shutdown, loader, client) = start_grpc_loader(config, port).await;

    let client = std::sync::Arc::new(client);
    let until = tokio::time::Instant::now() + BUDGET;
    let pushes: Vec<_> = (0..IDS)
        .map(|id| {
            let client = std::sync::Arc::clone(&client);
            let body = bytes::Bytes::from(keyed(id, "labels", 300_000));
            tokio::spawn(async move { push_until_accepted(&client, body, until).await.0 })
        })
        .collect();
    let mut answered = Vec::new();
    for push in pushes {
        answered.push(push.await.expect("push task"));
    }
    let by_id = pod.landed_by_id(IDS).await;
    let resources = pod.resources.clone();
    pod.stop((shutdown, loader)).await;

    assert_peak_memory(test_name!(), &resources);
    assert_eq!(answered, [true; IDS as usize]);
    assert!(by_id.iter().all(|rows| *rows > 0), "{by_id:?}");
}

/// Messages of many small records, received together, are taken a few at a
/// time, so memory stays inside the pod's limit.
#[test_case::test_case("wide", r#"{"id":123456,"f1":"abcdefgh","f2":"ijklmnop"}"#, 1_000_000, 100 ; "a deep backlog")]
#[test_case::test_case("narrow", r#"{"f0":1}"#, 1_800_000, 6 ; "messages at the record cap")]
#[tokio::test(flavor = "multi_thread")]
async fn a_backlog_of_batched_messages_stays_inside_the_pods_memory(
    case: &str,
    record: &str,
    bytes: usize,
    messages: usize,
) {
    let test = format!("batched_backlog_{case}");
    let pod = Pod::new(&test).await;
    let records = bytes / (record.len() + 1);
    let message = format!("{record}\n").repeat(records);
    for _ in 0..messages {
        pod.send(&message).await;
    }

    let loader = pod.start();
    // Past the first message, with the rest of the backlog behind it.
    let landed = pod.landed(records + 1).await;
    let resources = pod.resources.clone();
    pod.stop(loader).await;

    assert!(landed > records, "only {landed} landed");
    assert_peak_memory(&test, &resources);
}

/// Rows of very many columns are flushed on what they take, not on their count.
#[tokio::test(flavor = "multi_thread")]
async fn rows_of_many_columns_land_inside_the_pods_memory() {
    const ROWS: usize = 45;
    let pod = Pod::new(test_name!()).await;
    let fields: Vec<String> = (0..90_000).map(|n| format!("\"k{n}\":1")).collect();
    for _ in 0..ROWS {
        pod.send(&format!("{{\"id\":1,{}}}", fields.join(",")))
            .await;
    }

    let mut config = pod.config(pod.clickhouse.clone());
    config.payload.pipeline_mode = "legacy_flatten".to_string();
    config.buffer.flush_age_secs = 60;
    let loader = start_loader(config);
    let landed = pod.landed(1).await;
    let resources = pod.resources.clone();
    pod.stop(loader).await;

    assert_peak_memory(test_name!(), &resources);
    assert!(landed > 0, "no row landed ahead of the flush age");
}

/// `ClickHouse` stays away behind a deep backlog of heavy records. The loader
/// stops reading, so memory stays inside the pod's limit, and goes on once
/// `ClickHouse` is back.
#[tokio::test(flavor = "multi_thread")]
async fn memory_stays_level_while_clickhouse_is_away() {
    const IDS: u64 = 150;
    let pod = Pod::new(test_name!()).await;
    for id in 0..IDS {
        pod.send(&varied(id, 150_000)).await;
    }
    let proxy = OutageProxy::start(pod.clickhouse.clone()).await;

    let loader = pod.start_through(proxy.address());
    pod.landed(1).await;
    proxy.down();
    tokio::time::sleep(Duration::from_secs(20)).await;
    let before = pod.landed(1).await;
    proxy.up();
    let after = pod.landed(before + 10).await;
    let resources = pod.resources.clone();
    pod.stop(loader).await;

    assert!(after >= before + 10, "{before} then {after}");
    assert_peak_memory(test_name!(), &resources);
}

/// `ClickHouse` stops answering with a receive of many parts in hand. The
/// consumer polls between them, so it stays the member of its group it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_hung_clickhouse_keeps_the_consumer_in_its_group() {
    let pod = Pod::new(test_name!()).await;
    pod.send(r#"{"f0":1}"#).await;
    let (address, hang) = hanging_proxy(pod.clickhouse.clone()).await;
    let mut config = pod.config(address);
    // The default ratio of the insert bound to the poll interval, a twentieth the length.
    config.clickhouse.insert_timeout_ms = 3_000;
    config.clickhouse.request_timeout_ms = 3_000;
    for (key, value) in [
        ("max.poll.interval.ms", "15000"),
        ("session.timeout.ms", "10000"),
        ("heartbeat.interval.ms", "1000"),
    ] {
        let overrides = &mut config.kafka.librdkafka_overrides;
        overrides.insert(key.to_string(), value.to_string());
    }
    let loader = start_loader(config);
    pod.landed(1).await;

    let first = members(&pod.producer, &pod.group).await;
    hang.send_replace(true);
    let message = format!("{{\"f1\":\"{}\"}}\n", "x".repeat(90)).repeat(9_000);
    for _ in 0..30 {
        pod.send(&message).await;
    }
    let mut seen = Vec::new();
    for _ in 0..45 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        seen.push(members(&pod.producer, &pod.group).await);
    }
    hang.send_replace(false);
    let landed = pod.landed(9_002).await;
    pod.stop(loader).await;

    assert_eq!(first.len(), 1, "{first:?}");
    assert!(
        seen.iter().all(|members| *members == first),
        "{first:?} became {seen:?}"
    );
    assert!(landed > 9_001, "{landed} landed once it answered");
}

/// The loader's own binary stops on SIGTERM. A drain that finishes lets the
/// next run fetch as usual, and one its deadline cuts short does not.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_drain_that_finishes_counts_as_a_clean_stop() {
    const MARKER: &str = ".kafka-consumer-running";
    let pod = Pod::new(test_name!()).await;
    let (address, hang) = hanging_proxy(pod.clickhouse.clone()).await;
    let file = pod.write(&pod.config(address));
    let marker = pod.dlq_dir.path().join(MARKER);

    let mut runs = Vec::new();
    for (run, cut_short) in [false, true, false].into_iter().enumerate() {
        let log_path = pod.dlq_dir.path().join(format!("{run}.log"));
        let log = std::fs::File::create(&log_path).expect("loader log");
        let mut loader = LoaderProcess(
            std::process::Command::new(env!("CARGO_BIN_EXE_dfe-loader"))
                .arg("--config")
                .arg(&file)
                .args(["--metrics-addr", "127.0.0.1:0"])
                .current_dir(pod.dlq_dir.path())
                .env("LOADER_PASSWORD", clickhouse_password())
                .env("OPENSSL_CONF", pod.dlq_dir.path().join("openssl.cnf"))
                .env("DFE_LOADER_VERSION_CHECK__ENABLED", "false")
                .env("PRESTOP_DELAY_SECS", "0")
                .env(
                    "DFE_LOADER_SHUTDOWN__DRAIN_DEADLINE_SECS",
                    if cut_short { "2" } else { "60" },
                )
                .stdout(log.try_clone().expect("log handle"))
                .stderr(log)
                .spawn()
                .expect("start the loader binary"),
        );
        pod.send(r#"{"f0":1}"#).await;
        pod.landed(run + 1).await;
        let marked = marker.exists();
        if cut_short {
            hang.send_replace(true);
            pod.send(r#"{"f0":2}"#).await;
            // Past the flush age, so its insert is under way.
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        let exit = loader.terminate(Duration::from_secs(90)).await;
        hang.send_replace(false);

        let log = std::fs::read_to_string(&log_path).expect("loader log");
        eprintln!("{log}");
        runs.push((
            log.contains("The last run did not stop cleanly"),
            marked,
            exit.is_some_and(|status| status.success()),
            marker.exists(),
        ));
    }
    let refused = dead_letters(pod.dlq_dir.path());

    // Fetches less, marked while it runs, exits with 0, marked once stopped.
    let want = [
        (false, true, true, false),
        (false, true, true, true),
        (true, true, true, false),
    ];
    assert_eq!(runs, want);
    assert!(refused.is_empty(), "{refused:?}");
}

/// Senders pushing more at once than `ClickHouse` stores inside one hold are
/// answered to retry, and every one is accepted in the end.
#[tokio::test(flavor = "multi_thread")]
async fn senders_behind_a_slow_clickhouse_are_all_answered() {
    const IDS: u64 = 16;
    let pod = Pod::new(test_name!()).await;
    let port = free_port();
    let slow = slow_proxy(pod.clickhouse.clone(), Duration::from_millis(500)).await;
    let mut config = grpc_loader(port, slow, &pod.table);
    pod.fit(&mut config);
    config.grpc.max_hold_ms = 4_000;
    let (shutdown, loader, client) = start_grpc_loader(config, port).await;

    let client = std::sync::Arc::new(client);
    let until = tokio::time::Instant::now() + Duration::from_secs(90);
    let pushes: Vec<_> = (0..IDS)
        .map(|id| {
            let client = std::sync::Arc::clone(&client);
            let body = bytes::Bytes::from(keyed(id, "labels", 300_000));
            tokio::spawn(async move { push_until_accepted(&client, body, until).await })
        })
        .collect();
    let mut answered = Vec::new();
    for push in pushes {
        answered.push(push.await.expect("push task"));
    }
    let by_id = pod.landed_by_id(IDS).await;
    let resources = pod.resources.clone();
    pod.stop((shutdown, loader)).await;

    assert!(
        answered.iter().all(|(accepted, _)| *accepted),
        "{answered:?}"
    );
    assert!(
        answered.iter().any(|(_, retries)| *retries > 0),
        "no hold expired"
    );
    assert!(by_id.iter().all(|rows| *rows > 0), "{by_id:?}");
    assert_peak_memory(test_name!(), &resources);
}

/// A record holding `n` different numbers, which compresses little.
fn varied(id: u64, n: u64) -> String {
    let mut seed = id + 1;
    let list: Vec<String> = (0..n)
        .map(|_| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            format!("[{}]", seed >> 40)
        })
        .collect();
    format!(r#"{{"id":{id},"labels":{{"list":[{}]}}}}"#, list.join(","))
}

/// A proxy to `ClickHouse` that stops answering, with every connection left
/// open, while the sender it returns holds `true`.
async fn hanging_proxy(upstream: String) -> (String, tokio::sync::watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let address = listener.local_addr().expect("proxy addr").to_string();
    let (hang, seen) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let upstream = upstream.clone();
            let mut hung = seen.clone();
            tokio::spawn(async move {
                if !*hung.borrow() {
                    let Ok(mut server) = TcpStream::connect(&upstream).await else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => return,
                        _ = async { hung.wait_for(|hung| *hung).await.map(drop) } => {}
                    }
                }
                let _ = hung.wait_for(|hung| !hung).await;
            });
        }
    });
    (address, hang)
}

/// A proxy to `ClickHouse` that hands each answer back `late`.
async fn slow_proxy(upstream: String, late: Duration) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let address = listener.local_addr().expect("proxy addr").to_string();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let upstream = upstream.clone();
            tokio::spawn(async move {
                let Ok(server) = TcpStream::connect(&upstream).await else {
                    return;
                };
                let (mut asks, mut takes) = client.into_split();
                let (mut answers, mut asked) = server.into_split();
                tokio::spawn(async move { tokio::io::copy(&mut asks, &mut asked).await });
                let mut buffer = vec![0_u8; 65_536];
                while let Ok(read @ 1..) = answers.read(&mut buffer).await {
                    tokio::time::sleep(late).await;
                    if takes.write_all(&buffer[..read]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    address
}
