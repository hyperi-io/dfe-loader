// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! No Kafka offset is committed past a record the loader has not placed.
//!
//! A commit is a per-partition watermark, so a later record committing past one
//! still held in memory loses that one to a crash. Each test runs the real
//! orchestrator on the Kafka transport against Kafka and `ClickHouse`
//! containers, keeps one record from being placed -- its table schema cannot be
//! fetched, its insert fails, its table is dropped, or the DLQ refuses every
//! write -- lets a later record on the same partition insert, and reads the
//! consumer group's committed offset.
//!
//! Gated behind `#[cfg(feature = "testcontainers")]`.

#![cfg(feature = "testcontainers")]

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crate::common::containers::{
    KAFKA_PORT, restart_clickhouse, start_clickhouse_on, start_kafka_on, stop_container,
};
use dfe_loader::clickhouse::InsertFormat;
use dfe_loader::config::{Config, SharedConfig};
use dfe_loader::metrics::Metrics;
use dfe_loader::pipeline::Orchestrator;
use rdkafka::admin::{
    AdminClient, AdminOptions, AlterConfig, NewTopic, ResourceSpecifier, TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use scalo::dlq::DlqEntry;
use scalo::memory::UsageSource;
use scalo::metrics::MetricsManager;
use scalo::worker::BatchEngine;
use scalo::worker::engine::{BatchProcessingConfig, PreRouteFilterConfig};
use scalo::{
    MemoryGuard, MemoryGuardConfig, ScalingPressure, ScalingPressureConfig, SelfRegulationConfig,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use super::grpc_outage::{
    OutageProxy, SIGXFSZ, STOPPED, clickhouse_address, counter_value, create_id_table,
    dead_lettered_ids, dead_letters, duplicated_ids, file_size_soft_limit, free_port, landed_ids,
    query_client, readiness_state, set_file_size_soft_limit, start_ready, too_deep_record,
    wait_dead_lettered, wait_landed, wait_metric, watch_readiness, with_file_dlq,
};
use super::kafka_rebalance::{EventCount, PARTITIONS, create_topic};
use super::kafka_transport_e2e::{ensure_topic, make_producer, wait_for_broker};
use crate::common::clickhouse_client::ClickHouseTestExt;
use crate::common::containers::TestInfrastructure;
use crate::common::unique_table_name;
use crate::test_name;

/// How long a test watches the committed offset after the later record lands:
/// several flush cycles, so any commit that insert made has been sent.
const WATCH: Duration = Duration::from_secs(5);

/// How long a record has to land while nothing is broken.
const BUDGET: Duration = Duration::from_secs(90);

/// How long a held record has to be placed, and the watermark to move past
/// it, once the fault clears: well past the hold's retry schedule.
const RECOVERY: Duration = Duration::from_secs(30);

/// How long the DLQ refuses every write.
const DLQ_DOWN: Duration = Duration::from_secs(10);

/// Records parked waiting on their schema when the loader is stopped.
const PARKED: u64 = 20;

/// The lowest id a table's constraint rejects, so `ClickHouse` rejects a row
/// carrying it for good.
const REJECTED_ID: u64 = 1_000_000;

/// How long the loader trusts a cached schema in the dropped-table test: long
/// enough that the record after the drop is still buffered for the old table.
const SCHEMA_TTL: Duration = Duration::from_secs(20);

/// A loopback proxy to `ClickHouse` HTTP that can refuse every connection
/// opening with anything but an INSERT, so schema fetches fail while inserts
/// still land.
///
/// Inserts carry their SQL in the request line (`query=INSERT...`); every read
/// the loader makes sends its SQL in the body, so the first request line on a
/// connection tells the two apart.
struct ReadRefusingProxy {
    port: u16,
    refuse: Arc<AtomicBool>,
    cut: watch::Sender<u64>,
}

impl ReadRefusingProxy {
    async fn start(upstream: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let port = listener.local_addr().expect("proxy addr").port();
        let refuse = Arc::new(AtomicBool::new(false));
        let (cut, _) = watch::channel(0_u64);

        let accept_refuse = Arc::clone(&refuse);
        let accept_cut = cut.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let refuse = Arc::clone(&accept_refuse);
                let upstream = upstream.clone();
                let mut cut_rx = accept_cut.subscribe();
                tokio::spawn(async move {
                    let mut client = client;
                    let mut head = Vec::new();
                    if refuse.load(Ordering::SeqCst) {
                        match read_request_line(&mut client, &mut head).await {
                            Some(line) if line.contains("query=INSERT") => {}
                            _ => return,
                        }
                    }
                    let Ok(mut server) = TcpStream::connect(&upstream).await else {
                        return;
                    };
                    if server.write_all(&head).await.is_err() {
                        return;
                    }
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
                        _ = cut_rx.changed() => {}
                    }
                });
            }
        });

        Self { port, refuse, cut }
    }

    fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// Sever every open connection and refuse any new one that is not an insert.
    fn refuse_reads(&self) {
        self.refuse.store(true, Ordering::SeqCst);
        self.cut.send_modify(|n| *n += 1);
    }

    fn allow_reads(&self) {
        self.refuse.store(false, Ordering::SeqCst);
    }
}

/// A loopback proxy to `ClickHouse` HTTP that can stall: every connection opened
/// while stalled is held open and never answered, so a request on it ends only
/// at the loader's own bound. Counts the inserts it has stalled.
struct StallingProxy {
    port: u16,
    stall: Arc<AtomicBool>,
    stalled_inserts: Arc<AtomicUsize>,
    cut: watch::Sender<u64>,
}

impl StallingProxy {
    async fn start(upstream: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let port = listener.local_addr().expect("proxy addr").port();
        let stall = Arc::new(AtomicBool::new(false));
        let stalled_inserts = Arc::new(AtomicUsize::new(0));
        let (cut, _) = watch::channel(0_u64);

        let accept_stall = Arc::clone(&stall);
        let accept_count = Arc::clone(&stalled_inserts);
        let accept_cut = cut.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let stall = Arc::clone(&accept_stall);
                let count = Arc::clone(&accept_count);
                let upstream = upstream.clone();
                let mut cut_rx = accept_cut.subscribe();
                tokio::spawn(async move {
                    let mut client = client;
                    if stall.load(Ordering::SeqCst) {
                        let mut head = Vec::new();
                        if read_request_line(&mut client, &mut head)
                            .await
                            .is_some_and(|line| line.contains("query=INSERT"))
                        {
                            count.fetch_add(1, Ordering::SeqCst);
                        }
                        let _ = cut_rx.changed().await;
                        return;
                    }
                    let Ok(mut server) = TcpStream::connect(&upstream).await else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
                        _ = cut_rx.changed() => {}
                    }
                });
            }
        });

        Self {
            port,
            stall,
            stalled_inserts,
            cut,
        }
    }

    fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// Sever every open connection and hold every new one unanswered.
    fn stall(&self) {
        self.stall.store(true, Ordering::SeqCst);
        self.cut.send_modify(|n| *n += 1);
    }

    /// Release the held connections and forward again.
    fn resume(&self) {
        self.stall.store(false, Ordering::SeqCst);
        self.cut.send_modify(|n| *n += 1);
    }

    fn stalled_inserts(&self) -> usize {
        self.stalled_inserts.load(Ordering::SeqCst)
    }
}

/// Read from `stream` into `head` until it holds the first request line, which
/// is returned. `None` if the connection closes first or sends no line.
async fn read_request_line(stream: &mut TcpStream, head: &mut Vec<u8>) -> Option<String> {
    let mut chunk = [0_u8; 4096];
    loop {
        if let Some(end) = head.iter().position(|&b| b == b'\n') {
            return Some(String::from_utf8_lossy(&head[..end]).into_owned());
        }
        if head.len() > 64 * 1024 {
            return None;
        }
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        head.extend_from_slice(&chunk[..n]);
    }
}

/// The Kafka container's bootstrap address, once the broker serves consumers.
pub(super) async fn kafka_bootstrap(infra: &TestInfrastructure) -> String {
    let container = infra.kafka.as_ref().expect("Kafka container");
    let host = container.host();
    let port = container.port(KAFKA_PORT);
    let bootstrap = format!("{host}:{port}");
    wait_for_broker(&bootstrap).await;
    bootstrap
}

/// A Kafka-transport loader reading `topic` alone as `group` and writing to
/// `default.{table}` through `clickhouse`.
pub(super) fn kafka_loader(
    bootstrap: &str,
    topic: &str,
    group: &str,
    clickhouse: String,
    table: &str,
) -> Config {
    let mut config = Config::default();
    config.transport = "kafka".to_string();
    config.kafka.brokers = vec![bootstrap.to_string()];
    config.kafka.topics = vec![topic.to_string()];
    // The test broker holds no DLQ topic to load.
    config.dlq_load.topics.clear();
    config.kafka.group = group.to_string();
    config.kafka.allow_insecure_transport = true;
    config.clickhouse.hosts = vec![clickhouse];
    config.clickhouse.password = crate::common::containers::clickhouse_password().into();
    config.clickhouse.database = "default".to_string();
    config.clickhouse.protocol = "http".to_string();
    config.routing.default_db = "default".to_string();
    config.routing.default_table = table.to_string();
    config.routing.dlq.enabled = false;
    config.buffer.flush_rows = 10;
    config.buffer.flush_age_secs = 1;
    config.schema.cache_ttl_secs = 3600;
    config.schema.pre_warm_retry_secs = 10;
    config
}

/// Run the orchestrator until the returned token is cancelled. The task panics
/// where the loader stops with an error.
pub(super) fn start_loader(config: Config) -> (CancellationToken, JoinHandle<()>) {
    let mut orchestrator = Orchestrator::new(config);
    let shutdown = orchestrator.shutdown_token();
    let loader = tokio::spawn(async move {
        orchestrator.run().await.expect("the loader's run");
    });
    (shutdown, loader)
}

/// Produce one record to partition 0 of `topic` and return its offset.
pub(super) async fn produce(producer: &FutureProducer, topic: &str, payload: &str) -> i64 {
    produce_to(producer, topic, 0, payload).await
}

/// Produce one record to `partition` of `topic` and return its offset.
async fn produce_to(producer: &FutureProducer, topic: &str, partition: i32, payload: &str) -> i64 {
    let record: FutureRecord<'_, str, str> = FutureRecord::to(topic)
        .payload(payload)
        .partition(partition);
    let delivery = producer
        .send(record, Duration::from_secs(30))
        .await
        .unwrap_or_else(|(e, _)| panic!("produce to {topic}: {e}"));
    delivery.offset
}

/// Produce `{"id":0}` for the default table, and wait for it to land: the
/// loader is consuming from here.
async fn wait_for_loader(producer: &FutureProducer, topic: &str, clickhouse: &str, table: &str) {
    produce(producer, topic, r#"{"id":0}"#).await;
    let first = BTreeSet::from([0]);
    let landed = wait_landed(clickhouse, table, &first, BUDGET).await;
    assert!(first.is_subset(&landed), "the first record never landed");
}

/// The group's committed offset on partition 0 of `topic`: the next offset it
/// reads. `None` before any commit.
async fn committed_offset(bootstrap: &str, group: &str, topic: &str) -> Option<i64> {
    committed_on(bootstrap, group, topic, 0).await
}

/// [`committed_offset`] on `partition`.
async fn committed_on(bootstrap: &str, group: &str, topic: &str, partition: i32) -> Option<i64> {
    let (bootstrap, group, topic) = (bootstrap.to_string(), group.to_string(), topic.to_string());
    tokio::task::spawn_blocking(move || {
        let reader: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", &group)
            .set("enable.auto.commit", "false")
            .create()
            .expect("offset reader");
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition(&topic, partition);
        let committed = reader
            .committed_offsets(partitions, Duration::from_secs(10))
            .ok()?;
        match committed.find_partition(&topic, partition)?.offset() {
            Offset::Offset(next) => Some(next),
            _ => None,
        }
    })
    .await
    .expect("offset reader task")
}

/// The highest committed offset seen over `WATCH`.
async fn highest_committed_over_watch(bootstrap: &str, group: &str, topic: &str) -> Option<i64> {
    let deadline = tokio::time::Instant::now() + WATCH;
    let mut highest = None;
    while tokio::time::Instant::now() < deadline {
        highest = highest.max(committed_offset(bootstrap, group, topic).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    highest
}

/// Wait until the committed offset reaches `want`, returning the last read.
pub(super) async fn wait_committed(
    bootstrap: &str,
    group: &str,
    topic: &str,
    want: i64,
) -> Option<i64> {
    let deadline = tokio::time::Instant::now() + RECOVERY;
    loop {
        let committed = committed_offset(bootstrap, group, topic).await;
        if committed >= Some(want) || tokio::time::Instant::now() >= deadline {
            return committed;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_waiting_on_its_schema_holds_the_commit_below_it() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let proxy = ReadRefusingProxy::start(clickhouse.clone()).await;

    let landing = unique_table_name("kafka_floor_landing");
    let source = unique_table_name("kafka_floor_source");
    for table in [&landing, &source] {
        direct
            .execute(&format!(
                "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
    }
    // No `_land` / `_load` suffix, so the topic names no source of its own.
    let topic = format!("floor-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &landing);
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    // The source table is new to the loader, and its schema fetch now fails.
    proxy.refuse_reads();
    let parked = produce(
        &producer,
        &topic,
        &format!(r#"{{"_source":"{source}","id":1}}"#),
    )
    .await;
    produce(&producer, &topic, r#"{"id":2}"#).await;
    let later_landed = wait_landed(&clickhouse, &landing, &BTreeSet::from([2]), BUDGET).await;
    let while_parked = highest_committed_over_watch(&bootstrap, &group, &topic).await;

    // Once the schema can be fetched the parked record lands, and a record
    // after it moves the watermark past both.
    proxy.allow_reads();
    let parked_landed = wait_landed(&clickhouse, &source, &BTreeSet::from([1]), RECOVERY).await;
    let last = produce(&producer, &topic, r#"{"id":3}"#).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    for table in [&landing, &source] {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    assert!(
        later_landed.contains(&2),
        "the record after the parked one never landed"
    );
    assert!(
        while_parked.is_some_and(|next| next <= parked),
        "the group committed {while_parked:?} while the record at offset {parked} waited on \
         its schema: a crash then would have lost it"
    );
    assert!(
        parked_landed.contains(&1),
        "the parked record never landed once its schema could be fetched"
    );
    assert!(
        after >= Some(last + 1),
        "the watermark never moved past the parked record once it landed: {after:?}"
    );
}

/// Needs process-per-test (nextest): the file size limit is process-wide.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_letter_the_dlq_refuses_holds_the_commit_below_it() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let landing = unique_table_name("kafka_floor_dlq");
    direct
        .execute(&format!(
            "CREATE TABLE default.{landing} (id UInt64) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let topic = format!("floor-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    with_file_dlq(&mut config, dlq_dir.path());
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    let _xfsz = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::from_raw(SIGXFSZ))
        .expect("handle SIGXFSZ");
    let unlimited = file_size_soft_limit();
    set_file_size_soft_limit("0");

    // Nested past the depth bound, so only the DLQ can take this record.
    let dead_letter = produce(&producer, &topic, &too_deep_record(1)).await;
    produce(&producer, &topic, r#"{"id":2}"#).await;
    let later_landed = wait_landed(&clickhouse, &landing, &BTreeSet::from([2]), BUDGET).await;
    let while_refused = highest_committed_over_watch(&bootstrap, &group, &topic).await;
    tokio::time::sleep(DLQ_DOWN.saturating_sub(WATCH)).await;
    set_file_size_soft_limit(&unlimited);

    let dead_lettered = wait_dead_lettered(dlq_dir.path(), &BTreeSet::from([1]), RECOVERY).await;
    let last = produce(&producer, &topic, r#"{"id":3}"#).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{landing}"))
        .await;

    assert!(
        later_landed.contains(&2),
        "the record after the dead letter never landed"
    );
    assert!(
        while_refused.is_some_and(|next| next <= dead_letter),
        "the group committed {while_refused:?} while the DLQ refused the record at offset \
         {dead_letter}: it was in neither the DLQ nor a re-delivery"
    );
    assert!(
        dead_lettered.contains(&1),
        "the dead letter never reached the DLQ once it took writes again"
    );
    assert!(
        after >= Some(last + 1),
        "the watermark never moved past the dead letter once the DLQ took it: {after:?}"
    );
}

/// A stop with `ClickHouse` away leaves the records waiting on a table's columns
/// for the next start, which lands each in its table and none in the DLQ. The
/// partitions with nothing waiting stay committed. Offsets committed at receipt
/// leave the loader the only copy, so there the stop hands them to the DLQ.
#[test_case::test_case(true, false ; "one partition in use")]
#[test_case::test_case(true, true ; "beside partitions that landed")]
#[test_case::test_case(false, false ; "committed at receipt")]
#[tokio::test(flavor = "multi_thread")]
async fn records_waiting_on_their_schema_outlive_a_stop(redelivers: bool, others: bool) {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let outage = OutageProxy::start(clickhouse.clone()).await;
    let proxy = ReadRefusingProxy::start(outage.address()).await;

    let landing = unique_table_name("kafka_stop_landing");
    let source = unique_table_name("kafka_stop_source");
    for table in [&landing, &source] {
        direct
            .execute(&format!(
                "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
    }
    let topic = format!("stop-{landing}");
    let group = format!("dfe-{landing}");
    create_topic(&bootstrap, &topic).await;

    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let mut config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &landing);
    with_file_dlq(&mut config, dlq_dir.path());
    config.clickhouse.insert_format = InsertFormat::JsonEachRow;
    config.kafka.acknowledgements.enabled = redelivers;
    let (shutdown, loader) = start_loader(config.clone());
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    proxy.refuse_reads();
    let parked: BTreeSet<u64> = (1..=PARKED).collect();
    let mut first_parked = None;
    for id in &parked {
        let payload = format!(r#"{{"_source":"{source}","id":{id}}}"#);
        let offset = produce(&producer, &topic, &payload).await;
        first_parked.get_or_insert(offset);
    }
    // One partition is read in order, so once its marker lands every parked
    // record has been received.
    let marker = PARKED + 1;
    let mut markers = BTreeSet::from([marker]);
    produce(&producer, &topic, &format!(r#"{{"id":{marker}}}"#)).await;
    if others {
        for partition in 1..PARTITIONS {
            let id = marker + u64::try_from(partition).expect("fits");
            produce_to(&producer, &topic, partition, &format!(r#"{{"id":{id}}}"#)).await;
            markers.insert(id);
        }
    }
    let markers_landed = wait_landed(&clickhouse, &landing, &markers, BUDGET).await;

    outage.down();
    shutdown.cancel();
    let stopping = std::time::Instant::now();
    let stopped = tokio::time::timeout(Duration::from_secs(60), loader).await;
    let stopping = stopping.elapsed();
    let dead_at_stop = dead_lettered_ids(dlq_dir.path());
    let mut committed = Vec::new();
    for partition in 0..PARTITIONS {
        committed.push(committed_on(&bootstrap, &group, &topic, partition).await);
    }

    outage.up();
    proxy.allow_reads();
    let (shutdown, loader) = start_loader(config);
    let budget = if redelivers { BUDGET } else { WATCH };
    let landed = wait_landed(&clickhouse, &source, &parked, budget).await;
    let in_landing = landed_ids(&clickhouse, &landing).await;
    let dead_lettered = dead_lettered_ids(dlq_dir.path());
    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(60), loader).await;
    for table in [&landing, &source] {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    let grace = Config::deployment_contract().termination_grace_seconds;
    eprintln!("stopped in {stopping:?} of a {grace} s grace period, committed {committed:?}");
    assert!(
        markers.is_subset(&markers_landed),
        "the records after the parked ones never landed"
    );
    assert!(
        in_landing.is_disjoint(&parked),
        "records waiting on their schema landed in the default table instead"
    );
    assert!(matches!(stopped, Ok(Ok(()))), "the stop: {stopped:?}");
    assert!(
        stopping.as_secs() < u64::from(grace),
        "the stop took {stopping:?}, past the pod's {grace} s"
    );
    if !redelivers {
        assert_eq!(dead_at_stop, parked, "the only copy was not dead-lettered");
        return;
    }
    assert!(
        dead_lettered.is_empty(),
        "records Kafka can read again were dead-lettered: {dead_lettered:?}"
    );
    assert!(
        committed[0] <= first_parked,
        "the group committed {:?}, past the first record waiting, {first_parked:?}",
        committed[0]
    );
    if others {
        let rest = vec![Some(1); committed.len() - 1];
        assert_eq!(committed[1..], rest, "a landed partition was not committed");
    }
    let lost: Vec<u64> = parked.difference(&landed).copied().collect();
    assert!(
        lost.is_empty(),
        "{} of {PARKED} records never landed after the restart: {lost:?}",
        lost.len()
    );
}

/// Records of a burst over the pending-schema cap, for a newly deployed table (#362).
const BURST: u64 = 300;

/// How long a burst for a listed table has to land: its columns were read at
/// start, so no wait on a read.
const NO_WAIT: Duration = Duration::from_secs(30);

/// How long reads stay refused under a burst for an unread table: several times
/// [`UNREAD_AGE_SECS`].
const UNREAD: Duration = Duration::from_secs(10);

/// The `pending_max_age_secs` a burst for an unread table waits past.
const UNREAD_AGE_SECS: u64 = 3;

/// Records in one message for an unread table: several slices at
/// [`SMALL_GUARD_BYTES`].
const IN_ONE_MESSAGE: u64 = 8_000;

/// A memory guard small enough to parse a message in several slices.
const SMALL_GUARD_BYTES: u64 = 16 << 20;

/// Fill `config`'s pending-schema buffer with few records, and age them soon.
fn hold_early(config: &mut Config) {
    config.clickhouse.insert_format = InsertFormat::JsonEachRow;
    config.schema.pending_max_per_table = 50;
    config.schema.pending_max_total = 100;
    config.schema.pending_max_age_secs = UNREAD_AGE_SECS;
}

/// `config`'s orchestrator as the binary builds it: the governor's gate is what
/// stops intake.
fn governed(config: Config, limit_bytes: u64, metrics: Metrics) -> Orchestrator {
    let guard = Arc::new(MemoryGuard::with_usage_source(
        MemoryGuardConfig {
            limit_bytes,
            ..Default::default()
        },
        UsageSource::Reservations,
    ));
    let governor = SelfRegulationConfig::default()
        .build(Arc::clone(&guard))
        .expect("self-regulation is on by default");
    Orchestrator::with_metrics(config, metrics)
        .with_memory_guard(guard)
        .with_governor(Some(governor))
}

/// A record for each of `ids`, one a line, `fields` before each id.
fn records(fields: &str, ids: std::ops::Range<u64>) -> String {
    ids.fold(String::new(), |mut lines, id| {
        let _ = writeln!(lines, "{{{fields}\"id\":{id}}}");
        lines
    })
}

/// Tables an engine-written config lists in the listed-burst test.
const LISTED: usize = 200;

/// Every table of an engine-written config is read at start, so a burst over the
/// pending-schema cap for one lands with every later read refused, none in the
/// DLQ.
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_for_a_listed_table_lands_with_no_later_schema_read() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let proxy = ReadRefusingProxy::start(clickhouse.clone()).await;

    let landing = unique_table_name("kafka_listed_landing");
    let prefix = unique_table_name("kafka_listed");
    let sources: Vec<String> = (0..LISTED).map(|n| format!("{prefix}_{n}")).collect();
    for table in sources.iter().chain([&landing]) {
        direct
            .execute(&format!(
                "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
    }
    let source = &sources[LISTED - 1];
    let topic = format!("listed-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let mut config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &landing);
    with_file_dlq(&mut config, dlq_dir.path());
    // JSONEachRow encodes without the table's columns, so no insert needs a read either.
    config.clickhouse.insert_format = InsertFormat::JsonEachRow;
    config.schema.pending_max_per_table = 50;
    config.schema.pending_max_total = 100;
    config.routing.table_schema_versions = Some(
        sources
            .iter()
            .map(|table| (table.clone(), "1.0.0".to_string()))
            .collect(),
    );
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    proxy.refuse_reads();
    let burst: BTreeSet<u64> = (1..=BURST).collect();
    for id in &burst {
        produce(
            &producer,
            &topic,
            &format!(r#"{{"_source":"{source}","id":{id}}}"#),
        )
        .await;
    }
    let landed = wait_landed(&clickhouse, source, &burst, NO_WAIT).await;
    let dead_lettered = dead_lettered_ids(dlq_dir.path());

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    for table in sources.iter().chain([&landing]) {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    assert!(
        dead_lettered.is_empty(),
        "records of the burst reached the DLQ: {dead_lettered:?}"
    );
    let lost: Vec<u64> = burst.difference(&landed).copied().collect();
    assert!(
        lost.is_empty(),
        "{} of {BURST} records did not land within {NO_WAIT:?} with every read refused: {lost:?}",
        lost.len()
    );
}

/// A burst for a table the loader can't read, larger than the buffer, waits past
/// `pending_max_age_secs` unparsed, and the loader says so: once a read answers,
/// every record lands and none reaches the DLQ.
#[test_case::test_case(1, false, true ; "one record a message")]
#[test_case::test_case(IN_ONE_MESSAGE, false, true ; "every record in one message")]
#[test_case::test_case(1, true, true ; "columns read then expired")]
#[test_case::test_case(1, false, false ; "one record a message with no governor")]
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_over_the_cap_for_an_unread_table_waits_and_lands(
    each: u64,
    read_before: bool,
    regulated: bool,
) {
    let paused = EventCount::of("Pending-schema buffer is full");
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new("warn,dfe_loader=info"))
        .with(paused.clone())
        .with(tracing_subscriber::fmt::layer().with_test_writer())
        .init();
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let proxy = ReadRefusingProxy::start(clickhouse.clone()).await;

    let landing = unique_table_name("kafka_unread_landing");
    let source = unique_table_name("kafka_unread_source");
    for table in [&landing, &source] {
        direct
            .execute(&format!(
                "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
    }
    let topic = format!("unread-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let mut config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &landing);
    with_file_dlq(&mut config, dlq_dir.path());
    hold_early(&mut config);
    if read_before {
        config.schema.cache_ttl_secs = 1;
    }
    let manager = MetricsManager::new("loader_unread_it");
    let metrics = Metrics::new(&manager);
    let state = readiness_state(metrics.clone());
    let limit_bytes = if each == 1 {
        1 << 30
    } else {
        SMALL_GUARD_BYTES
    };
    let orchestrator = if regulated {
        governed(config, limit_bytes, metrics)
    } else {
        Orchestrator::with_metrics(config, metrics)
    };
    let (shutdown, loader) = start_ready(orchestrator, &state);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    let fields = format!(r#""_source":"{source}","#);
    if read_before {
        produce(&producer, &topic, &records(&fields, 0..1)).await;
        let read = wait_landed(&clickhouse, &source, &BTreeSet::from([0]), BUDGET).await;
        assert!(read.contains(&0), "the table was never read");
    }

    proxy.refuse_reads();
    if read_before {
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let total = BURST.max(each);
    let burst: BTreeSet<u64> = (1..=total).collect();
    for first in (1..=total).step_by(usize::try_from(each).expect("fits")) {
        produce(&producer, &topic, &records(&fields, first..first + each)).await;
    }
    tokio::time::sleep(UNREAD).await;
    let parsed = counter_value(&manager, "pending_schema_messages", "");
    let dead_while_unread = dead_lettered_ids(dlq_dir.path());

    proxy.allow_reads();
    let landed = wait_landed(&clickhouse, &source, &burst, BUDGET).await;
    let dead_lettered = dead_lettered_ids(dlq_dir.path());

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    for table in [&landing, &source] {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    assert!(
        dead_while_unread.is_empty() && dead_lettered.is_empty(),
        "records reached the DLQ for a full buffer: {dead_while_unread:?} {dead_lettered:?}"
    );
    assert!(
        parsed < total as f64,
        "the loader parsed {parsed} records, all of the burst, with its buffer full"
    );
    assert!(paused.hits() > 0, "nothing said intake had stopped");
    let lost: Vec<u64> = burst.difference(&landed).copied().collect();
    assert!(
        lost.is_empty(),
        "{} of {total} records never landed: {lost:?}",
        lost.len()
    );
}

/// A loader with a burst it can't parse yet stays in its group past
/// `max.poll.interval.ms`, hands partitions over when another joins, and stops.
/// The other holds them the same way until a read answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_held_for_an_unread_table_rebalances_and_stops() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let proxy = ReadRefusingProxy::start(clickhouse.clone()).await;
    proxy.refuse_reads();

    let table = unique_table_name("kafka_unread_moved");
    create_id_table(&direct, &table, "").await;
    let topic = format!("moved-{table}");
    let group = format!("dfe-{table}");
    create_topic(&bootstrap, &topic).await;
    let producer = make_producer(&bootstrap);
    let mut total = 0;
    for partition in 0..PARTITIONS {
        let payload = records("", total..total + IN_ONE_MESSAGE);
        producer
            .send(
                FutureRecord::<(), str>::to(&topic)
                    .partition(partition)
                    .payload(&payload),
                Duration::from_secs(30),
            )
            .await
            .unwrap_or_else(|(e, _)| panic!("deliver to {partition}: {e}"));
        total += IN_ONE_MESSAGE;
    }
    let sent: BTreeSet<u64> = (0..total).collect();

    let manager = MetricsManager::new("loader_moved_it");
    let metrics = Metrics::new(&manager);
    let start = |dlq: &Path| {
        let mut config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &table);
        with_file_dlq(&mut config, dlq);
        hold_early(&mut config);
        for (key, value) in [
            ("max.poll.interval.ms", "6000"),
            ("session.timeout.ms", "6000"),
        ] {
            config
                .kafka
                .librdkafka_overrides
                .insert(key.to_string(), value.to_string());
        }
        let mut orchestrator = governed(config, SMALL_GUARD_BYTES, metrics.clone());
        let guard = Arc::clone(orchestrator.memory_guard());
        let shutdown = orchestrator.shutdown_token();
        let loader = tokio::spawn(async move {
            if let Err(error) = orchestrator.run().await {
                tracing::error!(%error, "the loader stopped with an error");
            }
        });
        (guard, shutdown, loader)
    };

    let first_dlq = tempfile::tempdir().expect("DLQ spool directory");
    let (guard, stop_first, first) = start(first_dlq.path());
    wait_holding(&guard).await;
    let alone = members(&producer, &group).await;
    tokio::time::sleep(UNREAD).await;
    let still_alone = members(&producer, &group).await;

    let second_dlq = tempfile::tempdir().expect("DLQ spool directory");
    let (guard, stop_second, second) = start(second_dlq.path());
    wait_holding(&guard).await;
    let both = members(&producer, &group).await;

    stop_first.cancel();
    let first_stopped = tokio::time::timeout(Duration::from_secs(30), first).await;
    tokio::time::sleep(UNREAD).await;
    let left = members(&producer, &group).await;
    let parsed = counter_value(&manager, "pending_schema_messages", "");

    proxy.allow_reads();
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut landed = BTreeSet::new();
    while !sent.is_subset(&landed) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        landed = landed_ids(&clickhouse, &table).await;
    }
    stop_second.cancel();
    let second_stopped = tokio::time::timeout(Duration::from_secs(30), second).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
        .await;

    assert_eq!(alone.len(), 1, "{alone:?}");
    assert_eq!(
        alone, still_alone,
        "the loader left its group and came back"
    );
    assert_eq!(both.len(), 2, "{both:?}");
    assert!(first_stopped.is_ok(), "the first loader did not stop");
    assert_eq!(left.len(), 1, "{left:?}");
    assert!(both.contains(&left[0]), "the second loader left its group");
    assert!(
        parsed < IN_ONE_MESSAGE as f64,
        "the second loader parsed {parsed} records, a whole message, with its buffer full"
    );
    let lost = sent.difference(&landed).count();
    assert_eq!(lost, 0, "records never landed");
    for dlq in [first_dlq, second_dlq] {
        let dead_lettered = dead_lettered_ids(dlq.path());
        assert!(dead_lettered.is_empty(), "{dead_lettered:?}");
    }
    assert!(second_stopped.is_ok(), "the second loader did not stop");
}

/// Wait until the loader `guard` counts for holds something it received.
async fn wait_holding(guard: &MemoryGuard) {
    let deadline = tokio::time::Instant::now() + BUDGET;
    while guard.reserved_bytes() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "nothing received within {BUDGET:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The members the broker counts in `group`.
pub(super) async fn members(producer: &FutureProducer, group: &str) -> Vec<String> {
    let (client, group) = (producer.clone(), group.to_string());
    tokio::task::spawn_blocking(move || {
        client
            .client()
            .fetch_group_list(Some(&group), Duration::from_secs(5))
            .expect("the group")
            .groups()
            .iter()
            .flat_map(rdkafka::groups::GroupInfo::members)
            .map(|member| member.id().to_string())
            .collect()
    })
    .await
    .expect("the group read")
}

/// Dead letters waiting for a table that was never created: past the default
/// `schema.pending_max_per_table`.
const WAITING_DEAD_LETTERS: u64 = 1_100;

/// With no DLQ table, more dead letters than the buffer holds for one table
/// leave intake running, and every other table keeps landing.
#[tokio::test(flavor = "multi_thread")]
async fn dead_letters_with_no_table_leave_the_other_tables_landing() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let landing = unique_table_name("kafka_no_dlq_table");
    create_id_table(&direct, &landing, "").await;
    let topic = format!("no-dlq-table-{landing}");
    let dlq_topic = format!("{landing}_dlq");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;
    ensure_topic(&bootstrap, &dlq_topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    config.dlq_load.topics = vec![dlq_topic.clone()];
    config.dlq_load.table = format!("{landing}_never_created");
    // Past the test's budget, so no dead letter ages out to make room.
    config.schema.pending_max_age_secs = 600;
    let manager = MetricsManager::new("loader_no_dlq_table_it");
    let metrics = Metrics::new(&manager);
    let state = readiness_state(metrics.clone());
    let (shutdown, loader) = start_ready(governed(config, 1 << 30, metrics), &state);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    for n in 0..WAITING_DEAD_LETTERS {
        produce(
            &producer,
            &dlq_topic,
            &format!(r#"{{"service":"loader","reason":"r","attempts":0,"_raw":"{n}"}}"#),
        )
        .await;
    }
    received_once_still(&manager, BUDGET).await;
    let ids: BTreeSet<u64> = (1..=20).collect();
    for id in &ids {
        produce(&producer, &topic, &format!(r#"{{"id":{id}}}"#)).await;
    }
    let landed = wait_landed(&clickhouse, &landing, &ids, BUDGET).await;
    let dropped = counter_value(&manager, "dead_letters_dropped_total", "dlq_load");

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{landing}"))
        .await;

    assert!(
        landed.is_superset(&ids),
        "dead letters with no table stopped the other tables: {landed:?}"
    );
    // Any that arrived before the loader learned the table is missing stay held.
    assert!(
        (1.0..=100.0).contains(&dropped),
        "{dropped} dead letters over the cap were counted dropped"
    );
}

/// The scaling signals the loader's own load drives.
const LOAD_SIGNALS: [&str; 3] = ["buffer_depth", "insert_latency", "errors"];

/// What `scaling` last read for each of [`LOAD_SIGNALS`].
pub(super) fn load_signals(scaling: &ScalingPressure) -> [f64; 3] {
    let components = scaling.snapshot().components;
    LOAD_SIGNALS.map(|name| {
        components
            .iter()
            .find(|c| c.name == name)
            .map_or(f64::NAN, |c| c.raw_value)
    })
}

/// The pressure KEDA reads rises with batches and failed inserts, and is back at
/// 0 once the loader has been idle for the signals' window.
#[tokio::test(flavor = "multi_thread")]
async fn the_scaling_pressure_of_an_idle_loader_falls_back_to_its_floor() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let proxy = OutageProxy::start(clickhouse.clone()).await;
    let table = unique_table_name("kafka_idle_pressure");
    create_id_table(&direct, &table, "").await;
    let topic = format!("idle-{table}");
    let group = format!("dfe-{table}");
    ensure_topic(&bootstrap, &topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &table);
    // Rows wait for the age, so a flush tick finds some buffered.
    config.buffer.flush_rows = 10_000;
    let scaling = Arc::new(ScalingPressure::new(
        ScalingPressureConfig::default(),
        config.scaling.components(),
    ));
    let metrics = Metrics::new(&MetricsManager::new("loader_idle_pressure_it"));
    let state = readiness_state(metrics.clone());
    let orchestrator = governed(config, 1 << 30, metrics).with_scaling(Arc::clone(&scaling));
    let (shutdown, loader) = start_ready(orchestrator, &state);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &table).await;

    // Batches land, then their inserts fail, until each signal has been read up.
    let mut peak = [0.0_f64; 3];
    let mut pressure = 0.0_f64;
    let mut sent = BTreeSet::new();
    let deadline = tokio::time::Instant::now() + BUDGET;
    for id in 1.. {
        let loaded = peak[0] > 0.0 && peak[1] > 0.0 && pressure > 0.0;
        if loaded {
            proxy.down();
        }
        if (loaded && peak[2] > 0.0) || tokio::time::Instant::now() > deadline {
            break;
        }
        produce(&producer, &topic, &format!(r#"{{"id":{id}}}"#)).await;
        sent.insert(id);
        for (peak, now) in peak.iter_mut().zip(load_signals(&scaling)) {
            *peak = peak.max(now);
        }
        pressure = pressure.max(scaling.calculate());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    proxy.up();
    let landed = wait_landed(&clickhouse, &table, &sent, BUDGET).await;

    let mut idle = (load_signals(&scaling), scaling.calculate());
    let deadline = tokio::time::Instant::now() + BUDGET;
    while idle != ([0.0; 3], 0.0) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        idle = (load_signals(&scaling), scaling.calculate());
    }

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
        .await;

    assert!(
        peak.iter().all(|&p| p > 0.0) && pressure > 0.0,
        "{LOAD_SIGNALS:?} peaked at {peak:?} and the pressure at {pressure}"
    );
    assert!(landed.is_superset(&sent), "records were lost");
    assert_eq!(
        idle,
        ([0.0; 3], 0.0),
        "{LOAD_SIGNALS:?} and the pressure of an idle loader"
    );
}

/// Rows that flush on their count, and an insert that failed and then landed, are
/// all in what the next flush tick reads, though it comes over a minute later.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_tick_reads_the_load_since_the_one_before() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let proxy = OutageProxy::start(clickhouse.clone()).await;
    let table = unique_table_name("kafka_tick_load");
    create_id_table(&direct, &table, "").await;
    let topic = format!("tick-{table}");
    let group = format!("dfe-{table}");
    ensure_topic(&bootstrap, &topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &table);
    config.buffer.flush_rows = 1;
    // Long enough that a slow start still leaves over a minute to the first tick.
    config.buffer.flush_age_secs = 120;
    let scaling = Arc::new(ScalingPressure::new(
        ScalingPressureConfig::default(),
        config.scaling.components(),
    ));
    let manager = MetricsManager::new("loader_tick_load_it");
    let metrics = Metrics::new(&manager);
    let state = readiness_state(metrics.clone());
    let orchestrator = governed(config, 1 << 30, metrics).with_scaling(Arc::clone(&scaling));
    let (shutdown, loader) = start_ready(orchestrator, &state);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &table).await;

    proxy.down();
    produce(&producer, &topic, r#"{"id":1}"#).await;
    let deadline = tokio::time::Instant::now() + BUDGET;
    while counter_value(&manager, "clickhouse_insert_errors_total", "") == 0.0
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    proxy.up();
    let sent = BTreeSet::from([0, 1]);
    let landed = wait_landed(&clickhouse, &table, &sent, BUDGET).await;
    let quiet_since = tokio::time::Instant::now();
    let before = load_signals(&scaling);

    let mut read = before;
    while read.iter().all(|&signal| signal == 0.0) && quiet_since.elapsed() < 2 * BUDGET {
        tokio::time::sleep(Duration::from_millis(200)).await;
        read = load_signals(&scaling);
    }
    let waited = quiet_since.elapsed();

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
        .await;

    assert!(landed.is_superset(&sent), "records were lost: {landed:?}");
    assert_eq!(before, [0.0; 3], "a tick ran before the loader went quiet");
    assert!(
        waited > Duration::from_secs(60),
        "the tick came after {waited:?}, so it proves nothing about a long flush age"
    );
    assert!(
        read.iter().all(|&signal| signal > 0.0),
        "{LOAD_SIGNALS:?} read {read:?}"
    );
}

/// Dead letters read from a `dlq_load` topic outlive a `ClickHouse` outage longer
/// than `pending_max_age_secs`: held as a failed insert or waiting for their
/// table's columns, none is dropped or committed past, and all land after it.
#[test_case::test_case(true, true ; "inserts that fail")]
#[test_case::test_case(false, true ; "columns not read")]
#[test_case::test_case(false, false ; "columns not read with no governor")]
#[tokio::test(flavor = "multi_thread")]
async fn dead_letters_outlive_a_clickhouse_outage(read_before: bool, regulated: bool) {
    let test = format!("dead_letters_outage_{read_before}_{regulated}");
    let infra = TestInfrastructure::new(&test, true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let proxy = OutageProxy::start(clickhouse.clone()).await;
    let landing = unique_table_name("kafka_dead_landing");
    let dead = unique_table_name("kafka_dead_letters");
    create_id_table(&direct, &landing, "").await;
    direct
        .execute(&format!(
            "CREATE TABLE default.{dead} (\
               id UInt64 COMMENT '@source: source.offset - Offset'\
             ) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create the dead letters' table");
    let topic = format!("dead-{landing}");
    let dlq_topic = format!("{landing}_dlq");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;
    ensure_topic(&bootstrap, &dlq_topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &landing);
    config.dlq_load.topics = vec![dlq_topic.clone()];
    config.dlq_load.table.clone_from(&dead);
    config.schema.pending_max_per_table = 50;
    config.schema.pending_max_age_secs = UNREAD_AGE_SECS;
    let manager = MetricsManager::new("loader_dead_outage_it");
    let metrics = Metrics::new(&manager);
    let state = readiness_state(metrics.clone());
    let orchestrator = if regulated {
        governed(config, 1 << 30, metrics)
    } else {
        Orchestrator::with_metrics(config, metrics)
    };
    let (shutdown, loader) = start_ready(orchestrator, &state);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;
    let letter = |id: u64| {
        format!(
            r#"{{"service":"loader","reason":"r","attempts":0,"source":{{"topic":"{topic}","partition":0,"offset":{id}}},"_raw":"x"}}"#
        )
    };
    if read_before {
        produce(&producer, &dlq_topic, &letter(0)).await;
        let first = BTreeSet::from([0]);
        let read = wait_landed(&clickhouse, &dead, &first, BUDGET).await;
        assert_eq!(read, first, "the dead letters' table was never read");
        wait_committed(&bootstrap, &group, &dlq_topic, 1).await;
    }

    proxy.down();
    let sent: BTreeSet<u64> = (1..=BURST).collect();
    let mut first_sent = None;
    for id in &sent {
        let offset = produce(&producer, &dlq_topic, &letter(*id)).await;
        first_sent.get_or_insert(offset);
    }
    // Several times the age, and past the wait between two attempts.
    tokio::time::sleep(UNREAD * 2).await;
    let committed = committed_offset(&bootstrap, &group, &dlq_topic).await;
    proxy.up();
    let landed = wait_landed(&clickhouse, &dead, &sent, BUDGET).await;
    let dropped = counter_value(&manager, "dead_letters_dropped_total", "dlq_load");

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    for table in [&landing, &dead] {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    assert_eq!(dropped, 0.0, "the outage dropped dead letters");
    assert!(
        committed <= first_sent,
        "the group committed {committed:?} with nothing stored from {first_sent:?} on"
    );
    let lost = sent.difference(&landed).count();
    assert_eq!(lost, 0, "of {BURST} dead letters, never landed");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_whose_insert_failed_holds_the_commit_below_it_until_it_lands() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let landing = unique_table_name("kafka_held_landing");
    let failing = unique_table_name("kafka_held_failing");
    let create = |table: &str| {
        format!("CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id")
    };
    for table in [&landing, &failing] {
        direct.execute(&create(table)).await.expect("create table");
    }
    let topic = format!("held-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    // A record lands in the second table first, so the loader holds its schema
    // and buffers the next one straight to it.
    produce(
        &producer,
        &topic,
        &format!(r#"{{"_source":"{failing}","id":100}}"#),
    )
    .await;
    let warmed = wait_landed(&clickhouse, &failing, &BTreeSet::from([100]), BUDGET).await;

    // With the table gone its insert fails, which ClickHouse can recover from,
    // so the batch comes back for another attempt.
    direct
        .execute(&format!("DROP TABLE default.{failing} SYNC"))
        .await
        .expect("drop table");
    let held = produce(
        &producer,
        &topic,
        &format!(r#"{{"_source":"{failing}","id":1}}"#),
    )
    .await;
    produce(&producer, &topic, r#"{"id":2}"#).await;
    let first_later = wait_landed(&clickhouse, &landing, &BTreeSet::from([2]), BUDGET).await;
    // Produced after id 2 landed, so it inserts in a later flush cycle than the
    // failed batch, whose buffer is older than id 2's.
    produce(&producer, &topic, r#"{"id":3}"#).await;
    let later = wait_landed(&clickhouse, &landing, &BTreeSet::from([2, 3]), BUDGET).await;
    let while_held = highest_committed_over_watch(&bootstrap, &group, &topic).await;

    // Once the table is back the held batch lands, and a record after it moves
    // the watermark past both.
    direct
        .execute(&create(&failing))
        .await
        .expect("re-create table");
    let held_landed = wait_landed(&clickhouse, &failing, &BTreeSet::from([1]), RECOVERY).await;
    let last = produce(&producer, &topic, r#"{"id":4}"#).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    for table in [&landing, &failing] {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    assert!(
        warmed.contains(&100),
        "the record that caches the second table's schema never landed"
    );
    assert!(
        first_later.contains(&2) && later.contains(&3),
        "the records after the failed insert never landed: {later:?}"
    );
    assert!(
        while_held.is_some_and(|next| next <= held),
        "the group committed {while_held:?} while the batch holding offset {held} had not \
         landed: a crash then would have lost it"
    );
    assert!(
        held_landed.contains(&1),
        "the held batch never landed once its table was back"
    );
    assert!(
        after >= Some(last + 1),
        "the watermark never moved past the held batch once it landed: {after:?}"
    );
}

/// How long the broker refuses offset commits: past every try of one commit.
const COMMITS_REFUSED: Duration = Duration::from_secs(15);

/// The offsets topic's largest record: its default, and one no commit fits.
const COMMITS_TAKEN: &str = "1048588";
const COMMITS_TOO_BIG: &str = "1";

/// Make the broker refuse or take offset commits. A commit is a record on the
/// offsets topic, so a topic that takes none refuses every commit while records
/// are still read.
async fn set_offsets_record_limit(bootstrap: &str, bytes: &str) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .expect("admin client");
    let config = AlterConfig::new(ResourceSpecifier::Topic("__consumer_offsets"))
        .set("cleanup.policy", "compact")
        .set("max.message.bytes", bytes);
    for result in admin
        .alter_configs(&[config], &AdminOptions::new())
        .await
        .expect("alter the offsets topic")
    {
        result.expect("offsets topic config");
    }
}

/// A commit the broker refuses on every try stays owed: once the broker takes
/// commits again the watermark reaches the rows written, with no new record.
#[test_case::test_case(true ; "committed once written")]
#[test_case::test_case(false ; "committed at receipt")]
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_commit_is_sent_again_with_no_new_record(acknowledgements: bool) {
    let test = format!("refused_commit_{acknowledgements}");
    let infra = TestInfrastructure::new(&test, true, false).await;
    let clickhouse = clickhouse_address(&infra).await;
    // A broker of its own: refusing commits there would refuse every test's.
    let port = free_port();
    let _kafka = start_kafka_on(&test, port).await;
    let bootstrap = format!("127.0.0.1:{port}");
    wait_for_broker(&bootstrap).await;
    let direct = query_client(&clickhouse);

    let landing = unique_table_name("kafka_owed_landing");
    create_id_table(&direct, &landing, "").await;
    let topic = format!("owed-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    config.kafka.acknowledgements.enabled = acknowledgements;
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;
    let before = wait_committed(&bootstrap, &group, &topic, 1).await;

    set_offsets_record_limit(&bootstrap, COMMITS_TOO_BIG).await;
    let sent: BTreeSet<u64> = (1..=20).collect();
    let mut last = 0;
    for id in &sent {
        last = produce(&producer, &topic, &format!(r#"{{"id":{id}}}"#)).await;
    }
    let landed = wait_landed(&clickhouse, &landing, &sent, BUDGET).await;
    tokio::time::sleep(COMMITS_REFUSED).await;
    let while_refused = committed_offset(&bootstrap, &group, &topic).await;

    set_offsets_record_limit(&bootstrap, COMMITS_TAKEN).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{landing}"))
        .await;

    assert!(
        sent.is_subset(&landed),
        "the records never landed: {landed:?}"
    );
    assert_eq!(before, Some(1), "the first record was not committed");
    assert_eq!(
        while_refused, before,
        "the broker took a commit, so this run checked nothing"
    );
    assert_eq!(
        after,
        Some(last + 1),
        "the rows are written and their commit was dropped"
    );
}

/// How long an insert waits for `ClickHouse`'s answer in the stalled-insert test.
const SHORT_INSERT_TIMEOUT_MS: u64 = 2_000;

/// How long the stalled-insert test waits for the loader to retry a stalled
/// insert: several insert bounds plus the hold's retry schedule.
const RETRY_SEEN: Duration = Duration::from_secs(45);

#[tokio::test(flavor = "multi_thread")]
async fn an_insert_clickhouse_never_answers_times_out_and_is_held_until_it_lands() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let proxy = StallingProxy::start(clickhouse.clone()).await;

    let landing = unique_table_name("kafka_stall_landing");
    direct
        .execute(&format!(
            "CREATE TABLE default.{landing} (id UInt64) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let topic = format!("stall-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, proxy.address(), &landing);
    config.clickhouse.insert_timeout_ms = SHORT_INSERT_TIMEOUT_MS;
    config.clickhouse.request_timeout_ms = SHORT_INSERT_TIMEOUT_MS;
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    // From here ClickHouse takes every request and answers none.
    proxy.stall();
    let held = produce(&producer, &topic, r#"{"id":1}"#).await;

    // A second stalled insert means the first ended at the loader's bound and
    // the held batch was sent again.
    let deadline = tokio::time::Instant::now() + RETRY_SEEN;
    while proxy.stalled_inserts() < 2 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let stalled_inserts = proxy.stalled_inserts();
    let while_held = highest_committed_over_watch(&bootstrap, &group, &topic).await;

    // Once ClickHouse answers again the held batch lands, and a record after it
    // moves the watermark past both.
    proxy.resume();
    let held_landed = wait_landed(&clickhouse, &landing, &BTreeSet::from([1]), RECOVERY).await;
    let last = produce(&producer, &topic, r#"{"id":2}"#).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{landing}"))
        .await;

    assert!(
        stalled_inserts >= 2,
        "the loader sent {stalled_inserts} insert(s) into the stall in {RETRY_SEEN:?}: an \
         unanswered insert never reached its {SHORT_INSERT_TIMEOUT_MS} ms bound"
    );
    assert!(
        while_held.is_none_or(|next| next <= held),
        "the group committed {while_held:?} while the batch holding offset {held} had not \
         landed: a crash then would have lost it"
    );
    assert!(
        held_landed.contains(&1),
        "the timed-out batch never landed once ClickHouse answered again"
    );
    assert!(
        after >= Some(last + 1),
        "the watermark never moved past the timed-out batch once it landed: {after:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_held_for_a_dropped_table_follows_new_records_to_the_default_table() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let landing = unique_table_name("kafka_gone_landing");
    let gone = unique_table_name("kafka_gone_source");
    for table in [&landing, &gone] {
        direct
            .execute(&format!(
                "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
    }
    let topic = format!("gone-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    config.schema.cache_ttl_secs = SCHEMA_TTL.as_secs();
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    // The loader caches the second table's schema as this record lands.
    produce(
        &producer,
        &topic,
        &format!(r#"{{"_source":"{gone}","id":100}}"#),
    )
    .await;
    let warmed = wait_landed(&clickhouse, &gone, &BTreeSet::from([100]), BUDGET).await;
    let cached = tokio::time::Instant::now();

    // Dropped for good while the cached schema still names it, so the next
    // record is buffered for it and its failed insert is held.
    direct
        .execute(&format!("DROP TABLE default.{gone} SYNC"))
        .await
        .expect("drop table");
    let held = produce(
        &producer,
        &topic,
        &format!(r#"{{"_source":"{gone}","id":1}}"#),
    )
    .await;
    produce(&producer, &topic, r#"{"id":2}"#).await;
    let later = wait_landed(&clickhouse, &landing, &BTreeSet::from([2]), BUDGET).await;
    let while_held = highest_committed_over_watch(&bootstrap, &group, &topic).await;

    // Past the cache TTL a record for the table finds it gone and falls back to
    // the default table, and the held batch must follow it there.
    tokio::time::sleep_until(cached + SCHEMA_TTL).await;
    produce(
        &producer,
        &topic,
        &format!(r#"{{"_source":"{gone}","id":3}}"#),
    )
    .await;
    let fell_back = wait_landed(&clickhouse, &landing, &BTreeSet::from([3]), BUDGET).await;
    let followed = wait_landed(&clickhouse, &landing, &BTreeSet::from([1]), RECOVERY).await;
    let last = produce(&producer, &topic, r#"{"id":4}"#).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    for table in [&landing, &gone] {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    assert!(
        warmed.contains(&100),
        "the record that caches the second table's schema never landed"
    );
    assert!(
        later.contains(&2),
        "the record after the held batch never landed"
    );
    assert!(
        while_held.is_some_and(|next| next <= held),
        "the group committed {while_held:?} while the batch holding offset {held} had not \
         landed: a crash then would have lost it"
    );
    assert!(
        fell_back.contains(&3),
        "a record for the dropped table never fell back to the default table"
    );
    assert!(
        followed.contains(&1),
        "the batch held for the dropped table never reached the default table, so its \
         partition's commit stays frozen until a restart"
    );
    assert!(
        after >= Some(last + 1),
        "the watermark never moved past the held batch once it landed: {after:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_held_for_a_removed_source_follows_it_to_the_default_table() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let landing = unique_table_name("kafka_removed_landing");
    let removed = unique_table_name("kafka_removed_source");
    for table in [&landing, &removed] {
        direct
            .execute(&format!(
                "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
    }
    let topic = format!("removed-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    // The source is routed by name, as dfe-engine routes every source it
    // defines, and its schema stays cached for the whole test.
    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    config
        .routing
        .source_to_table
        .insert(removed.clone(), removed.clone());
    let shared = SharedConfig::new(config.clone());
    let mut orchestrator = Orchestrator::new(config.clone()).with_shared_config(shared.clone());
    let shutdown = orchestrator.shutdown_token();
    let loader = tokio::spawn(async move {
        if let Err(error) = orchestrator.run().await {
            tracing::error!(%error, "the loader stopped with an error");
        }
    });
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    produce(
        &producer,
        &topic,
        &format!(r#"{{"_source":"{removed}","id":100}}"#),
    )
    .await;
    let warmed = wait_landed(&clickhouse, &removed, &BTreeSet::from([100]), BUDGET).await;

    // The source is removed with a record in flight: its table goes first, so
    // the record's insert fails and is held, then the routing drops it.
    direct
        .execute(&format!("DROP TABLE default.{removed} SYNC"))
        .await
        .expect("drop table");
    let held = produce(
        &producer,
        &topic,
        &format!(r#"{{"_source":"{removed}","id":1}}"#),
    )
    .await;
    produce(&producer, &topic, r#"{"id":2}"#).await;
    let later = wait_landed(&clickhouse, &landing, &BTreeSet::from([2]), BUDGET).await;
    let while_held = highest_committed_over_watch(&bootstrap, &group, &topic).await;

    config.routing.source_to_table.clear();
    shared.update(config);
    let followed = wait_landed(&clickhouse, &landing, &BTreeSet::from([1]), RECOVERY).await;
    let last = produce(&producer, &topic, r#"{"id":3}"#).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    for table in [&landing, &removed] {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    assert!(
        warmed.contains(&100),
        "the record that caches the source's schema never landed"
    );
    assert!(
        later.contains(&2),
        "the record after the held batch never landed"
    );
    assert!(
        while_held.is_some_and(|next| next <= held),
        "the group committed {while_held:?} while the batch holding offset {held} had not \
         landed: a crash then would have lost it"
    );
    assert!(
        followed.contains(&1),
        "the batch held for the removed source never reached the default table, so its \
         partition's commit stays frozen"
    );
    assert!(
        after >= Some(last + 1),
        "the watermark never moved past the held batch once it landed: {after:?}"
    );
}

/// Needs process-per-test (nextest): the file size limit is process-wide.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_row_the_dlq_refuses_holds_the_commit_below_it() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let landing = unique_table_name("kafka_floor_reject");
    direct
        .execute(&format!(
            "CREATE TABLE default.{landing} (id UInt64, \
             CONSTRAINT below_limit CHECK id < {REJECTED_ID}) \
             ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let topic = format!("floor-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    // JSONEachRow classifies by the server's code, and 469 VIOLATED_CONSTRAINT
    // is a permanent rejection there.
    config.clickhouse.insert_format = InsertFormat::JsonEachRow;
    with_file_dlq(&mut config, dlq_dir.path());
    let (shutdown, loader) = start_loader(config);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    let _xfsz = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::from_raw(SIGXFSZ))
        .expect("handle SIGXFSZ");
    let unlimited = file_size_soft_limit();
    set_file_size_soft_limit("0");

    let rejected = produce(&producer, &topic, &format!(r#"{{"id":{REJECTED_ID}}}"#)).await;
    produce(&producer, &topic, r#"{"id":2}"#).await;
    let first_later = wait_landed(&clickhouse, &landing, &BTreeSet::from([2]), BUDGET).await;
    // Produced after id 2 landed, so it inserts in a later flush cycle than the
    // rejected row.
    produce(&producer, &topic, r#"{"id":3}"#).await;
    let later = wait_landed(&clickhouse, &landing, &BTreeSet::from([2, 3]), BUDGET).await;
    let while_refused = highest_committed_over_watch(&bootstrap, &group, &topic).await;
    set_file_size_soft_limit(&unlimited);

    let dead_lettered =
        wait_dead_lettered(dlq_dir.path(), &BTreeSet::from([REJECTED_ID]), RECOVERY).await;
    let last = produce(&producer, &topic, r#"{"id":4}"#).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{landing}"))
        .await;

    assert!(
        first_later.contains(&2) && later.contains(&3),
        "the records after the rejected row never landed: {later:?}"
    );
    assert!(
        while_refused.is_some_and(|next| next <= rejected),
        "the group committed {while_refused:?} while the DLQ refused the rejected row at offset \
         {rejected}: it was in neither the DLQ nor a re-delivery"
    );
    assert!(
        dead_lettered.contains(&REJECTED_ID),
        "the rejected row never reached the DLQ once it took writes again"
    );
    assert!(
        after >= Some(last + 1),
        "the watermark never moved past the rejected row once the DLQ took it: {after:?}"
    );
}

/// Records in a slow split test, a quarter of them refused.
const SPLIT: u64 = 64;

/// [`SPLIT`] records waiting for a table whose every INSERT takes a pause,
/// refused or not. Each partition holds a run of ids in order, so its offsets
/// name them.
struct SlowSplit {
    _infra: TestInfrastructure,
    clickhouse: String,
    bootstrap: String,
    producer: FutureProducer,
    table: String,
    topic: String,
    group: String,
    partitions: i32,
    good: BTreeSet<u64>,
    refused: BTreeSet<u64>,
}

impl SlowSplit {
    /// `pause` is in seconds, as `sleep` takes it.
    async fn new(test: &str, pause: &str, partitions: i32) -> Self {
        let infra = TestInfrastructure::new(test, true, true).await;
        let clickhouse = clickhouse_address(&infra).await;
        let bootstrap = kafka_bootstrap(&infra).await;

        let table = unique_table_name("kafka_slow_split");
        create_id_table(
            &query_client(&clickhouse),
            &table,
            &format!(
                ", slept UInt8 MATERIALIZED sleep({pause}), CONSTRAINT kept CHECK id % 4 != 1"
            ),
        )
        .await;
        let topic = format!("split-{table}");
        if partitions == 1 {
            ensure_topic(&bootstrap, &topic).await;
        } else {
            assert_eq!(partitions, PARTITIONS);
            create_topic(&bootstrap, &topic).await;
        }
        let (refused, good) = (0..SPLIT).partition(|id| id % 4 == 1);
        let split = Self {
            _infra: infra,
            producer: make_producer(&bootstrap),
            group: format!("dfe-{table}"),
            clickhouse,
            bootstrap,
            table,
            topic,
            partitions,
            good,
            refused,
        };
        for partition in 0..partitions {
            for id in split.ids_on(partition) {
                let record = format!(r#"{{"id":{id}}}"#);
                produce_to(&split.producer, &split.topic, partition, &record).await;
            }
        }
        split
    }

    /// The ids on `partition`, in the order of their offsets.
    fn ids_on(&self, partition: i32) -> std::ops::Range<u64> {
        let each = SPLIT / u64::try_from(self.partitions).expect("a partition count");
        let first = each * u64::try_from(partition).expect("a partition");
        first..first + each
    }

    /// A loader that takes every record in one batch and dead-letters to `dlq`.
    fn loader(&self, dlq: &Path) -> Config {
        let clickhouse = self.clickhouse.clone();
        let mut config = kafka_loader(
            &self.bootstrap,
            &self.topic,
            &self.group,
            clickhouse,
            &self.table,
        );
        with_file_dlq(&mut config, dlq);
        config.buffer.flush_rows = usize::try_from(SPLIT).expect("a row count");
        config
    }

    /// Wait until the split has stored its first good rows.
    async fn wait_started(&self) {
        let deadline = tokio::time::Instant::now() + BUDGET;
        while landed_ids(&self.clickhouse, &self.table).await.is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "no good row landed within {BUDGET:?}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// How many records the group has committed. Panics where one of them is
    /// neither stored nor in a DLQ of `dlqs`: a crash then would lose it.
    async fn committed(&self, dlqs: &[&Path]) -> u64 {
        let mut committed = BTreeSet::new();
        for partition in 0..self.partitions {
            let next = committed_on(&self.bootstrap, &self.group, &self.topic, partition).await;
            let count = usize::try_from(next.unwrap_or(0)).expect("an offset");
            committed.extend(self.ids_on(partition).take(count));
        }
        // Read after the offsets, so a record placed in between is no gap.
        let mut placed = landed_ids(&self.clickhouse, &self.table).await;
        placed.extend(dlqs.iter().flat_map(|dlq| dead_lettered_ids(dlq)));
        let lost: Vec<u64> = committed.difference(&placed).copied().collect();
        assert!(lost.is_empty(), "committed and never placed: {lost:?}");
        committed.len() as u64
    }

    /// Check the commit until it covers every record, or [`BUDGET`] runs out.
    async fn wait_committed(&self, dlqs: &[&Path]) -> u64 {
        let deadline = tokio::time::Instant::now() + BUDGET;
        loop {
            let committed = self.committed(dlqs).await;
            if committed == SPLIT || tokio::time::Instant::now() >= deadline {
                return committed;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Assert that every good record is stored and every refused one is in a DLQ
    /// of `dlqs`, `once` where each has to be there once.
    async fn assert_placed(&self, dlqs: &[&Path], once: bool) {
        assert_eq!(landed_ids(&self.clickhouse, &self.table).await, self.good);
        let dead_lettered: BTreeSet<u64> =
            dlqs.iter().flat_map(|dlq| dead_lettered_ids(dlq)).collect();
        assert_eq!(dead_lettered, self.refused);
        if once {
            let twice = duplicated_ids(&self.clickhouse, &self.table).await;
            assert!(twice.is_empty(), "stored twice: {twice:?}");
            let letters: usize = dlqs.iter().map(|dlq| dead_letters(dlq).len()).sum();
            assert_eq!(letters, self.refused.len());
        }
    }
}

/// A batch whose refused rows take longer to find than `max.poll.interval.ms`
/// allows between polls keeps the loader in its group: every good record lands
/// once, every refused one is dead-lettered, and the offsets are committed.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_split_keeps_the_loader_in_its_group() {
    let split = SlowSplit::new(test_name!(), "0.3", 1).await;
    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let dlqs = [dlq_dir.path()];
    let mut config = split.loader(dlq_dir.path());
    for (key, value) in [
        ("max.poll.interval.ms", "10000"),
        ("session.timeout.ms", "6000"),
    ] {
        config
            .kafka
            .librdkafka_overrides
            .insert(key.to_string(), value.to_string());
    }
    let (shutdown, loader) = start_loader(config);

    let mut joined = BTreeSet::new();
    let mut committed = 0;
    let deadline = tokio::time::Instant::now() + BUDGET;
    while committed < SPLIT && tokio::time::Instant::now() < deadline {
        joined.extend(members(&split.producer, &split.group).await);
        committed = split.committed(&dlqs).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    joined.extend(members(&split.producer, &split.group).await);
    shutdown.cancel();
    let stopped = tokio::time::timeout(Duration::from_secs(30), loader).await;

    assert_eq!(committed, SPLIT, "members {joined:?}");
    assert_eq!(joined.len(), 1, "the loader left its group: {joined:?}");
    split.assert_placed(&dlqs, true).await;
    assert!(matches!(stopped, Ok(Ok(()))), "the stop: {stopped:?}");
}

/// A loader stopped part way through a split goes on with it as it drains. Where
/// the rest fits the drain, the stop places every record once and commits them
/// all. Where it doesn't, the next loader places what is left.
#[test_case::test_case("0.05", true ; "the drain finishes it")]
#[test_case::test_case("0.5", false ; "the next loader finishes it")]
#[tokio::test(flavor = "multi_thread")]
async fn a_loader_stopped_mid_split_loses_no_record(pause: &str, finishes: bool) {
    let split = SlowSplit::new(test_name!(), pause, 1).await;
    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let dlqs = [dlq_dir.path()];
    let (shutdown, loader) = start_loader(split.loader(dlq_dir.path()));
    split.wait_started().await;

    shutdown.cancel();
    let asked = std::time::Instant::now();
    let stopped = tokio::time::timeout(Duration::from_secs(60), loader).await;
    let stopping = asked.elapsed();
    let at_stop = split.committed(&dlqs).await;

    assert!(matches!(stopped, Ok(Ok(()))), "the stop: {stopped:?}");
    let grace = Config::deployment_contract().termination_grace_seconds;
    assert!(
        stopping.as_secs() < u64::from(grace),
        "the stop took {stopping:?}, past the pod's {grace} s"
    );
    if finishes {
        assert_eq!(at_stop, SPLIT, "the stop took {stopping:?}");
        split.assert_placed(&dlqs, true).await;
        return;
    }
    assert!(at_stop < SPLIT, "the stop left nothing to the next loader");

    let (shutdown, loader) = start_loader(split.loader(dlq_dir.path()));
    let committed = split.wait_committed(&dlqs).await;
    shutdown.cancel();
    let stopped = tokio::time::timeout(Duration::from_secs(30), loader).await;

    assert_eq!(committed, SPLIT, "{at_stop} were committed at the stop");
    split.assert_placed(&dlqs, false).await;
    assert!(matches!(stopped, Ok(Ok(()))), "the stop: {stopped:?}");
}

/// A loader joining the group part way through another's split takes partitions
/// from it. Every record is placed by one or the other, and neither commits one
/// before it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_loader_joining_mid_split_loses_no_record() {
    let split = SlowSplit::new(test_name!(), "0.3", PARTITIONS).await;
    let first_dlq = tempfile::tempdir().expect("DLQ spool directory");
    let second_dlq = tempfile::tempdir().expect("DLQ spool directory");
    let dlqs = [first_dlq.path(), second_dlq.path()];
    let (stop_first, first) = start_loader(split.loader(first_dlq.path()));
    split.wait_started().await;

    let (stop_second, second) = start_loader(split.loader(second_dlq.path()));
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut at_join = split.committed(&dlqs).await;
    while members(&split.producer, &split.group).await.len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the second loader never joined"
        );
        at_join = split.committed(&dlqs).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let committed = split.wait_committed(&dlqs).await;
    stop_first.cancel();
    stop_second.cancel();
    let stopped = tokio::time::timeout(Duration::from_secs(60), async {
        (first.await, second.await)
    })
    .await;

    assert!(at_join < SPLIT, "the split was over before the join");
    assert_eq!(committed, SPLIT, "{at_join} were committed at the join");
    split.assert_placed(&dlqs, false).await;
    assert!(
        matches!(stopped, Ok((Ok(()), Ok(())))),
        "the stops: {stopped:?}"
    );
}

/// Refused records the DLQ won't take part way through a split hold the commit
/// below the first of them. Each is dead-lettered once the DLQ takes writes
/// again, and no good record is stored twice.
///
/// Needs process-per-test (nextest): the file size limit is process-wide.
#[tokio::test(flavor = "multi_thread")]
async fn a_dlq_refusing_mid_split_holds_the_commit_below_it() {
    let split = SlowSplit::new(test_name!(), "0.15", 1).await;
    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let dlqs = [dlq_dir.path()];
    let _xfsz = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::from_raw(SIGXFSZ))
        .expect("handle SIGXFSZ");
    let unlimited = file_size_soft_limit();
    let (shutdown, loader) = start_loader(split.loader(dlq_dir.path()));
    split.wait_started().await;

    set_file_size_soft_limit("0");
    let until = tokio::time::Instant::now() + DLQ_DOWN;
    let mut while_refused = 0;
    while tokio::time::Instant::now() < until {
        while_refused = while_refused.max(split.committed(&dlqs).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let taken = dead_letters(dlq_dir.path()).len();
    set_file_size_soft_limit(&unlimited);

    let committed = split.wait_committed(&dlqs).await;
    shutdown.cancel();
    let stopped = tokio::time::timeout(Duration::from_secs(30), loader).await;

    assert_eq!(taken, 0, "the DLQ took a write it should have refused");
    // Offset 1 is the first refused record.
    assert!(
        while_refused <= 1,
        "{while_refused} records committed while the DLQ refused the second"
    );
    assert_eq!(committed, SPLIT);
    split.assert_placed(&dlqs, true).await;
    assert!(matches!(stopped, Ok(Ok(()))), "the stop: {stopped:?}");
}

/// Records produced while `ClickHouse` is stopped: several times what the
/// restart test's memory guard holds before intake pauses.
const PRODUCED_WHILE_STOPPED: u64 = 3_000;

/// The memory guard limit in the restart test, reached by about a third of
/// [`PRODUCED_WHILE_STOPPED`].
const GUARD_LIMIT: u64 = 256 * 1024;

/// How long the received count has to hold still to read as paused.
const QUIET: Duration = Duration::from_secs(3);

/// A record of about 230 bytes for the default table.
fn padded_record(id: u64) -> String {
    format!(r#"{{"id":{id},"pad":"{}"}}"#, "x".repeat(200))
}

/// Records the loader has received, once that count has held still for
/// [`QUIET`], or the last count read when `budget` runs out first.
async fn received_once_still(manager: &MetricsManager, budget: Duration) -> f64 {
    let deadline = tokio::time::Instant::now() + budget;
    let mut last = counter_value(manager, "messages_received_total", "");
    let mut since = tokio::time::Instant::now();
    loop {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let now = counter_value(manager, "messages_received_total", "");
        if (now - last).abs() > f64::EPSILON {
            (last, since) = (now, tokio::time::Instant::now());
        } else if since.elapsed() >= QUIET {
            return now;
        }
        if tokio::time::Instant::now() >= deadline {
            return now;
        }
    }
}

/// Sample `guard` until the returned token is cancelled, keeping the most it
/// held.
fn watch_reserved(guard: &Arc<MemoryGuard>) -> (CancellationToken, JoinHandle<u64>) {
    let stop = CancellationToken::new();
    let (guard, until) = (Arc::clone(guard), stop.clone());
    let watcher = tokio::spawn(async move {
        let mut most = 0_u64;
        while !until.is_cancelled() {
            most = most.max(guard.reserved_bytes());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        most
    });
    (stop, watcher)
}

/// `ClickHouse` stopped and started again under a Kafka loader. The commit
/// stays below the first record that could not land, the governor pauses the
/// consumer before the guard's reservations pass its limit, the gauge reads
/// the outage, `/readyz` stays ready, and once the server is back the same
/// loader lands every record and commits past them.
#[tokio::test(flavor = "multi_thread")]
async fn a_clickhouse_restart_holds_the_commit_and_pauses_intake_without_a_restart() {
    let http_port = free_port();
    let server = start_clickhouse_on(test_name!(), http_port).await;
    let clickhouse = format!("{}:{http_port}", server.container.host);
    let infra = TestInfrastructure::new(test_name!(), false, true).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let landing = unique_table_name("kafka_restart");
    direct
        .execute(&format!(
            "CREATE TABLE default.{landing} (id UInt64) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let topic = format!("restart-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    // Pressure is read from what the loader reserves, so nothing else on the
    // host moves it. A zero max hold keeps the pause until pressure falls,
    // rather than admitting a batch every 30 s.
    let guard = Arc::new(MemoryGuard::with_usage_source(
        MemoryGuardConfig {
            limit_bytes: GUARD_LIMIT,
            ..Default::default()
        },
        UsageSource::Reservations,
    ));
    let governor = SelfRegulationConfig {
        max_hold_secs: 0,
        ..Default::default()
    }
    .build(Arc::clone(&guard))
    .expect("self-regulation is on by default");
    let manager = MetricsManager::new("loader_it");
    let metrics = Metrics::new(&manager);
    let state = readiness_state(metrics.clone());
    let config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    let orchestrator = Orchestrator::with_metrics(config, metrics)
        .with_memory_guard(Arc::clone(&guard))
        .with_governor(Some(governor));
    let (shutdown, loader) = start_ready(orchestrator, &state);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;
    let up_before = wait_metric(&manager, "clickhouse_connected", 1.0, BUDGET).await;
    let errors_before = counter_value(&manager, "clickhouse_insert_errors_total", "");
    let (stop_watching, readiness) = watch_readiness(&state);
    let (stop_sampling, reserved) = watch_reserved(&guard);

    stop_container(&server.container).await;
    let first_held = produce(&producer, &topic, &padded_record(1)).await;
    let mut last = first_held;
    for id in 2..=PRODUCED_WHILE_STOPPED {
        last = produce(&producer, &topic, &padded_record(id)).await;
    }
    let down = wait_metric(&manager, "clickhouse_connected", 0.0, STOPPED).await;
    // The record wait_for_loader landed counts as received too.
    let produced = PRODUCED_WHILE_STOPPED as f64 + 1.0;
    let paused_at = received_once_still(&manager, BUDGET).await;
    let while_stopped = highest_committed_over_watch(&bootstrap, &group, &topic).await;
    let after_watch = counter_value(&manager, "messages_received_total", "");
    let errors_during = counter_value(&manager, "clickhouse_insert_errors_total", "");

    restart_clickhouse(&server.container).await;
    let every_id: BTreeSet<u64> = (0..=PRODUCED_WHILE_STOPPED).collect();
    let landed = wait_landed(&clickhouse, &landing, &every_id, BUDGET).await;
    let up_after = wait_metric(&manager, "clickhouse_connected", 1.0, BUDGET).await;
    let after = wait_committed(&bootstrap, &group, &topic, last + 1).await;
    let received_after = counter_value(&manager, "messages_received_total", "");
    stop_sampling.cancel();
    let most_reserved = reserved.await.expect("reservation sampler");
    stop_watching.cancel();
    let unready_samples = readiness.await.expect("readiness watcher");
    let still_running = !loader.is_finished();

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    drop(server);

    assert!(
        while_stopped.is_some_and(|next| next <= first_held),
        "the group committed {while_stopped:?} while the record at offset {first_held} could \
         not reach ClickHouse: a crash then would have lost it"
    );
    assert!(
        paused_at < produced && (after_watch - paused_at).abs() < f64::EPSILON,
        "intake read {paused_at} of {produced} records, then {after_watch} after the watch: the \
         consumer did not hold its position while the held rows filled the guard"
    );
    assert!(
        most_reserved <= GUARD_LIMIT,
        "the memory guard held {most_reserved} bytes against its {GUARD_LIMIT} byte limit"
    );
    assert!(
        errors_during > errors_before,
        "clickhouse_insert_errors_total stayed at {errors_before} while ClickHouse was stopped"
    );
    assert!(
        (up_before - 1.0).abs() < f64::EPSILON
            && down.abs() < f64::EPSILON
            && (up_after - 1.0).abs() < f64::EPSILON,
        "clickhouse_connected read {up_before} up, {down} stopped and {up_after} restarted"
    );
    assert_eq!(
        unready_samples, 0,
        "readiness read not ready {unready_samples} times while ClickHouse was stopped"
    );
    assert!(still_running, "the loader stopped during the outage");
    let lost: Vec<u64> = every_id.difference(&landed).copied().collect();
    assert!(
        lost.is_empty(),
        "{} of {} produced records never landed: {lost:?}",
        lost.len(),
        every_id.len()
    );
    assert!(
        (received_after - produced).abs() < f64::EPSILON,
        "the loader received {received_after} of {produced} records once ClickHouse was back"
    );
    assert!(
        after >= Some(last + 1),
        "the watermark never moved past the held records once they landed: {after:?}"
    );
}

/// Records in the over-cap messages: one past the cap's floor.
const OVER_CAP: usize = 200_001;

/// A message holding more records than the cap is dead-lettered in parts the
/// DLQ keeps whole, committed past with no record after it, and the parts loaded
/// again give every record.
#[test_case::test_case(false, true ; "newline separated")]
#[test_case::test_case(true, true ; "json array")]
#[test_case::test_case(false, false ; "committed at receipt")]
#[tokio::test(flavor = "multi_thread")]
async fn a_message_over_the_record_cap_is_dead_lettered_in_parts_that_load(
    array: bool,
    acknowledgements: bool,
) {
    let test = format!("record_cap_{array}_{acknowledgements}");
    let infra = TestInfrastructure::new(&test, true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let landing = unique_table_name("kafka_cap_landing");
    create_id_table(&direct, &landing, "").await;
    let topic = format!("cap-{landing}");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;

    let dlq_dir = tempfile::tempdir().expect("DLQ spool directory");
    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    with_file_dlq(&mut config, dlq_dir.path());
    // Small enough that the cap sits at its floor, whatever the host holds.
    config.memory.limit_bytes = 64 * 1024 * 1024;
    config.buffer.flush_rows = 100_000;
    config.kafka.acknowledgements.enabled = acknowledgements;
    let manager = MetricsManager::new("loader_cap_it");
    let metrics = Metrics::new(&manager);
    let state = readiness_state(metrics.clone());
    let (shutdown, loader) = start_ready(Orchestrator::with_metrics(config, metrics), &state);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    let records = (1..=OVER_CAP).map(|id| format!(r#"{{"id":{id}}}"#));
    let message = if array {
        format!("[{}]", records.collect::<Vec<_>>().join(","))
    } else {
        records.map(|record| record + "\n").collect()
    };
    // The broker limits the compressed batch, so the message fits its default.
    let large: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("message.max.bytes", "8000000")
        .set("compression.type", "gzip")
        .create()
        .expect("producer creation");
    let offset = produce(&large, &topic, &message).await;
    let after = wait_committed(&bootstrap, &group, &topic, offset + 1).await;
    // A commit at receipt leaves before the DLQ write does.
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut dead = dead_letters(dlq_dir.path());
    while !dead
        .first()
        .is_some_and(|part| part.reason.ends_with(&format!(" of {}", dead.len())))
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(500)).await;
        dead = dead_letters(dlq_dir.path());
    }
    let counted = counter_value(&manager, "over_record_cap_total", "");
    let cut = counter_value(&manager, "dlq_payload_truncated_total", "");

    for part in &dead {
        let part = std::str::from_utf8(&part.payload).expect("a part is text");
        produce(&producer, &topic, part).await;
    }
    let want = OVER_CAP + 1;
    let table = format!("default.{landing}");
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut rows = 0;
    while rows < want && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        rows = direct.query_count(&table, None).await.expect("count rows");
    }

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{landing}"))
        .await;

    assert!(dead.len() > 1, "the message was not cut into parts");
    assert!(
        dead.iter().all(|part| !part.truncated),
        "a part was cut short"
    );
    assert_eq!(cut, 0.0, "the DLQ truncated a payload");
    let named = format!("part 1 of {}", dead.len());
    assert!(
        dead.iter().any(|part| part.reason.contains(&named))
            && dead.iter().all(|part| {
                part.reason.contains("200001 records") && part.reason.contains("200000")
            }),
        "the reasons do not name the counts: {}",
        dead[0].reason
    );
    assert_eq!(counted, 1.0, "one message, however many parts");
    assert_eq!(after, Some(offset + 1));
    assert_eq!(rows, want, "the reloaded parts did not give every record");
}

/// A field of hex noise, which compresses to about half.
fn noise(seed: u64) -> String {
    let mut state = seed;
    let mut hex = String::new();
    for _ in 0..12 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        hex.push_str(&format!("{state:016x}"));
    }
    hex
}

/// A part the DLQ's broker refuses for its size is counted lost by its
/// records, while the other parts land and the message commits.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_part_is_counted_lost_by_its_records() {
    let infra = TestInfrastructure::new("record_cap_refused", true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let landing = unique_table_name("kafka_cap_refused");
    direct
        .execute(&format!(
            "CREATE TABLE default.{landing} (id UInt64) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let topic = format!("{landing}_land");
    let dlq_topic = format!("{landing}_dlq");
    let group = format!("dfe-{landing}");
    ensure_topic(&bootstrap, &topic).await;
    // Compressed, only the part holding the noise is over this.
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("admin client");
    let small =
        NewTopic::new(&dlq_topic, 1, TopicReplication::Fixed(1)).set("max.message.bytes", "60000");
    admin
        .create_topics(&[small], &AdminOptions::new())
        .await
        .expect("create the DLQ topic");

    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &landing);
    config.routing.dlq.enabled = true;
    config.routing.dlq.mode = "kafka_only".to_string();
    config.routing.dlq.kafka_enabled = true;
    config.routing.dlq.file_enabled = false;
    config.routing.dlq.topic.clone_from(&dlq_topic);
    // Every part travels alone, so the broker's refusal names it and no other.
    config
        .kafka
        .librdkafka_overrides
        .insert("batch.size".to_string(), "1000".to_string());
    config.memory.limit_bytes = 64 * 1024 * 1024;
    let manager = MetricsManager::new("loader_cap_refused_it");
    let metrics = Metrics::new(&manager);
    let state = readiness_state(metrics.clone());
    let (shutdown, loader) = start_ready(Orchestrator::with_metrics(config, metrics), &state);
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &landing).await;

    let noisy: String = (1..=1000)
        .map(|seed| format!(r#"{{"x":"{}"}}"#, noise(seed)) + "\n")
        .collect();
    let message = noisy + &"{}\n".repeat(OVER_CAP - 1000);
    let offset = produce(&producer, &topic, &message).await;
    let after = wait_committed(&bootstrap, &group, &topic, offset + 1).await;
    let landed = {
        let (bootstrap, dlq_topic) = (bootstrap.clone(), dlq_topic.clone());
        tokio::task::spawn_blocking(move || dlq_entries(&bootstrap, &dlq_topic))
            .await
            .expect("DLQ reader thread")
    };
    let lost = counter_value(&manager, "rows_lost_total", "");
    let dropped = counter_value(&manager, "dead_letters_dropped_total", "too_large");

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{landing}"))
        .await;

    let kept: usize = landed
        .iter()
        .map(|part| {
            part.payload
                .split(|byte| *byte == b'\n')
                .filter(|record| !record.is_empty())
                .count()
        })
        .sum();
    let parts = format!("of {}", landed.len() + 1);
    assert!(
        !landed.is_empty() && landed.iter().all(|part| part.reason.ends_with(&parts)),
        "one part of the message should be missing from the {} landed",
        landed.len()
    );
    assert_eq!(dropped, 1.0, "one part was refused");
    assert!(
        OVER_CAP - kept > 1000,
        "the refused part holds many records"
    );
    assert_eq!(lost, (OVER_CAP - kept) as f64);
    assert_eq!(after, Some(offset + 1));
}

/// How a loader comes to drop a record for good.
#[derive(Clone, Copy, PartialEq)]
enum Dropped {
    PreRoute,
    NoDlq,
    OverDlqLimit,
}

/// A partition with nothing but dropped records on it still commits, so its lag
/// clears and a restart reads none of them again.
#[test_case::test_case(Dropped::PreRoute ; "by a pre route filter")]
#[test_case::test_case(Dropped::NoDlq ; "with no DLQ to take it")]
#[test_case::test_case(Dropped::OverDlqLimit ; "over what the DLQ can hold")]
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_record_commits_its_offset(by: Dropped) {
    let infra = TestInfrastructure::new("dropped_commits", true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let table = unique_table_name("kafka_dropped");
    create_id_table(&direct, &table, "").await;
    let topic = format!("dropped-{table}");
    let group = format!("dfe-{table}");
    ensure_topic(&bootstrap, &topic).await;

    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &table);
    let mut payload = "not json".to_string();
    let mut engine = BatchProcessingConfig::default();
    match by {
        Dropped::PreRoute => {
            payload = r#"{"n":1}"#.to_string();
            engine.routing_field = Some("id".to_string());
            engine.pre_route_filters = vec![PreRouteFilterConfig::DropFieldMissing {
                field: "id".to_string(),
            }];
        }
        Dropped::NoDlq => {}
        Dropped::OverDlqLimit => {
            payload = "x".repeat(20_000);
            config.routing.dlq.enabled = true;
            config.routing.dlq.mode = "kafka_only".to_string();
            config.routing.dlq.kafka_enabled = true;
            config.routing.dlq.file_enabled = false;
            config.routing.dlq.topic = format!("{topic}_dlq");
            ensure_topic(&bootstrap, &config.routing.dlq.topic).await;
            config
                .kafka
                .librdkafka_overrides
                .insert("message.max.bytes".to_string(), "10000".to_string());
        }
    }
    let mut orchestrator =
        Orchestrator::new(config).with_batch_engine(Arc::new(BatchEngine::new(engine)));
    let shutdown = orchestrator.shutdown_token();
    let loader = tokio::spawn(async move { orchestrator.run().await.expect("loader run") });
    let producer = make_producer(&bootstrap);
    wait_for_loader(&producer, &topic, &clickhouse, &table).await;

    let mut last = 0;
    for _ in 0..3 {
        last = produce(&producer, &topic, &payload).await;
    }
    let committed = wait_committed(&bootstrap, &group, &topic, last + 1).await;

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), loader).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
        .await;
    assert_eq!(committed, Some(last + 1));
}

/// Every entry on a DLQ topic, read until none arrives for five seconds.
fn dlq_entries(bootstrap: &str, topic: &str) -> Vec<DlqEntry> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", format!("{topic}-reader"))
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("DLQ reader");
    consumer
        .subscribe(&[topic])
        .expect("subscribe to the DLQ topic");
    let mut entries = Vec::new();
    let mut quiet = std::time::Instant::now() + BUDGET;
    while std::time::Instant::now() < quiet {
        if let Some(Ok(message)) = consumer.poll(Duration::from_millis(500)) {
            let entry = message.payload().expect("a DLQ entry");
            entries.push(serde_json::from_slice(entry).expect("parse a DLQ entry"));
            quiet = std::time::Instant::now() + Duration::from_secs(5);
        }
    }
    entries
}
