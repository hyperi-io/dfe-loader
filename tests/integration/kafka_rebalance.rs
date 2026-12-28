// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! No row lands twice when a rebalance moves a partition off a loader that
//! still buffers it.
//!
//! A loader roll starts the new pod while the old one still holds buffered
//! rows. The rebalance hands some of the old pod's partitions to the new one,
//! which reads them again from the committed offset and writes them. Two real
//! loaders in one consumer group, against Kafka and `ClickHouse` containers,
//! run that sequence: the first buffers every record, the second joins and
//! writes what it takes over, and the first then flushes. Every record must be
//! in `ClickHouse` exactly once, `transport_revoke_discarded_total` must
//! count what the first loader dropped, and neither loader may end with bytes
//! still reserved against its memory guard.
//!
//! Gated behind `#[cfg(feature = "testcontainers")]`.

#![cfg(feature = "testcontainers")]

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dfe_loader::metrics::Metrics;
use dfe_loader::pipeline::Orchestrator;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use scalo::metrics::MetricsManager;
use scalo::{ScalingPressure, ScalingPressureConfig};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

use super::grpc_outage::{
    clickhouse_address, counter_value, create_id_table, query_client, wait_landed, wait_metric,
};
use super::kafka_offset_floor::{kafka_bootstrap, kafka_loader, load_signals, produce};
use super::kafka_transport_e2e::{ensure_topic, make_producer};
use crate::common::containers::TestInfrastructure;
use crate::common::unique_table_name;
use crate::test_name;

/// Partitions of the topic: enough that a second member takes some.
pub(super) const PARTITIONS: i32 = 4;

/// Records written to each partition before either loader starts.
const PER_PARTITION: u64 = 10;

/// Every record written.
const RECORDS: u64 = PER_PARTITION * PARTITIONS as u64;

/// How long a loader has to receive or write what the test waits for.
const BUDGET: Duration = Duration::from_secs(90);

/// How long `ClickHouse`'s row count must hold still before it counts as
/// settled: several of the second loader's one-second flush cycles.
const SETTLE: Duration = Duration::from_secs(5);

/// Create `topic` with [`PARTITIONS`] partitions.
pub(super) async fn create_topic(bootstrap: &str, topic: &str) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .expect("admin client");
    let results = admin
        .create_topics(
            &[NewTopic::new(topic, PARTITIONS, TopicReplication::Fixed(1))],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(30))),
        )
        .await
        .expect("create topic");
    for result in results {
        result.unwrap_or_else(|(name, e)| panic!("create topic {name}: {e}"));
    }
}

/// Write [`PER_PARTITION`] records to each partition: record `id` sits on
/// partition `id / PER_PARTITION`.
async fn fill(producer: &FutureProducer, topic: &str) {
    for id in 0..RECORDS {
        let partition = i32::try_from(id / PER_PARTITION).expect("fits");
        let payload = format!(r#"{{"id":{id}}}"#);
        producer
            .send(
                FutureRecord::<(), str>::to(topic)
                    .partition(partition)
                    .payload(&payload),
                Duration::from_secs(30),
            )
            .await
            .unwrap_or_else(|(e, _)| panic!("deliver record {id}: {e}"));
    }
}

/// Rows in `default.{table}`, and how many distinct ids they hold.
async fn row_counts(clickhouse: &str, table: &str) -> (u64, u64) {
    let sql = format!("SELECT count(), uniqExact(id) FROM default.{table} FORMAT TabSeparated");
    let body = reqwest::Client::new()
        .get(format!("http://{clickhouse}/"))
        .basic_auth(
            "default",
            Some(crate::common::containers::clickhouse_password()),
        )
        .query(&[("query", sql)])
        .send()
        .await
        .expect("query ClickHouse")
        .text()
        .await
        .expect("read the answer");
    let mut fields = body.split_whitespace().map(|n| n.parse().expect("a count"));
    (
        fields.next().expect("count()"),
        fields.next().expect("uniqExact(id)"),
    )
}

/// Wait until the row count holds still for [`SETTLE`] with at least one row,
/// returning it.
async fn settled_rows(clickhouse: &str, table: &str) -> u64 {
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut last = (0, tokio::time::Instant::now());
    loop {
        let (rows, _) = row_counts(clickhouse, table).await;
        let now = tokio::time::Instant::now();
        if rows != last.0 {
            last = (rows, now);
        } else if rows > 0 && now - last.1 >= SETTLE {
            return rows;
        }
        assert!(
            now < deadline,
            "no settled write within {BUDGET:?}: {rows} rows"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partition_moved_mid_buffer_lands_each_row_once() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let table = unique_table_name("kafka_rebalance");
    direct
        .execute(&format!(
            "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let topic = format!("rebalance-{table}");
    let group = format!("dfe-{table}");
    create_topic(&bootstrap, &topic).await;
    fill(&make_producer(&bootstrap), &topic).await;

    // The first loader buffers everything it reads: no row count or age in the
    // test reaches a flush threshold, so only its shutdown writes.
    let manager = MetricsManager::new("loader_it");
    let mut first = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &table);
    first.buffer.flush_rows = 100_000;
    first.buffer.flush_age_secs = 3_600;
    let mut first = Orchestrator::with_metrics(first, Metrics::new(&manager));
    let first_guard = Arc::clone(first.memory_guard());
    let stop_first = first.shutdown_token();
    let first = tokio::spawn(async move {
        if let Err(error) = first.run().await {
            tracing::error!(%error, "the first loader stopped with an error");
        }
    });
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut buffered = 0.0;
    while buffered < RECORDS as f64 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the first loader received {buffered} of {RECORDS} records within {BUDGET:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        buffered = counter_value(&manager, "messages_received_total", "");
    }
    let written_before_join = row_counts(&clickhouse, &table).await.0;

    // The second loader joins the group, takes some partitions over, and writes
    // what it reads of them at once.
    let mut second = Orchestrator::new(kafka_loader(
        &bootstrap,
        &topic,
        &group,
        clickhouse.clone(),
        &table,
    ));
    let second_guard = Arc::clone(second.memory_guard());
    let stop_second = second.shutdown_token();
    let second = tokio::spawn(async move {
        if let Err(error) = second.run().await {
            tracing::error!(%error, "the second loader stopped with an error");
        }
    });
    let taken_over = settled_rows(&clickhouse, &table).await;

    // The first loader's shutdown flushes what it buffered.
    stop_first.cancel();
    let first_stopped = tokio::time::timeout(Duration::from_secs(60), first).await;
    // Past the first loader, the second takes its partitions back from their
    // committed offsets; anything it read again would land here as well.
    tokio::time::sleep(SETTLE * 2).await;
    stop_second.cancel();
    let second_stopped = tokio::time::timeout(Duration::from_secs(60), second).await;
    let (rows, ids) = row_counts(&clickhouse, &table).await;
    let discarded = counter_value(
        &manager,
        "transport_revoke_discarded_total",
        r#"stage="buffer""#,
    ) as u64;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
        .await;

    eprintln!(
        "the second loader wrote {taken_over} rows it took over; after both stopped \
         {table} holds {rows} rows of {ids} distinct ids, and the first loader discarded \
         {discarded} records"
    );
    assert_eq!(
        written_before_join, 0,
        "the first loader wrote before the second joined, so nothing was moved mid-buffer"
    );
    assert!(
        first_stopped.is_ok(),
        "the first loader did not stop within 60s"
    );
    assert!(
        second_stopped.is_ok(),
        "the second loader did not stop within 60s"
    );
    assert!(
        taken_over > 0 && taken_over < RECORDS,
        "the second loader wrote {taken_over} of {RECORDS} rows, so no partition moved mid-buffer"
    );
    assert_eq!(
        ids, RECORDS,
        "a record was lost: {ids} of {RECORDS} ids landed"
    );
    assert_eq!(
        rows,
        RECORDS,
        "{} rows landed twice: the first loader wrote the rows of partitions the second had \
         taken over and written",
        rows.saturating_sub(RECORDS)
    );
    assert_eq!(
        discarded, taken_over,
        "transport_revoke_discarded_total{{stage=\"buffer\"}} must count every record the \
         first loader dropped for the second to write"
    );
    assert_eq!(
        first_guard.reserved_bytes(),
        0,
        "the first loader's discarded and flushed rows left bytes reserved"
    );
    assert_eq!(
        second_guard.reserved_bytes(),
        0,
        "the second loader's written rows left bytes reserved"
    );
}

/// A flush whose rows all belong to a partition that has moved away writes
/// nothing, so it leaves the last insert's latency as it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_a_rebalance_emptied_records_no_latency() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);
    let table = unique_table_name("kafka_emptied");
    create_id_table(&direct, &table, "").await;
    let topic = format!("emptied-{table}");
    let group = format!("dfe-{table}");
    ensure_topic(&bootstrap, &topic).await;

    // A pair of rows flushes at once, a single one waits for the tick.
    let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &table);
    config.buffer.flush_rows = 2;
    config.buffer.flush_age_secs = 20;
    // The range assignor gives a lone partition to the first member by name.
    let range = ("partition.assignment.strategy", "range");
    config
        .kafka
        .librdkafka_overrides
        .insert(range.0.into(), range.1.into());
    let scaling = Arc::new(ScalingPressure::new(
        ScalingPressureConfig::default(),
        config.scaling.components(),
    ));
    let manager = MetricsManager::new("loader_emptied_it");
    let mut loader = Orchestrator::with_metrics(config, Metrics::new(&manager))
        .with_scaling(Arc::clone(&scaling));
    let stop = loader.shutdown_token();
    let loader = tokio::spawn(async move { loader.run().await.expect("loader run") });
    let producer = make_producer(&bootstrap);
    for id in 0..2 {
        produce(&producer, &topic, &format!(r#"{{"id":{id}}}"#)).await;
    }
    let landed = wait_landed(&clickhouse, &table, &BTreeSet::from([0, 1]), BUDGET).await;

    // Sent just after a tick, so the partition has a whole flush age to move in.
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut latency = 0.0;
    while latency == 0.0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        latency = load_signals(&scaling)[1];
    }
    produce(&producer, &topic, r#"{"id":2}"#).await;
    wait_metric(&manager, "messages_received_total", 3.0, BUDGET).await;
    let rival: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", &group)
        .set("client.id", "a-rival")
        .set(range.0, range.1)
        .create()
        .expect("rival consumer");
    rival.subscribe(&[&topic]).expect("join the group");
    let leave = stop.clone();
    let rival = tokio::task::spawn_blocking(move || {
        while !leave.is_cancelled() {
            let _ = rival.poll(Duration::from_millis(200));
        }
    });

    // The flush that finds id 2's partition gone discards it, and the tick after
    // reads a depth of 0.
    let discards = r#"stage="buffer""#;
    let deadline = tokio::time::Instant::now() + BUDGET;
    let mut discarded = 0.0;
    let mut after = [f64::NAN; 3];
    while (discarded == 0.0 || after[0] != 0.0) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        discarded = counter_value(&manager, "transport_revoke_discarded_total", discards);
        after = load_signals(&scaling);
    }
    stop.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(60), loader).await;
    let _ = tokio::time::timeout(Duration::from_secs(60), rival).await;
    let (rows, _) = row_counts(&clickhouse, &table).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
        .await;

    assert_eq!(landed, BTreeSet::from([0, 1]));
    assert_eq!(
        (rows, discarded),
        (2, 1.0),
        "id 2 was written before its partition moved, so no flush was emptied"
    );
    assert!(latency > 0.0, "no tick read the pair's insert");
    assert_eq!(after[0], 0.0, "no tick came after the emptied flush");
    assert_eq!(
        after[1], latency,
        "the emptied flush changed the insert latency"
    );
}

/// How often the steady producer writes one record to each partition.
const BURST_EVERY: Duration = Duration::from_millis(60);

/// Times a third loader joins and leaves: each is two rebalances.
const SCALE_ROUNDS: usize = 4;

/// How long traffic runs after a member joins or leaves, which spans the
/// rebalance it sets off.
const REBALANCE_WINDOW: Duration = Duration::from_secs(8);

/// Counts the loader's own events that hold a text.
#[derive(Clone)]
pub(super) struct EventCount {
    text: &'static str,
    hits: Arc<AtomicU64>,
}

impl EventCount {
    pub(super) fn of(text: &'static str) -> Self {
        Self {
            text,
            hits: Arc::default(),
        }
    }

    pub(super) fn hits(&self) -> u64 {
        self.hits.load(Ordering::SeqCst)
    }
}

impl<S: tracing::Subscriber> Layer<S> for EventCount {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut text = EventText::default();
        event.record(&mut text);
        if text.0.contains(self.text) {
            self.hits.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Every field of an event as text.
#[derive(Default)]
struct EventText(String);

impl tracing::field::Visit for EventText {
    fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, "{value:?} ");
    }
}

/// The offsets `group` has committed on `topic`, summed over its partitions.
async fn committed_total(bootstrap: &str, group: &str, topic: &str) -> u64 {
    let (bootstrap, group, topic) = (bootstrap.to_string(), group.to_string(), topic.to_string());
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", &group)
            .create()
            .expect("offset reader");
        let mut wanted = TopicPartitionList::new();
        for partition in 0..PARTITIONS {
            wanted.add_partition(&topic, partition);
        }
        consumer
            .committed_offsets(wanted, Duration::from_secs(10))
            .expect("committed offsets")
            .elements()
            .iter()
            .map(|element| match element.offset() {
                Offset::Offset(next) => u64::try_from(next).expect("an offset"),
                _ => 0,
            })
            .sum()
    })
    .await
    .expect("offset reader task")
}

/// Records produced in bursts until told to pause.
struct SteadyProducer {
    pause: tokio::sync::watch::Sender<bool>,
    sent: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl SteadyProducer {
    fn start(producer: FutureProducer, topic: String) -> Self {
        let (pause, paused) = tokio::sync::watch::channel(false);
        let sent = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&sent);
        let task = tokio::spawn(async move {
            let mut tick = tokio::time::interval(BURST_EVERY);
            while paused.has_changed().is_ok() {
                tick.tick().await;
                if *paused.borrow() {
                    continue;
                }
                let burst: Vec<_> = (0..PARTITIONS)
                    .map(|partition| {
                        let id = count.fetch_add(1, Ordering::SeqCst);
                        let payload = format!(r#"{{"id":{id}}}"#);
                        producer
                            .send_result(
                                FutureRecord::<(), str>::to(&topic)
                                    .partition(partition)
                                    .payload(&payload),
                            )
                            .unwrap_or_else(|(e, _)| panic!("queue record {id}: {e}"))
                    })
                    .collect();
                for delivery in burst {
                    delivery
                        .await
                        .expect("delivery report")
                        .unwrap_or_else(|(e, _)| panic!("deliver a record: {e}"));
                }
            }
        });
        Self { pause, sent, task }
    }

    fn sent(&self) -> u64 {
        self.sent.load(Ordering::SeqCst)
    }

    async fn stop(self) -> u64 {
        drop(self.pause);
        self.task.await.expect("producer");
        self.sent.load(Ordering::SeqCst)
    }
}

/// What a check of a paused pipeline reads.
struct Pipeline<'a> {
    bootstrap: &'a str,
    group: &'a str,
    topic: &'a str,
    clickhouse: &'a str,
    table: &'a str,
}

impl Pipeline<'_> {
    /// Let traffic run across a rebalance, stopping it the moment the broker
    /// rejects a commit, so no later commit covers the rejected one. Then every
    /// record written must be committed.
    async fn across_a_rebalance(
        &self,
        producer: &SteadyProducer,
        rejected: &EventCount,
        step: &str,
    ) {
        let before = rejected.hits();
        let until = tokio::time::Instant::now() + REBALANCE_WINDOW;
        while tokio::time::Instant::now() < until && rejected.hits() == before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        producer.pause.send_replace(true);
        let deadline = tokio::time::Instant::now() + BUDGET;
        let mut short = 0;
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let sent = producer.sent();
            let (_, ids) = row_counts(self.clickhouse, self.table).await;
            let committed = committed_total(self.bootstrap, self.group, self.topic).await;
            if ids == sent && committed == sent {
                break;
            }
            // Every row written and the offsets still short for this long.
            short = if ids == sent { short + 1 } else { 0 };
            assert!(
                short < 5 && tokio::time::Instant::now() < deadline,
                "{step}: {sent} sent, {ids} written, {committed} committed -- \
                 the next owner of a partition writes the difference again"
            );
        }
        producer.pause.send_replace(false);
    }
}

/// A loader scaled 2 -> 3 -> 2 under steady load loses no record and commits every
/// one it wrote, a commit the broker rejects mid-rebalance included. A partition
/// that moves during an insert has the insert's rows written again by its next
/// owner, so the run reports duplicates and allows them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scaling_under_load_commits_every_written_record() {
    let rejected = EventCount::of("Commit error");
    let logs = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(tracing_subscriber::EnvFilter::new("warn,dfe_loader=info"))
            .with(rejected.clone())
            .with(tracing_subscriber::fmt::layer().with_test_writer()),
    );
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let table = unique_table_name("kafka_scale");
    direct
        .execute(&format!(
            "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
        ))
        .await
        .expect("create table");
    let topic = format!("scale-{table}");
    let group = format!("dfe-{table}");
    create_topic(&bootstrap, &topic).await;

    let start = || {
        let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &table);
        config.buffer.flush_rows = usize::try_from(PARTITIONS).expect("fits");
        let mut loader = Orchestrator::new(config);
        let stop = loader.shutdown_token();
        let task = tokio::spawn(
            async move { loader.run().await.expect("loader run") }.with_subscriber(logs.clone()),
        );
        (stop, task)
    };
    let pipeline = Pipeline {
        bootstrap: &bootstrap,
        group: &group,
        topic: &topic,
        clickhouse: &clickhouse,
        table: &table,
    };

    let mut running = vec![start()];
    let producer = SteadyProducer::start(make_producer(&bootstrap), topic.clone());
    pipeline
        .across_a_rebalance(&producer, &rejected, "one loader")
        .await;
    running.push(start());
    pipeline
        .across_a_rebalance(&producer, &rejected, "scale to 2")
        .await;
    for round in 0..SCALE_ROUNDS {
        running.push(start());
        pipeline
            .across_a_rebalance(&producer, &rejected, &format!("round {round}, scale to 3"))
            .await;
        let (stop, task) = running.pop().expect("the third loader");
        stop.cancel();
        task.await.expect("loader");
        pipeline
            .across_a_rebalance(&producer, &rejected, &format!("round {round}, scale to 2"))
            .await;
    }

    let sent = producer.stop().await;
    settled_rows(&clickhouse, &table).await;
    for (stop, task) in running {
        stop.cancel();
        task.await.expect("loader");
    }
    let (rows, ids) = row_counts(&clickhouse, &table).await;
    let _ = direct
        .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
        .await;

    eprintln!(
        "{sent} sent, {rows} rows, {ids} distinct ids, {} rejected commits",
        rejected.hits()
    );
    assert_eq!(ids, sent, "a record was lost");
}

/// Rows one partition sends to the busy table, past the one for the quiet table.
const BUSY_PER_PARTITION: u64 = 10;

/// A busy table's rows written while a quiet table still buffers a lower offset
/// of the same partitions are committed once the quiet table writes, so the
/// member that takes the partitions over reads none of them again.
#[tokio::test(flavor = "multi_thread")]
async fn rows_written_above_a_buffered_offset_are_not_read_again_after_a_rebalance() {
    let infra = TestInfrastructure::new(test_name!(), true, true).await;
    let clickhouse = clickhouse_address(&infra).await;
    let bootstrap = kafka_bootstrap(&infra).await;
    let direct = query_client(&clickhouse);

    let busy = unique_table_name("kafka_busy");
    let quiet = unique_table_name("kafka_quiet");
    for table in [&busy, &quiet] {
        direct
            .execute(&format!(
                "CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree() ORDER BY id"
            ))
            .await
            .expect("create table");
    }
    let topic = format!("floor-{busy}");
    let group = format!("dfe-{busy}");
    create_topic(&bootstrap, &topic).await;
    let producer = make_producer(&bootstrap);
    for partition in 0..PARTITIONS {
        for n in 0..=BUSY_PER_PARTITION {
            let id = u64::try_from(partition).expect("fits") * (BUSY_PER_PARTITION + 1) + n;
            let payload = if n == 0 {
                format!(r#"{{"id":{id},"_source":"{quiet}"}}"#)
            } else {
                format!(r#"{{"id":{id}}}"#)
            };
            producer
                .send(
                    FutureRecord::<(), str>::to(&topic)
                        .partition(partition)
                        .payload(&payload),
                    Duration::from_secs(30),
                )
                .await
                .unwrap_or_else(|(e, _)| panic!("deliver record {id}: {e}"));
        }
    }
    let partitions = u64::try_from(PARTITIONS).expect("fits");
    let busy_rows = BUSY_PER_PARTITION * partitions;
    let records = busy_rows + partitions;

    // The busy table flushes on its row count, the quiet one only on its age.
    let start = || {
        let mut config = kafka_loader(&bootstrap, &topic, &group, clickhouse.clone(), &busy);
        config.buffer.flush_rows = usize::try_from(busy_rows).expect("fits");
        config.buffer.flush_age_secs = 8;
        let mut loader = Orchestrator::new(config);
        let stop = loader.shutdown_token();
        let task = tokio::spawn(async move { loader.run().await.expect("loader run") });
        (stop, task)
    };
    let first = start();
    assert_eq!(settled_rows(&clickhouse, &busy).await, busy_rows);
    let deadline = tokio::time::Instant::now() + BUDGET;
    while row_counts(&clickhouse, &quiet).await.0 < partitions {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the quiet table was never written"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(SETTLE).await;
    let committed = committed_total(&bootstrap, &group, &topic).await;

    let second = start();
    tokio::time::sleep(SETTLE * 2).await;
    first.0.cancel();
    first.1.await.expect("first loader");
    tokio::time::sleep(SETTLE * 3).await;
    second.0.cancel();
    second.1.await.expect("second loader");
    let (rows, ids) = row_counts(&clickhouse, &busy).await;
    for table in [&busy, &quiet] {
        let _ = direct
            .execute(&format!("DROP TABLE IF EXISTS default.{table}"))
            .await;
    }

    assert_eq!(ids, busy_rows, "a record was lost");
    assert_eq!(
        rows, busy_rows,
        "rows landed twice after the partitions moved"
    );
    assert_eq!(committed, records, "written records left uncommitted");
}
