// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Metrics via scalo `MetricsManager` + DFE metric groups.
//!
//! Three layers:
//! 1. `ServiceMetrics` -- platform metrics (records, transport, scaling)
//! 2. scalo metric groups -- app, buffer, consumer, sink
//! 3. Loader-specific -- the `dfe_loader_*` and per-table `loader_*` series, named in [`names`]
//!
//! Every name is bare unless `metrics.namespace` sets a prefix, which the recorder adds to all of them.
//!
//! The loader's older names (`buffer_rows`, `batches_flushed_total`, `insert_latency_seconds`, ...) are
//! dual-emitted beside the scalo group names because the engine's dashboards read them.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use metrics::{Counter, Gauge, Histogram};

use scalo::ScalingPressure;
use scalo::metrics::groups::{
    AppMetrics, BackpressureMetrics, BufferMetrics, ConsumerMetrics, EnrichmentMetrics,
    SchemaCacheMetrics, SinkMetrics,
};
use scalo::metrics::{MetricsManager, ServiceMetrics, TransportKind, ValidationFailureReason};

/// Every metric name the loader owns, each spelled once.
pub mod names {
    /// A loader-owned name under `dfe_loader_`, or under `loader_` for the per-table series dashboards read.
    macro_rules! name {
        (legacy $name:literal) => {
            concat!("loader_", $name)
        };
        ($name:literal) => {
            concat!("dfe_loader_", $name)
        };
    }

    pub const HEADER_PASS_SKIPPED_TOTAL: &str = name!("header_pass_skipped_total");
    pub const ROUTING_FIELD_ABSENT_TOTAL: &str = name!("routing_field_absent_total");
    pub const FIELDS_UNSTORED_TOTAL: &str = name!("fields_unstored_total");
    pub const PENDING_SCHEMA_OVERFLOW_TOTAL: &str = name!("pending_schema_overflow_total");
    pub const PENDING_SCHEMA_EXPIRED_TOTAL: &str = name!("pending_schema_expired_total");
    pub const PENDING_SCHEMA_MESSAGES: &str = name!("pending_schema_messages");
    pub const KAFKA_FETCH_MAX_BYTES: &str = name!("kafka_fetch_max_bytes");
    pub const ROWS_LOST_TOTAL: &str = name!("rows_lost_total");
    pub const SCHEMA_PREWARM_RETRIES_TOTAL: &str = name!("schema_prewarm_retries_total");
    pub const SCHEMA_PREWARM_FAILED_TABLES: &str = name!("schema_prewarm_failed_tables");
    pub const BATCHED_ARRAY_MESSAGES_TOTAL: &str = name!("batched_array_messages_total");
    pub const BATCHED_ARRAY_RECORDS_TOTAL: &str = name!("batched_array_records_total");
    pub const BATCHED_NDJSON_MESSAGES_TOTAL: &str = name!("batched_ndjson_messages_total");
    pub const BATCHED_NDJSON_RECORDS_TOTAL: &str = name!("batched_ndjson_records_total");
    /// External-topic records an autoparse format took, by `format`.
    pub const AUTOPARSE_HITS_TOTAL: &str = name!("autoparse_hits_total");
    pub const AUTOPARSE_MISSES_TOTAL: &str = name!("autoparse_misses_total");
    pub const DUPLICATE_HEADER_TOTAL: &str = name!("duplicate_header_total");
    pub const OVER_MEMORY_BOUND_TOTAL: &str = name!("over_memory_bound_total");
    pub const OVER_RECORD_CAP_TOTAL: &str = name!("over_record_cap_total");
    pub const PERMANENT_REJECT_TOTAL: &str = name!("permanent_reject_total");
    pub const UNKNOWN_TABLE_FALLBACK_TOTAL: &str = name!("unknown_table_fallback_total");
    /// Computed columns left unset, by `table`, `column` and `stage` (`compile`, `eval`).
    pub const COMPUTED_EVAL_FAILURES_TOTAL: &str = name!("computed_eval_failures_total");

    /// Date-time values the loader replaced (`_timestamp`, with the ingest time) or left out (any other
    /// column, so its NULL or DEFAULT applies), by `reason` (`unparseable`, `out_of_bounds`) and schema `column`.
    pub const TIMESTAMP_REPLACED_TOTAL: &str = name!("timestamp_replaced_total");

    pub const MESSAGES_BY_TABLE_TOTAL: &str = name!(legacy "messages_by_table_total");
    pub const JSON_MAX_PATHS_EXCEEDED_TOTAL: &str = name!(legacy "json_max_paths_exceeded_total");
    pub const BUFFER_ROWS_BY_TABLE: &str = name!(legacy "buffer_rows_by_table");
    pub const BUFFER_BYTES_BY_TABLE: &str = name!(legacy "buffer_bytes_by_table");
    pub const EXTERNAL_ORG_ID_REPLACED_TOTAL: &str = name!(legacy "external_org_id_replaced_total");
    pub const EXTERNAL_SOURCE_REPLACED_TOTAL: &str = name!(legacy "external_source_replaced_total");
}

/// Dead letters dropped with nowhere to go, by `reason`: scalo's pipeline
/// counter, which `ServiceMetrics` registers.
pub const DEAD_LETTERS_DROPPED_TOTAL: &str = "pipeline_dead_letters_dropped_total";

/// Steps retried after a transient failure, by `stage`: scalo's pipeline
/// counter, which `ServiceMetrics` registers.
pub const RETRIES_TOTAL: &str = "pipeline_retries_total";

/// Count `rows` dead letters dropped because of `reason`.
pub fn count_dead_letters_dropped(reason: &'static str, rows: u64) {
    metrics::counter!(DEAD_LETTERS_DROPPED_TOTAL, "reason" => reason).increment(rows);
}

/// Count one retry of the step `stage` after a transient failure.
pub fn count_retry(stage: &'static str) {
    metrics::counter!(RETRIES_TOTAL, "stage" => stage).increment(1);
}

/// Application metrics backed by scalo `MetricsManager`.
///
/// Registers metrics at three layers:
/// - platform metrics via `ServiceMetrics`
/// - scalo's standard groups
/// - the loader's own, named in [`names`], and the older names dashboards read
#[derive(Clone)]
pub struct Metrics {
    dfe: Arc<ServiceMetrics>,

    // Standardised metric groups (dfe_loader_* namespace)
    pub app: AppMetrics,
    pub buffer: BufferMetrics,
    pub consumer: ConsumerMetrics,
    pub sink: SinkMetrics,
    pub backpressure: BackpressureMetrics,
    pub enrichment: EnrichmentMetrics,
    pub schema_cache: SchemaCacheMetrics,

    // ClickHouse connection pool gauges (native transport only)
    pub pool_max: Gauge,
    pub pool_active: Gauge,
    pub pool_idle: Gauge,
    pub pool_waiting: Gauge,

    // Insert byte/transaction counters, recorded per committed batch
    pub insert_bytes: Counter,
    pub insert_transactions: Counter,

    // EPS (events per second) — live gauge for top/debugging
    pub eps: Gauge,
    eps_counter: Arc<AtomicU64>,
    eps_last_update: Arc<parking_lot::Mutex<Instant>>,
    eps_last_count: Arc<AtomicU64>,

    // ClickHouse sink domain metrics.
    // The engine can only correlate signals that EXIST — these surface the
    // ClickHouse sink's load (latency, errors, throughput, backlog, batch size)
    // so they can drive a domain scaling pressure or KEDA Prometheus trigger.
    /// Insert wall-clock latency distribution (seconds).
    pub ch_insert_duration: Histogram,
    /// Rows inserted per flush — count distribution (flush size).
    pub ch_flush_rows: Histogram,
    /// Uncompressed bytes per flush — byte distribution (flush size).
    pub ch_flush_bytes: Histogram,
    /// In-flight concurrent insert tasks (inserter queue/concurrency depth).
    pub ch_inserter_inflight: Gauge,
    /// Insert errors (terminal, after retry/salvage).
    pub ch_insert_errors: Counter,
    /// Rows inserted per second — live gauge (sink throughput).
    pub ch_rows_per_sec: Gauge,
    ch_rows_counter: Arc<AtomicU64>,
    ch_rows_last_update: Arc<parking_lot::Mutex<Instant>>,
    ch_rows_last_count: Arc<AtomicU64>,

    // Schema-resolution metrics. Registered through the manager rather than
    // emitted straight from the macro, so the manifest carries them (#158).
    /// Messages DLQ'd because a pending-schema buffer hit a cap.
    pub pending_schema_overflow: Counter,
    /// Pending-schema messages DLQ'd by the expire sweep.
    pub pending_schema_expired: Counter,
    /// Messages currently held awaiting schema resolution.
    pub pending_schema_messages: Gauge,
    /// Rows neither `ClickHouse` nor a DLQ took, which nothing will deliver again.
    pub rows_lost: Counter,
    /// Pre-warm retry rounds beyond the first.
    pub schema_prewarm_retries: Counter,
    /// Tables still failing pre-warm after the retry budget.
    pub schema_prewarm_failed_tables: Gauge,

    /// Received messages carrying a batch of records as a JSON array.
    pub batched_array_messages: Counter,
    /// Records those batched arrays were split into.
    pub batched_array_records: Counter,
    /// Received messages carrying newline-separated JSON records.
    pub batched_ndjson_messages: Counter,
    /// Records those messages were split into.
    pub batched_ndjson_records: Counter,

    /// External-topic records autoparse left as they came.
    pub autoparse_misses: Counter,

    /// Records dead-lettered at intake for a repeated `_org_id` or `_source` key.
    pub duplicate_header: Counter,

    /// Messages dead-lettered at intake for holding more records than the cap.
    pub over_record_cap: Counter,

    /// Records dead-lettered at intake for the memory they would take parsed.
    pub over_memory_bound: Counter,

    /// Rows `ClickHouse` took: the landed-rows counter dashboards read.
    pub rows_inserted: Counter,

    /// 1 once `ClickHouse` answered the latest probe or insert, 0 once one
    /// went unanswered. Readiness ignores it, so an outage keeps the pod in
    /// its Service.
    pub clickhouse_connected: Gauge,

    // Older loader names, dual-emitted because the engine's dashboards read them
    pub messages_received: Counter,
    pub messages_processed: Counter,
    pub messages_dlq: Counter,
    pub batches_flushed: Counter,
    pub insert_errors: Counter,
    pub offsets_committed: Counter,
    pub buffer_rows: Gauge,
    pub buffer_bytes: Gauge,
    pub buffer_tables: Gauge,
    pub insert_latency: Histogram,
    pub memory_used: Gauge,
}

impl Metrics {
    /// Create metrics using a pre-built `MetricsManager`.
    ///
    /// The manager must already have installed the global recorder
    /// (via `MetricsManager::new` or `MetricsManager::with_config`).
    pub fn new(manager: &MetricsManager) -> Self {
        let dfe = Arc::new(ServiceMetrics::register(manager));

        // Emitted from the processor, which holds no Metrics handle; registered
        // here so the catalogue names it (#158).
        let _ = manager.counter(
            names::HEADER_PASS_SKIPPED_TOTAL,
            "Messages rejected because the header pass promoted no columns",
        );
        let _ = manager.counter(
            names::ROUTING_FIELD_ABSENT_TOTAL,
            "Records on a source topic that named no table and fell back to the default",
        );
        let _ = manager.counter(
            names::EXTERNAL_ORG_ID_REPLACED_TOTAL,
            "Records on an external-pipeline topic whose _org_id was replaced with the source's own, by topic",
        );
        let _ = manager.counter(
            names::EXTERNAL_SOURCE_REPLACED_TOTAL,
            "Records on an external-pipeline topic whose _source was replaced with the source's own, by topic",
        );
        let _ = manager.counter(
            names::FIELDS_UNSTORED_TOTAL,
            "Payload fields that matched no column, in a table with no _json column to keep them",
        );
        let _ = manager.counter_with_labels(
            names::TIMESTAMP_REPLACED_TOTAL,
            "Date-time values replaced with the ingest time (_timestamp) or left out (other columns), by reason (unparseable, out_of_bounds) and column",
            &["reason", "column"],
            "transform",
        );
        let _ = manager.counter_with_labels(
            names::COMPUTED_EVAL_FAILURES_TOTAL,
            "Computed columns left unset because their CEL expression failed, by table, column and stage",
            &["table", "column", "stage"],
            "transform",
        );
        let _ = manager.counter_with_labels(
            names::AUTOPARSE_HITS_TOTAL,
            "External-topic records an autoparse format took and loaded as its fields, by format",
            &["format"],
            "transform",
        );

        let _ = manager.gauge(
            names::KAFKA_FETCH_MAX_BYTES,
            "The most bytes one Kafka fetch asks for, smaller after a run that did not stop cleanly",
        );

        Self {
            dfe,

            // Standardised groups (dfe_loader_* namespace)
            app: AppMetrics::new(manager, env!("CARGO_PKG_VERSION"), ""),
            buffer: BufferMetrics::new(manager),
            consumer: ConsumerMetrics::new(manager),
            sink: SinkMetrics::new(manager),
            backpressure: BackpressureMetrics::new(manager),
            enrichment: EnrichmentMetrics::new(manager),
            schema_cache: SchemaCacheMetrics::new(manager),

            rows_inserted: manager
                .counter("rows_inserted_total", "Total rows inserted to ClickHouse"),
            clickhouse_connected: manager.gauge(
                "clickhouse_connected",
                "1 once ClickHouse answered the latest probe or insert, 0 once one went unanswered",
            ),

            // Legacy metrics (dual-emit)
            messages_received: manager.counter(
                "messages_received_total",
                "Total messages received from Kafka",
            ),
            messages_processed: manager.counter(
                "messages_processed_total",
                "Total messages successfully processed",
            ),
            messages_dlq: manager.counter("messages_dlq_total", "Total messages sent to DLQ"),
            batches_flushed: manager.counter(
                "batches_flushed_total",
                "Total batches flushed to ClickHouse",
            ),
            insert_errors: manager.counter("insert_errors_total", "Total insert errors"),
            offsets_committed: manager.counter(
                "kafka_offsets_committed_total",
                "Total Kafka offsets committed after successful insert",
            ),
            buffer_rows: manager.gauge("buffer_rows", "Current rows buffered"),
            buffer_bytes: manager.gauge("buffer_bytes", "Current bytes buffered"),
            buffer_tables: manager.gauge("buffer_tables", "Number of active table buffers"),
            insert_latency: manager
                .histogram("insert_latency_seconds", "Insert batch latency in seconds"),
            memory_used: manager.gauge("memory_bytes", "Estimated memory used by loader"),

            // ClickHouse connection pool (native transport only)
            pool_max: manager.gauge("clickhouse_pool_max", "Max connections in pool"),
            pool_active: manager.gauge("clickhouse_pool_active", "Active connections in pool"),
            pool_idle: manager.gauge("clickhouse_pool_idle", "Idle connections in pool"),
            pool_waiting: manager
                .gauge("clickhouse_pool_waiting", "Tasks waiting for a connection"),

            // Insert byte/transaction counters, recorded per committed batch
            insert_bytes: manager.counter(
                "insert_bytes_total",
                "Total uncompressed bytes inserted to ClickHouse",
            ),
            insert_transactions: manager.counter(
                "insert_transactions_total",
                "Total INSERT statements committed",
            ),

            // EPS (events per second) — updated periodically from counter delta
            eps: manager.gauge("events_per_second", "Current events processed per second"),
            eps_counter: Arc::new(AtomicU64::new(0)),
            eps_last_update: Arc::new(parking_lot::Mutex::new(Instant::now())),
            eps_last_count: Arc::new(AtomicU64::new(0)),

            // ClickHouse sink domain metrics
            ch_insert_duration: manager.histogram(
                "clickhouse_insert_duration_seconds",
                "ClickHouse insert batch latency",
            ),
            // The histogram constructors register the manifest unit as seconds,
            // though these two are a count (rows) and a bytes distribution.
            ch_flush_rows: manager.histogram(
                "clickhouse_flush_rows",
                "Rows per flush to ClickHouse (flush size)",
            ),
            ch_flush_bytes: manager.histogram(
                "clickhouse_flush_bytes",
                "Uncompressed bytes per flush to ClickHouse (flush size)",
            ),
            ch_inserter_inflight: manager.gauge(
                "clickhouse_inserter_inflight",
                "In-flight concurrent ClickHouse insert tasks (inserter queue depth)",
            ),
            ch_insert_errors: manager.counter(
                "clickhouse_insert_errors_total",
                "Terminal ClickHouse insert errors (after retry/salvage)",
            ),
            ch_rows_per_sec: manager.gauge(
                "clickhouse_rows_per_second",
                "Rows inserted to ClickHouse per second (sink throughput)",
            ),
            ch_rows_counter: Arc::new(AtomicU64::new(0)),
            ch_rows_last_update: Arc::new(parking_lot::Mutex::new(Instant::now())),
            ch_rows_last_count: Arc::new(AtomicU64::new(0)),

            // Schema resolution (#36 buffer, #158 catalogue)
            pending_schema_overflow: manager.counter(
                names::PENDING_SCHEMA_OVERFLOW_TOTAL,
                "Messages DLQ'd because a pending-schema buffer hit its cap",
            ),
            pending_schema_expired: manager.counter(
                names::PENDING_SCHEMA_EXPIRED_TOTAL,
                "Pending-schema messages DLQ'd by the expire sweep",
            ),
            pending_schema_messages: manager.gauge(
                names::PENDING_SCHEMA_MESSAGES,
                "Messages held awaiting schema resolution",
            ),
            rows_lost: manager.counter(
                names::ROWS_LOST_TOTAL,
                "Rows neither ClickHouse nor a DLQ took, which nothing will deliver again",
            ),
            schema_prewarm_retries: manager.counter(
                names::SCHEMA_PREWARM_RETRIES_TOTAL,
                "Schema pre-warm retry rounds beyond the first",
            ),
            schema_prewarm_failed_tables: manager.gauge(
                names::SCHEMA_PREWARM_FAILED_TABLES,
                "Tables still failing schema pre-warm after the retry budget",
            ),

            // Batched-array fan-out (#128)
            batched_array_messages: manager.counter(
                names::BATCHED_ARRAY_MESSAGES_TOTAL,
                "Received messages carrying a batch of records as a JSON array",
            ),
            batched_array_records: manager.counter(
                names::BATCHED_ARRAY_RECORDS_TOTAL,
                "Records split out of batched-array messages",
            ),

            // Newline-separated batch fan-out (#184)
            batched_ndjson_messages: manager.counter(
                names::BATCHED_NDJSON_MESSAGES_TOTAL,
                "Received messages carrying newline-separated JSON records",
            ),
            batched_ndjson_records: manager.counter(
                names::BATCHED_NDJSON_RECORDS_TOTAL,
                "Records split out of newline-separated messages",
            ),

            autoparse_misses: manager.counter(
                names::AUTOPARSE_MISSES_TOTAL,
                "External-topic records with autoparse on that no format took, left as they came",
            ),

            over_record_cap: manager.counter(
                names::OVER_RECORD_CAP_TOTAL,
                "Messages dead-lettered for holding more records than one message may",
            ),

            over_memory_bound: manager.counter(
                names::OVER_MEMORY_BOUND_TOTAL,
                "Records dead-lettered for the memory they would take parsed",
            ),

            duplicate_header: manager.counter(
                names::DUPLICATE_HEADER_TOTAL,
                "Records dead-lettered for carrying the _org_id or _source key more than once",
            ),
        }
    }

    /// Count a record dead-lettered for carrying a header key more than once.
    pub fn record_duplicate_header(&self) {
        self.duplicate_header.increment(1);
    }

    /// Record a message dead-lettered for holding too many records.
    pub fn record_over_record_cap(&self) {
        self.over_record_cap.increment(1);
    }

    /// Record a record dead-lettered for the memory it would take parsed.
    pub fn record_over_memory_bound(&self) {
        self.over_memory_bound.increment(1);
    }

    /// Record batched arrays split into one record per element.
    pub fn record_batched_array_fanout(&self, arrays: u64, records: u64) {
        self.batched_array_messages.increment(arrays);
        self.batched_array_records.increment(records);
    }

    /// Record newline-separated batches split into one record per line.
    ///
    /// Counted apart from the array fan-out so an operator reads which producer
    /// is batching, not merely that one is.
    pub fn record_batched_ndjson_fanout(&self, messages: u64, records: u64) {
        self.batched_ndjson_messages.increment(messages);
        self.batched_ndjson_records.increment(records);
    }

    /// Record one batch's autoparse hits, by format, and misses.
    pub fn record_autoparse(&self, hits: &[(&'static str, u64)], misses: u64) {
        for &(format, n) in hits {
            metrics::counter!(names::AUTOPARSE_HITS_TOTAL, "format" => format).increment(n);
        }
        self.autoparse_misses.increment(misses);
    }

    /// Record a message received.
    ///
    /// `records_received_total` is counted through `ServiceMetrics` alone: the
    /// app group's handle names the same series.
    pub fn record_received(&self) {
        self.messages_received.increment(1);
        self.dfe.records_received(1);
        self.eps_counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a message processed for a table.
    ///
    /// Buffered, not delivered: `records_delivered_total` is counted by
    /// [`record_flush`](Self::record_flush) once `ClickHouse` has the rows.
    pub fn record_processed(&self, table: &str) {
        self.messages_processed.increment(1);
        self.app.record_processed(1);
        metrics::counter!(names::MESSAGES_BY_TABLE_TOTAL, "table" => table.to_string())
            .increment(1);
    }

    /// Record `records` a pre-route filter dropped on purpose.
    pub fn record_filtered(&self, records: u64) {
        self.dfe.records_filtered(records);
    }

    /// Record a message sent to DLQ.
    pub fn record_dlq(&self) {
        self.messages_dlq.increment(1);
        self.app.record_error(1);
        self.dfe.records_dlq(1);
    }

    /// Record a batch flush that inserted `rows` into `ClickHouse`.
    pub fn record_flush(&self, rows: usize, latency_secs: f64) {
        self.batches_flushed.increment(1);
        self.rows_inserted.increment(rows as u64);
        self.dfe.records_delivered(rows as u64);
        self.insert_latency.record(latency_secs);
        self.sink.record_duration("clickhouse", latency_secs);
        self.dfe.transport_sent(TransportKind::Http, rows as u64);
        self.dfe.transport_send_duration("clickhouse", latency_secs);

        // ClickHouse sink domain metrics:
        // latency distribution, flush-size (rows), and throughput accounting.
        self.ch_insert_duration.record(latency_secs);
        self.ch_flush_rows.record(rows as f64);
        self.ch_rows_counter
            .fetch_add(rows as u64, Ordering::Relaxed);
    }

    /// Record the uncompressed byte size of a flushed batch (flush-size distribution).
    pub fn record_flush_bytes(&self, bytes: u64) {
        self.ch_flush_bytes.record(bytes as f64);
    }

    /// Record a terminal ClickHouse insert error (after retry/salvage exhausted).
    pub fn record_clickhouse_insert_error(&self) {
        self.ch_insert_errors.increment(1);
    }

    /// Record whether `ClickHouse` answered the latest probe or insert.
    pub fn set_clickhouse_connected(&self, connected: bool) {
        self.clickhouse_connected
            .set(if connected { 1.0 } else { 0.0 });
    }

    /// Set the in-flight concurrent insert count (inserter queue/concurrency depth).
    pub fn set_inserter_inflight(&self, inflight: u64) {
        self.ch_inserter_inflight.set(inflight as f64);
    }

    /// Record an insert error.
    pub fn record_error(&self) {
        self.insert_errors.increment(1);
        self.sink.record_error("clickhouse");
        self.dfe.transport_send_errors(TransportKind::Http, 1);
    }

    /// Record a message DLQ'd because its pending-schema buffer hit a per-table
    /// or global cap (#36).
    pub fn record_pending_schema_overflow(&self) {
        self.pending_schema_overflow.increment(1);
    }

    /// Record a pending-schema message DLQ'd by the expire sweep (aged out,
    /// globally evicted, or drained on shutdown) (#36).
    pub fn record_pending_schema_expired(&self) {
        self.pending_schema_expired.increment(1);
    }

    /// Record rows lost for good: neither `ClickHouse` nor a DLQ took them, and
    /// nothing will deliver them again.
    pub fn record_rows_lost(&self, rows: u64) {
        self.rows_lost.increment(rows);
    }

    /// Count a message dead-lettered because it nests deeper than the parser can
    /// take without exhausting its stack; a depth bound is scalo's `out_of_range`.
    pub fn record_json_too_deep(&self) {
        self.dfe
            .validation_failure(ValidationFailureReason::OutOfRange);
    }

    /// Record `rows` DLQ'd because ClickHouse rejected them for good. `code` is
    /// the server's, or `none` where the loader could not encode the row.
    pub fn record_permanent_rejects(&self, table: &str, code: &str, rows: u64) {
        metrics::counter!(
            names::PERMANENT_REJECT_TOTAL,
            "table" => table.to_string(),
            "code" => code.to_string()
        )
        .increment(rows);
    }

    /// Record `n` messages re-routed to the default table because `ClickHouse`
    /// confirmed their destination table does not exist, or, under
    /// `table="unlisted"`, because no deployed source owns it.
    ///
    /// Counted in bulk per table per batch: steady-state fallback traffic is
    /// the part that matters, and a per-row call would allocate the label on
    /// every message.
    pub fn record_unknown_table_fallback_n(&self, table: &str, n: u64) {
        if n == 0 {
            return;
        }
        metrics::counter!(
            names::UNKNOWN_TABLE_FALLBACK_TOTAL,
            "table" => table.to_string()
        )
        .increment(n);
    }

    /// Update the gauge of messages currently held in the pending-schema buffer.
    pub fn update_pending_schema_messages(&self, n: usize) {
        self.pending_schema_messages.set(n as f64);
    }

    /// Record a pre-warm retry round (counted once per round beyond the first).
    pub fn record_schema_prewarm_retry(&self) {
        self.schema_prewarm_retries.increment(1);
    }

    /// Set the gauge of tables still failing pre-warm after the retry budget.
    pub fn update_schema_prewarm_failed_tables(&self, n: usize) {
        self.schema_prewarm_failed_tables.set(n as f64);
    }

    /// Update aggregate buffer stats.
    pub fn update_buffer_stats(&self, rows: usize, bytes: usize, tables: usize) {
        self.buffer_rows.set(rows as f64);
        self.buffer_bytes.set(bytes as f64);
        self.buffer_tables.set(tables as f64);
        self.buffer.set_buffer(bytes, rows);
    }

    /// Update per-table buffer depth.
    pub fn update_per_table_buffer(&self, table: &str, rows: usize, bytes: usize) {
        metrics::gauge!(names::BUFFER_ROWS_BY_TABLE, "table" => table.to_string()).set(rows as f64);
        metrics::gauge!(names::BUFFER_BYTES_BY_TABLE, "table" => table.to_string())
            .set(bytes as f64);
    }

    /// Record Kafka offsets committed after successful insert.
    pub fn record_offsets_committed(&self, count: usize) {
        self.offsets_committed.increment(count as u64);
        self.consumer.record_offsets_committed(count as u64);
    }

    /// Update pipeline readiness.
    pub fn set_pipeline_ready(&self, ready: bool) {
        self.dfe.pipeline_ready(ready);
    }

    /// Update memory usage from `MemoryGuard`.
    pub fn set_memory_usage(&self, current_bytes: u64, limit_bytes: u64) {
        self.memory_used.set(current_bytes as f64);
        self.app.set_memory(current_bytes, limit_bytes);
    }

    /// Update EPS gauge from counter delta.
    ///
    /// Call periodically (e.g., every 5s alongside buffer stats).
    /// Calculates events/second from the delta since last call.
    pub fn update_eps(&self) {
        let current = self.eps_counter.load(Ordering::Relaxed);
        let previous = self.eps_last_count.swap(current, Ordering::Relaxed);
        let mut last = self.eps_last_update.lock();
        let elapsed = last.elapsed().as_secs_f64();
        *last = Instant::now();

        if elapsed > 0.0 {
            let delta = current.saturating_sub(previous);
            self.eps.set(delta as f64 / elapsed);
        }
    }

    /// Update the ClickHouse rows-per-second gauge from the inserted-rows counter
    /// delta. Call periodically (e.g. every flush tick alongside `update_eps`).
    pub fn update_clickhouse_rows_per_sec(&self) {
        let current = self.ch_rows_counter.load(Ordering::Relaxed);
        let previous = self.ch_rows_last_count.swap(current, Ordering::Relaxed);
        let mut last = self.ch_rows_last_update.lock();
        let elapsed = last.elapsed().as_secs_f64();
        *last = Instant::now();

        if elapsed > 0.0 {
            let delta = current.saturating_sub(previous);
            self.ch_rows_per_sec.set(delta as f64 / elapsed);
        }
    }

    /// Update ClickHouse connection pool gauges from `PoolStats`.
    ///
    /// Call periodically (e.g., every 5s). No-op if `stats` is `None`
    /// (HTTP transport has no managed pool).
    pub fn update_pool_stats(&self, stats: Option<crate::clickhouse::PoolStats>) {
        if let Some(s) = stats {
            self.pool_max.set(s.max_size as f64);
            self.pool_active.set(s.size as f64);
            self.pool_idle.set(s.available as f64);
            self.pool_waiting.set(s.waiting as f64);
        }
    }

    /// Record insert bytes and transactions from a commit callback.
    pub fn record_insert_quantities(&self, bytes: u64, transactions: u64) {
        self.insert_bytes.increment(bytes);
        self.insert_transactions.increment(transactions);
        self.app.record_bytes_written(bytes);
    }
}

/// Shared server state for the pipeline.
///
/// Wraps readiness tracking. The metrics HTTP server is managed by
/// `MetricsManager::start_server()` — no bespoke server needed.
pub struct ServerState {
    pub metrics: Metrics,
    pub ready: std::sync::atomic::AtomicBool,
    pub scaling: Arc<ScalingPressure>,
}

impl ServerState {
    pub fn new(metrics: Metrics, scaling: Arc<ScalingPressure>) -> Self {
        Self {
            metrics,
            ready: std::sync::atomic::AtomicBool::new(false),
            scaling,
        }
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready
            .store(ready, std::sync::atomic::Ordering::Release);
        self.metrics.set_pipeline_ready(ready);
    }

    /// Mark the loader ready once `ClickHouse` accepts its credentials and
    /// answers the reads its schema lookups make.
    ///
    /// Logs each refusal with the server's answer and retries on the cascade's
    /// `sink_stack` backoff until accepted or `shutdown` fires. Kafka is left
    /// out, so one broker outage cannot pull every loader out of service.
    ///
    /// Returns `true` once accepted, `false` when `shutdown` fired first.
    ///
    /// # Errors
    ///
    /// Returns the [`ClickHouseError`](crate::clickhouse::ClickHouseError) that
    /// stops a client being built from `config` at all.
    pub async fn ready_once_clickhouse_accepts(
        &self,
        config: &crate::clickhouse::ClickHouseConfig,
        shutdown: &tokio_util::sync::CancellationToken,
    ) -> Result<bool, crate::clickhouse::ClickHouseError> {
        let client = crate::clickhouse::ClickHouseQueryClient::new(config)?;
        let accepted = crate::pipeline::startup::retry_until_shutdown(
            shutdown,
            || client.probe_access(),
            |_| true,
            |e, attempts, retry_in| {
                tracing::warn!(
                    error = %e,
                    attempts,
                    retry_in = ?retry_in,
                    "ClickHouse refused the startup probe, staying not ready"
                );
            },
        )
        .await?;
        let Some(((), attempts)) = accepted else {
            return Ok(false);
        };
        tracing::info!(attempts, "ClickHouse accepted the startup probe, ready");
        self.metrics.set_clickhouse_connected(true);
        self.set_ready(true);
        Ok(true)
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Counts every counter by name and labels, so a test asserts the value
/// emitted rather than that a recorder was installed.
#[cfg(test)]
pub(crate) mod counting {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    /// Every counter registered with it, and what each has counted.
    #[derive(Default)]
    pub(crate) struct CountingRecorder {
        counters: Mutex<Vec<(metrics::Key, Arc<AtomicU64>)>>,
    }

    impl CountingRecorder {
        /// The sum over every label set of the counter `name`, as a `sum()`
        /// over the name reads it.
        pub(crate) fn total(&self, name: &str) -> u64 {
            self.sum(|key| key.name() == name)
        }

        /// The counter `name` summed over the label sets carrying
        /// `label=value`.
        pub(crate) fn labelled(&self, name: &str, label: &str, value: &str) -> u64 {
            self.sum(|key| {
                key.name() == name && key.labels().any(|l| l.key() == label && l.value() == value)
            })
        }

        fn sum(&self, matches: impl Fn(&metrics::Key) -> bool) -> u64 {
            self.counters
                .lock()
                .expect("counter lock")
                .iter()
                .filter(|(key, _)| matches(key))
                .map(|(_, hits)| hits.load(Ordering::Relaxed))
                .sum()
        }
    }

    struct CountingHandle(Arc<AtomicU64>);

    impl metrics::CounterFn for CountingHandle {
        fn increment(&self, value: u64) {
            self.0.fetch_add(value, Ordering::Relaxed);
        }

        fn absolute(&self, value: u64) {
            self.0.store(value, Ordering::Relaxed);
        }
    }

    impl metrics::Recorder for CountingRecorder {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            let mut counters = self.counters.lock().expect("counter lock");
            let known = counters
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, hits)| Arc::clone(hits));
            let hits = known.unwrap_or_else(|| {
                let hits = Arc::new(AtomicU64::new(0));
                counters.push((key.clone(), Arc::clone(&hits)));
                hits
            });
            metrics::Counter::from_arc(Arc::new(CountingHandle(hits)))
        }

        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::noop()
        }

        fn register_histogram(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    /// Run `f` with a thread-local recorder and return what it counted in
    /// `name`.
    pub(crate) fn counted(name: &'static str, f: impl FnOnce()) -> u64 {
        let recorder = CountingRecorder::default();
        metrics::with_local_recorder(&recorder, f);
        recorder.total(name)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, OnceLock};

    use scalo::ScalingPressure;
    use scalo::metrics::MetricsManager;
    use scalo::scaling::ScalingPressureConfig;

    use super::counting::counted;
    use super::{Metrics, ServerState};

    /// Global MetricsManager — recorder can only be installed once per process.
    fn test_manager() -> &'static MetricsManager {
        static MANAGER: OnceLock<MetricsManager> = OnceLock::new();
        MANAGER.get_or_init(|| MetricsManager::new("loader_unit"))
    }

    fn test_metrics() -> Metrics {
        Metrics::new(test_manager())
    }

    fn test_scaling() -> Arc<ScalingPressure> {
        Arc::new(ScalingPressure::new(
            ScalingPressureConfig::default(),
            vec![],
        ))
    }

    // ---- metric catalogue (what `metrics-manifest` prints) ----

    #[test]
    fn building_the_metrics_fills_the_manifest_catalogue() {
        // Same manager config the metrics-manifest subcommand builds, and the
        // registry is per-manager, so this reads only what this test registered.
        let manager = MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        // A fresh manager already lists the series scalo's own modules write.
        let listed_before = manager.registry().manifest().metrics.len();

        let _metrics = Metrics::new(&manager);
        let names: Vec<String> = manager
            .registry()
            .manifest()
            .metrics
            .into_iter()
            .map(|d| d.name)
            .collect();
        assert!(
            names.len() > listed_before,
            "building the loader's metrics added nothing to the catalogue"
        );

        for expected in [
            "kafka_offsets_committed_total",
            "consumer_partitions_assigned",
            "dfe_loader_pending_schema_overflow_total",
            "dfe_loader_pending_schema_expired_total",
            "dfe_loader_pending_schema_messages",
            "dfe_loader_rows_lost_total",
            "pipeline_dead_letters_dropped_total",
            "pipeline_retries_total",
            "dfe_loader_schema_prewarm_retries_total",
            "dfe_loader_schema_prewarm_failed_tables",
            "dfe_loader_header_pass_skipped_total",
            "dfe_loader_routing_field_absent_total",
            "dfe_loader_fields_unstored_total",
            "dfe_loader_computed_eval_failures_total",
            "dfe_loader_timestamp_replaced_total",
            "loader_external_org_id_replaced_total",
            "loader_external_source_replaced_total",
            "dfe_loader_batched_array_messages_total",
            "dfe_loader_batched_array_records_total",
            "dfe_loader_batched_ndjson_messages_total",
            "dfe_loader_batched_ndjson_records_total",
            "dfe_loader_autoparse_hits_total",
            "dfe_loader_autoparse_misses_total",
            "clickhouse_connected",
        ] {
            assert!(
                names.iter().any(|n| n == expected),
                "{expected} is missing from the catalogue: {names:?}"
            );
        }
    }

    // ---- pending-schema / pre-warm metrics ----

    #[test]
    fn pending_schema_and_prewarm_metrics_do_not_panic() {
        let m = test_metrics();
        m.record_pending_schema_overflow();
        m.record_pending_schema_expired();
        m.update_pending_schema_messages(42);
        m.record_schema_prewarm_retry();
        m.update_schema_prewarm_failed_tables(3);
        m.record_rows_lost(0);
        m.record_rows_lost(7);
    }

    #[test]
    fn batched_fanout_metrics_do_not_panic() {
        let m = test_metrics();
        m.record_batched_array_fanout(2, 25);
        m.record_batched_ndjson_fanout(3, 15);
    }

    #[test]
    fn autoparse_counts_hits_by_format_and_misses() {
        let m = test_metrics();
        let hits = counted("dfe_loader_autoparse_hits_total", || {
            m.record_autoparse(&[("cef", 2), ("syslog", 1)], 4);
        });
        assert_eq!(hits, 3);
    }

    // ---- ServerState tests ----

    #[test]
    fn server_state_starts_not_ready() {
        let state = ServerState::new(test_metrics(), test_scaling());
        assert!(!state.is_ready());
    }

    #[test]
    fn server_state_set_ready_true_then_false() {
        let state = ServerState::new(test_metrics(), test_scaling());
        state.set_ready(true);
        assert!(state.is_ready());
        state.set_ready(false);
        assert!(!state.is_ready());
    }

    #[tokio::test]
    async fn the_startup_probe_stops_not_ready_at_shutdown() {
        use std::time::Duration;

        // A port bound then released, so every connect is refused.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("a free loopback port")
            .port();
        let config = crate::clickhouse::ClickHouseConfig {
            hosts: vec![format!("127.0.0.1:{port}")],
            transport: crate::clickhouse::Transport::Http,
            ..Default::default()
        };
        let state = ServerState::new(test_metrics(), test_scaling());
        let shutdown = tokio_util::sync::CancellationToken::new();
        let stop = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            stop.cancel();
        });

        let finished = tokio::time::timeout(
            Duration::from_secs(10),
            state.ready_once_clickhouse_accepts(&config, &shutdown),
        )
        .await;

        assert!(
            matches!(finished, Ok(Ok(false))),
            "the startup probe did not report the shutdown within 10s"
        );
        assert!(
            !state.is_ready(),
            "a ClickHouse nothing answers on went ready"
        );
    }

    #[tokio::test]
    async fn a_config_no_client_can_be_built_from_is_an_error_not_a_ready() {
        let config = crate::clickhouse::ClickHouseConfig {
            hosts: vec![],
            ..Default::default()
        };
        let state = ServerState::new(test_metrics(), test_scaling());
        let shutdown = tokio_util::sync::CancellationToken::new();

        let probed = state
            .ready_once_clickhouse_accepts(&config, &shutdown)
            .await;

        assert!(
            matches!(
                probed,
                Err(crate::clickhouse::ClickHouseError::Connection(_))
            ),
            "a config with no hosts did not fail to build a client"
        );
        assert!(!state.is_ready(), "a config with no hosts went ready");
    }

    // ---- Metrics record methods (exercise all paths, no panics) ----

    #[test]
    fn a_received_message_counts_once_in_records_received_total() {
        let manager = MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        let hits = counted("records_received_total", || {
            let m = Metrics::new(&manager);
            for _ in 0..3 {
                m.record_received();
            }
        });
        assert_eq!(hits, 3, "three messages received read as three");
    }

    #[test]
    fn records_count_as_delivered_at_the_insert_not_at_the_buffer() {
        let manager = MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        let buffered = counted("records_delivered_total", || {
            let m = Metrics::new(&manager);
            m.record_processed("dfe.events");
            m.record_processed("dfe.events");
        });
        assert_eq!(buffered, 0, "a buffered row is not delivered yet");

        let inserted = counted("records_delivered_total", || {
            Metrics::new(&manager).record_flush(5, 0.01);
        });
        assert_eq!(inserted, 5, "five rows inserted read as five delivered");
    }

    #[test]
    fn dropped_dead_letters_are_counted_under_their_reason() {
        let recorder = super::counting::CountingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            super::count_dead_letters_dropped("dead_letter", 3);
            super::count_dead_letters_dropped("too_large", 1);
        });
        let name = super::DEAD_LETTERS_DROPPED_TOTAL;
        assert_eq!(recorder.total(name), 4);
        assert_eq!(recorder.labelled(name, "reason", "too_large"), 1);
        assert_eq!(recorder.labelled(name, "reason", "dead_letter"), 3);
    }

    #[test]
    fn metrics_record_received_increments() {
        let m = test_metrics();
        // Should not panic — exercises counter + eps_counter
        m.record_received();
        m.record_received();
        m.record_received();
    }

    #[test]
    fn metrics_record_processed_with_various_tables() {
        let m = test_metrics();
        m.record_processed("dfe.events");
        m.record_processed("dfe.metrics");
        m.record_processed(""); // empty table name — edge case
    }

    #[test]
    fn metrics_record_dlq() {
        let m = test_metrics();
        m.record_dlq();
    }

    #[test]
    fn metrics_record_flush_zero_rows() {
        let m = test_metrics();
        m.record_flush(0, 0.0);
    }

    #[test]
    fn metrics_record_flush_large_batch() {
        let m = test_metrics();
        m.record_flush(1_000_000, 2.5);
    }

    #[test]
    fn metrics_record_error() {
        let m = test_metrics();
        m.record_error();
    }

    #[test]
    fn metrics_update_buffer_stats_zero() {
        let m = test_metrics();
        m.update_buffer_stats(0, 0, 0);
    }

    #[test]
    fn metrics_update_buffer_stats_nonzero() {
        let m = test_metrics();
        m.update_buffer_stats(50_000, 10_485_760, 12);
    }

    #[test]
    fn metrics_update_per_table_buffer() {
        let m = test_metrics();
        m.update_per_table_buffer("dfe.events", 1000, 65536);
        m.update_per_table_buffer("dfe.events", 0, 0); // reset
    }

    #[test]
    fn metrics_record_offsets_committed_zero_and_many() {
        let m = test_metrics();
        m.record_offsets_committed(0);
        m.record_offsets_committed(1);
        m.record_offsets_committed(10_000);
    }

    #[test]
    fn metrics_set_pipeline_ready_toggle() {
        let m = test_metrics();
        m.set_pipeline_ready(true);
        m.set_pipeline_ready(false);
    }

    #[test]
    fn metrics_set_memory_usage() {
        let m = test_metrics();
        m.set_memory_usage(0, 0); // edge: both zero
        m.set_memory_usage(1_073_741_824, 4_294_967_296); // 1GB / 4GB
    }

    #[test]
    fn metrics_update_eps_immediate_call() {
        let m = test_metrics();
        // First call with zero elapsed — should not divide by zero
        m.update_eps();
    }

    #[test]
    fn metrics_update_eps_after_receiving() {
        let m = test_metrics();
        m.record_received();
        m.record_received();
        m.record_received();
        // Small delay to get non-zero elapsed
        std::thread::sleep(std::time::Duration::from_millis(10));
        m.update_eps();
        // EPS gauge should be set (we can't read the value, but it must not panic)
    }

    #[test]
    fn metrics_update_pool_stats_none_is_noop() {
        let m = test_metrics();
        m.update_pool_stats(None);
    }

    #[test]
    fn metrics_update_pool_stats_some() {
        let m = test_metrics();
        m.update_pool_stats(Some(crate::clickhouse::PoolStats {
            max_size: 10,
            size: 5,
            available: 3,
            waiting: 2,
        }));
    }

    #[test]
    fn metrics_record_insert_quantities_zero() {
        let m = test_metrics();
        m.record_insert_quantities(0, 0);
    }

    #[test]
    fn metrics_record_insert_quantities_large() {
        let m = test_metrics();
        m.record_insert_quantities(10_737_418_240, 5000);
    }
}
