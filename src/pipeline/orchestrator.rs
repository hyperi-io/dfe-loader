// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Main pipeline coordinator.
//!
//! Orchestrates the Transport → Transform → Buffer → `ClickHouse` pipeline.
//!
//! Uses the scalo Transport abstraction for message sources (Kafka or gRPC).
//! Processes messages in batches for efficiency.
//!
//! Accumulates rows as `Map<String, Value>` per table, then flushes them to
//! `ClickHouse` through the [`Inserter`].

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, trace, warn};

use rustc_hash::FxHashSet;

use scalo::ScalingPressure;
use scalo::SelfRegulationGovernor;
use scalo::dlq::{Dlq, DlqEntry};
use scalo::memory::{MemoryGuard, MemoryGuardConfig};
use scalo::transport::ack::{EffectiveGuarantee, SinkConfirmation};
use scalo::transport::kafka::PartitionLease;
use scalo::transport::{DeadLetterReason, DeliveryStatus};
use scalo::worker::engine::pre_route::{PreRouteOutcome, apply_filters, filters_from_config};

use crate::Result;
use crate::buffer::{BufferManager, FlushBatch, KafkaOffset, Purged};
use crate::clickhouse::{
    BatchDisposition, ClickHouseError, ClickHouseQueryClient, FailedRow, Inserter, InserterConfig,
    SchemaCache, SharedSchemaCache,
};
use crate::column_meta::{ColumnMetaCache, parse_directives};
use crate::config::loader::TERMINATION_GRACE_SECS;
use crate::config::{Config, DlqLoadConfig, SharedConfig};
use crate::kafka::transport::{PartitionRead, ReceivedBatch};
use crate::kafka::{Fetch, TransportAdapter, TransportBackend};
use crate::metrics::{Metrics, ServerState};
use crate::routing::Router;
use crate::transform::Transformer;
use crate::transform::{ComputedColumnCache, FieldMappingCache, HeaderExtractor, MappingBuilder};

/// Pipeline statistics
#[derive(Debug, Default, Clone)]
pub struct PipelineStats {
    pub messages_received: u64,
    pub messages_processed: u64,
    pub messages_dlq: u64,
    pub batches_flushed: u64,
    pub rows_inserted: u64,
    pub errors: u64,
}

use super::acks::AckLedger;
use super::ahead::WrittenAhead;
use super::capture::CaptureOverrides;
use super::enrichment::EnrichmentPipeline;
use super::leases::Leases;
use super::pending_schema::{ExpireReason, PendingSchemaBuffer, PendingSchemaConfig};
use super::types::{SchemaResolution, TableResolutionResult};
use super::unsettled::{DeadLetter, Held, Unsettled, purge_dead_letters};

/// Orchestrates the Kafka → `ClickHouse` pipeline
pub struct Orchestrator {
    config: Config,
    shared_config: Option<SharedConfig>,
    shutdown: CancellationToken,
    stats: PipelineStats,
    metrics: Option<Metrics>,
    scaling: Option<Arc<ScalingPressure>>,
    /// Cgroup-aware memory guard. In production this is the runtime's shared
    /// guard (the SAME one feeding the self-regulation governor and the worker
    /// pool), set via [`with_memory_guard`](Self::with_memory_guard); a
    /// stand-alone guard is built only as a test/default fallback. Accounting
    /// here (`add_bytes` on recv, `release` after flush) drives the inbound
    /// pause-partitions brake.
    memory_guard: Arc<MemoryGuard>,
    /// Self-regulation governor (default-on). When `Some`, its Kafka
    /// pause-partitions gate is attached to the receive transport so inbound
    /// intake brakes under memory pressure. `None` when self-regulation is
    /// disabled (`self_regulation.enabled = false`).
    governor: Option<SelfRegulationGovernor>,
    batch_engine: Option<Arc<scalo::worker::BatchEngine>>,
    /// ClickHouse sink-health latch driving `set_circuit_open`, derived from
    /// insert outcomes. Set when a whole flush cycle fails with zero successful
    /// inserts (sink unreachable); cleared the moment any insert succeeds.
    sink_circuit_open: bool,
    /// When each failed insert of the last [`Self::signal_window`] failed, oldest
    /// first.
    recent_errors: VecDeque<tokio::time::Instant>,
    /// When the last insert cycle ended, and the seconds it took.
    last_insert: Option<(tokio::time::Instant, f64)>,
    /// When the first record since the last flush was taken to be parsed.
    parsing_since: Option<tokio::time::Instant>,
    /// How long the last flushed records took, from their parse to the end of
    /// the insert.
    store_time: Duration,
    /// When the sender of the last record parsed is answered. A record not yet
    /// parsed with the same answer time came with it.
    part_parsed: Option<tokio::time::Instant>,
    /// The longest a sender waits, as the transport was started with.
    max_hold: Duration,
    /// The most rows buffered at once since the last flush tick.
    peak_buffered: usize,
    /// How long the flushes of this part of the run go on starting inserts.
    insert_limit: InsertLimit,
    /// Batches a failed insert handed back, and dead letters the DLQ did not
    /// take. On a transport with no re-delivery intake stays paused while any
    /// are held, and on Kafka each keeps the commit below it until it lands.
    /// Never used while the transport holds its answers: the sender keeps that
    /// copy.
    unsettled: Unsettled,
    /// Messages as they were received, waiting to be split into records. A
    /// commit stops below each.
    received: Vec<crate::kafka::KafkaMessage>,
    /// Records not yet parsed, waiting for the rows ahead of them to leave
    /// memory. A commit stops below each.
    waiting: Vec<crate::kafka::KafkaMessage>,
    /// Dead letters not yet offered to the DLQ. The next flush hands them over
    /// before it commits, so no offset is committed past one.
    dead_letters: Vec<DeadLetter>,
    /// Offsets of dead letters the DLQ has confirmed written, committed with
    /// the cycle's other offsets. A partition carrying only rejected records
    /// has no batch to commit them with otherwise.
    dlq_placed: Vec<KafkaOffset>,
    /// Offsets written above a row still held, which a later commit takes.
    ahead: WrittenAhead,
    /// Received records whose Push answer waits on their rows.
    acks: AckLedger,
    /// Whether the transport answers each Push only once it is released, set
    /// when `run` builds the transport.
    holds_answers: bool,
    /// Whether Kafka offsets are committed as they are received
    /// (`kafka.acknowledgements.enabled: false`), set when `run` starts.
    commits_at_receipt: bool,
    /// The lease each Kafka partition's rows in memory were read under, kept
    /// only where a revoked partition is read again: committed at receipt, the
    /// rows are its only copy.
    leases: Leases<PartitionLease>,
    /// The DLQ topics the transport subscribed at startup. A reload never
    /// changes them, so a topic still read is still pinned and never re-dead-lettered.
    dlq_load: DlqLoadConfig,
    /// The most bytes one dead-lettered part of a message holds.
    part_bytes: usize,
}

/// A hold whose attempts are never further apart than the flush interval.
fn unsettled_for(config: &Config) -> Unsettled {
    Unsettled::new(Duration::from_secs(config.buffer.flush_age_secs.max(1)))
}

/// The per-record stages a config builds, rebuilt whole when it reloads.
pub(crate) struct Stages {
    pub(crate) router: Router,
    pub(crate) transformer: Transformer,
    pub(crate) extractor: HeaderExtractor,
    pub(crate) autoparsers: super::autoparse::Autoparsers,
    /// `db.table` a record that names no table, or an absent one, lands in.
    pub(crate) default_table: String,
}

impl Stages {
    pub(crate) fn new(config: &Config, dlq_load: &DlqLoadConfig) -> Self {
        Self {
            router: Router::with_metadata(&config.routing, &config.metadata)
                .with_pinned_topics(&dlq_load.topics, &dlq_load.table),
            transformer: Transformer::with_routing(
                &config.timestamp_dq,
                &config.metadata,
                &config.field_sanitization,
                &config.routing,
            ),
            extractor: HeaderExtractor::new(
                &config.metadata,
                &config.routing,
                &config.timestamp_dq,
            ),
            autoparsers: super::autoparse::Autoparsers::new(config),
            default_table: format!(
                "{}.{}",
                config.routing.default_db, config.routing.default_table
            ),
        }
    }
}

impl Orchestrator {
    /// Create a new orchestrator with config.
    ///
    /// Builds a stand-alone memory guard as a test/default fallback. In
    /// production the runtime's shared guard is injected via
    /// [`with_memory_guard`](Self::with_memory_guard).
    pub fn new(config: Config) -> Self {
        let memory_guard = Arc::new(MemoryGuard::new(memory_guard_config(&config)));
        let unsettled = unsettled_for(&config);
        let max_hold = Duration::from_millis(config.grpc.max_hold_ms);
        Self {
            unsettled,
            dlq_load: config.dlq_load.clone(),
            part_bytes: dlq_part_bytes(&config),
            config,
            shared_config: None,
            shutdown: CancellationToken::new(),
            stats: PipelineStats::default(),
            metrics: None,
            scaling: None,
            memory_guard,
            governor: None,
            batch_engine: None,
            sink_circuit_open: false,
            recent_errors: VecDeque::new(),
            last_insert: None,
            parsing_since: None,
            store_time: Duration::ZERO,
            part_parsed: None,
            max_hold,
            peak_buffered: 0,
            insert_limit: InsertLimit::Turn,
            received: Vec::new(),
            waiting: Vec::new(),
            dead_letters: Vec::new(),
            dlq_placed: Vec::new(),
            ahead: WrittenAhead::default(),
            acks: AckLedger::default(),
            holds_answers: false,
            commits_at_receipt: false,
            leases: Leases::default(),
        }
    }

    /// Create a new orchestrator with config and metrics.
    ///
    /// The memory guard is the stand-alone fallback of [`new`](Self::new).
    pub fn with_metrics(config: Config, metrics: Metrics) -> Self {
        let mut orchestrator = Self::new(config);
        orchestrator.metrics = Some(metrics);
        orchestrator
    }

    /// Set shared config for hot-reload support
    #[must_use]
    pub fn with_shared_config(mut self, shared: SharedConfig) -> Self {
        self.shared_config = Some(shared);
        self
    }

    /// Set scaling pressure for KEDA autoscaling
    #[must_use]
    pub fn with_scaling(mut self, scaling: Arc<ScalingPressure>) -> Self {
        self.scaling = Some(scaling);
        self
    }

    /// Set the batch processing engine (SIMD parse, pre-route, parallel transform).
    #[must_use]
    pub fn with_batch_engine(mut self, engine: Arc<scalo::worker::BatchEngine>) -> Self {
        self.batch_engine = Some(engine);
        self
    }

    /// Inject the runtime's shared cgroup-aware memory guard.
    ///
    /// This replaces the stand-alone fallback guard so the orchestrator accounts
    /// in-flight bytes on the SAME guard that feeds the self-regulation governor
    /// and the worker pool — without it the inbound brake would read a guard the
    /// pipeline never touches.
    #[must_use]
    pub fn with_memory_guard(mut self, guard: Arc<MemoryGuard>) -> Self {
        self.memory_guard = guard;
        self
    }

    /// Set the self-regulation governor (default-on).
    ///
    /// When `Some`, its Kafka pause-partitions inbound gate is attached to the
    /// receive transport in [`run`](Self::run). `None` disables self-regulation.
    #[must_use]
    pub fn with_governor(mut self, governor: Option<SelfRegulationGovernor>) -> Self {
        self.governor = governor;
        self
    }

    /// Access the memory guard.
    pub fn memory_guard(&self) -> &Arc<MemoryGuard> {
        &self.memory_guard
    }

    /// Stop when `shutdown` is cancelled, the runtime's token in production.
    #[must_use]
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }

    /// Get the shutdown token for external shutdown requests
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// Run the pipeline once `ClickHouse` accepts the loader's credentials,
    /// marking `state` ready at that point.
    ///
    /// Nothing joins the consumer group or opens the listener before then, so a
    /// loader that cannot write takes no partitions from one that can. A
    /// shutdown first returns without starting the pipeline.
    ///
    /// # Errors
    ///
    /// Whatever [`run`](Self::run) returns, [`crate::Error::Config`] when the
    /// `ClickHouse` config can never work, checked before the probe, or
    /// [`crate::Error::ClickHouse`] when no `ClickHouse` client can be built.
    pub async fn run_once_clickhouse_accepts(&mut self, state: &ServerState) -> Result<()> {
        let ch_config = self.validated_clickhouse_config()?;
        if state
            .ready_once_clickhouse_accepts(&ch_config, &self.shutdown)
            .await?
        {
            self.run_validated(ch_config).await
        } else {
            info!("Shutdown before ClickHouse accepted the loader, the pipeline never started");
            Ok(())
        }
    }

    /// Run the pipeline until shutdown
    pub async fn run(&mut self) -> Result<()> {
        let ch_config = self.validated_clickhouse_config()?;
        self.run_validated(ch_config).await
    }

    /// The `ClickHouse` config, refused before anything connects when it can
    /// never work (a transport/port mismatch, `JSONEachRow` over native).
    fn validated_clickhouse_config(&self) -> Result<crate::clickhouse::ClickHouseConfig> {
        let ch_config: crate::clickhouse::ClickHouseConfig = (&self.config.clickhouse).into();
        for w in ch_config.validate().map_err(crate::Error::Config)? {
            warn!("{}", w);
        }
        Ok(ch_config)
    }

    /// Build the transport, retrying a failure on the cascade's `sink_stack`
    /// backoff until it starts, or `None` when `shutdown` fires first.
    ///
    /// A broker that is not up yet must not end the process. A config the
    /// transport refuses never starts, so it is returned instead of retried.
    async fn start_transport(&self, fetch: Option<&Fetch>) -> Result<Option<TransportBackend>> {
        let (config, governor, guard) = (&self.config, self.governor.as_ref(), &self.memory_guard);
        let started = super::startup::retry_until_shutdown(
            &self.shutdown,
            || async move {
                if fetch.is_some() {
                    TransportBackend::kafka(config, governor, fetch).await
                } else {
                    TransportBackend::from_config(config, governor, Some(guard)).await
                }
            },
            |e| !matches!(e, crate::Error::Config(_)),
            |e, attempts, retry_in| {
                warn!(
                    error = %e,
                    attempts,
                    retry_in = ?retry_in,
                    "The transport could not start, retrying"
                );
                crate::metrics::count_retry(TRANSPORT_START_STAGE);
            },
        )
        .await?;
        Ok(started.map(|(transport, _)| transport))
    }

    /// Run the pipeline on a `ClickHouse` config that has passed validation.
    async fn run_validated(
        &mut self,
        ch_config: crate::clickhouse::ClickHouseConfig,
    ) -> Result<()> {
        info!("Starting pipeline orchestrator");

        // Initialize transport backend (Kafka based on config). When a
        // self-regulation governor is present, its Kafka pause-partitions inbound
        // gate is attached to the receiver so intake brakes under memory pressure
        // (the gate is evaluated automatically inside recv). The outbound
        // ClickHouse insert drain is NEVER gated — gating the sink would deadlock.
        let fetch = Fetch::choose(&self.config, self.memory_guard.limit_bytes());
        let Some(transport) = self.start_transport(fetch.as_ref()).await? else {
            info!("Shutdown before the transport started");
            return Ok(());
        };
        if let Some(fetch) = &fetch {
            fetch.started();
        }
        self.holds_answers = transport.holds_answers();
        self.commits_at_receipt =
            transport.commits_offsets() && !self.config.kafka.acknowledgements.enabled;
        // Only a transport that re-reads from an offset committed after delivery
        // hands back a row the loader could not place. On any other the loader
        // holds the only copy.
        let redelivers = self.rereads(&transport);
        info!(
            transport = transport.name(),
            governed = self.governor.is_some(),
            holds_answers = self.holds_answers,
            commits_at_receipt = self.commits_at_receipt,
            "Transport initialized"
        );
        EffectiveGuarantee::of(transport.ack_control(), SinkConfirmation::Remote).publish();

        // Create HTTP client for DDL/schema queries
        let http_client = Arc::new(
            ClickHouseQueryClient::new(&ch_config)
                .map_err(|e| crate::Error::ClickHouse(e.to_string()))?,
        );

        // Build the insert client -- same transport as the query client. Both
        // formats insert over HTTP `insert_formatted_with`.
        let ch_client = crate::clickhouse::client_http::build_client(&ch_config)
            .map_err(|e| crate::Error::ClickHouse(e.to_string()))?;

        let insert_format = ch_config.insert_format;
        info!(format = %insert_format, "Insert format configured");

        // Inserter dispatches based on insert_format — single client handles all inserts.
        // Schema cache is wired below (after creation) for drift-error invalidation.
        let mut inserter = build_inserter(&self.config, Arc::clone(&http_client), ch_client);

        let dlq = spawn_dlq(&self.config)?;

        // A DLQ whose backends all failed to build still spawns Ok: scalo hands
        // back a DISABLED Dlq, whose send() counts a drop and returns Ok. So
        // is_some() answers "was a DLQ asked for", not "will it keep anything",
        // and reading it to gate an offset commit throws the rows away and
        // commits over the top. Read what the DLQ can actually do instead --
        // a read-only rootfs on a gRPC-transport pod reaches this by config
        // alone (dlq.enabled with neither the file nor the Kafka backend).
        let dlq_enabled = dlq_accepts(dlq.as_ref());
        if dlq.is_some() && !dlq_enabled {
            report_dlq_unavailable("the DLQ is configured but no backend started");
        }

        // Schema cache — shared with background resolver and HeaderExtractor.
        // Background resolver populates it; orchestrator reads it in process_message.
        let schema_cache: SharedSchemaCache =
            Arc::new(SchemaCache::new(self.config.schema.cache_ttl_secs));

        // Wire schema cache into inserter for drift-error invalidation (fixes #20).
        // RowBinary inserts that fail with data errors (e.g. "Cannot parse JSON",
        // "type mismatch") invalidate the schema cache and retry with fresh schema.
        inserter = inserter.with_schema_cache(Arc::clone(&schema_cache));

        // Column directive cache — unified framework for skip/default/renamed/computed/coerce.
        // Config layer is fixed at construction; DDL layer populated by background resolver.
        let col_meta_cache = Arc::new(ColumnMetaCache::new(self.config.column_directives.clone()));

        // Background schema resolver — moves all schema fetching off the event loop.
        //
        // Channel pair:
        //   resolve_tx  → send table names that need resolution
        //   result_rx   → receive TableResolutionResult back (applied in select!)
        //
        // Sized to buffer a burst of new tables without backpressure on the hot path.
        const SCHEMA_RESOLVE_CAPACITY: usize = 256;
        let (resolve_tx, resolve_rx) = mpsc::channel::<String>(SCHEMA_RESOLVE_CAPACITY);
        let (schema_result_tx, mut schema_result_rx) =
            mpsc::channel::<TableResolutionResult>(SCHEMA_RESOLVE_CAPACITY);
        {
            let resolver_client = Arc::clone(&http_client);
            let result_tx = schema_result_tx.clone();
            let shutdown_resolver = self.shutdown.clone();
            tokio::spawn(run_resolver(
                move |table| {
                    let client = Arc::clone(&resolver_client);
                    async move {
                        let (result, fault) = resolve_table(&client, table).await;
                        if let Some(e) = fault {
                            debug!(table = %result.table, error = %e, "Schema fetch failed, will retry");
                        }
                        result
                    }
                },
                resolve_rx,
                result_tx,
                shutdown_resolver,
                MAX_CONCURRENT_RESOLUTIONS,
            ));
        }

        // Background refresh — expiring tables go back through the resolver, so a
        // table that keeps taking traffic has its column COMMENT directives
        // re-read and not only its column set (#182). Without a refresh its records
        // wait on a read each time its schema expires (#25).
        let _schema_refresh_handle = schema_cache.start_background_refresh(resolve_tx.clone());

        let mut stages = Stages::new(&self.config, &self.dlq_load);

        // Pipeline mode gate: json_primary (default) or legacy_flatten.
        // json_primary uses HeaderExtractor + zero-copy _json splice; legacy_flatten
        // uses the full-flatten Transformer path.
        let json_primary_mode = self.config.payload.pipeline_mode != "legacy_flatten";

        let mut buffer_manager = BufferManager::new(&self.config.buffer);

        // Messages with no table schema yet. A full buffer pauses Kafka's intake,
        // which keeps the consumer polling.
        let mut pending_schema_buffer = super::pending_schema::PendingSchemaBuffer::new(
            PendingSchemaConfig::from_schema_config(&self.config.schema),
        )
        .with_dlq_load(&self.dlq_load)
        // A waiting sender is told to retry at the age instead.
        .hold_unread(!self.holds_answers);

        // Tables ClickHouse has confirmed absent. The processor re-routes their
        // messages to the default table; a failed fetch never lands here.
        // Entries expire so a table created after its source started producing
        // begins receiving its own data without a pod restart.
        let mut absent_tables =
            super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY)
                .with_live_recheck(LIVE_ABSENT_RECHECK_FIRST, LIVE_ABSENT_RECHECK_CAP);
        absent_tables.set_live(collect_pre_warm_tables(&self.config.routing));

        // Listed tables' columns, applied before the first receive.
        let mut configured: VecDeque<TableResolutionResult> = read_listed(
            &http_client,
            listed_to_read(&self.config.routing, |_, _| true),
            &self.shutdown,
        )
        .await
        .into();

        let to_warm = not_read(collect_pre_warm_tables(&self.config.routing), &configured);

        // Per-table capture overrides (_json/_raw disable via config + DDL tags)
        let mut capture_overrides = CaptureOverrides::new(&self.config.metadata);

        // Per-table field mapping (rename/copy source fields to destination names)
        let mut field_mapping_cache: Option<FieldMappingCache> =
            if self.config.field_mapping.enabled {
                match MappingBuilder::from_config(&self.config.field_mapping) {
                    Ok(builder) => {
                        info!(
                            builtin = %self.config.field_mapping.builtin,
                            files = self.config.field_mapping.files.len(),
                            base_rules = builder.base_rule_count(),
                            "Field mapping enabled"
                        );
                        Some(FieldMappingCache::new(builder))
                    }
                    Err(e) => {
                        warn!(error = %e, "Failed to initialize field mapping, continuing without");
                        None
                    }
                }
            } else {
                None
            };

        // Per-table computed columns (CEL expressions producing column values)
        let mut computed_column_cache =
            ComputedColumnCache::new(self.config.computed_columns.clone());

        // Enrichment pipeline (GeoIP + reputation + risk scoring)
        // Initialised here once — not rebuilt on hot-reload (databases are stable)
        let enrichment = EnrichmentPipeline::init(&self.config).await;
        if enrichment.is_active() {
            info!(
                geoip = enrichment.geoip.is_some(),
                reputation = enrichment.reputation.is_some(),
                risk = enrichment.risk.is_some(),
                ip_fields = ?self.config.enrichment.ip_fields,
                "Enrichment pipeline active"
            );
        }

        // Flush interval timer
        let mut flush_interval = interval(Duration::from_secs(self.config.buffer.flush_age_secs));

        // Hot-reload: subscribe to config changes if SharedConfig is available
        let mut config_rx = self
            .shared_config
            .as_ref()
            .map(scalo::SharedConfig::subscribe);

        // Batch size for transport.recv() - process multiple messages per iteration
        const RECV_BATCH_SIZE: usize = 100;

        info!(
            flush_rows = self.config.buffer.flush_rows,
            flush_bytes = self.config.buffer.flush_bytes,
            flush_secs = self.config.buffer.flush_age_secs,
            recv_batch_size = RECV_BATCH_SIZE,
            hot_reload = self.shared_config.is_some(),
            memory_limit_bytes = self.memory_guard.limit_bytes(),
            memory_pressure_threshold = self.config.memory.pressure_threshold,
            "Pipeline running"
        );

        // Intake never waits on a schema: a record whose table is not resolved
        // yet waits in the pending-schema buffer (#36), so pre-warm runs beside
        // the event loop and hands each answer to it like any resolution.
        let mut pre_warm = tokio::spawn(pre_warm_schemas(
            Arc::clone(&http_client),
            to_warm,
            stages.default_table.clone(),
            Duration::from_secs(self.config.schema.pre_warm_retry_secs),
            schema_result_tx.clone(),
            self.shutdown.clone(),
            self.metrics.clone(),
        ));

        // Whether a full pending-schema buffer stopping intake has been logged.
        let mut schema_pause_logged = false;

        // Set on shutdown: the transport is closed and recv hands back what it
        // already accepted until it reports closed.
        let mut draining = false;
        let mut stopping = None;

        // A Kafka consumer has to poll to stay in its group.
        let polls = transport.commits_offsets();
        let mut last_poll = std::time::Instant::now();
        // A slow flush makes the next turn a poll, so slow flushes never run in a row.
        let mut poll_next = false;
        let receive_bytes = value_share(self.memory_guard.limit_bytes()) / 4;

        // With no routing field configured none of the engine's filters runs.
        let pre_route_filters = self
            .batch_engine
            .as_ref()
            .map(|engine| engine.config())
            .filter(|engine| engine.routing_field.is_some())
            .map(|engine| filters_from_config(&engine.pre_route_filters))
            .unwrap_or_default();

        let mut early_flush = interval(EARLY_FLUSH_AGE);
        early_flush.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            // The Kafka recv blocks its worker without yielding, and outside the
            // select! a yield drops nothing, so the runtime drives timers and I/O
            // once a turn.
            tokio::task::yield_now().await;
            self.release_settled(&transport).await;

            let schema_full = pending_schema_buffer.is_full();
            // A drain that re-delivers leaves what has no room to be read again.
            let only_copy = draining && !redelivers;
            // Parsing waits with intake while a table's columns are unread.
            let room = only_copy || (!schema_full && self.has_room(&buffer_manager));
            let slice_next = room && self.has_unparsed();
            log_schema_pause_edge(
                &mut schema_pause_logged,
                schema_full,
                &pending_schema_buffer,
            );
            // With no re-delivery, intake also stops while anything is held. A
            // draining transport holds acknowledged records, so it is still read.
            let intake_open = draining
                || (room && (redelivers || (self.unsettled.is_empty() && !self.has_unparsed())));
            let intake = if slice_next {
                if polls && !draining && (poll_next || last_poll.elapsed() >= SLICE_POLL_GAP) {
                    Intake::Receive(1)
                } else {
                    Intake::Skip
                }
            } else if intake_open {
                Intake::Receive(RECV_BATCH_SIZE)
            } else if polls {
                Intake::Receive(1)
            } else {
                Intake::Idle
            };
            if matches!(intake, Intake::Receive(_)) {
                transport.hold_intake(!intake_open);
            }

            tokio::select! {
                biased; // Prioritize shutdown check

                // A gRPC sender holds only an ack for what the listener queued,
                // so intake closes first and the queue drains before the final
                // flush.
                () = self.shutdown.cancelled(), if !draining => {
                    info!("Shutdown requested, draining the transport");
                    if let Err(e) = transport.close().await {
                        warn!(error = %e, "Error closing transport");
                    }
                    draining = true;
                    stopping = Some(tokio::time::Instant::now());
                    poll_next = false;
                }

                // Hot-reload: rebuild mutable components on config change
                Ok(()) = async {
                    match config_rx.as_mut() {
                        Some(rx) => rx.changed().await.map_err(|_| ()),
                        None => std::future::pending::<std::result::Result<(), ()>>().await,
                    }
                } => {
                    if let Some(ref shared) = self.shared_config {
                        let new_config = shared.read().clone();
                        let version = shared.version();

                        // Warn about restart-required changes (silently ignored otherwise)
                        warn_restart_required(&self.config, &new_config);

                        info!(version = version, "Config reloaded, applying safe changes");

                        // --- Hot-reloaded: takes effect on next batch ---
                        // Rows already buffered keep the table they were routed to.
                        let new_stages = Stages::new(&new_config, &self.dlq_load);
                        if new_stages.default_table != stages.default_table {
                            // The default is never held absent: its rows wait for it instead.
                            absent_tables.remove(&new_stages.default_table);
                        }
                        stages = new_stages;
                        let moved =
                            forget_moved_schemas(&self.config.routing, &new_config.routing, &inserter);
                        let changed =
                            listed_to_reread(&new_config.routing, &moved, &schema_cache);
                        configured.extend(read_listed(&http_client, changed, &self.shutdown).await);
                        let to_warm = not_read(
                            tables_to_warm(&new_config.routing, &mut absent_tables, &schema_cache),
                            &configured,
                        );
                        self.recheck_retired_held(&absent_tables, &stages.default_table, &resolve_tx);
                        if !to_warm.is_empty() {
                            pre_warm.abort();
                            pre_warm = tokio::spawn(pre_warm_schemas(
                                Arc::clone(&http_client),
                                to_warm,
                                stages.default_table.clone(),
                                Duration::from_secs(new_config.schema.pre_warm_retry_secs),
                                schema_result_tx.clone(),
                                self.shutdown.clone(),
                                self.metrics.clone(),
                            ));
                        }
                        buffer_manager.update_config(&new_config.buffer);
                        capture_overrides = CaptureOverrides::new(&new_config.metadata);

                        if new_config.buffer.flush_age_secs != self.config.buffer.flush_age_secs {
                            flush_interval = interval(Duration::from_secs(
                                new_config.buffer.flush_age_secs,
                            ));
                        }

                        // Store new config (for process_message to reference)
                        self.config = new_config;

                        // Update config registry (enables /config endpoint to reflect changes)
                        self.config.register_sections();

                        scalo::logger::security::config_changed(
                            "config_reload",
                            "system",
                            &format!("pipeline config reloaded (version {version})"),
                        );
                        info!(version = version, "Config hot-reload complete");
                    }
                }

                _ = flush_interval.tick(), if !poll_next => {
                    let turn = std::time::Instant::now();
                    // Update memory metrics and scaling pressure from MemoryGuard
                    {
                        let used = self.memory_guard.current_bytes();
                        let limit = self.memory_guard.limit_bytes();
                        if let Some(ref m) = self.metrics {
                            m.set_memory_usage(used, limit);
                        }
                        if let Some(ref scaling) = self.scaling {
                            scaling.set_memory(used, limit);
                            if limit > 0 {
                                scaling.set_component("memory", used as f64 / limit as f64);
                            }
                        }
                    }

                    // Every tick, so an idle loader's fall back to 0.
                    self.feed_load_signals();

                    // Push the per-pod Kafka inbound scaling signal into the
                    // ScalingPressure engine served to KEDA at /scaling/pressure. assigned_lag() sums lag over
                    // THIS pod's ASSIGNED partitions (scale-invariant). gRPC has no
                    // broker lag -> None -> the kafka_lag term stays 0.
                    // The flush tick (every flush_age_secs, default 5s) is fresher
                    // than the engine's evaluation tick. The circuit-open gate is
                    // pushed from the flush path on every insert outcome.
                    if let Some(ref scaling) = self.scaling
                        && let Some(lag) = transport.assigned_lag()
                    {
                        scaling.set_component("kafka_lag", lag as f64);
                    }

                    // Check for buffers ready to flush
                    let batches = buffer_manager.get_ready_for_flush();
                    self.flush_or_settle(&inserter, &transport, dlq.as_ref(), batches, &mut buffer_manager, &mut pending_schema_buffer).await;
                    // What stayed behind is the next tick's floor.
                    self.peak_buffered = buffer_manager.pending_rows();
                    self.recheck_retired_held(&absent_tables, &stages.default_table, &resolve_tx);
                    // A flush blocked on a failing commit leaves the next tick
                    // already due, and the receive beside it would never finish.
                    flush_interval.reset();
                    poll_next = polls && !draining && turn.elapsed() >= SLOW_FLUSH;
                }

                // Held work goes back to ClickHouse or the DLQ on the backoff schedule.
                () = self.unsettled.due(), if !poll_next && !self.unsettled.is_empty() => {
                    let turn = std::time::Instant::now();
                    let held = self.take_unsettled_for(&absent_tables, &stages.default_table);
                    self.queue_dead_letters(held.dead_letters);
                    self.flush_or_settle(&inserter, &transport, dlq.as_ref(), held.batches, &mut buffer_manager, &mut pending_schema_buffer).await;
                    poll_next = polls && !draining && turn.elapsed() >= SLOW_FLUSH;
                }

                // The listed tables' columns first, then each table the resolver read.
                Some(result) = next_resolution(&mut configured, &mut schema_result_rx) => {
                    let table = &result.table;
                    pending_schema_buffer.record_answer(
                        table,
                        !matches!(result.schema, SchemaResolution::Unavailable),
                        std::time::Instant::now(),
                    );

                    // A comment or directives read that failed keeps what the
                    // table had, so a transient failure erases nothing.
                    if let Some(comment) = &result.comment {
                        capture_overrides.update_from_comment(table, comment);
                        debug!(table = %table, "Applied DDL capture tags from background resolver");
                    }

                    // Populate ColumnMetaCache DDL layer — must happen before field mapping
                    // and computed column caches, which read from it.
                    apply_directives(
                        &col_meta_cache,
                        &mut computed_column_cache,
                        table,
                        result.column_directives,
                        &result.schema,
                    );

                    match result.schema {
                        SchemaResolution::Resolved(schema) => {
                            // The table exists now, so stop diverting its events.
                            absent_tables.remove(table);
                            // Apply field mapping (needs schema; uses ColumnMetaCache for rename rules)
                            if let Some(ref mut fm) = field_mapping_cache {
                                fm.build_and_cache(table, &schema, &col_meta_cache);
                                debug!(table = %table, "Applied field mapping from background resolver");
                            }
                            if enrichment.reputation.is_some()
                                && schema_cache.get(table).is_none()
                                && !schema.columns.iter().any(|c| c.name.starts_with("rep_"))
                            {
                                warn!(
                                    table = %table,
                                    "Reputation enrichment is on and the table declares no rep_* column, so no verdict is stored"
                                );
                            }
                            stages.extractor.forget_regenerated(table, &schema);
                            // Populate SchemaCache for HeaderExtractor
                            schema_cache.insert(table.clone(), schema);
                        }
                        SchemaResolution::TableNotFound if *table == stages.default_table => {
                            // Nothing falls back from the default table, so it is never recorded
                            // absent and its rows wait for it in the pending-schema buffer.
                            schema_cache.invalidate(table);
                            static DEFAULT_ABSENT_TS: std::sync::atomic::AtomicU64 =
                                std::sync::atomic::AtomicU64::new(0);
                            if scalo::logger::log_debounced(&DEFAULT_ABSENT_TS, 60_000) {
                                warn!(
                                    table = %table,
                                    pending = pending_schema_buffer.len_per_table(table),
                                    "The default table does not exist, rows routed to it wait for it (max 1 per 60s)"
                                );
                            }
                        }
                        SchemaResolution::TableNotFound => {
                            // An unknown source is a routing miss, so its events
                            // fall back to the default table rather than ageing
                            // out to the DLQ.
                            let marked = record_table_absent(
                                &mut absent_tables,
                                &schema_cache,
                                table,
                                std::time::Instant::now(),
                            );
                            // Only the move into absence is news: the entry is
                            // re-resolved every TTL, so warning on the state
                            // costs a line a minute per dead source name (#129).
                            match marked {
                                super::types::AbsentOutcome::Recorded => warn!(
                                    table = %table,
                                    default_table = %stages.default_table,
                                    "Destination table does not exist, falling back to the default table"
                                ),
                                super::types::AbsentOutcome::Refreshed => {}
                                super::types::AbsentOutcome::Rejected => {
                                    static ABSENT_FULL_TS: std::sync::atomic::AtomicU64 =
                                        std::sync::atomic::AtomicU64::new(0);
                                    if scalo::logger::log_debounced(&ABSENT_FULL_TS, 60_000) {
                                        warn!(
                                            table = %table,
                                            tracked = absent_tables.len(),
                                            "Absent-table set is full, check routing for unbounded table names (max 1 per 60s)"
                                        );
                                    }
                                }
                            }
                            let n = pending_schema_buffer.len_per_table(table);
                            if n > 0 {
                                static ABSENT_TABLE_TS: std::sync::atomic::AtomicU64 =
                                    std::sync::atomic::AtomicU64::new(0);
                                if scalo::logger::log_debounced(&ABSENT_TABLE_TS, 60_000) {
                                    warn!(
                                        table = %table,
                                        pending = n,
                                        "Re-routing pending messages for an unknown table (max 1 per 60s)"
                                    );
                                }
                            }
                            // Only a table the capped set actually took gets a
                            // metric label. The routed name comes from a
                            // payload field with no allowlist, so counting a
                            // rejected one would let untrusted input grow the
                            // label set past ABSENT_TABLE_CAPACITY -- the very
                            // thing the cap exists to stop.
                            if let Some(ref m) = self.metrics
                                && marked != super::types::AbsentOutcome::Rejected
                            {
                                m.record_unknown_table_fallback_n(table, n as u64);
                            }
                        }
                        SchemaResolution::Unavailable => {
                            // Keep buffering: the per-tick re-request loop retries
                            // until ClickHouse answers.
                            debug!(table = %table, "Schema unresolved, still buffering");
                        }
                    }
                }

                // A sender waits on each held row, so rows flush at a short age
                // instead of waiting for a batch to fill.
                _ = early_flush.tick(), if self.holds_answers => {
                    if transport.held_records() > 0 {
                        let batches = buffer_manager.take_older_than(EARLY_FLUSH_AGE);
                        self.flush_or_settle(&inserter, &transport, dlq.as_ref(), batches, &mut buffer_manager, &mut pending_schema_buffer).await;
                    }
                }

                // Receive batch of messages from transport.
                // Zero-copy: payload Bytes is moved, topic is an Arc<str> clone
                // (refcount only).
                //
                // Inbound memory backpressure is handled by the self-regulation
                // governor: the Kafka pause-partitions gate (attached to the
                // receive transport) pauses the consumer's ASSIGNED partitions
                // under pressure — the member stays in the group (no rebalance),
                // consumer lag rises, KEDA scales up. The gate is evaluated automatically inside recv, so
                // recv simply returns an empty batch while paused. We never gate
                // the outbound ClickHouse drain — gating the sink would deadlock.
                //
                // Paused intake pulls nothing, so the gRPC listener's queue
                // fills and Push answers RESOURCE_EXHAUSTED. The arm still
                // fires on a short idle so pending-schema upkeep keeps running.
                received = next_intake(&transport, intake, receive_bytes) => {
                    // This poll was owed to a slow flush, so it brings on no other:
                    // held work goes first, or it would wait for as long as each
                    // receive has a flush of its own.
                    let owed = poll_next;
                    if matches!(intake, Intake::Receive(_)) {
                        last_poll = std::time::Instant::now();
                        poll_next = false;
                    }
                    // Surface any inbound-filter DLQ entries (no silent drop). The
                    // loader configures no inbound scalo filters, so this is
                    // normally empty, but the contract is honoured regardless.
                    let messages = match received {
                        Ok(batch) => {
                            let filtered = batch
                                .dlq_entries
                                .into_iter()
                                .map(|entry| {
                                    DeadLetter::from(DlqEntry::new("loader", entry.reason, entry.payload))
                                })
                                .collect();
                            self.queue_dead_letters(filtered);
                            let mut messages = batch.messages;
                            if redelivers {
                                self.adopt_leases(
                                    &transport,
                                    batch.leases,
                                    &mut messages,
                                    &mut buffer_manager,
                                    &mut pending_schema_buffer,
                                );
                            } else {
                                self.note_leases(batch.leases);
                            }
                            Ok(messages)
                        }
                        Err(e) => Err(e),
                    };

                    // --- Pending-schema buffer maintenance (#36) ---
                    // Expire stale entries to DLQ, then
                    // re-request resolution for tables still stuck (e.g. a failed
                    // fetch during a transient ClickHouse outage). Runs every recv
                    // tick regardless of whether a batch arrived.
                    //
                    // The governor pauses partitions in the transport, so recv returns
                    // an empty batch under memory pressure and this block still runs:
                    // stuck tables re-request and aged entries expire. The caps bound
                    // the buffer by stopping intake.
                    let now_pending = std::time::Instant::now();
                    {
                        // With no re-delivery and no DLQ to take them, aged
                        // messages keep waiting for their schema.
                        let expired = if redelivers || dlq_enabled || self.holds_answers {
                            pending_schema_buffer.expire(now_pending)
                        } else {
                            Vec::new()
                        };
                        self.retire_pending(expired);
                        pending_schema_buffer.request_due(
                            &resolve_tx,
                            now_pending,
                            PENDING_REREQUEST_INTERVAL,
                        );
                        // Re-resolve tables whose "does not exist" answer has
                        // aged out. Their messages buffer again until the
                        // answer arrives, so a table created in the meantime
                        // starts receiving its own data.
                        for table in absent_tables.expired(now_pending) {
                            debug!(table = %table, "Absent-table entry expired, re-resolving");
                            let _ = resolve_tx.try_send(table);
                        }
                    }

                    // Messages with a schema just resolved go ahead of the batch, and
                    // after a transport error too, or the buffer would stay full.
                    // Their memory was counted at receipt.
                    let combined: crate::Result<Vec<crate::kafka::KafkaMessage>> = match messages {
                        Ok(fresh) => {
                            if self.commits_at_receipt {
                                // Bounded, so an owed offset leaves with the higher
                                // one and never after it, which would rewind.
                                self.forget_ended_ahead(&transport);
                                let to_commit =
                                    self.ahead.release(received_offsets(fresh.iter()), &[]);
                                self.commit(&transport, to_commit).await;
                            }
                            if room && self.holds_answers {
                                self.drop_expired(&transport);
                            }
                            self.memory_guard.add_bytes(admitted_bytes(&fresh));
                            if self.received.is_empty() {
                                self.received = fresh;
                            } else {
                                self.received.extend(fresh);
                            }
                            let split_next = self.waiting.is_empty();
                            self.waiting.extend(
                                pending_schema_buffer.take_ready(&schema_cache, &absent_tables),
                            );
                            if room {
                                if split_next {
                                    self.split_received(&stages.autoparsers);
                                }
                                let share = value_share(self.memory_guard.limit_bytes());
                                let slice = take_slice(&mut self.waiting, share);
                                if self.holds_answers
                                    && let Some(last) = slice.last()
                                {
                                    self.part_parsed =
                                        transport.hold_deadline(&[seq_of(last.offset)]);
                                }
                                Ok(slice)
                            } else {
                                Ok(Vec::new())
                            }
                        }
                        Err(e) => {
                            self.waiting.extend(
                                pending_schema_buffer.take_ready(&schema_cache, &absent_tables),
                            );
                            Err(e)
                        }
                    };

                    match combined {
                        Ok(batch) if !batch.is_empty() => {
                            debug!(
                                batch_size = batch.len(),
                                "Batch received from transport"
                            );

                            let batch_start = std::time::Instant::now();
                            // Records that left no row to flush aren't timed.
                            if buffer_manager.stats().pending_rows == 0 {
                                self.parsing_since = None;
                            }
                            self.parsing_since
                                .get_or_insert_with(tokio::time::Instant::now);

                            // === PRE-ROUTE PHASE (engine SIMD filter) ===
                            // A record a filter drops or dead-letters is never parsed.
                            let mut passing: Vec<&crate::kafka::KafkaMessage> =
                                Vec::with_capacity(batch.len());
                            let mut filtered_count: u64 = 0;
                            // Pre-route failures only the DLQ can take.
                            let mut rejected = Vec::new();
                            let mut causes = super::coordinator::DlqCauses::default();
                            for msg in &batch {
                                // Each filter reads the field it names.
                                match apply_filters(&msg.payload, &pre_route_filters) {
                                    PreRouteOutcome::Continue => passing.push(msg),
                                    PreRouteOutcome::Filtered => {
                                        filtered_count += 1;
                                        self.memory_guard.release(msg.admitted_bytes());
                                        self.settle_dropped([msg.kafka_offset()]);
                                    }
                                    PreRouteOutcome::Dlq(reason) => {
                                        causes.count("pre_route", &reason, None, &reason, msg);
                                        rejected.push(super::coordinator::dead_letter(msg, reason));
                                        self.memory_guard.release(msg.admitted_bytes());
                                    }
                                }
                            }
                            if filtered_count > 0 {
                                debug!(filtered = filtered_count, "Pre-route filtered messages (SIMD)");
                                self.stats.messages_processed += filtered_count;
                                if let Some(ref m) = self.metrics {
                                    m.record_filtered(filtered_count);
                                }
                            }
                            causes.log();
                            self.queue_dead_letters(rejected);

                            // === PARALLEL PHASE ===
                            // Create immutable processor (borrows caches as &)
                            let processor = super::processor::MessageProcessor {
                                config: &self.config,
                                router: &stages.router,
                                transformer: &stages.transformer,
                                extractor: &stages.extractor,
                                json_primary_mode,
                                enrichment: &enrichment,
                                schemas: schema_cache.snapshot(),
                                plans: stages.extractor.plans(&col_meta_cache),
                                col_meta_cache: &col_meta_cache,
                                field_mapping_cache: field_mapping_cache.as_ref(),
                                computed_column_cache: &computed_column_cache,
                                capture_overrides: &capture_overrides,
                                absent_tables: &absent_tables,
                                default_table: &stages.default_table,
                            };

                            // On the engine's pool, else sequentially.
                            let results: Vec<crate::Result<super::types::ProcessedMessage>> =
                                match self.batch_engine.as_ref().map(|engine| engine.pool()) {
                                    Some(pool) => {
                                        pool.process_batch(&passing, |msg| processor.process(msg))
                                    }
                                    None => {
                                        passing.iter().map(|msg| processor.process(msg)).collect()
                                    }
                                };
                            // Its cache snapshots would make a write during the flush copy the map.
                            drop(processor);

                            // === SEQUENTIAL PHASE ===
                            let mut coordinator = super::coordinator::BatchCoordinator {
                                buffer_manager: &mut buffer_manager,
                                capture_overrides: &mut capture_overrides,
                                field_mapping_cache: &mut field_mapping_cache,
                                computed_column_cache: &mut computed_column_cache,
                                metrics: &self.metrics,
                                memory_guard: &self.memory_guard,
                                pending_schema: &mut pending_schema_buffer,
                                absent_tables: &absent_tables,
                            };
                            let mut outcome = coordinator.apply_results(results, passing);
                            self.queue_dead_letters(std::mem::take(&mut outcome.dead_letters));

                            let batch_elapsed = batch_start.elapsed();
                            debug!(
                                batch_size = batch.len(),
                                duration_ms = batch_elapsed.as_millis(),
                                processed = outcome.processed,
                                errors = outcome.errors,
                                pending_schema = pending_schema_buffer.len(),
                                "Batch processed"
                            );

                            // Trace per-table routing distribution for this batch
                            if tracing::enabled!(tracing::Level::TRACE) {
                                let buf_stats_tables = buffer_manager.per_table_stats();
                                let tables: Vec<&str> =
                                    buf_stats_tables.iter().map(|(t, _, _)| *t).collect();
                                trace!(
                                    total = batch.len(),
                                    routed_tables = tables.len(),
                                    tables = ?tables,
                                    "Batch routing complete"
                                );
                            }

                            // Update stats from coordinator outcome. messages_dlq
                            // counts what the DLQ takes, when the flush hands it over.
                            self.stats.messages_processed += outcome.processed;
                            // stats.errors tracks ClickHouse insert failures only (in flush_batches_transport),
                            // NOT per-message processing failures. Do not increment here.

                            // Update buffer stats (once per batch, not per message)
                            let buf_stats = buffer_manager.stats();
                            // Rows only arrive here, so this is the depth ahead of any flush.
                            self.peak_buffered = self.peak_buffered.max(buf_stats.pending_rows);
                            if let Some(ref m) = self.metrics {
                                m.update_buffer_stats(
                                    buf_stats.pending_rows,
                                    buf_stats.pending_bytes,
                                    buf_stats.pending_chunks,
                                );

                                // Messages held awaiting schema resolution (#36)
                                m.update_pending_schema_messages(pending_schema_buffer.len());

                                // Per-table buffer depth for monitoring individual table backlog
                                for (table, rows, bytes) in buffer_manager.per_table_stats() {
                                    m.update_per_table_buffer(table, rows, bytes);
                                }

                                // EPS gauge (events per second from counter delta)
                                m.update_eps();

                                // ClickHouse connection pool stats (native transport only)
                                m.update_pool_stats(inserter.pool_stats());
                            }

                            // Ask for the tables newly buffered, then once for each table
                            // the three caches lack.
                            {
                                pending_schema_buffer.request_due(
                                    &resolve_tx,
                                    std::time::Instant::now(),
                                    PENDING_REREQUEST_INTERVAL,
                                );
                                let mut seen = FxHashSet::default();
                                let lacked = capture_overrides
                                    .take_pending()
                                    .into_iter()
                                    .chain(
                                        field_mapping_cache
                                            .iter_mut()
                                            .flat_map(FieldMappingCache::take_pending),
                                    )
                                    .chain(computed_column_cache.take_pending());
                                for table in lacked {
                                    if seen.insert(table.clone())
                                        && resolve_tx.try_send(table).is_err() {
                                            debug!("Schema resolve channel full, request dropped");
                                        }
                                }
                            }

                            let mut batches = if owed {
                                Vec::new()
                            } else {
                                buffer_manager.get_ready_for_flush()
                            };
                            let crowded = !owed && !self.has_room(&buffer_manager);
                            if crowded {
                                batches.extend(buffer_manager.flush_all());
                            }
                            if !batches.is_empty() {
                                let turn = std::time::Instant::now();
                                self.flush_or_settle(&inserter, &transport, dlq.as_ref(), batches, &mut buffer_manager, &mut pending_schema_buffer).await;
                                poll_next = polls && !draining && turn.elapsed() >= SLOW_FLUSH;
                            }
                            let share = value_share(self.memory_guard.limit_bytes());
                            if crowded
                                || (self.has_unparsed()
                                    && self.memory_guard.current_bytes() > 2 * share)
                            {
                                crate::heap::give_back_freed_pages();
                            }
                        }
                        // A drain continues past an empty batch, since a gRPC
                        // handler may still be filling queue space it reserved.
                        Ok(_) => {
                            // The turn owed to a slow flush can leave the buffers full,
                            // and nothing more is parsed until they empty.
                            if !room && !owed {
                                let batches = buffer_manager.flush_all();
                                if !batches.is_empty() {
                                    let turn = std::time::Instant::now();
                                    self.flush_or_settle(&inserter, &transport, dlq.as_ref(), batches, &mut buffer_manager, &mut pending_schema_buffer).await;
                                    poll_next = polls && !draining && turn.elapsed() >= SLOW_FLUSH;
                                }
                            }
                        }
                        Err(e) => {
                            // A closed transport reports an error once it holds
                            // nothing more, which is what ends a drain.
                            // Where nothing re-delivers, what is unparsed goes on first.
                            if !transport.is_healthy() && (redelivers || !self.has_unparsed()) {
                                if draining {
                                    info!("Transport drained");
                                } else {
                                    warn!("Transport closed");
                                }
                                break;
                            }
                            error!(error = %e, "Transport recv error");
                            // Brief pause before retry
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
            }
        }

        // Messages that never received a schema cannot be processed (#36). Where
        // nothing re-delivers them the final flush hands them to the DLQ, or to
        // their senders to retry. Kafka keeps theirs for the next start.
        if !redelivers {
            let drained = pending_schema_buffer.drain_all();
            self.retire_pending(drained);
        } else if pending_schema_buffer.len() > 0 {
            info!(
                records = pending_schema_buffer.len(),
                "Stopping with records waiting on their table's schema -- their offsets stay uncommitted, so Kafka re-delivers them"
            );
        }

        // Final flush: every buffer is empty after this, so only what waits on
        // a schema, or a row ClickHouse or the DLQ still refuses, holds the
        // watermark down.
        let held = self.take_unsettled_for(&absent_tables, &stages.default_table);
        self.queue_dead_letters(held.dead_letters);
        let mut final_batches = buffer_manager.flush_all();
        final_batches.extend(held.batches);
        if !final_batches.is_empty() {
            info!(batches = final_batches.len(), "Flushing remaining buffers");
        }
        // Without a re-read these inserts are the rows' last chance.
        self.insert_limit =
            InsertLimit::Until(stopping.filter(|_| redelivers).and_then(final_inserts_by));
        self.flush_or_settle(
            &inserter,
            &transport,
            dlq.as_ref(),
            final_batches,
            &mut buffer_manager,
            &mut pending_schema_buffer,
        )
        .await;
        // A last try for a commit the broker refused.
        self.forget_ended_ahead(&transport);
        let held = unplaced_offsets(self.unparsed(), &buffer_manager, &pending_schema_buffer);
        let owed = self.cycle_commit(Vec::new(), held);
        self.commit(&transport, owed).await;
        self.release_settled(&transport).await;
        if self.acks.open() > 0 {
            warn!(
                records = self.acks.open(),
                "Stopping with received records whose rows never settled -- their senders are answered to retry"
            );
        }
        if !self.unsettled.is_empty() {
            let rows = self.unsettled.rows();
            if redelivers {
                warn!(
                    rows,
                    "Stopping with rows neither ClickHouse nor the DLQ has taken -- their offsets stay uncommitted, so Kafka re-delivers them"
                );
            } else {
                error!(
                    rows,
                    "Stopping with rows neither ClickHouse nor the DLQ has taken, and no upstream copy -- they are lost"
                );
                self.record_rows_lost(rows);
            }
        }

        // Stop schema cache background refresh task.
        schema_cache.shutdown();
        pre_warm.abort();

        // Idempotent: a drain has closed the transport already, a failed recv has not.
        if let Err(e) = transport.close().await {
            warn!(error = %e, "Error closing transport");
        }

        // Every dead letter was offered inline above, so the DLQ writes out
        // what it has queued before the process exits.
        if let Some(ref d) = dlq
            && let Err(e) = d.shutdown().await
        {
            warn!(error = %e, "DLQ did not shut down cleanly");
        }

        // A drain past its deadline ends the process before this.
        if let Some(fetch) = &fetch {
            fetch.stopped_cleanly();
        }

        info!(
            messages_received = self.stats.messages_received,
            messages_processed = self.stats.messages_processed,
            messages_dlq = self.stats.messages_dlq,
            batches_flushed = self.stats.batches_flushed,
            rows_inserted = self.stats.rows_inserted,
            "Pipeline stopped"
        );

        Ok(())
    }

    /// Flush batches to `ClickHouse`, then commit ONE Kafka watermark for the
    /// whole cycle.
    ///
    /// A batch is per TABLE; a Kafka commit is per PARTITION. Committing batch
    /// by batch therefore buries whatever another table withheld on the same
    /// partition -- see [`WrittenAhead::release`], which makes that decision.
    ///
    /// `still_held` is the [`unplaced_offsets`]: rows in a buffer that was not
    /// ready this cycle and messages waiting on a schema, none of them written
    /// anywhere durable yet. Queued dead letters go to the DLQ in the same cycle,
    /// before the commit. A batch whose insert failed and a dead letter the DLQ
    /// refused are held in `unsettled` for another attempt, and every held row
    /// bounds this commit and each one after it until it lands.
    async fn flush_batches_transport(
        &mut self,
        inserter: &Inserter,
        transport: &TransportBackend,
        dlq: Option<&Arc<Dlq>>,
        batches: Vec<FlushBatch>,
        still_held: Vec<KafkaOffset>,
    ) {
        use std::time::Instant;

        let batch_count = batches.len();
        let total_rows: usize = batches.iter().map(|b| b.rows.len()).sum();

        debug!(batches = batch_count, rows = total_rows, "Flushing batches");

        // Inserter in-flight / queue depth: the number of insert
        // tasks the inserter runs concurrently this cycle (bounded by its
        // semaphore). A high steady value means inserts are the bottleneck.
        if let Some(ref m) = self.metrics {
            m.set_inserter_inflight(batch_count as u64);
        }

        let start = Instant::now();
        // Salvage is on by default: one unencodable row costs one row, not the
        // whole batch it happened to share a flush with.
        let redelivers = self.rereads(transport);
        // A Kafka consumer has to poll to stay in its group, and what a flush does
        // not reach is held.
        let deadline = match self.insert_limit {
            InsertLimit::Turn => transport
                .commits_offsets()
                .then(|| tokio::time::Instant::now() + INSERT_TURN),
            InsertLimit::Until(by) => by,
        };
        let results = inserter
            .insert_batches_with_salvage(batches, deadline)
            .await;
        let latency = start.elapsed().as_secs_f64();

        // Drain the in-flight gauge once the concurrent inserts complete.
        if let Some(ref m) = self.metrics {
            m.set_inserter_inflight(0);
        }

        self.last_insert = Some((tokio::time::Instant::now(), latency));
        if let Some(since) = self.parsing_since.take() {
            self.store_time = since.elapsed();
        }

        // Track per-cycle insert outcomes to derive the ClickHouse sink
        // circuit-open scaling gate (sink dead == whole cycle failed).
        let mut cycle_ok = 0usize;
        let mut cycle_err = 0usize;
        // Whether ClickHouse answered any insert this cycle, and whether any
        // went unanswered: one answer is enough to read it as reachable.
        let mut answered = false;
        let mut unanswered = false;
        // Whether rows are held for want of time alone.
        let mut unfinished = false;

        // Offsets are sorted into two piles across the WHOLE cycle and resolved
        // once at the end. Nothing commits inside the loop.
        let mut committable: Vec<KafkaOffset> = Vec::new();

        // One DLQ budget for the cycle: the select! loop is blocked meanwhile,
        // and a recv held past max.poll.interval.ms (default 300s) evicts the
        // pod from the consumer group.
        let dlq_deadline = tokio::time::Instant::now() + DLQ_ROUTE_DEADLINE;

        // Everything only the DLQ can take -- queued dead letters and rows
        // ClickHouse rejected for good -- is held until the DLQ proves it
        // written.
        let mut dead_letters = self.take_queued_dead_letters();

        for result in results {
            // What receipt reserved, whether or not the capture mode kept the payload.
            let batch_bytes = result.batch.reserved_bytes();
            // A held batch keeps its bytes tracked until it lands; any other
            // outcome leaves the rows in ClickHouse, the dead-letter hand-over,
            // Kafka or the sender waiting on its answer.
            if self.holds_answers || result.is_settled() {
                self.memory_guard.release(batch_bytes);
            }
            if result.reached_server() {
                answered = true;
            } else {
                unanswered = true;
            }

            if result.inserted > 0 {
                self.stats.rows_inserted += result.inserted as u64;
                if let Some(ref m) = self.metrics {
                    m.record_flush(result.inserted, latency);
                    m.record_insert_quantities(batch_bytes, 1);
                    // ClickHouse flush-size (bytes) distribution.
                    m.record_flush_bytes(batch_bytes);
                }
            }

            let table_missing = result.table_missing();
            let reached = result.reached_server();
            let batch = result.batch;
            match result.disposition {
                BatchDisposition::Retry(reason) => {
                    cycle_err += 1;
                    self.note_insert_error();
                    let rows = batch.rows.len();
                    if self.holds_answers {
                        warn!(
                            table = %batch.table,
                            rows,
                            error = %reason,
                            "Batch insert failed, answering its senders to retry"
                        );
                        self.settle_offsets(&batch.offsets, DeliveryStatus::Errored);
                        continue;
                    }
                    if redelivers {
                        error!(
                            table = %batch.table,
                            rows,
                            error = %reason,
                            "Batch insert failed, holding it and keeping the Kafka commit below it until it lands"
                        );
                    } else {
                        warn!(
                            table = %batch.table,
                            rows,
                            error = %reason,
                            "Batch insert failed, holding it and pausing intake until it lands"
                        );
                    }
                    self.unsettled.hold(batch, table_missing);
                }
                BatchDisposition::Unfinished => {
                    info!(
                        table = %batch.table,
                        rows = batch.rows.len(),
                        "Flush out of time, holding its last rows for the next one"
                    );
                    if reached {
                        self.unsettled.hold(batch, table_missing);
                    } else {
                        self.unsettled.hold_unreached(batch);
                    }
                    unfinished = true;
                }
                BatchDisposition::Settled if result.failed.is_empty() => {
                    cycle_ok += 1;
                    self.settle_offsets(&batch.offsets, DeliveryStatus::Delivered);
                    committable.extend(batch.offsets);
                }
                BatchDisposition::Settled => {
                    // The sink answered, so the circuit gate must not read this
                    // cycle as a dead sink.
                    cycle_ok += 1;
                    self.note_insert_error();
                    self.settle_inserted(&batch.offsets, &result.failed);
                    let codes =
                        note_permanent_rejects(self.metrics.as_ref(), &batch.table, &result.failed);
                    error!(
                        table = %batch.table,
                        inserted = result.inserted,
                        rejected = result.failed.len(),
                        rows_by_code = ?codes,
                        "Rows permanently rejected, routing them to the DLQ."
                    );
                    let unplaceable = queue_rejected(
                        &batch.table,
                        &batch.raw_payloads,
                        &result.failed,
                        &mut dead_letters,
                    );
                    self.hold_unplaceable(&batch.table, &unplaceable, redelivers);
                    // A rejected row the DLQ refuses below is held, and its own
                    // offset keeps the commit below it.
                    committable.extend(batch.offsets);
                }
            }
        }

        self.settle_dead_letters(transport, dlq, dead_letters, dlq_deadline)
            .await;
        // A Kafka consumer never re-reads a row it has read past, so every row
        // held for another attempt keeps the commit below it until it lands.
        // One commit for the cycle: one a batch would pass a sibling table's
        // withheld offset.
        self.forget_ended_ahead(transport);
        let to_commit = self.cycle_commit(committable, still_held);
        self.commit(transport, to_commit).await;

        // Refresh the ClickHouse rows-per-second gauge once per flush cycle.
        if let Some(ref m) = self.metrics {
            m.update_clickhouse_rows_per_sec();
            if answered || unanswered {
                m.set_clickhouse_connected(answered);
            }
        }

        // Drive the ClickHouse sink circuit-open gate on the unified
        // ScalingPressure engine. The sink is "dead" when a whole flush cycle
        // failed with zero successes; it recovers the moment any insert succeeds.
        // The engine zeroes the composite while circuit_open is true (more pods
        // can't relieve a dead sink) — exactly the right behaviour for a
        // non-scalo outbound.
        if cycle_ok > 0 {
            self.sink_circuit_open = false;
        } else if cycle_err > 0 {
            self.sink_circuit_open = true;
        }
        if let Some(ref scaling) = self.scaling {
            scaling.set_circuit_open(self.sink_circuit_open);
        }

        if unfinished && answered {
            self.unsettled.start_over();
        }
        self.unsettled.rearm();
        self.stats.batches_flushed += batch_count as u64;
    }

    /// Count one failed or rejected insert.
    fn note_insert_error(&mut self) {
        self.stats.errors += 1;
        self.recent_errors.push_back(tokio::time::Instant::now());
        if let Some(ref m) = self.metrics {
            m.record_error();
            // ClickHouse-specific terminal insert error.
            m.record_clickhouse_insert_error();
        }
    }

    /// How far back the `errors` and `insert_latency` signals look: always past the
    /// flush tick that reads them, so neither ages out unread.
    fn signal_window(&self) -> Duration {
        SIGNAL_WINDOW + Duration::from_secs(self.config.buffer.flush_age_secs)
    }

    /// Set the scaling signals that describe the loader's own load: the most rows
    /// buffered since the last call, the last insert's latency, and the failed
    /// inserts of the last [`Self::signal_window`]. A latency older than that reads
    /// 0, so an idle or recovered loader stops asking for pods.
    fn feed_load_signals(&mut self) {
        let window = self.signal_window();
        while self
            .recent_errors
            .front()
            .is_some_and(|at| at.elapsed() >= window)
        {
            self.recent_errors.pop_front();
        }
        if let Some(ref scaling) = self.scaling {
            let latency = self
                .last_insert
                .filter(|(at, _)| at.elapsed() < window)
                .map_or(0.0, |(_, seconds)| seconds);
            scaling.set_component("buffer_depth", self.peak_buffered as f64);
            scaling.set_component("insert_latency", latency);
            scaling.set_component("errors", self.recent_errors.len() as f64);
        }
    }

    /// Hand the DLQ rows only it can take, holding any it does not prove
    /// written.
    ///
    /// Every sender whose records have all settled -- inserted this cycle, or
    /// dropped here -- is answered before the write, so a DLQ that refuses
    /// holds only the dead letters' own senders. A refused write is retried
    /// until `cycle_deadline`, and on a push source until just before the
    /// dead letters' senders are answered retryable
    /// ([`held_retry_expiry`](Self::held_retry_expiry)).
    async fn settle_dead_letters(
        &mut self,
        transport: &TransportBackend,
        dlq: Option<&Arc<Dlq>>,
        dead_letters: Vec<DeadLetter>,
        cycle_deadline: tokio::time::Instant,
    ) {
        let kept = self.screen_dead_letters(dlq, dead_letters);
        self.release_settled(transport).await;
        let Some((dlq, dead_letters)) = kept else {
            return;
        };
        let expiry = if self.holds_answers {
            self.held_retry_expiry(transport, &dead_letters, cycle_deadline)
        } else {
            cycle_deadline
        };
        self.place_or_hold(dlq, dead_letters, expiry).await;
    }

    /// Drop every dead letter no DLQ can ever hold -- all of them where no DLQ
    /// works -- and return the working DLQ with the rest, if any.
    ///
    /// A dropped row is counted: holding it would pin a Kafka commit for good,
    /// and a sender retrying it would fail the same way at every hop.
    fn screen_dead_letters<'d>(
        &mut self,
        dlq: Option<&'d Arc<Dlq>>,
        dead_letters: Vec<DeadLetter>,
    ) -> Option<(&'d Arc<Dlq>, Vec<DeadLetter>)> {
        let dead_letters = self.drop_loaded_dead_letters(dead_letters);
        if dead_letters.is_empty() {
            return None;
        }
        let Some(dlq) = dlq.filter(|d| d.is_enabled()) else {
            static NO_DLQ_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            if scalo::logger::log_debounced(&NO_DLQ_TS, 60_000) {
                error!(
                    rows = dead_letters.len(),
                    "No working DLQ for rows only a DLQ can take -- rows lost, every one counted in dfe_loader_rows_lost_total (max 1 per 60s)"
                );
            }
            self.drop_dead_letters(&dead_letters, DROPPED_NO_DLQ);
            return None;
        };
        let kept = self.drop_refused(dlq, dead_letters);
        (!kept.is_empty()).then_some((dlq, kept))
    }

    /// When a DLQ retry that holds the loop gives up on a push source:
    /// [`HOLD_ANSWER_MARGIN`] before the earliest hold deadline among the dead
    /// letters' senders, or among Pushes arriving now when none of them waits,
    /// and never after `cycle_deadline`.
    ///
    /// Pushes queued behind the retry have later deadlines, so the margin is
    /// their time to be received, flushed and answered once it ends. With
    /// less than the margin left, the retry runs to the deadline itself.
    fn held_retry_expiry(
        &self,
        transport: &TransportBackend,
        dead_letters: &[DeadLetter],
        cycle_deadline: tokio::time::Instant,
    ) -> tokio::time::Instant {
        let now = tokio::time::Instant::now();
        let seqs: Vec<u64> = dead_letters
            .iter()
            .filter_map(|entry| entry.source.as_ref()?.offset)
            .map(seq_of)
            .collect();
        let answer_by = transport
            .hold_deadline(&seqs)
            .unwrap_or_else(|| now + self.max_hold);
        let give_up = answer_by
            .checked_sub(HOLD_ANSWER_MARGIN)
            .filter(|at| *at > now)
            .unwrap_or(answer_by);
        give_up.min(cycle_deadline)
    }

    /// Write dead letters to the DLQ, retrying a refused write until `expiry`.
    ///
    /// Where a sender waits on them they are released on the outcome
    /// ([`place_held`](Self::place_held)). Otherwise a row still not written
    /// pauses intake where nothing re-delivers, and keeps the commit below it
    /// on Kafka, until the DLQ takes it. A hold means the DLQ refused the last
    /// attempt, so new rows join it for the next scheduled one.
    async fn place_or_hold(
        &mut self,
        dlq: &Arc<Dlq>,
        dead_letters: Vec<DeadLetter>,
        expiry: tokio::time::Instant,
    ) {
        if self.holds_answers {
            self.place_held(dlq, dead_letters, expiry).await;
            return;
        }
        if self.unsettled.holds_dead_letters() {
            self.strand_dead_letters(dead_letters);
            return;
        }
        match place_dead_letters(dlq, &dead_letters, expiry, &self.shutdown).await {
            Placement::Written => {
                self.count_placed(&dead_letters);
                self.dlq_placed.extend(placed_offsets(&dead_letters));
            }
            Placement::Refused { dropped, placed } => {
                self.drop_broker_refused(&dropped);
                self.count_placed(&placed);
                self.dlq_placed.extend(placed_offsets(&placed));
            }
            Placement::Closed => {
                warn!(
                    rows = dead_letters.len(),
                    "The DLQ has shut down, holding rows only it can take -- their offsets stay uncommitted"
                );
                self.strand_dead_letters(dead_letters);
            }
            Placement::GaveUp(reason) => {
                warn!(
                    rows = dead_letters.len(),
                    error = %reason,
                    "DLQ did not take rows only it can hold, holding them until it does"
                );
                self.strand_dead_letters(dead_letters);
            }
        }
    }

    /// What a flush cycle may commit of the `written` offsets and the placed dead
    /// letters': each partition's stays below the lowest offset held anywhere,
    /// `withheld` among them. Committed at receipt, only a commit that failed
    /// there is left, because a lower offset would rewind the watermark.
    fn cycle_commit(
        &mut self,
        mut written: Vec<KafkaOffset>,
        mut withheld: Vec<KafkaOffset>,
    ) -> Vec<KafkaOffset> {
        written.append(&mut self.dlq_placed);
        withheld.extend(self.unsettled.offsets());
        if self.commits_at_receipt {
            written.clear();
            withheld.clear();
        }
        self.ahead.release(written, &withheld)
    }

    /// Commit `offsets`, keeping them for a later commit if the broker does not
    /// take them.
    async fn commit(&mut self, transport: &TransportBackend, offsets: Vec<KafkaOffset>) {
        if !commit_offsets(transport, &self.metrics, &offsets).await {
            self.ahead.owe(&offsets);
        }
    }

    /// Forget what is still to be committed on a partition whose lease has ended,
    /// which a rebalance served during an insert does.
    fn forget_ended_ahead(&mut self, transport: &TransportBackend) {
        let leases = &self.leases;
        self.ahead.retain_held(|topic, partition| {
            leases
                .current(topic, partition)
                .is_some_and(|lease| transport.holds(topic, partition, lease))
        });
    }

    /// Queue dead letters for the next flush, tracking their bytes until then.
    fn queue_dead_letters(&mut self, dead_letters: Vec<DeadLetter>) {
        if dead_letters.is_empty() {
            return;
        }
        self.memory_guard
            .add_bytes(super::unsettled::payload_bytes(&dead_letters));
        self.dead_letters.extend(dead_letters);
    }

    /// Dead-letter every record too deeply nested to parse.
    fn dead_letter_too_deep(&mut self, too_deep: Vec<crate::kafka::KafkaMessage>) {
        let reason = crate::payload::depth::too_deep_reason();
        self.dead_letter_unparsed(
            too_deep,
            "json_depth",
            &reason,
            Metrics::record_json_too_deep,
        );
    }

    /// Dead-letter every record that would take more than `bound` bytes parsed.
    fn dead_letter_too_costly(&mut self, too_costly: Vec<crate::kafka::KafkaMessage>, bound: u64) {
        let reason = crate::payload::cost::too_costly_reason(bound);
        self.dead_letter_unparsed(
            too_costly,
            "json_memory",
            &reason,
            Metrics::record_over_memory_bound,
        );
    }

    /// Dead-letter every record refused before a parse for `reason`, each
    /// counted by `count`.
    ///
    /// Where a sender waits on the record it is admitted first, so the DLQ's
    /// outcome answers that sender and a sibling split from the same message
    /// cannot answer it alone.
    fn dead_letter_unparsed(
        &mut self,
        refused: Vec<crate::kafka::KafkaMessage>,
        action: &'static str,
        reason: &str,
        count: fn(&Metrics),
    ) {
        if refused.is_empty() {
            return;
        }
        let mut causes = super::coordinator::DlqCauses::default();
        let dead_letters = refused
            .into_iter()
            .map(|msg| {
                if let Some(ref m) = self.metrics {
                    count(m);
                }
                causes.count(action, reason, None, reason, &msg);
                self.intake_dead_letter(msg, reason.to_string())
            })
            .collect();
        causes.log();
        self.queue_dead_letters(dead_letters);
    }

    /// Dead-letter every record that carries `_org_id` or `_source` more than
    /// once, each counted and naming the key, admitted first the same way.
    fn dead_letter_duplicate_header(
        &mut self,
        duplicated: Vec<(crate::kafka::KafkaMessage, &'static str)>,
    ) {
        if duplicated.is_empty() {
            return;
        }
        let mut causes = super::coordinator::DlqCauses::default();
        let dead_letters = duplicated
            .into_iter()
            .map(|(msg, key)| {
                if let Some(ref m) = self.metrics {
                    m.record_duplicate_header();
                }
                let reason = crate::payload::header_keys::duplicate_header_reason(key);
                causes.count("duplicate_header", key, None, &reason, &msg);
                self.intake_dead_letter(msg, reason)
            })
            .collect();
        causes.log();
        self.queue_dead_letters(dead_letters);
    }

    /// Dead-letter every message holding more records than `cap`, as parts the
    /// DLQ keeps whole and the loader takes back one at a time.
    ///
    /// The parts share their message's offset, which commits once the DLQ holds
    /// all of them.
    fn dead_letter_over_cap(&mut self, over_cap: Vec<OverCap>, cap: usize) {
        if over_cap.is_empty() {
            return;
        }
        let mut dead_letters = Vec::new();
        let mut causes = super::coordinator::DlqCauses::default();
        for over in over_cap {
            if let Some(ref m) = self.metrics {
                m.record_over_record_cap();
            }
            let crate::kafka::KafkaMessage {
                payload,
                topic,
                partition,
                offset,
                key,
                timestamp_ms,
                token,
            } = over.msg;
            let parts =
                crate::payload::parse::cut_parts(Vec::from(payload), &over.parts, over.array);
            let (records, count) = (over.records, parts.len());
            for (at, (part, span)) in parts.into_iter().zip(&over.parts).enumerate() {
                let reason = format!(
                    "message holds {records} records, over the loader's limit of {cap} a \
                     message, part {} of {count}",
                    at + 1
                );
                let part = crate::kafka::KafkaMessage {
                    payload: Bytes::from(part),
                    topic: Arc::clone(&topic),
                    partition,
                    offset,
                    key: key.clone(),
                    timestamp_ms,
                    token: token.clone(),
                };
                causes.count("record_cap", "", None, &reason, &part);
                let mut letter = self.intake_dead_letter(part, reason);
                letter.records = span.records;
                dead_letters.push(letter);
            }
        }
        causes.log();
        self.queue_dead_letters(dead_letters);
    }

    /// The dead letter for a record the intake refused before any stage read it.
    fn intake_dead_letter(
        &mut self,
        msg: crate::kafka::KafkaMessage,
        reason: String,
    ) -> DeadLetter {
        // The ledger ignores a settle for a row it never admitted.
        if self.holds_answers {
            self.acks.admit(seq_of(msg.offset));
        }
        let source = scalo::dlq::DlqSource::kafka(&*msg.topic, msg.partition, msg.offset);
        let entry = DlqEntry::new("loader", reason, Vec::from(msg.payload)).with_source(source);
        DeadLetter::new(entry, msg.token)
    }

    /// Take every queued dead letter, releasing the bytes it was tracked under.
    fn take_queued_dead_letters(&mut self) -> Vec<DeadLetter> {
        let dead_letters = std::mem::take(&mut self.dead_letters);
        self.memory_guard
            .release(super::unsettled::payload_bytes(&dead_letters));
        dead_letters
    }

    /// Flush `batches`, or with none to flush hand the queued dead letters to
    /// the DLQ on their own.
    ///
    /// Before anything is written, every row of a partition whose lease has
    /// ended is discarded from `batches`, `buffers`, `pending` and the holds.
    /// What `buffers` and `pending` still hold then bounds the commit, so the
    /// caller takes `batches` out of them first.
    async fn flush_or_settle(
        &mut self,
        inserter: &Inserter,
        transport: &TransportBackend,
        dlq: Option<&Arc<Dlq>>,
        mut batches: Vec<FlushBatch>,
        buffers: &mut BufferManager,
        pending: &mut PendingSchemaBuffer,
    ) {
        self.discard_revoked(transport, &mut batches, buffers, pending);
        let still_held = unplaced_offsets(self.unparsed(), buffers, pending);
        if batches.is_empty() {
            let dead_letters = self.take_queued_dead_letters();
            let dlq_deadline = tokio::time::Instant::now() + DLQ_ROUTE_DEADLINE;
            self.settle_dead_letters(transport, dlq, dead_letters, dlq_deadline)
                .await;
            self.unsettled.rearm();
            self.forget_ended_ahead(transport);
            let to_commit = self.cycle_commit(Vec::new(), still_held);
            self.commit(transport, to_commit).await;
        } else {
            self.flush_batches_transport(inserter, transport, dlq, batches, still_held)
                .await;
        }
    }

    /// Take in the leases a received batch was read under, before any of its
    /// records reaches a buffer.
    ///
    /// A partition now under a new lease has its rows from the old one
    /// discarded, and records of a partition this consumer no longer holds
    /// are dropped from `messages`: the partition's next owner reads both
    /// again from the committed offset.
    fn adopt_leases(
        &mut self,
        transport: &TransportBackend,
        leases: Vec<PartitionRead>,
        messages: &mut Vec<crate::kafka::KafkaMessage>,
        buffers: &mut BufferManager,
        pending: &mut PendingSchemaBuffer,
    ) {
        for read in leases {
            if self.leases.observe(&read.topic, read.partition, read.lease) {
                let purged =
                    self.purge_partition(&read.topic, read.partition, &mut [], buffers, pending);
                report_discarded(transport, &read.topic, read.partition, purged.records());
            }
            if read.lease.is_none() {
                let mut dropped = Purged::default();
                messages.retain(|msg| {
                    if msg.partition == read.partition && msg.topic == read.topic {
                        dropped.record(msg.offset, 0);
                        return false;
                    }
                    true
                });
                report_discarded(transport, &read.topic, read.partition, dropped.records());
            }
        }
    }

    /// Take in the leases a batch committed at receipt was read under. A
    /// partition under another lease loses its owed commit, which would rewind
    /// the next owner, and keeps its rows, whose only copy is here.
    fn note_leases(&mut self, leases: Vec<PartitionRead>) {
        for read in leases {
            if self.leases.observe(&read.topic, read.partition, read.lease) {
                self.ahead.forget(&read.topic, read.partition);
            }
        }
    }

    /// Discard every row of a partition whose lease a revoke has ended, from
    /// `batches` about to be written and everywhere else this process holds
    /// one.
    fn discard_revoked(
        &mut self,
        transport: &TransportBackend,
        batches: &mut Vec<FlushBatch>,
        buffers: &mut BufferManager,
        pending: &mut PendingSchemaBuffer,
    ) {
        // A row committed at receipt has its only copy here.
        if self.leases.is_empty() || self.commits_at_receipt {
            return;
        }
        let ended = self
            .leases
            .take_ended(|topic, partition, lease| transport.holds(topic, partition, lease));
        for (topic, partition) in ended {
            let records = self.discard_partition(&topic, partition, batches, buffers, pending);
            report_discarded(transport, &topic, partition, records);
        }
    }

    /// Discard every row of `topic`/`partition` from `batches` and everywhere
    /// else this process holds one, returning how many records they came from.
    fn discard_partition(
        &mut self,
        topic: &str,
        partition: i32,
        batches: &mut Vec<FlushBatch>,
        buffers: &mut BufferManager,
        pending: &mut PendingSchemaBuffer,
    ) -> u64 {
        let purged = self.purge_partition(topic, partition, batches, buffers, pending);
        batches.retain(|batch| !batch.rows.is_empty());
        purged.records()
    }

    /// Records received and not yet parsed, split or not.
    fn unparsed(&self) -> impl Iterator<Item = &crate::kafka::KafkaMessage> {
        self.waiting.iter().chain(&self.received)
    }

    /// Whether any record received is not yet parsed.
    fn has_unparsed(&self) -> bool {
        self.unparsed().next().is_some()
    }

    /// Split the next received messages into one message per record, dead-letter
    /// each record no parse may read, and leave the rest waiting to be parsed.
    ///
    /// Every later stage takes one message to be one record (#128, #184), and
    /// the memory guard counts what each record later releases.
    fn split_received(&mut self, autoparsers: &super::autoparse::Autoparsers) {
        let limit = self.memory_guard.limit_bytes();
        let next = take_slice(&mut self.received, value_share(limit));
        self.memory_guard.release(admitted_bytes(&next));
        let cap = record_cap(limit);
        let pool = self.batch_engine.as_ref().map(|engine| engine.pool());
        let bound = parse_bound(limit, pool.map_or(1, |pool| pool.max_threads()));
        let mut fan = fan_out_batched_records(next, cap, self.part_bytes, bound);
        if let Some(ref m) = self.metrics {
            if fan.arrays > 0 {
                m.record_batched_array_fanout(fan.arrays, fan.array_records);
            }
            if fan.ndjson > 0 {
                m.record_batched_ndjson_fanout(fan.ndjson, fan.ndjson_records);
            }
        }
        let mut records = fan.messages;
        let parsed = autoparsers.apply(&mut records, pool.map(Arc::as_ref));
        if !parsed.is_empty() {
            fan.too_costly.extend(take_too_costly(&mut records, bound));
            if let Some(ref m) = self.metrics {
                m.record_autoparse(&parsed.hits, parsed.misses);
            }
        }
        for msg in &records {
            self.memory_guard.add_bytes(msg.admitted_bytes());
            if self.holds_answers {
                self.acks.admit(seq_of(msg.offset));
            }
        }
        let received = records.len()
            + fan.too_deep.len()
            + fan.too_costly.len()
            + fan.duplicated.len()
            + fan.over_cap.len();
        self.stats.messages_received += received as u64;
        if let Some(ref m) = self.metrics {
            for _ in 0..received {
                m.record_received();
            }
        }
        self.dead_letter_too_deep(fan.too_deep);
        self.dead_letter_too_costly(fan.too_costly, bound);
        self.dead_letter_duplicate_header(fan.duplicated);
        self.dead_letter_over_cap(fan.over_cap, cap);
        if self.waiting.is_empty() {
            self.waiting = records;
        } else {
            self.waiting.append(&mut records);
        }
    }

    /// Drop every record not yet parsed whose sender has been answered to
    /// retry, or will be before the record could land: the retry brings it
    /// again, and storing this copy only delays a sender that can still be
    /// answered. One that came with records already parsed is dropped at its answer
    /// alone, or each retry would store those again.
    fn drop_expired(&mut self, transport: &TransportBackend) {
        // Capped, so a fresh record is tried however slow the last insert was.
        let now = tokio::time::Instant::now();
        let lands_at = now + self.store_time.min(self.max_hold * 3 / 4);
        let part_parsed = self.part_parsed;
        let mut last = None;
        let mut expired = |msg: &mut crate::kafka::KafkaMessage| {
            let seq = seq_of(msg.offset);
            match last {
                Some((asked, answer)) if asked == seq => answer,
                _ => {
                    let deadline = transport.hold_deadline(&[seq]);
                    let answer = deadline.is_some_and(|deadline| {
                        deadline <= now || (deadline <= lands_at && part_parsed != Some(deadline))
                    });
                    last = Some((seq, answer));
                    answer
                }
            }
        };
        let whole: Vec<_> = self.received.extract_if(.., &mut expired).collect();
        let split: Vec<_> = self.waiting.extract_if(.., &mut expired).collect();
        if whole.is_empty() && split.is_empty() {
            return;
        }
        for msg in &whole {
            self.acks.admit(seq_of(msg.offset));
        }
        for msg in whole.iter().chain(&split) {
            self.memory_guard.release(msg.admitted_bytes());
            self.acks
                .settle(seq_of(msg.offset), DeliveryStatus::Errored);
        }
        static EXPIRED_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        if scalo::logger::log_debounced(&EXPIRED_TS, 60_000) {
            warn!(
                messages = whole.len(),
                records = split.len(),
                "Dropped unparsed records whose senders are told to retry (max 1 per 60s)"
            );
        }
    }

    /// Whether the rows still in memory leave room to parse more: they take no
    /// more than one share of the memory guard's limit.
    fn has_room(&self, buffers: &BufferManager) -> bool {
        buffers.pending_cost() + self.unsettled.cost()
            <= value_share(self.memory_guard.limit_bytes())
    }

    /// Remove every row read from `topic`/`partition` -- in `batches`, the
    /// records waiting to be parsed, the buffers, the pending-schema buffer, the
    /// holds and the queued dead letters -- and release the bytes the memory
    /// guard tracked for them.
    fn purge_partition(
        &mut self,
        topic: &str,
        partition: i32,
        batches: &mut [FlushBatch],
        buffers: &mut BufferManager,
        pending: &mut PendingSchemaBuffer,
    ) -> Purged {
        let mut purged = Purged::default();
        for batch in batches.iter_mut() {
            batch.purge_partition(topic, partition, &mut purged);
        }
        for unparsed in [&mut self.received, &mut self.waiting] {
            unparsed.retain(|msg| {
                let ended = msg.partition == partition && &*msg.topic == topic;
                if ended {
                    purged.record(msg.offset, msg.admitted_bytes());
                }
                !ended
            });
        }
        buffers.purge_partition(topic, partition, &mut purged);
        pending.purge_partition(topic, partition, &mut purged);
        self.unsettled
            .purge_partition(topic, partition, &mut purged);
        purge_dead_letters(&mut self.dead_letters, topic, partition, &mut purged);
        self.ahead.forget(topic, partition);
        self.memory_guard.release(purged.bytes);
        purged
    }

    /// Hold dead letters for another attempt, tracking their bytes until they
    /// land.
    fn strand_dead_letters(&mut self, dead_letters: Vec<DeadLetter>) {
        self.memory_guard
            .add_bytes(super::unsettled::payload_bytes(&dead_letters));
        self.unsettled.hold_dead_letters(dead_letters);
    }

    /// Take everything held for another attempt, releasing the bytes its dead
    /// letters were tracked under.
    fn take_unsettled(&mut self) -> Held {
        let held = self.unsettled.take();
        self.memory_guard.release(held.dead_letter_bytes());
        held
    }

    /// Take everything held for another attempt, pointing each batch whose
    /// table `ClickHouse` has since confirmed absent at the default table,
    /// where new records for that table already go. A batch of dead letters
    /// stays for its own table, which only dead letters route to, until
    /// [`Self::retire_held_dead_letters`] drops it.
    fn take_unsettled_for(
        &mut self,
        absent: &super::types::AbsentTables,
        default_table: &str,
    ) -> Held {
        self.retire_held_dead_letters();
        let mut held = self.take_unsettled();
        if absent.is_empty() {
            return held;
        }
        for batch in &mut held.batches {
            if batch.table.as_str() == default_table
                || !absent.contains(&batch.table)
                || self.dlq_load.loads_into(&batch.table)
            {
                continue;
            }
            warn!(
                table = %batch.table,
                default_table,
                rows = batch.rows.len(),
                "Table of a held batch does not exist, re-routing the batch to the default table"
            );
            if let Some(ref m) = self.metrics {
                m.record_unknown_table_fallback_n(&batch.table, batch.rows.len() as u64);
            }
            batch.table = default_table.into();
        }
        held
    }

    /// Tables of held batches whose source a routing reload removed and which
    /// `ClickHouse` has not yet reported absent.
    ///
    /// Such a table is not expected to appear, so it is asked about at once.
    /// A "does not exist" answer marks it absent, and the next attempt takes
    /// the batch to the default table (#280). A table the live routing still
    /// names, or one routed from the payload, keeps waiting for its table.
    fn retired_held_tables(
        &self,
        absent: &super::types::AbsentTables,
        default_table: &str,
    ) -> Vec<String> {
        let mut tables: Vec<String> = self
            .unsettled
            .batch_tables()
            .filter(|table| {
                *table != default_table && absent.is_retired(table) && !absent.contains(table)
            })
            .map(str::to_string)
            .collect();
        tables.sort_unstable();
        tables.dedup();
        tables
    }

    /// Hand each table [`Self::retired_held_tables`] names to the resolver.
    fn recheck_retired_held(
        &self,
        absent: &super::types::AbsentTables,
        default_table: &str,
        resolve_tx: &mpsc::Sender<String>,
    ) {
        for table in self.retired_held_tables(absent, default_table) {
            debug!(table = %table, "Source of a held batch was removed, checking its table still exists");
            let _ = resolve_tx.try_send(table);
        }
    }

    /// Keep the commit below each rejected row with no bytes for the DLQ where
    /// Kafka re-delivers it, and count it lost where nothing does.
    fn hold_unplaceable(&mut self, table: &str, rows: &[&FailedRow], redelivers: bool) {
        if rows.is_empty() {
            return;
        }
        let reread: Vec<KafkaOffset> = if redelivers {
            rows.iter().filter_map(|row| row.offset.clone()).collect()
        } else {
            Vec::new()
        };
        if !reread.is_empty() {
            error!(
                table = %table,
                rows = reread.len(),
                "Rejected rows carry no payload to DLQ -- their offsets stay uncommitted until a restart re-reads them from Kafka"
            );
            self.unsettled.await_reread(&reread);
        }
        let lost = rows.len() - reread.len();
        if lost > 0 {
            error!(
                table = %table,
                rows = lost,
                "Rejected rows carry no payload to DLQ, and no upstream copy -- rows lost"
            );
            self.record_rows_lost(lost);
            crate::metrics::count_dead_letters_dropped(DROPPED_NO_PAYLOAD, lost as u64);
        }
        if self.holds_answers {
            self.settle_dropped(rows.iter().filter_map(|row| row.offset.clone()));
        }
    }

    /// Settle records dropped for good. A sender waiting on one is answered, and
    /// any other offset commits with the cycle's, or its partition's lag would
    /// never clear and each restart would read the record again.
    fn settle_dropped(&mut self, offsets: impl IntoIterator<Item = KafkaOffset>) {
        if self.holds_answers {
            for offset in offsets {
                self.acks
                    .settle(seq_of(offset.offset), DeliveryStatus::Dropped);
            }
        } else if !self.commits_at_receipt {
            for offset in offsets {
                self.ahead.place(&offset);
            }
        }
    }

    /// Whether a row the loader could not place comes back from its source:
    /// Kafka re-reads from an offset committed only after delivery.
    fn rereads(&self, transport: &TransportBackend) -> bool {
        transport.commits_offsets() && !self.commits_at_receipt
    }

    /// Settle one row of each record in `offsets` with `status`.
    fn settle_offsets(&mut self, offsets: &[KafkaOffset], status: DeliveryStatus) {
        if !self.holds_answers {
            return;
        }
        for offset in offsets {
            self.acks.settle(seq_of(offset.offset), status);
        }
    }

    /// Settle every row of a batch `ClickHouse` took, which is each row not in
    /// `failed`.
    fn settle_inserted(&mut self, offsets: &[KafkaOffset], failed: &[FailedRow]) {
        if !self.holds_answers {
            return;
        }
        let rejected: FxHashSet<usize> = failed.iter().map(|row| row.row_index).collect();
        for (index, offset) in offsets.iter().enumerate() {
            if !rejected.contains(&index) {
                self.acks
                    .settle(seq_of(offset.offset), DeliveryStatus::Delivered);
            }
        }
    }

    /// Drop dead letters no DLQ can take: counted lost and under `reason`, and
    /// settled as dropped, since a retry would fail the same way at every hop.
    fn drop_dead_letters(&mut self, dead_letters: &[DeadLetter], reason: &'static str) {
        self.record_rows_lost(dead_letters.iter().map(|letter| letter.records).sum());
        crate::metrics::count_dead_letters_dropped(reason, dead_letters.len() as u64);
        self.settle_dropped(placed_offsets(dead_letters));
    }

    /// Drop dead letters the DLQ's broker refused for their size once every
    /// delivery report was in, so no retry can land them.
    fn drop_broker_refused(&mut self, dropped: &[DeadLetter]) {
        warn!(
            rows = dropped.len(),
            "The DLQ's broker refused dead letters for their size -- dropped, counted in pipeline_dead_letters_dropped_total and dfe_loader_rows_lost_total"
        );
        log_dropped_sources(dropped);
        self.drop_dead_letters(dropped, DROPPED_TOO_LARGE);
    }

    /// Drop every dead letter read from a `dlq_load` topic, and return the rest.
    ///
    /// Dead-lettering one again would feed it back to the topic it was read
    /// from. Each is counted under `dlq_load` and its offset committed, and the
    /// record stays on its DLQ topic until retention.
    fn drop_loaded_dead_letters(&mut self, dead_letters: Vec<DeadLetter>) -> Vec<DeadLetter> {
        let dlq_load = &self.dlq_load;
        let (dropped, kept): (Vec<DeadLetter>, Vec<DeadLetter>) =
            dead_letters.into_iter().partition(|entry| {
                entry
                    .source
                    .as_ref()
                    .and_then(|source| source.topic.as_deref())
                    .is_some_and(|topic| dlq_load.loads(topic))
            });
        if dropped.is_empty() {
            return kept;
        }
        static LOADED_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        if scalo::logger::log_debounced(&LOADED_TS, 60_000) {
            error!(
                rows = dropped.len(),
                reason = %dropped[0].reason,
                "Dead letters read from a DLQ topic did not load -- dropped, never dead-lettered again, counted in pipeline_dead_letters_dropped_total (max 1 per 60s)"
            );
        }
        self.drop_dead_letters(&dropped, DROPPED_DLQ_LOAD);
        kept
    }

    /// Drop every batch held for the `dlq_load` table once `ClickHouse` has
    /// answered for `schema.pending_max_age_secs` that the table is missing, as
    /// a dead letter waiting for its schema is. An outage never ages one.
    ///
    /// Each row is counted under `dlq_load` and its offset committed, and the
    /// record stays on its DLQ topic until retention.
    fn retire_held_dead_letters(&mut self) {
        let max_age = Duration::from_secs(self.config.schema.pending_max_age_secs);
        let dlq_load = &self.dlq_load;
        let expired = self
            .unsettled
            .take_missing_past(max_age, |table| dlq_load.loads_into(table));
        for batch in expired {
            let rows = batch.rows.len();
            static HELD_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            if scalo::logger::log_debounced(&HELD_TS, 60_000) {
                error!(
                    table = %batch.table,
                    rows,
                    max_age_secs = max_age.as_secs(),
                    "Dead letters held for a missing dlq table past the pending-schema age cap -- dropped, never dead-lettered again, counted in pipeline_dead_letters_dropped_total (max 1 per 60s)"
                );
            }
            self.memory_guard.release(batch.reserved_bytes());
            self.record_rows_lost(rows);
            crate::metrics::count_dead_letters_dropped(DROPPED_DLQ_LOAD, rows as u64);
            self.settle_dropped(batch.offsets);
        }
    }

    /// Drop every dead letter no backend of `dlq` can ever hold, and return
    /// the rest.
    fn drop_refused(&mut self, dlq: &Dlq, dead_letters: Vec<DeadLetter>) -> Vec<DeadLetter> {
        let mut kept = Vec::with_capacity(dead_letters.len());
        let mut refused: Vec<(DeadLetter, DeadLetterReason)> = Vec::new();
        for DeadLetter {
            entry,
            token,
            records,
        } in dead_letters
        {
            let mut letter = DeadLetter::new(dlq.cap(entry), token);
            letter.records = records;
            match dlq.refusal(&letter) {
                Some(reason) => refused.push((letter, reason)),
                None => kept.push(letter),
            }
        }
        if refused.is_empty() {
            return kept;
        }
        static REFUSED_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        if scalo::logger::log_debounced(&REFUSED_TS, 60_000) {
            error!(
                rows = refused.len(),
                reason = %refused[0].1,
                "No DLQ backend can hold these rows -- dropped, counted in pipeline_dead_letters_dropped_total and dfe_loader_rows_lost_total (max 1 per 60s)"
            );
        }
        for (entry, reason) in refused {
            log_dropped_sources(std::slice::from_ref(&entry));
            self.drop_dead_letters(std::slice::from_ref(&entry), reason.as_str());
        }
        kept
    }

    /// Count dead letters the DLQ proved written.
    fn count_placed(&mut self, dead_letters: &[DeadLetter]) {
        self.stats.messages_dlq += dead_letters.len() as u64;
        if let Some(ref m) = self.metrics {
            for _ in dead_letters {
                m.record_dlq();
            }
        }
    }

    /// Settle the row each dead letter came from with `status`.
    fn settle_dead_letters_as(&mut self, dead_letters: &[DeadLetter], status: DeliveryStatus) {
        for entry in dead_letters {
            if let Some(offset) = entry.source.as_ref().and_then(|s| s.offset) {
                self.acks.settle(seq_of(offset), status);
            }
        }
    }

    /// Write dead letters a sender waits on, retrying a refused write: they
    /// release `Rejected` once the DLQ proves them written. Only a closed DLQ,
    /// `expiry` or shutdown releases them `Errored`, so their senders retry.
    async fn place_held(
        &mut self,
        dlq: &Arc<Dlq>,
        dead_letters: Vec<DeadLetter>,
        expiry: tokio::time::Instant,
    ) {
        match place_dead_letters(dlq, &dead_letters, expiry, &self.shutdown).await {
            Placement::Written => {
                self.count_placed(&dead_letters);
                self.settle_dead_letters_as(&dead_letters, DeliveryStatus::Rejected);
            }
            Placement::Refused { dropped, placed } => {
                self.drop_broker_refused(&dropped);
                self.count_placed(&placed);
                self.settle_dead_letters_as(&placed, DeliveryStatus::Rejected);
            }
            Placement::Closed => {
                warn!(
                    rows = dead_letters.len(),
                    "The DLQ has shut down, answering the senders of rows only it can take to retry"
                );
                self.settle_dead_letters_as(&dead_letters, DeliveryStatus::Errored);
            }
            Placement::GaveUp(reason) => {
                warn!(
                    rows = dead_letters.len(),
                    error = %reason,
                    "DLQ did not take rows only it can hold, answering their senders to retry"
                );
                self.settle_dead_letters_as(&dead_letters, DeliveryStatus::Errored);
            }
        }
    }

    /// Retire messages whose schema never arrived: to the DLQ, or, where the
    /// sender still holds each one, back to the sender to retry.
    fn retire_pending(&mut self, messages: Vec<(crate::kafka::KafkaMessage, ExpireReason)>) {
        if messages.is_empty() {
            return;
        }
        if !self.holds_answers {
            warn!(count = messages.len(), "Pending-schema messages to DLQ");
            let mut causes = super::coordinator::DlqCauses::default();
            let dead_letters = messages
                .into_iter()
                .map(|(msg, reason)| {
                    expire_pending(&self.memory_guard, &self.metrics, msg, &reason, &mut causes)
                })
                .collect();
            causes.log();
            self.queue_dead_letters(dead_letters);
            return;
        }
        warn!(
            count = messages.len(),
            "Pending-schema messages still without a schema, answering their senders to retry"
        );
        for (msg, _) in messages {
            if let Some(ref m) = self.metrics {
                m.record_pending_schema_expired();
            }
            self.memory_guard.release(msg.admitted_bytes());
            self.acks
                .settle(seq_of(msg.offset), DeliveryStatus::Errored);
        }
    }

    /// Answer every sender whose records have all settled.
    async fn release_settled(&mut self, transport: &TransportBackend) {
        for (status, seqs) in self.acks.take_settled() {
            transport.release(&seqs, status).await;
        }
    }

    /// Count rows lost for good.
    fn record_rows_lost(&self, rows: usize) {
        if let Some(ref m) = self.metrics {
            m.record_rows_lost(rows as u64);
        }
    }

    /// Get current statistics
    pub fn stats(&self) -> &PipelineStats {
        &self.stats
    }
}

impl Default for Orchestrator {
    fn default() -> Self {
        Self::new(Config::default())
    }
}

/// Build a `MemoryGuardConfig` from the loader's `MemoryConfig`.
///
/// Maps dfe-loader config fields to the scalo `MemoryGuardConfig`.
/// Falls back to `DFE_LOADER_MEMORY_*` env vars when config values are default.
fn memory_guard_config(config: &Config) -> MemoryGuardConfig {
    let mem = &config.memory;
    if mem.limit_bytes > 0 || (mem.pressure_threshold - 0.8).abs() > f64::EPSILON {
        // Explicit config — use directly
        MemoryGuardConfig {
            limit_bytes: mem.limit_bytes as u64,
            pressure_threshold: mem.pressure_threshold,
            ..MemoryGuardConfig::default()
        }
    } else {
        // Default config — let env vars override (K8s ConfigMap pattern)
        MemoryGuardConfig::from_env("DFE_LOADER")
    }
}

/// Log warnings for config fields that changed but require a pod restart.
///
/// These fields are bound to connections or state created at startup. Changing
/// them via hot-reload has no effect — the old values remain active until the
/// pod is restarted. Each `Config` field in `config/loader.rs` says which it is.
fn warn_restart_required(old: &Config, new: &Config) {
    if old.transport != new.transport {
        warn!("transport changed — requires restart to take effect");
    }
    if old.kafka != new.kafka {
        warn!("kafka config changed — requires restart to take effect");
    }
    if old.grpc != new.grpc {
        warn!("grpc config changed — requires restart to take effect");
    }
    if old.clickhouse != new.clickhouse {
        warn!("clickhouse config changed — requires restart to take effect");
    }
    if old.payload != new.payload {
        warn!("payload config changed — requires restart to take effect");
    }
    if old.metrics != new.metrics {
        warn!("metrics config changed — requires restart to take effect");
    }
    if old.logging != new.logging {
        warn!("logging config changed — requires restart to take effect");
    }
    if old.scaling != new.scaling {
        warn!("scaling config changed — requires restart to take effect");
    }
    if old.hot_reload != new.hot_reload {
        warn!("hot_reload config changed — requires restart to take effect");
    }
    if old.schema != new.schema {
        warn!("schema config changed — requires restart to take effect");
    }
    if old.geoip != new.geoip {
        warn!("geoip config changed — requires restart to take effect");
    }
    if old.computed_columns != new.computed_columns {
        warn!("computed_columns config changed — requires restart to take effect");
    }
    if old.column_directives != new.column_directives {
        warn!("column_directives config changed — requires restart to take effect");
    }
    // `routing` is a hot path, so an edit here doesn't roll the pods.
    if old.routing.dlq != new.routing.dlq {
        warn!("routing.dlq config changed -- requires restart to take effect");
    }
    if old.dlq_load != new.dlq_load {
        warn!("dlq_load config changed -- requires restart to take effect");
    }
    if old.field_mapping != new.field_mapping {
        warn!("field_mapping config changed -- requires restart to take effect");
    }
    if old.enrichment != new.enrichment {
        warn!("enrichment config changed -- requires restart to take effect");
    }
    if old.memory != new.memory {
        warn!("memory config changed -- requires restart to take effect");
    }
}

/// Report from `pre_warm_with_retry`.
#[derive(Debug, Default)]
pub(crate) struct PreWarmReport {
    pub succeeded: Vec<String>,
    pub failed: Vec<String>,
    pub rounds: usize,
}

/// The tables a routing reload resolves again.
///
/// The reload names the tables the routing now expects to exist, so a mark
/// recording one as absent is dropped: the table may have been created since.
/// What is left absent after that is re-resolved on the short live schedule.
fn tables_to_warm(
    routing: &crate::config::RoutingConfig,
    absent_tables: &mut super::types::AbsentTables,
    schema_cache: &SchemaCache,
) -> Vec<String> {
    let named = collect_pre_warm_tables(routing);
    absent_tables.set_live(named.iter().cloned());
    named
        .into_iter()
        .filter(|table| schema_cache.needs_refresh(table) && !absent_tables.contains(table))
        .collect()
}

/// Drop the cached schema of each table whose schema version `new` moves from
/// `old`, in every database the routing writes to, and return those tables.
///
/// The insert encoder reads the table again before its next insert, and the
/// reload reads its columns instead of waiting out the cache TTL.
fn forget_moved_schemas(
    old: &crate::config::RoutingConfig,
    new: &crate::config::RoutingConfig,
    inserter: &Inserter,
) -> FxHashSet<String> {
    let databases: std::collections::BTreeSet<&str> = std::iter::once(new.default_db.as_str())
        .chain(
            new.org_routes
                .iter()
                .map(crate::config::OrgRoute::effective_database),
        )
        .collect();
    let mut moved = FxHashSet::default();
    for (table, version) in new.table_schema_versions.iter().flatten() {
        if schema_version(old, table) == Some(version) {
            continue;
        }
        info!(
            table = %table,
            version = %version,
            "Table schema version changed, re-reading its columns"
        );
        for db in &databases {
            inserter.forget_schema(&format!("{db}.{table}"));
        }
        moved.insert(table.clone());
    }
    moved
}

/// The version `routing` gives `table`, where it gives one.
fn schema_version<'a>(
    routing: &'a crate::config::RoutingConfig,
    table: &str,
) -> Option<&'a String> {
    routing.table_schema_versions.as_ref()?.get(table)
}

/// The listed tables, qualified with `routing.default_db`, that `wanted` picks
/// by bare and qualified name: none for a config written by hand.
///
/// An org database is left to the read its first record asks for, since the
/// deploy that listed a table created it in `default_db` only.
fn listed_to_read(
    routing: &crate::config::RoutingConfig,
    wanted: impl Fn(&str, &str) -> bool,
) -> Vec<String> {
    if routing.table_schema_versions.is_none() {
        return Vec::new();
    }
    let db = routing.default_db.as_str();
    let mut tables: Vec<String> = routing
        .listed_tables()
        .filter_map(|table| {
            let qualified = format!("{db}.{table}");
            wanted(table, &qualified).then_some(qualified)
        })
        .collect();
    tables.sort_unstable();
    tables.dedup();
    tables
}

/// The listed tables a reload reads: each whose version `moved`, and each with
/// no fresh schema in `cache`.
fn listed_to_reread(
    routing: &crate::config::RoutingConfig,
    moved: &FxHashSet<String>,
    cache: &SchemaCache,
) -> Vec<String> {
    listed_to_read(routing, |table, qualified| {
        moved.contains(table) || cache.needs_refresh(qualified)
    })
}

/// `tables` without each one `read` already holds an answer for.
fn not_read(mut tables: Vec<String>, read: &VecDeque<TableResolutionResult>) -> Vec<String> {
    let read: FxHashSet<&str> = read.iter().map(|result| result.table.as_str()).collect();
    tables.retain(|table| !read.contains(table.as_str()));
    tables
}

/// How far back the `errors` and `insert_latency` scaling signals look, on top of
/// the flush age. Several KEDA polls long, so one poll that misses a failure
/// doesn't hide it.
const SIGNAL_WINDOW: Duration = Duration::from_mins(1);

/// How long the start, or a reload, waits on the listed tables' columns before
/// receiving without them.
const LISTED_READ_WAIT: Duration = Duration::from_secs(5);

/// The resolution of each of `tables` `ClickHouse` holds, read in two queries.
///
/// The event loop applies them ahead of the next receive. A table with no
/// answer here is read when a record first names it, so a `ClickHouse` that
/// cannot answer changes nothing else.
async fn read_listed(
    client: &ClickHouseQueryClient,
    tables: Vec<String>,
    shutdown: &CancellationToken,
) -> Vec<TableResolutionResult> {
    if tables.is_empty() {
        return Vec::new();
    }
    let read = tokio::select! {
        biased;
        () = shutdown.cancelled() => return Vec::new(),
        read = tokio::time::timeout(LISTED_READ_WAIT, client.fetch_table_schemas(&tables)) => read,
    };
    match read {
        Ok(Ok(schemas)) => {
            info!(
                listed = tables.len(),
                read = schemas.len(),
                "Read the listed tables' columns"
            );
            schemas.into_iter().map(listed_resolution).collect()
        }
        Ok(Err(e)) => {
            warn!(error = %e, "Could not read the listed tables' columns, reading each as records arrive");
            Vec::new()
        }
        Err(_) => {
            warn!(
                waited = ?LISTED_READ_WAIT,
                "No answer for the listed tables' columns in time, reading each as records arrive"
            );
            Vec::new()
        }
    }
}

/// `schema` as the resolution a single table's read gives, column directives
/// included.
fn listed_resolution(schema: crate::clickhouse::TableSchema) -> TableResolutionResult {
    TableResolutionResult {
        table: format!("{}.{}", schema.database, schema.table),
        comment: Some(schema.comment.clone()),
        column_directives: Some(column_directives(schema.column_comments())),
        schema: SchemaResolution::Resolved(schema),
    }
}

/// The next resolution to apply: a listed table's first, else the next read
/// from `ClickHouse`. Cancel-safe, as `recv` is.
async fn next_resolution(
    configured: &mut VecDeque<TableResolutionResult>,
    reads: &mut mpsc::Receiver<TableResolutionResult>,
) -> Option<TableResolutionResult> {
    if let Some(result) = configured.pop_front() {
        return Some(result);
    }
    reads.recv().await
}

/// Collect the config-known tables to pre-warm (default table +
/// source_to_table targets), deduplicated.
fn collect_pre_warm_tables(routing: &crate::config::RoutingConfig) -> Vec<String> {
    let default_db = &routing.default_db;
    let mut tables: Vec<String> = vec![format!("{default_db}.{}", routing.default_table)];
    for table in routing.source_to_table.values() {
        tables.push(format!("{default_db}.{table}"));
    }
    tables.sort();
    tables.dedup();
    tables
}

/// First wait between pre-warm rounds.
const PRE_WARM_RETRY_BASE: Duration = Duration::from_millis(500);

/// Longest wait between pre-warm rounds.
const PRE_WARM_RETRY_MAX: Duration = Duration::from_secs(8);

/// Bounded-backoff retry over still-failing tables.
///
/// `warm` is invoked per round with the tables still needing a schema and
/// returns per-table success. Backoff between rounds: 500 ms doubling to 8 s,
/// +/-20%. Selects on `shutdown` so it never delays process exit.
/// A `budget` of 0 means a single attempt with no retry.
pub(crate) async fn pre_warm_with_retry<F, Fut>(
    mut warm: F,
    initial_tables: Vec<String>,
    budget: Duration,
    shutdown: &tokio_util::sync::CancellationToken,
) -> PreWarmReport
where
    F: FnMut(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = Vec<(String, bool)>>,
{
    use std::time::Instant;

    let deadline = Instant::now() + budget;
    let mut report = PreWarmReport::default();
    let mut to_warm = initial_tables;
    let mut waits = scalo::backoff::Backoff::new(PRE_WARM_RETRY_BASE, PRE_WARM_RETRY_MAX).delays();

    loop {
        if shutdown.is_cancelled() {
            report.failed.extend(to_warm);
            return report;
        }
        report.rounds += 1;
        let results = warm(to_warm.clone()).await;

        let mut still_failing = Vec::new();
        for (table, ok) in results {
            if ok {
                if !report.succeeded.contains(&table) {
                    report.succeeded.push(table);
                }
            } else {
                still_failing.push(table);
            }
        }

        if still_failing.is_empty() {
            return report;
        }
        if Instant::now() >= deadline {
            report.failed = still_failing;
            return report;
        }

        // `delays()` is endless, so the fallback never runs.
        let wait = waits.next().unwrap_or(PRE_WARM_RETRY_MAX);
        tokio::select! {
            biased;
            () = shutdown.cancelled() => {
                report.failed = still_failing;
                return report;
            }
            () = tokio::time::sleep(wait) => {}
        }
        to_warm = still_failing;
    }
}

/// Schema resolutions run at once. Each is a query on `system.columns` and one
/// on `system.tables`, so a burst of new tables against a slow ClickHouse would
/// otherwise pile up queries and memory without limit.
const MAX_CONCURRENT_RESOLUTIONS: usize = 8;

/// Resolve each table `requests` names, at most `limit` at a time, sending
/// each result on `results`. A table already being resolved is not resolved
/// twice: the result on its way answers the repeat request too.
async fn run_resolver<F, Fut>(
    resolve: F,
    mut requests: mpsc::Receiver<String>,
    results: mpsc::Sender<TableResolutionResult>,
    shutdown: CancellationToken,
    limit: usize,
) where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = TableResolutionResult> + Send + 'static,
{
    let permits = Arc::new(tokio::sync::Semaphore::new(limit));
    let in_flight: Arc<parking_lot::Mutex<FxHashSet<String>>> = Arc::default();
    loop {
        let table = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            table = requests.recv() => match table {
                Some(table) => table,
                None => break,
            },
        };
        if !in_flight.lock().insert(table.clone()) {
            continue;
        }
        let permit = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            permit = Arc::clone(&permits).acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => break,
            },
        };
        let work = resolve(table.clone());
        let results = results.clone();
        let in_flight = Arc::clone(&in_flight);
        tokio::spawn(async move {
            let result = work.await;
            in_flight.lock().remove(&table);
            drop(permit);
            let _ = results.send(result).await;
        });
    }
}

/// Fetch `table`'s schema, table COMMENT and column directives, with the read
/// error behind an `Unavailable` answer so the caller can name it.
async fn resolve_table(
    client: &ClickHouseQueryClient,
    table: String,
) -> (TableResolutionResult, Option<ClickHouseError>) {
    // Keep the reason: the event loop can only fall back to the default table
    // safely if it can tell an absent table from an unreachable ClickHouse.
    let (result, fault) = match client.fetch_table_schema(&table).await {
        Ok(schema) => (listed_resolution(schema), None),
        // A failed read changes nothing, so no comment and no directive is given.
        Err(e) => {
            let absent = matches!(e, ClickHouseError::TableNotFound(_));
            let result = TableResolutionResult {
                comment: absent.then(String::new),
                column_directives: absent.then(Default::default),
                schema: if absent {
                    SchemaResolution::TableNotFound
                } else {
                    SchemaResolution::Unavailable
                },
                table: table.clone(),
            };
            (result, (!absent).then_some(e))
        }
    };
    // DDL cannot be refused at startup the way the config's coerce directive is.
    for (column, _) in result
        .column_directives
        .iter()
        .flatten()
        .filter(|(_, directives)| directives.coerce.is_some())
    {
        warn!(
            table = %result.table,
            column = %column,
            "The @coerce directive reaches no encoder -- the dynamic insert applies fixed coercion rules"
        );
    }
    (result, fault)
}

/// The directives the column COMMENTs declare.
fn column_directives(
    comments: rustc_hash::FxHashMap<String, String>,
) -> rustc_hash::FxHashMap<String, crate::column_meta::ColumnDirectives> {
    comments
        .into_iter()
        .map(|(col, comment)| (col, parse_directives(&comment)))
        .collect()
}

/// Apply a resolution's column directives to the directive and computed-column
/// caches. A table that does not exist keeps no entry in either, so arbitrary
/// `_source` values cannot grow them, and a read that failed changes nothing.
fn apply_directives(
    col_meta: &crate::column_meta::ColumnMetaCache,
    computed: &mut crate::transform::computed::ComputedColumnCache,
    table: &str,
    directives: Option<rustc_hash::FxHashMap<String, crate::column_meta::ColumnDirectives>>,
    schema: &SchemaResolution,
) {
    match (schema, directives) {
        (SchemaResolution::TableNotFound, _) => {
            col_meta.forget(table);
            computed.forget(table);
        }
        (_, Some(directives)) => {
            col_meta.apply_ddl(table, directives);
            // Computed columns read their CEL expressions from it.
            computed.build_and_cache(table, col_meta);
        }
        (_, None) => {}
    }
}

/// Resolve the tables the config names, retrying a failed fetch within
/// `budget`, and hand every answer to the event loop on `results`.
///
/// Runs beside the event loop, which applies each answer as it does any
/// resolution, so no record waits on it.
async fn pre_warm_schemas(
    client: Arc<ClickHouseQueryClient>,
    tables: Vec<String>,
    default_table: String,
    budget: Duration,
    results: mpsc::Sender<TableResolutionResult>,
    shutdown: CancellationToken,
    metrics: Option<Metrics>,
) {
    let report = {
        let client = client.as_ref();
        let results = &results;
        let default_table = default_table.as_str();
        pre_warm_with_retry(
            move |t| warm_tables_once(t, client, results, default_table),
            tables,
            budget,
            &shutdown,
        )
        .await
    };
    info!(
        resolved = report.succeeded.len(),
        failed = report.failed.len(),
        rounds = report.rounds,
        "Schema cache pre-warm complete"
    );
    if !report.failed.is_empty() {
        warn!(
            tables = ?report.failed,
            "Pre-warm gave up on some tables, each is resolved again when a record needs it"
        );
    }
    if let Some(ref m) = metrics {
        m.update_schema_prewarm_failed_tables(report.failed.len());
        // Rounds beyond the first are retries.
        for _ in 1..report.rounds {
            m.record_schema_prewarm_retry();
        }
    }
}

/// Whether a pre-warm answer goes to the event loop. An absent source table is
/// held back, because the engine writes a source's routing and creates its
/// table together, and an absence recorded in that gap sends the source's rows
/// to the default table until the next live recheck. Its first batch
/// resolves it instead. The default table is never recorded absent, so its
/// answer goes through and a missing one is warned about at once.
fn pre_warm_forwards(table: &str, schema: &SchemaResolution, default_table: &str) -> bool {
    table == default_table || !matches!(schema, SchemaResolution::TableNotFound)
}

/// One pre-warm round: resolve each of `tables` and send every answer
/// [`pre_warm_forwards`] passes to `results`. A table `ClickHouse` answered
/// for is done, absent included, and only a failed fetch is tried again.
///
/// The references come from the caller's scope, not a closure environment,
/// which keeps `pre_warm_with_retry`'s closure bound satisfiable.
async fn warm_tables_once(
    tables: Vec<String>,
    client: &ClickHouseQueryClient,
    results: &mpsc::Sender<TableResolutionResult>,
    default_table: &str,
) -> Vec<(String, bool)> {
    use futures::StreamExt as _;

    // Each resolution is a query against ClickHouse, so a long table list is not sent at once.
    let resolved: Vec<_> = futures::stream::iter(tables)
        .map(|table| resolve_table(client, table))
        .buffered(MAX_CONCURRENT_RESOLUTIONS)
        .collect()
        .await;
    let mut out = Vec::with_capacity(resolved.len());
    for (result, fault) in resolved {
        let table = result.table.clone();
        if let Some(e) = &fault {
            // Name the fault: a swallowed fetch error here once hid a
            // wrong-protocol config behind a bare failed-count (#115).
            warn!(table = %table, error = %e, "Schema pre-warm fetch failed");
        }
        if pre_warm_forwards(&table, &result.schema, default_table) {
            // A closed channel means the event loop has stopped, and the task is aborted with it.
            let _ = results.send(result).await;
        } else {
            debug!(table = %table, "Pre-warm found no table yet, its first batch resolves it");
        }
        out.push((table, fault.is_none()));
    }
    out
}

/// The inserter the pipeline runs, with every setting that reaches it applied.
fn build_inserter(
    config: &Config,
    http_client: Arc<ClickHouseQueryClient>,
    ch_client: crate::clickhouse::ChClient,
) -> Inserter {
    let ch_config: crate::clickhouse::ClickHouseConfig = (&config.clickhouse).into();
    Inserter::new(http_client, ch_client, InserterConfig::default())
        .with_timeouts(ch_config.timeouts())
        .with_insert_format(config.clickhouse.insert_format)
        .with_refresh_on_error(config.schema.refresh_on_error)
        .with_schema_ttl(Duration::from_secs(config.schema.cache_ttl_secs))
}

/// Record `ClickHouse`'s answer that `table` does not exist.
///
/// Its cached schema is dropped too: the background refresh re-requests every
/// cached table, so a dropped one would be queried every interval for the life
/// of the process. The absent-table TTL is what re-checks it instead.
fn record_table_absent(
    absent: &mut super::types::AbsentTables,
    schema_cache: &SchemaCache,
    table: &str,
    now: std::time::Instant,
) -> super::types::AbsentOutcome {
    schema_cache.invalidate(table);
    absent.insert(table, now)
}

/// Interval between resolution re-requests for tables still stuck in the
/// pending-schema buffer (e.g. resolution failed due to a transient CH outage).
const PENDING_REREQUEST_INTERVAL: Duration = Duration::from_secs(2);

/// How long a "table does not exist" answer is trusted before the destination
/// is resolved again. Bounds how long a source keeps landing in the default
/// table after its own table is created.
const ABSENT_TABLE_TTL: Duration = Duration::from_secs(60);

/// First wait before a table the live routing names is resolved again after
/// `ClickHouse` said it does not exist. The engine pushes routing when a source
/// is created and deploys the table a couple of seconds later.
const LIVE_ABSENT_RECHECK_FIRST: Duration = Duration::from_secs(1);

/// The wait doubles from [`LIVE_ABSENT_RECHECK_FIRST`] up to this, so a routed
/// table that never appears costs one lookup per interval, not one per batch.
const LIVE_ABSENT_RECHECK_CAP: Duration = Duration::from_secs(30);

/// Upper bound on tables tracked as absent. The routed table name comes from a
/// payload field, held to the deployed tables only in a config with
/// `routing.table_schema_versions`, so this is what stops untrusted input growing both
/// the set and the per-table metric label set.
const ABSENT_TABLE_CAPACITY: usize = 1024;

/// Total budget for handing a whole flush CYCLE's dead letters to the DLQ,
/// retries and its confirmation that they were written included.
///
/// Backpressure is the point, but the `select!` loop is blocked meanwhile.
/// scalo documents that backing off `recv` past `max.poll.interval.ms` (default
/// 300s) evicts the pod from the consumer group, which costs far more than the
/// rows it was waiting on -- a refused row is held and offered again.
const DLQ_ROUTE_DEADLINE: Duration = Duration::from_secs(30);

/// How long a Kafka commit scalo gave up on is sent again. scalo itself retries
/// a transient refusal for its own window, 60 s at most, inside one attempt.
const COMMIT_RETRY_WINDOW: Duration = Duration::from_secs(2);

/// First and longest wait between two attempts at a rejected Kafka commit.
const COMMIT_RETRY_BASE: Duration = Duration::from_millis(50);
const COMMIT_RETRY_MAX: Duration = Duration::from_millis(500);

/// How long a row whose sender waits on it sits in a buffer before it flushes.
const EARLY_FLUSH_AGE: Duration = Duration::from_millis(200);

/// Time a DLQ retry holding the loop leaves before a sender's hold deadline:
/// enough for a Push queued behind it to be received, flushed at
/// [`EARLY_FLUSH_AGE`] and inserted before its own hold runs out.
const HOLD_ANSWER_MARGIN: Duration = Duration::from_secs(1);

/// `reason` for rows dropped with no working DLQ, as scalo's pipeline names a
/// dead letter it drops for want of one.
const DROPPED_NO_DLQ: &str = "dead_letter";

/// `reason` for rejected rows with no payload bytes for the DLQ.
const DROPPED_NO_PAYLOAD: &str = "no_payload";

/// `reason` for dead letters read from a `dlq_load` topic that failed to load.
const DROPPED_DLQ_LOAD: &str = "dlq_load";

/// The `pipeline_dead_letters_dropped_total` reason for a dead letter the DLQ's
/// broker refused for its size, as scalo's pipeline labels it.
const DROPPED_TOO_LARGE: &str = "too_large";

/// The record sequence number a gRPC offset carries: the adapter stores each
/// token's `seq` as the message offset.
fn seq_of(offset: i64) -> u64 {
    offset as u64
}

/// The bytes the memory guard counts for `messages`.
fn admitted_bytes(messages: &[crate::kafka::KafkaMessage]) -> u64 {
    messages
        .iter()
        .map(crate::kafka::KafkaMessage::admitted_bytes)
        .sum()
}

/// The offsets of `messages`, for a commit at receipt.
fn received_offsets<'a>(
    messages: impl Iterator<Item = &'a crate::kafka::KafkaMessage>,
) -> Vec<KafkaOffset> {
    messages
        .map(crate::kafka::KafkaMessage::kafka_offset)
        .collect()
}

/// Offsets whose only copy is in memory: records waiting to be parsed, rows in
/// a buffer not yet flushed, and messages waiting on their table schema. A
/// Kafka commit must stop below each.
fn unplaced_offsets<'a>(
    unparsed: impl Iterator<Item = &'a crate::kafka::KafkaMessage>,
    buffers: &BufferManager,
    pending: &super::pending_schema::PendingSchemaBuffer,
) -> Vec<KafkaOffset> {
    let mut offsets = buffers.lowest_pending_offsets();
    offsets.extend(pending.lowest_offsets());
    offsets.extend(unparsed.map(crate::kafka::KafkaMessage::kafka_offset));
    offsets
}

/// The scalo DLQ config, and the Kafka client config its Kafka backend is
/// built on.
///
/// The gRPC transport has no broker, so its DLQ gets no Kafka backend and no
/// Kafka client config: dead letters go to the file backend. A Kafka backend
/// there queues every entry for a broker the tier does not run, and scalo's
/// cascade never hands a queued entry on to the file backend.
fn dlq_backends(config: &Config) -> (scalo::dlq::DlqConfig, Option<scalo::transport::KafkaConfig>) {
    let mut dlq = config.routing.dlq.to_scalo_config();
    if config.is_direct() {
        dlq.kafka.enabled = false;
        return (dlq, None);
    }
    // The DLQ producer subscribes to nothing.
    let kafka = TransportAdapter::convert_config(&config.kafka, &config.routing, &[]);
    (dlq, Some(kafka))
}

/// The bytes a dead letter takes beside its payload and copied header: its
/// reason, the longest topic name Kafka allows and the record's framing.
const DEAD_LETTER_ENVELOPE: usize = 1_024;

/// The most bytes of a message one dead-lettered part may hold, so the DLQ
/// `config` builds writes it whole: half its payload cap, or half of what
/// `message.max.bytes` leaves where that is less. Header values can be copied
/// beside a payload, which at most doubles it.
fn dlq_part_bytes(config: &Config) -> usize {
    let (dlq, kafka) = dlq_backends(config);
    let payload = dlq
        .max_payload_bytes
        .unwrap_or(scalo::dlq::DEFAULT_MAX_PAYLOAD_BYTES);
    let message = kafka
        .filter(|_| dlq.kafka.enabled)
        .and_then(|kafka| {
            kafka
                .librdkafka_overrides
                .get("message.max.bytes")?
                .parse::<usize>()
                .ok()
        })
        .map_or(usize::MAX, |max| max.saturating_sub(DEAD_LETTER_ENVELOPE));
    (payload.min(message) / 2).max(1)
}

/// Start the DLQ the config asks for, or `None` when it is disabled.
///
/// # Errors
///
/// [`crate::Error::Config`] when files are its only backend and the file can't
/// be opened, since every dead letter would be lost.
fn spawn_dlq(config: &Config) -> Result<Option<Arc<Dlq>>> {
    let (dlq_config, kafka) = dlq_backends(config);
    if !dlq_config.enabled {
        warn!(
            "DLQ disabled by config -- every row only a DLQ can take, permanently rejected rows \
             included, is lost and counted in dfe_loader_rows_lost_total"
        );
        return Ok(None);
    }
    // Not the shutdown token: the final flush and the pending-schema drain
    // still reach the DLQ after shutdown is signalled.
    let dlq = Dlq::spawn(
        &dlq_config,
        "loader",
        kafka.as_ref(),
        CancellationToken::new(),
    )
    .map_err(|e| crate::Error::Config(format!("the DLQ can't start: {e}")))?;
    info!(
        mode = ?dlq_config.mode,
        kafka_backend = dlq_config.kafka.enabled,
        file_backend = dlq_config.file.enabled,
        "DLQ enabled"
    );
    Ok(Some(Arc::new(dlq)))
}

/// Say at startup what a missing DLQ costs.
fn report_dlq_unavailable(cause: &str) {
    error!(
        cause,
        "No working DLQ -- every row only a DLQ can take, permanently rejected rows included, is \
         lost and counted in dfe_loader_rows_lost_total"
    );
}

/// Log a full pending-schema buffer stopping intake, and intake resuming.
///
/// The stop is debounced and the resume follows only a logged stop, so the
/// two lines always pair.
fn log_schema_pause_edge(
    logged: &mut bool,
    full: bool,
    pending: &super::pending_schema::PendingSchemaBuffer,
) {
    static PAUSE_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    if full && !*logged && scalo::logger::log_debounced(&PAUSE_TS, 60_000) {
        warn!(
            tables = ?pending.deepest_tables(SCHEMA_PAUSE_TABLES_LOGGED),
            pending = pending.len(),
            "Pending-schema buffer is full -- intake stopped until these tables' schemas resolve: \
             Kafka partitions pause, gRPC senders get RESOURCE_EXHAUSTED (max 1 per 60s)"
        );
        *logged = true;
    } else if !full && *logged {
        info!(
            pending = pending.len(),
            "Pending-schema buffer has room again -- intake resumed"
        );
        *logged = false;
    }
}

/// Tables a full pending-schema buffer names when it stops intake.
const SCHEMA_PAUSE_TABLES_LOGGED: usize = 5;

/// Commit `offsets`, trying again for [`COMMIT_RETRY_WINDOW`] because scalo
/// hands back a commit sent under a generation the group has left, and dropping
/// one for written rows lets the partition's next owner write them again.
async fn commit_with_retry(transport: &TransportBackend, offsets: &[KafkaOffset]) -> Result<()> {
    let give_up = tokio::time::Instant::now() + COMMIT_RETRY_WINDOW;
    let mut waits = scalo::backoff::Backoff::new(COMMIT_RETRY_BASE, COMMIT_RETRY_MAX).delays();
    loop {
        let Err(error) = transport.commit(offsets).await else {
            return Ok(());
        };
        let wait = waits.next().unwrap_or(COMMIT_RETRY_MAX);
        if tokio::time::Instant::now() + wait >= give_up {
            return Err(error);
        }
        warn!(%error, "Kafka commit failed, trying again");
        tokio::time::sleep(wait).await;
    }
}

/// Commit a batch's Kafka offsets, `false` when the broker did not take them.
async fn commit_offsets(
    transport: &TransportBackend,
    metrics: &Option<Metrics>,
    offsets: &[KafkaOffset],
) -> bool {
    if offsets.is_empty() {
        return true;
    }
    match commit_with_retry(transport, offsets).await {
        Ok(()) => {
            // gRPC has no broker-side offsets, so its no-op commit must not tick
            // a kafka-named counter on a broker-less deployment (#125).
            if transport.commits_offsets() {
                debug!(offsets = offsets.len(), "Kafka offsets committed");
                if let Some(m) = metrics {
                    m.record_offsets_committed(offsets.len());
                }
            }
            true
        }
        Err(e) => {
            warn!(error = %e, "Failed to commit Kafka offsets, keeping them for the next commit");
            false
        }
    }
}

/// Count and log `records` of `topic`/`partition` discarded because the lease
/// they were read under ended.
fn report_discarded(transport: &TransportBackend, topic: &str, partition: i32, records: u64) {
    if records == 0 {
        return;
    }
    info!(
        topic,
        partition,
        records,
        "Partition lease ended, discarding its records in memory -- its next owner reads them again from the committed offset"
    );
    transport.discarded_after_revoke(records);
}

/// Human-readable DLQ reason string for an expired or shutdown-drained
/// pending-schema message.
fn format_pending_reason(reason: &super::pending_schema::ExpireReason) -> String {
    use super::pending_schema::ExpireReason;
    match reason {
        ExpireReason::AgeExceeded { age_ms, table } => {
            format!("schema_pending_timeout table={table} age_ms={age_ms}")
        }
        ExpireReason::Shutdown { table } => format!("schema_pending_shutdown table={table}"),
    }
}

/// Security-event category label for a pending-schema DLQ reason, and the
/// table it names.
fn pending_reason_label(reason: &super::pending_schema::ExpireReason) -> (&'static str, &str) {
    use super::pending_schema::ExpireReason;
    match reason {
        ExpireReason::AgeExceeded { table, .. } => ("schema_pending_timeout", table),
        ExpireReason::Shutdown { table } => ("schema_pending_shutdown", table),
    }
}

/// The Kafka offsets the dead letters came from, for those that carry one,
/// each with the token its record was received with.
fn placed_offsets(dead_letters: &[DeadLetter]) -> impl Iterator<Item = KafkaOffset> + '_ {
    dead_letters.iter().filter_map(DeadLetter::kafka_offset)
}

/// Whether the DLQ takes what it is handed.
///
/// A DLQ the config disables counts a drop and returns `Ok` from `send`, so
/// `is_some()` answers "was one asked for", never "will it keep anything".
/// One enabled with no backend started reports enabled and refuses every
/// confirmed write, which holds the rows at their source.
fn dlq_accepts(dlq: Option<&Arc<Dlq>>) -> bool {
    dlq.is_some_and(|d| d.is_enabled())
}

/// Count a batch's permanently rejected rows by the server's code, `none` where
/// the loader refused the row itself, and raise one security event for the batch.
fn note_permanent_rejects(
    metrics: Option<&Metrics>,
    table: &str,
    failed: &[FailedRow],
) -> BTreeMap<String, u64> {
    let mut codes: BTreeMap<Option<i32>, u64> = BTreeMap::new();
    for row in failed {
        *codes.entry(row.code).or_default() += 1;
    }
    let codes: BTreeMap<String, u64> = codes
        .into_iter()
        .map(|(code, rows)| (code.map_or_else(|| "none".into(), |c| c.to_string()), rows))
        .collect();
    if let Some(m) = metrics {
        for (code, rows) in &codes {
            m.record_permanent_rejects(table, code, *rows);
        }
    }
    if let Some(first) = failed.first() {
        super::coordinator::record_dlq_routed(
            "clickhouse_permanent_reject",
            &format!(
                "clickhouse_permanent_reject table={table}: {}",
                first.reason
            ),
            &format!("table={table}"),
        );
    }
    codes
}

/// The DLQ entry for one permanently rejected row, or `None` when there are
/// no bytes to hand over.
///
/// The reason names the table and column but never a value: scalo logs it, and
/// the payload already carries the row.
fn rejected_entry(table: &str, payloads: &[Bytes], row: &FailedRow) -> Option<DeadLetter> {
    let payload = rejected_payload(payloads, row)?;
    let reason = format!("clickhouse_permanent_reject table={table}: {}", row.reason);
    let entry = DlqEntry::new("loader", reason, payload).with_destination(table);
    Some(match &row.offset {
        Some(offset) => DeadLetter::new(
            entry.with_source(scalo::dlq::DlqSource::kafka(
                &*offset.topic,
                offset.partition,
                offset.offset,
            )),
            offset.token.clone(),
        ),
        None => DeadLetter::from(entry),
    })
}

/// Queue a DLQ entry for every rejected row with bytes to hand over, and return
/// the rows with none.
fn queue_rejected<'a>(
    table: &str,
    payloads: &[Bytes],
    failed: &'a [FailedRow],
    dead_letters: &mut Vec<DeadLetter>,
) -> Vec<&'a FailedRow> {
    let mut unplaceable = Vec::new();
    for row in failed {
        match rejected_entry(table, payloads, row) {
            Some(entry) => dead_letters.push(entry),
            None => unplaceable.push(row),
        }
    }
    unplaceable
}

/// How handing a set of dead letters to the DLQ ended.
#[derive(Debug)]
enum Placement {
    /// A backend holds every one.
    Written,
    /// The Kafka-only DLQ's broker holds `placed` and refused `dropped` for
    /// their size: no retry can land those, so they are dropped.
    Refused {
        dropped: Vec<DeadLetter>,
        placed: Vec<DeadLetter>,
    },
    /// The DLQ's drain has exited, so no retry can land them.
    Closed,
    /// The DLQ still refused when the retry's expiry passed, or at shutdown.
    GaveUp(String),
}

/// The waits between DLQ write attempts: 100 ms doubling to 1 s, +/-20%.
fn dlq_retry_schedule() -> scalo::backoff::Delays {
    scalo::backoff::Backoff::new(Duration::from_millis(100), DLQ_RETRY_MAX).delays()
}

/// Longest wait between DLQ write attempts.
const DLQ_RETRY_MAX: Duration = Duration::from_secs(1);

/// Write every dead letter to the DLQ as one batch and prove it written,
/// retrying a refused write with backoff until it lands, the DLQ closes,
/// `expiry` passes, or `shutdown` fires.
///
/// The caller leaves out every entry `Dlq::refusal` names, which would fail
/// every retry. `Dlq::write_confirmed` answers for this batch alone, so
/// another writer's refusal is never taken for this one. A refused set goes
/// back whole, so a DLQ that wrote part of it holds duplicates after the
/// retry, never a gap.
async fn place_dead_letters(
    dlq: &Dlq,
    dead_letters: &[DeadLetter],
    expiry: tokio::time::Instant,
    shutdown: &CancellationToken,
) -> Placement {
    let mut schedule = dlq_retry_schedule();
    let mut failures = 0_u32;
    loop {
        let entries: Vec<DlqEntry> = dead_letters.iter().map(|d| d.entry.clone()).collect();
        let error = match tokio::time::timeout_at(expiry, dlq.write_confirmed(entries)).await {
            Ok(Ok(())) => {
                if failures > 0 {
                    info!(failures, "DLQ took the dead letters it had refused");
                }
                return Placement::Written;
            }
            Ok(Err(scalo::dlq::DlqError::Closed)) => return Placement::Closed,
            Ok(Err(scalo::dlq::DlqError::Refused(refused))) => {
                let (dropped, placed) = split_refused(dead_letters, |letter| {
                    refused.contains(&dlq.cap(letter.entry.clone()))
                });
                return if dropped.is_empty() {
                    Placement::Written
                } else {
                    Placement::Refused { dropped, placed }
                };
            }
            Ok(Err(e)) => e.to_string(),
            Err(_elapsed) => {
                return Placement::GaveUp(
                    "DLQ write did not complete within the deadline".to_string(),
                );
            }
        };
        failures = failures.saturating_add(1);
        crate::metrics::count_retry(DLQ_STAGE);
        if failures == 1 {
            warn!(rows = dead_letters.len(), error = %error, "DLQ refused dead letters, retrying with backoff");
        }
        // `delays()` is endless, so the fallback never runs.
        let wait = schedule.next().unwrap_or(DLQ_RETRY_MAX);
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return Placement::GaveUp(format!("{error}, and the loader is stopping")),
            () = tokio::time::sleep_until(expiry) => return Placement::GaveUp(format!("{error}, still when the retry expired")),
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// Name the message each dropped dead letter was read from, one line each.
fn log_dropped_sources(dropped: &[DeadLetter]) {
    let mut sources = std::collections::BTreeMap::<_, usize>::new();
    for letter in dropped {
        if let Some(source) = &letter.entry.source {
            let at = (source.topic.as_deref(), source.partition, source.offset);
            *sources.entry(at).or_default() += letter.records;
        }
    }
    for ((topic, partition, offset), records) in sources {
        warn!(
            topic,
            partition, offset, records, "Records of this message were dropped, no DLQ takes them"
        );
    }
}

/// Split `dead_letters` into those `is_refused` names and the rest.
fn split_refused(
    dead_letters: &[DeadLetter],
    is_refused: impl Fn(&DeadLetter) -> bool,
) -> (Vec<DeadLetter>, Vec<DeadLetter>) {
    dead_letters
        .iter()
        .cloned()
        .partition(|letter| is_refused(letter))
}

/// The `stage` label a DLQ write retry is counted under, as scalo's pipeline
/// names it.
const DLQ_STAGE: &str = "dlq";

/// The `pipeline_retries_total` stage a failed transport start counts under.
const TRANSPORT_START_STAGE: &str = "transport_start";

/// How often a paused intake still runs pending-schema upkeep, so a buffer
/// waiting on a schema drains once it resolves.
const PAUSED_INTAKE_POLL: Duration = Duration::from_millis(100);

/// The longest the loop goes on parsing what it has received without polling a
/// Kafka source, a small part of any `max.poll.interval.ms`.
const SLICE_POLL_GAP: Duration = Duration::from_secs(5);

/// A flush that takes this long is followed by a poll of a Kafka source. An
/// insert `ClickHouse` never answers takes its whole timeout, and a few in a row
/// would pass `max.poll.interval.ms`.
const SLOW_FLUSH: Duration = Duration::from_secs(1);

/// How long one flush of a Kafka source goes on starting inserts, a small part
/// of any `max.poll.interval.ms`. Finding each row the server refuses can take an
/// insert a row, and the rows not reached are held for the next turn.
const INSERT_TURN: Duration = Duration::from_secs(5);

/// How long a flush goes on starting inserts.
#[derive(Clone, Copy)]
enum InsertLimit {
    /// [`INSERT_TURN`] on a Kafka source, and no limit on any other.
    Turn,
    /// The final flush, which nothing has to poll through. `None` is no limit.
    Until(Option<tokio::time::Instant>),
}

/// When the final flush of a Kafka source starts its last insert, for a drain
/// begun at `stopping`: half of scalo's drain deadline on, and never sooner than
/// [`INSERT_TURN`] from now. The rest is for the insert in flight, the DLQ and
/// the last commit. `None` where the drain has no deadline.
fn final_inserts_by(stopping: tokio::time::Instant) -> Option<tokio::time::Instant> {
    let grace = Duration::from_secs(TERMINATION_GRACE_SECS.into());
    let drain = scalo::shutdown::drain_deadline(grace)?;
    Some((stopping + drain / 2).max(tokio::time::Instant::now() + INSERT_TURN))
}

/// What the loop does for its next records.
#[derive(Clone, Copy)]
enum Intake {
    /// Receive up to this many messages from the transport.
    Receive(usize),
    /// Wait, with intake paused.
    Idle,
    /// Go straight on with records already received.
    Skip,
}

/// The next batch from the transport, or an empty one while it is not read.
async fn next_intake(
    transport: &TransportBackend,
    intake: Intake,
    max_bytes: u64,
) -> Result<ReceivedBatch> {
    match intake {
        Intake::Receive(max) => return transport.recv(max, max_bytes).await,
        Intake::Idle => tokio::time::sleep(PAUSED_INTAKE_POLL).await,
        Intake::Skip => {}
    }
    Ok(ReceivedBatch::default())
}

/// The bytes to hand the DLQ for one rejected row.
///
/// `raw_payloads[i]` is empty for every capture mode that keeps no raw bytes --
/// `raw_only` (which this repo's own guidance recommends for high-cardinality
/// tables), `extracted_only`, and the whole `legacy_flatten` path. DLQ'ing an
/// empty entry for those and committing the
/// offset drops the event from `ClickHouse`, the DLQ and Kafka at once, so the
/// inserter attaches the serialised promoted row, which still carries the
/// payload as `_raw` or `_json`.
///
/// `None` means there is nothing to write, and the flush path counts the row
/// lost.
fn rejected_payload(payloads: &[Bytes], row: &FailedRow) -> Option<Vec<u8>> {
    if let Some(raw) = payloads.get(row.row_index).filter(|p| !p.is_empty()) {
        return Some(raw.to_vec());
    }
    row.row_json.clone().filter(|b| !b.is_empty())
}

/// The wire shape of a message that holds several records.
enum BatchShape {
    /// A top-level JSON array of objects, such as a batched POST (#128).
    Array,
    /// Newline-separated JSON objects (#184).
    Ndjson,
}

/// A message holding more records than one may.
pub(crate) struct OverCap {
    pub(crate) msg: crate::kafka::KafkaMessage,
    pub(crate) records: usize,
    /// Where the message cuts into dead letters the DLQ keeps whole.
    pub(crate) parts: Vec<crate::payload::parse::Part>,
    /// Whether it is a JSON array, else newline-separated records.
    pub(crate) array: bool,
}

/// What [`fan_out_batched_records`] made of a received batch.
#[derive(Default)]
pub(crate) struct FanOut {
    pub(crate) messages: Vec<crate::kafka::KafkaMessage>,
    /// Records nested too deeply to parse, taken out before any stage reads them.
    pub(crate) too_deep: Vec<crate::kafka::KafkaMessage>,
    /// Records that would take more memory parsed than one may, taken out the same way.
    pub(crate) too_costly: Vec<crate::kafka::KafkaMessage>,
    /// Records carrying a header key more than once, with that key, taken out the same way.
    pub(crate) duplicated: Vec<(crate::kafka::KafkaMessage, &'static str)>,
    /// Messages holding more records than the cap, whole.
    pub(crate) over_cap: Vec<OverCap>,
    /// Received messages that carried a batch of records as a JSON array.
    pub(crate) arrays: u64,
    /// Records those arrays expanded into.
    pub(crate) array_records: u64,
    /// Received messages that carried newline-separated JSON records.
    pub(crate) ndjson: u64,
    /// Records those messages expanded into.
    pub(crate) ndjson_records: u64,
}

/// One split record as a view into its message's buffer, or a copy if the
/// splitter handed back bytes from outside it.
fn element_bytes(payload: &Bytes, element: &[u8]) -> Bytes {
    payload.subslice_range(element).map_or_else(
        || Bytes::copy_from_slice(element),
        |range| payload.slice(range),
    )
}

/// Twice the most events dfe-receiver takes in one request, kept however small
/// the pod.
const MIN_RECORD_CAP: usize = 200_000;

/// The most records one message may split into, for a memory guard of
/// `limit_bytes`: above the floor, records with no fields and their rows take
/// at most a quarter of it.
fn record_cap(limit_bytes: u64) -> usize {
    usize::try_from(limit_bytes / 4 / crate::payload::cost::RECORD)
        .unwrap_or(usize::MAX)
        .max(MIN_RECORD_CAP)
}

/// The most memory one record may take parsed, for a memory guard of
/// `limit_bytes` and a pool of `workers`: two thirds of the limit between the
/// records parsed at once, and never fewer than two.
fn parse_bound(limit_bytes: u64, workers: usize) -> u64 {
    value_share(limit_bytes) * 2 / workers.max(2) as u64
}

/// The memory parsed values may take in the rows held, and again in the records
/// being parsed: a third of the memory guard's limit each, the last third left
/// for payloads and insert bodies.
pub(crate) const fn value_share(limit_bytes: u64) -> u64 {
    limit_bytes / 3
}

/// Take the next of `waiting`, as many as fit `share` whatever they hold, and
/// at least one. The rest of a message cut here holds its offset, and its
/// sender's answer, until it is placed too.
pub(crate) fn take_slice(
    waiting: &mut Vec<crate::kafka::KafkaMessage>,
    share: u64,
) -> Vec<crate::kafka::KafkaMessage> {
    let mut most = 0_u64;
    let end = waiting.iter().position(|msg| {
        let begins = most > 0;
        most = most
            .saturating_add(crate::payload::cost::at_most(&msg.payload))
            .saturating_add(crate::payload::cost::RECORD);
        begins && most > share
    });
    let rest = end.map_or_else(Vec::new, |end| waiting.split_off(end));
    std::mem::replace(waiting, rest)
}

/// Take out every record that would take more than `bound` bytes parsed.
fn take_too_costly(
    messages: &mut Vec<crate::kafka::KafkaMessage>,
    bound: u64,
) -> impl Iterator<Item = crate::kafka::KafkaMessage> + '_ {
    messages.extract_if(.., move |msg| {
        crate::payload::cost::costs_more_than(&msg.payload, bound)
    })
}

/// Expand every batched message into one message per record, then take out
/// every record nested too deeply or too costly to parse, or carrying a header
/// key twice.
///
/// This is the first thing done to a received batch, and pre-route and the
/// processor both hand a record to sonic-rs, which recurses once per nesting
/// level with no limit of its own. Every pipeline mode reads the batch after
/// this, so none of them sees a record whose tenant or source is ambiguous.
pub(crate) fn fan_out_batched_records(
    batch: Vec<crate::kafka::KafkaMessage>,
    max_records: usize,
    part_bytes: usize,
    parse_bound: u64,
) -> FanOut {
    let mut fan = split_batched_records(batch, max_records, part_bytes);
    fan.too_deep = fan
        .messages
        .extract_if(.., |msg| {
            crate::payload::depth::nests_too_deep(&msg.payload)
        })
        .collect();
    fan.too_costly = take_too_costly(&mut fan.messages, parse_bound).collect();
    let mut keys = Vec::new();
    let duplicated: Vec<_> = fan
        .messages
        .extract_if(.., |msg| {
            crate::payload::header_keys::duplicated_header_key(&msg.payload)
                .map(|key| keys.push(key))
                .is_some()
        })
        .collect();
    fan.duplicated = duplicated.into_iter().zip(keys).collect();
    fan
}

/// Expand every message carrying several records into one message per record.
///
/// Any producer can batch, in either wire shape, so the split belongs at the
/// consumer rather than at each producer in turn (#128, #184). Each element
/// inherits its source message's topic, partition and offset, so a batch still
/// commits as one unit and the memory guard counts the elements it will later
/// release. A message past `max_records` is cut into parts of `part_bytes`
/// instead.
pub(crate) fn split_batched_records(
    batch: Vec<crate::kafka::KafkaMessage>,
    max_records: usize,
    part_bytes: usize,
) -> FanOut {
    if !batch.iter().any(|m| {
        crate::payload::opens_json_array(&m.payload)
            || crate::payload::has_ndjson_boundary(&m.payload)
    }) {
        return FanOut {
            messages: batch,
            ..FanOut::default()
        };
    }

    let mut fan = FanOut {
        messages: Vec::with_capacity(batch.len()),
        ..FanOut::default()
    };
    for msg in batch {
        let split = crate::payload::split_json_array(&msg.payload)
            .map(|e| (BatchShape::Array, e))
            .or_else(|| {
                crate::payload::split_ndjson(&msg.payload).map(|e| (BatchShape::Ndjson, e))
            });
        let Some((shape, elements)) = split else {
            fan.messages.push(msg);
            continue;
        };
        if elements.len() > max_records {
            let records = elements.len();
            let array = matches!(shape, BatchShape::Array);
            let parts =
                crate::payload::parse::part_spans(&msg.payload, &elements, array, part_bytes);
            drop(elements);
            fan.over_cap.push(OverCap {
                msg,
                records,
                parts,
                array,
            });
            continue;
        }

        let (shape_name, messages_seen, records_seen) = match shape {
            BatchShape::Array => ("json_array", &mut fan.arrays, &mut fan.array_records),
            BatchShape::Ndjson => ("ndjson", &mut fan.ndjson, &mut fan.ndjson_records),
        };
        *messages_seen += 1;
        *records_seen += elements.len() as u64;

        static FANNED_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        if scalo::logger::log_debounced(&FANNED_TS, 60_000) {
            info!(
                topic = %msg.topic,
                shape = shape_name,
                records = elements.len(),
                "Split a batched message into one record per element (max 1 per 60s)"
            );
        }

        fan.messages.extend(
            elements
                .into_iter()
                .map(|element| crate::kafka::KafkaMessage {
                    payload: element_bytes(&msg.payload, element),
                    topic: Arc::clone(&msg.topic),
                    partition: msg.partition,
                    offset: msg.offset,
                    key: msg.key.clone(),
                    timestamp_ms: msg.timestamp_ms,
                    token: msg.token.clone(),
                }),
        );
    }

    fan
}

/// Retire a message whose schema never arrived: surface it (in `causes` and a
/// metric), release its tracked memory, and build its DLQ entry. The loss is
/// surfaced, never silent (#36).
fn expire_pending(
    memory_guard: &MemoryGuard,
    metrics: &Option<Metrics>,
    msg: crate::kafka::KafkaMessage,
    reason: &ExpireReason,
    causes: &mut super::coordinator::DlqCauses,
) -> DeadLetter {
    let reason_str = format_pending_reason(reason);
    let (label, table) = pending_reason_label(reason);
    causes.count(label, table, None, &reason_str, &msg);
    if let Some(m) = metrics {
        m.record_pending_schema_expired();
    }
    memory_guard.release(msg.admitted_bytes());
    let source = scalo::dlq::DlqSource::kafka(&*msg.topic, msg.partition, msg.offset);
    let entry = DlqEntry::new("loader", reason_str, Vec::from(msg.payload)).with_source(source);
    DeadLetter::new(entry, msg.token)
}

#[cfg(test)]
mod tests {
    /// Bytes a part holds where a test cuts none.
    const PART: usize = usize::MAX;

    /// The final flush takes half of the 35 s scalo leaves of a 45 s grace, and
    /// never less than a turn once the drain has used that up.
    #[tokio::test(start_paused = true)]
    async fn the_final_flush_leaves_time_for_its_commit() {
        let stopping = tokio::time::Instant::now();
        for (drained_secs, inserts_until) in [(0, 17_500), (10, 17_500), (16, 21_000)] {
            tokio::time::sleep_until(stopping + std::time::Duration::from_secs(drained_secs)).await;
            let by = super::final_inserts_by(stopping).expect("a drain deadline");
            assert_eq!(
                by - stopping,
                std::time::Duration::from_millis(inserts_until)
            );
        }
    }

    /// Every part of an over-cap message fits the DLQ the config builds, at its
    /// payload cap and under a smaller `message.max.bytes`, header values copied
    /// beside a record included. A record over the cap keeps its start.
    #[tokio::test]
    async fn a_part_is_never_cut_or_refused_by_the_dlq_the_config_builds() {
        let config = |max: Option<&str>| {
            let mut config = Config::default();
            config.kafka.brokers = vec!["127.0.0.1:1".to_string()];
            config.kafka.allow_insecure_transport = true;
            config.routing.dlq.mode = "kafka_only".to_string();
            if let Some(max) = max {
                config
                    .kafka
                    .librdkafka_overrides
                    .insert("message.max.bytes".to_string(), max.to_string());
            }
            config
        };
        // All of the record is a header value, which the entry holds twice.
        let record = |bytes: usize| format!(r#"{{"_tags":"{}"}}"#, "x".repeat(bytes));
        for (max, part_bytes) in [
            (None, 262_144),
            (Some("20000000"), 262_144),
            (Some("300000"), 149_488),
            (Some("20000"), 9_488),
        ] {
            let config = config(max);
            assert_eq!(dlq_part_bytes(&config), part_bytes, "{max:?}");
            let dlq = spawn_dlq(&config)
                .expect("the config is taken")
                .expect("the DLQ is on");
            let mut orchestrator = Orchestrator::new(config);
            // One record fills a part, and small ones share the rest.
            let full = record(part_bytes - 13);
            assert_eq!(full.len() + 1, part_bytes);
            let batch = format!("{full}\n{}", "{\"a\":\"\\\"\"}\n".repeat(part_bytes / 4));
            let topic = "t".repeat(249);
            let mut msg = msg_at(1, batch.as_bytes());
            msg.topic = topic.into();
            let fan = fan_out_batched_records(vec![msg], 1, orchestrator.part_bytes, u64::MAX);
            orchestrator.dead_letter_over_cap(fan.over_cap, 1);
            let parts = orchestrator.take_queued_dead_letters();
            assert!(parts.len() > 2, "{max:?}: {} parts", parts.len());
            for part in parts {
                let capped = dlq.cap(part.entry);
                assert!(!capped.truncated, "{max:?} cut a part");
                assert!(dlq.refusal(&capped).is_none(), "{max:?} refused a part");
            }
        }

        let recorder = crate::metrics::counting::CountingRecorder::default();
        let _local = metrics::set_default_local_recorder(&recorder);
        let config = config(None);
        let dlq = spawn_dlq(&config)
            .expect("the config is taken")
            .expect("the DLQ is on");
        let whole = record(600_000);
        let cut = dlq.cap(DlqEntry::new("loader", "r", whole.clone().into_bytes()));
        assert!(cut.truncated && whole.as_bytes().starts_with(&cut.payload));
        assert_eq!(cut.original_bytes, Some(whole.len()));
        assert_eq!(recorder.total("dlq_payload_truncated_total"), 1);
    }

    #[test]
    fn a_message_over_the_record_cap_is_kept_whole() {
        for (payload, records) in [
            (&br#"[{"a":1},{"a":2},{"a":3},{"a":4}]"#[..], 4),
            (&b"{}\n{}\n{}\n{}\n{}\n"[..], 5),
        ] {
            let fan =
                fan_out_batched_records(vec![msg_at(1, payload)], records - 1, PART, u64::MAX);
            assert!(fan.messages.is_empty(), "nothing is split out of it");
            let over = &fan.over_cap[0];
            assert_eq!((&over.msg.payload[..], over.records), (payload, records));
            assert_eq!(over.parts.len(), 1, "a short message is one part");

            let fan = fan_out_batched_records(vec![msg_at(1, payload)], records, PART, u64::MAX);
            assert_eq!(fan.messages.len(), records, "at the cap it splits");
            assert!(fan.over_cap.is_empty());
        }
    }

    #[test]
    fn the_record_cap_follows_the_memory_limit_and_never_drops_under_its_floor() {
        assert_eq!(record_cap(0), MIN_RECORD_CAP);
        assert_eq!(
            record_cap(1_000_000 * 4 * crate::payload::cost::RECORD),
            1_000_000
        );
        // The figures docs/operations.md gives for a 512 MiB and a 4 GiB pod.
        let guard = |pod_mib: u64| pod_mib * 1024 * 1024 * 85 / 100;
        assert_eq!(record_cap(guard(512)), MIN_RECORD_CAP);
        assert_eq!(record_cap(guard(4096)), 702_061);
    }

    #[test]
    fn a_record_over_its_memory_bound_is_taken_out_whole_and_its_batch_stays() {
        let costly = format!(r#"{{"n":[{}1]}}"#, "1,".repeat(100_000));
        let batch = format!("{{\"n\":1}}\n{costly}\n{{\"n\":3}}\n");
        let bound = 1_000_000;
        assert!((costly.len() as u64) < bound, "its length alone would pass");

        let fan = fan_out_batched_records(
            vec![
                msg_at(1, costly.as_bytes()),
                msg_at(2, batch.as_bytes()),
                msg_at(3, br#"{"n":4}"#),
            ],
            usize::MAX,
            PART,
            bound,
        );
        assert_eq!(offsets(&fan.messages), vec![2, 2, 3]);
        assert_eq!(offsets(&fan.too_costly), vec![1, 2]);
        assert!(
            fan.too_costly
                .iter()
                .all(|m| m.payload == costly.as_bytes())
        );
    }

    /// The records parsed at once never take more than two thirds of the limit.
    #[test]
    fn the_parse_bound_is_shared_by_the_workers() {
        let limit = 300_000_000;
        for (workers, bound) in [(0, 100), (1, 100), (2, 100), (4, 50), (32, 6)] {
            assert_eq!(parse_bound(limit, workers) / 1_000_000, bound, "{workers}");
        }
    }

    /// A slice closes before the record that could take it past the share.
    #[test]
    fn a_slice_holds_the_records_that_fit_the_share_and_at_least_one() {
        let topic: Arc<str> = Arc::from("dfe.events");
        // Room for 100 bytes in three records.
        let share = 10 * crate::payload::cost::at_most(&[0; 10]) + 3 * crate::payload::cost::RECORD;
        for (case, sizes, slices) in [
            (
                "all fit",
                &[(1, 10), (2, 40), (3, 50)][..],
                &[&[1, 2, 3][..]][..],
            ),
            ("one over", &[(1, 60), (2, 60), (3, 10)], &[&[1], &[2, 3]]),
            (
                "larger than the share",
                &[(1, 500), (2, 500), (3, 1)],
                &[&[1], &[2], &[3]],
            ),
            (
                "small records, which cost more than their bytes",
                &[(1, 1), (2, 1), (3, 1), (4, 70), (5, 10), (6, 1)],
                &[&[1, 2, 3, 4, 5], &[6]],
            ),
            (
                "one message of many records",
                &[(1, 10), (2, 60), (2, 60), (2, 60), (3, 10)],
                &[&[1, 2], &[2], &[2, 3]],
            ),
        ] {
            let mut waiting: Vec<_> = sizes
                .iter()
                .map(|(offset, size)| crate::kafka::KafkaMessage {
                    topic: Arc::clone(&topic),
                    ..msg_at(*offset, &vec![b'1'; *size])
                })
                .collect();
            for want in slices {
                assert_eq!(offsets(&take_slice(&mut waiting, share)), *want, "{case}");
            }
            assert!(waiting.is_empty(), "{case}");
        }
    }

    /// Rows buffered and rows held after a failed insert both fill the room.
    #[test]
    fn rows_in_memory_leave_no_room_past_the_share() {
        let mut orchestrator = Orchestrator::new(Config::default());
        let share = value_share(orchestrator.memory_guard.limit_bytes());
        let mut buffers = staged_buffers();
        let push = |buffers: &mut BufferManager, cost| {
            buffers.push_reserved("dfe.foo", serde_json::Map::new(), None, None, 0, cost);
        };
        push(&mut buffers, share);
        assert!(orchestrator.has_room(&buffers));
        push(&mut buffers, 1);
        assert!(!orchestrator.has_room(&buffers));

        buffers.flush_all();
        push(&mut buffers, share);
        let mut row = serde_json::Map::new();
        row.insert("message".into(), "text".into());
        let mut failed = staged_buffers();
        failed.push("dfe.foo", row, None, None);
        for batch in failed.flush_all() {
            orchestrator.unsettled.hold(batch, false);
        }
        assert!(!orchestrator.has_room(&buffers));
        orchestrator.unsettled.take();
        assert!(orchestrator.has_room(&buffers));
    }

    /// The bytes tracked for a record grow with the struct that holds it.
    #[test]
    fn a_record_is_tracked_as_its_payload_struct_and_key() {
        let mut msg = msg_at(1, br#"{"a":1}"#);
        msg.key = None;
        let bare = (7 + size_of::<crate::kafka::KafkaMessage>()) as u64;
        assert_eq!(msg.admitted_bytes(), bare);
        msg.key = Some(vec![0; 12]);
        assert_eq!(msg.admitted_bytes(), bare + 12);
    }

    use super::*;

    #[test]
    fn test_pipeline_stats_default() {
        let stats = PipelineStats::default();
        assert_eq!(stats.messages_received, 0);
        assert_eq!(stats.rows_inserted, 0);
    }

    #[test]
    fn test_orchestrator_creation() {
        let config = Config::default();
        let orchestrator = Orchestrator::new(config);
        assert_eq!(orchestrator.stats().messages_received, 0);
    }

    /// Start-up and every reload build the stages here, so each one reads the
    /// whole config: the router once read the default metadata instead.
    #[test]
    fn the_stages_read_the_configured_routing_and_metadata() {
        use crate::clickhouse::types::{ColumnInfo, ParsedType, TableSchema};
        use crate::column_meta::{ColumnDirectivesConfig, ColumnMetaCache};

        let mut config = Config::default();
        config.routing.default_db = "tenantdb".to_string();
        config.routing.default_table = "landing".to_string();
        config.routing.default_org_id = "tenant-zero".to_string();
        config.metadata.source_fields = vec!["source_name".to_string()];
        let stages = Stages::new(&config, &config.dlq_load);

        assert_eq!(stages.default_table, "tenantdb.landing");
        assert_eq!(stages.router.default_org_id(), "tenant-zero");
        assert_eq!(
            stages
                .router
                .extract_source_from_value(&serde_json::json!({"source_name": "auth"})),
            Some("auth")
        );

        let schema = TableSchema {
            database: "tenantdb".to_string(),
            table: "landing".to_string(),
            columns: vec![ColumnInfo {
                name: "_org_id".to_string(),
                type_name: "String".to_string(),
                parsed_type: ParsedType::parse("String"),
                position: 1,
                default_kind: String::new(),
                default_expression: String::new(),
                comment: String::new(),
                is_in_primary_key: false,
                is_in_sorting_key: false,
            }],
            comment: String::new(),
        };
        let fields = stages
            .extractor
            .extract(
                b"{}",
                "tenantdb.landing",
                &schema,
                &ColumnMetaCache::new(ColumnDirectivesConfig::default()),
                None,
            )
            .fields;
        assert_eq!(
            fields.get("_org_id"),
            Some(&serde_json::json!("tenant-zero"))
        );
    }

    /// Loader state before anything has marked it ready.
    fn not_ready_state() -> ServerState {
        let manager =
            scalo::metrics::MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        let scaling = Arc::new(ScalingPressure::new(
            scalo::scaling::ScalingPressureConfig::default(),
            vec![],
        ));
        ServerState::new(Metrics::new(&manager), scaling)
    }

    #[test_case::test_case(5 ; "the default flush age")]
    #[test_case::test_case(3_600 ; "a flush age past the window alone")]
    #[tokio::test(start_paused = true)]
    async fn the_load_signals_fall_back_to_zero_on_a_recovered_loader(flush_age: u64) {
        let mut config = Config::default();
        config.buffer.flush_age_secs = flush_age;
        let scaling = Arc::new(ScalingPressure::new(
            scalo::scaling::ScalingPressureConfig::default(),
            config.scaling.components(),
        ));
        let mut orchestrator = Orchestrator::new(config).with_scaling(Arc::clone(&scaling));
        let window = orchestrator.signal_window().as_secs();
        assert!(window > flush_age, "a signal ages out before the next tick");

        // Each step: seconds since the last, inserts failing then, the seconds an
        // insert took, the most rows buffered, and the depth, latency and errors read.
        for (step, (wait, failed, took, rows, read)) in [
            (0, 0, None, 0, [0.0, 0.0, 0.0]),
            (0, 3, Some(2.0), 40, [40.0, 2.0, 3.0]),
            (30, 2, None, 7, [7.0, 2.0, 5.0]),
            (window - 31, 0, None, 0, [0.0, 2.0, 5.0]),
            (1, 0, None, 0, [0.0, 0.0, 2.0]),
            (30, 0, Some(0.5), 0, [0.0, 0.5, 0.0]),
            (10 * window, 1, None, 0, [0.0, 0.0, 1.0]),
            (window, 0, None, 0, [0.0, 0.0, 0.0]),
        ]
        .into_iter()
        .enumerate()
        {
            tokio::time::advance(Duration::from_secs(wait)).await;
            for _ in 0..failed {
                orchestrator.note_insert_error();
            }
            if let Some(seconds) = took {
                orchestrator.last_insert = Some((tokio::time::Instant::now(), seconds));
            }
            orchestrator.peak_buffered = rows;
            orchestrator.feed_load_signals();
            let components = scaling.snapshot().components;
            let signals = ["buffer_depth", "insert_latency", "errors"].map(|name| {
                components
                    .iter()
                    .find(|c| c.name == name)
                    .map_or(f64::NAN, |c| c.raw_value)
            });
            assert_eq!(signals, read, "step {step}");
        }
        assert_eq!(scaling.calculate(), 0.0, "a recovered loader asks for pods");
        assert_eq!(orchestrator.stats.errors, 6, "the total still counts each");
    }

    /// A port bound then released, so nothing answers on it.
    fn closed_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("a free loopback port")
            .port()
    }

    #[tokio::test]
    async fn a_clickhouse_config_that_can_never_work_is_refused_before_the_probe() {
        let mut config = Config::default();
        // HTTP on the native port: refused by validation, never fixed by a retry.
        config.clickhouse.hosts = vec!["127.0.0.1:9000".to_string()];
        let mut orchestrator = Orchestrator::new(config);
        let state = not_ready_state();

        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            orchestrator.run_once_clickhouse_accepts(&state),
        )
        .await;

        assert!(
            matches!(outcome, Ok(Err(crate::Error::Config(_)))),
            "an HTTP config on the native port was not refused at once"
        );
        assert!(!state.is_ready(), "an unusable config went ready");
    }

    #[tokio::test]
    async fn a_broker_that_is_not_up_keeps_the_loader_waiting_until_shutdown() {
        let mut config = Config::default();
        // Empty topics auto-discover, whose metadata fetch fails with no broker.
        config.kafka.brokers = vec![format!("127.0.0.1:{}", closed_port())];
        config.kafka.allow_insecure_transport = true;
        let mut orchestrator = Orchestrator::new(config);
        let stop = orchestrator.shutdown_token();
        // Past one 10 s metadata fetch, so a failed topic listing has had time to end run().
        let wait = Duration::from_secs(12);
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            stop.cancel();
        });

        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(Duration::from_secs(60), orchestrator.run()).await;
        let elapsed = started.elapsed();

        assert!(
            matches!(outcome, Ok(Ok(()))),
            "the loader did not wait for its broker and stop cleanly at shutdown"
        );
        assert!(
            elapsed >= wait,
            "run() returned after {elapsed:?}, before the shutdown at {wait:?}"
        );
    }

    // ---- batched-array fan-out (#128) ----

    fn msg_at(offset: i64, payload: &[u8]) -> crate::kafka::KafkaMessage {
        crate::kafka::KafkaMessage {
            payload: Bytes::copy_from_slice(payload),
            topic: Arc::from("dfe.events"),
            partition: 3,
            offset,
            key: Some(b"k".to_vec()),
            timestamp_ms: Some(1_700_000_000_000),
            token: Some(scalo::transport::KafkaToken::new(
                Arc::from("dfe.events"),
                3,
                offset,
            )),
        }
    }

    #[test]
    fn a_batched_array_becomes_one_message_per_record() {
        let source = msg_at(
            7,
            br#"[{"_source": "syslog", "n": 1}, {"_source": "syslog", "n": 2}]"#,
        );
        let received = Arc::clone(&source.token.as_ref().expect("msg_at carries a token").topic);
        let fan = fan_out_batched_records(vec![source], usize::MAX, PART, u64::MAX);

        assert_eq!(fan.arrays, 1);
        assert_eq!(fan.array_records, 2);
        assert_eq!(fan.messages.len(), 2);
        assert_eq!(
            &fan.messages[0].payload[..],
            br#"{"_source": "syslog", "n": 1}"#
        );
        assert_eq!(
            &fan.messages[1].payload[..],
            br#"{"_source": "syslog", "n": 2}"#
        );
        for m in &fan.messages {
            assert_eq!(&*m.topic, "dfe.events");
            assert_eq!(m.partition, 3);
            assert_eq!(m.offset, 7, "a batch commits as one unit");
            assert_eq!(m.key.as_deref(), Some(b"k".as_slice()));
            assert_eq!(m.timestamp_ms, Some(1_700_000_000_000));
            let token = m.token.as_ref().expect("each record keeps a token");
            assert!(
                Arc::ptr_eq(&token.topic, &received),
                "each record commits with the token recv handed out"
            );
        }
    }

    #[test]
    fn an_unbatched_batch_is_returned_untouched() {
        let batch = vec![msg_at(1, br#"{"a": 1}"#), msg_at(2, br#"{"b": 2}"#)];
        let fan = fan_out_batched_records(batch, usize::MAX, PART, u64::MAX);

        assert_eq!(fan.arrays, 0);
        assert_eq!(fan.array_records, 0);
        assert_eq!(fan.ndjson, 0);
        assert_eq!(fan.ndjson_records, 0);
        assert_eq!(fan.messages.len(), 2);
        assert_eq!(&fan.messages[0].payload[..], br#"{"a": 1}"#);
        assert_eq!(&fan.messages[1].payload[..], br#"{"b": 2}"#);
    }

    #[test]
    fn a_mixed_batch_splits_only_the_batches_and_keeps_order() {
        let batch = vec![
            msg_at(1, br#"{"a": 1}"#),
            msg_at(2, br#"[{"b": 2}, {"c": 3}]"#),
            msg_at(3, br"[1, 2, 3]"),
        ];
        let fan = fan_out_batched_records(batch, usize::MAX, PART, u64::MAX);

        assert_eq!(fan.arrays, 1);
        assert_eq!(fan.array_records, 2);
        let payloads: Vec<&[u8]> = fan.messages.iter().map(|m| m.payload.as_ref()).collect();
        assert_eq!(
            payloads,
            vec![
                br#"{"a": 1}"#.as_slice(),
                br#"{"b": 2}"#.as_slice(),
                br#"{"c": 3}"#.as_slice(),
                br"[1, 2, 3]".as_slice(),
            ],
            "a scalar array is not a batch and keeps its place"
        );
        assert_eq!(fan.messages[3].offset, 3);
    }

    #[test]
    fn the_split_bytes_equal_what_the_memory_guard_will_release() {
        // The guard is fed after the split, so the two must agree or the
        // accounting drifts every batch.
        let fan = fan_out_batched_records(
            vec![msg_at(9, br#"[{"a": 1}, {"b": 2}]"#)],
            usize::MAX,
            PART,
            u64::MAX,
        );
        let admitted: usize = fan.messages.iter().map(|m| m.payload.len()).sum();
        assert_eq!(admitted, br#"{"a": 1}"#.len() + br#"{"b": 2}"#.len());
    }

    // ---- newline-separated records (#184) ----

    #[test]
    fn newline_separated_records_become_one_message_each() {
        // The `cisco-ios_load` message: five records in one, which the parser
        // refused whole, so all five were lost with the DLQ disabled.
        let batch = br#"{"n": 1}
{"n": 2}
{"n": 3}
{"n": 4}
{"n": 5}
"#;
        let fan = fan_out_batched_records(vec![msg_at(11, batch)], usize::MAX, PART, u64::MAX);

        assert_eq!(fan.ndjson, 1);
        assert_eq!(fan.ndjson_records, 5);
        assert_eq!(
            fan.messages.len(),
            5,
            "every record, not the first and not zero"
        );
        assert_eq!(fan.arrays, 0, "ndjson is counted apart from an array");
        for (i, m) in fan.messages.iter().enumerate() {
            let value = crate::payload::parse_payload(&m.payload).expect("record parses alone");
            assert_eq!(value["n"], i + 1);
            assert_eq!(&*m.topic, "dfe.events");
            assert_eq!(m.partition, 3);
            assert_eq!(m.offset, 11, "a batch commits as one unit");
        }
    }

    #[test]
    fn the_two_wire_shapes_are_counted_apart() {
        let batch = vec![
            msg_at(1, br#"[{"a": 1}, {"b": 2}]"#),
            msg_at(2, b"{\"c\": 3}\n{\"d\": 4}\n{\"e\": 5}"),
        ];
        let fan = fan_out_batched_records(batch, usize::MAX, PART, u64::MAX);

        assert_eq!((fan.arrays, fan.array_records), (1, 2));
        assert_eq!((fan.ndjson, fan.ndjson_records), (1, 3));
        assert_eq!(fan.messages.len(), 5);
    }

    // ---- nesting depth ----

    /// The stack a Tokio worker thread gets by default.
    const WORKER_STACK: usize = 2 * 1024 * 1024;

    /// A stack that holds 64 levels of sonic-rs recursion, which costs about 56 KiB
    /// a level in a debug build against under 200 bytes in release.
    const BOUND_STACK: usize = if cfg!(debug_assertions) {
        16 * 1024 * 1024
    } else {
        WORKER_STACK
    };

    /// Run `test` on a thread with `stack` bytes of stack, and fail unless it returns.
    fn on_stack(stack: usize, test: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(stack)
            .spawn(test)
            .expect("spawn the intake thread")
            .join()
            .expect("the intake thread must return");
    }

    fn nested_array(depth: usize) -> String {
        format!("{}1{}", "[".repeat(depth), "]".repeat(depth))
    }

    fn nested_object(depth: usize) -> String {
        format!("{}1{}", "{\"a\":".repeat(depth), "}".repeat(depth))
    }

    /// Hand every record the intake keeps to pre-route, the first stage after it
    /// that parses lazily.
    fn pre_route(messages: &[crate::kafka::KafkaMessage]) {
        for msg in messages {
            let _ = scalo::worker::engine::pre_route::extract_routing_field(&msg.payload, "_table");
        }
    }

    fn offsets(messages: &[crate::kafka::KafkaMessage]) -> Vec<i64> {
        messages.iter().map(|m| m.offset).collect()
    }

    #[test]
    fn a_deeply_nested_record_is_taken_out_before_any_stage_parses_it() {
        on_stack(WORKER_STACK, || {
            for depth in [20_000, 100_000] {
                let object = nested_object(depth);
                // A deep sibling ahead of the routing field, which pre-route walks past.
                let sibling = format!(r#"{{"sibling":{},"_table":"events"}}"#, nested_array(depth));
                let in_array = format!(r#"[{{"_table":"events"}},{}]"#, nested_object(depth));
                let deep_line = nested_object(depth);
                let in_ndjson = format!("{{\"n\":1}}\n{deep_line}");
                let batch = vec![
                    msg_at(1, br#"{"_table":"events","n":1}"#),
                    msg_at(2, object.as_bytes()),
                    msg_at(3, sibling.as_bytes()),
                    msg_at(4, in_array.as_bytes()),
                    msg_at(5, in_ndjson.as_bytes()),
                ];

                let fan = fan_out_batched_records(batch, usize::MAX, PART, u64::MAX);
                pre_route(&fan.messages);

                // The array cannot be split without parsing its deep element, so
                // it goes whole; the NDJSON split skips values iteratively, so
                // only its deep line goes.
                assert_eq!(offsets(&fan.messages), vec![1, 5], "depth {depth}");
                assert_eq!(&fan.messages[1].payload[..], br#"{"n":1}"#);
                assert_eq!(offsets(&fan.too_deep), vec![2, 3, 4, 5], "depth {depth}");
                let taken: Vec<&[u8]> = fan.too_deep.iter().map(|m| m.payload.as_ref()).collect();
                assert_eq!(
                    taken,
                    vec![
                        object.as_bytes(),
                        sibling.as_bytes(),
                        in_array.as_bytes(),
                        deep_line.as_bytes(),
                    ],
                    "a record goes to the DLQ as it arrived"
                );
            }
        });
    }

    #[test]
    fn the_bound_is_64_levels_per_record() {
        on_stack(BOUND_STACK, || {
            let at = nested_object(64);
            let over = nested_object(65);
            // The array around a batch is framing, not nesting in its records.
            let batch_at = format!("[{at},{at}]");
            let batch_over = format!("[{at},{over}]");
            let fan = fan_out_batched_records(
                vec![
                    msg_at(1, at.as_bytes()),
                    msg_at(2, over.as_bytes()),
                    msg_at(3, batch_at.as_bytes()),
                    msg_at(4, batch_over.as_bytes()),
                ],
                usize::MAX,
                PART,
                u64::MAX,
            );

            assert_eq!(offsets(&fan.messages), vec![1, 3, 3]);
            assert_eq!(offsets(&fan.too_deep), vec![2, 4]);
            pre_route(&fan.messages);
        });
    }

    // ---- repeated header keys ----

    #[test]
    fn a_record_carrying_a_header_key_twice_is_taken_out_at_intake() {
        // The second key is spelled with a unicode escape for its underscore.
        let escaped = format!(r#"{{"_org_id":"a","{}u005forg_id":"b"}}"#, '\\');
        let batch = vec![
            msg_at(1, br#"{"_org_id":"a","n":1}"#),
            msg_at(2, br#"{"_org_id":"a","_org_id":"b"}"#),
            msg_at(3, escaped.as_bytes()),
            msg_at(4, br#"{"_source":"x","_source":"y"}"#),
            msg_at(5, b"{\"n\":5}\n{\"_org_id\":\"a\",\"_org_id\":\"b\"}"),
            msg_at(6, br#"[{"n":6},{"_source":"x","_source":"y"}]"#),
        ];
        let fan = fan_out_batched_records(batch, usize::MAX, PART, u64::MAX);

        assert_eq!(offsets(&fan.messages), vec![1, 5, 6]);
        let duplicated: Vec<(i64, &str)> = fan
            .duplicated
            .iter()
            .map(|(m, key)| (m.offset, *key))
            .collect();
        assert_eq!(
            duplicated,
            vec![
                (2, "_org_id"),
                (3, "_org_id"),
                (4, "_source"),
                (5, "_org_id"),
                (6, "_source"),
            ],
            "every record naming its tenant or source twice is taken out, batched or not"
        );
    }

    #[tokio::test]
    async fn a_repeated_header_key_reaches_the_dlq_with_its_reason() {
        let dir = dlq_dir("duplicateheader");
        let dlq = file_dlq(&dir);
        let mut orchestrator = Orchestrator::new(Config::default());

        orchestrator.dead_letter_duplicate_header(vec![
            (msg_at(5, br#"{"_org_id":"a","_org_id":"b"}"#), "_org_id"),
            (msg_at(6, br#"{"_source":"x","_source":"y"}"#), "_source"),
        ]);
        let queued = orchestrator.take_queued_dead_letters();
        settle(&mut orchestrator, Some(&dlq), queued, in_30s()).await;

        assert_eq!(orchestrator.stats().messages_dlq, 2);
        let lines = spooled_lines(&dir);
        for key in ["_org_id", "_source"] {
            let reason = crate::payload::header_keys::duplicate_header_reason(key);
            assert_eq!(
                lines.iter().filter(|l| l.contains(&reason)).count(),
                1,
                "the record repeating {key} is on disk with its reason"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_orchestrator_with_shared_config() {
        let config = Config::default();
        let shared = SharedConfig::new(config.clone());

        let orchestrator = Orchestrator::new(config).with_shared_config(shared.clone());
        assert!(orchestrator.shared_config.is_some());
        assert_eq!(shared.version(), 0);
    }

    #[tokio::test]
    async fn test_orchestrator_shared_config_update() {
        let config = Config::default();
        let shared = SharedConfig::new(config.clone());
        let mut rx = shared.subscribe();

        // Simulate config update
        let mut new_config = Config::default();
        new_config.buffer.flush_rows = 99999;
        shared.update(new_config);

        rx.changed().await.unwrap();
        let updated = shared.read();
        assert_eq!(updated.buffer.flush_rows, 99999);
        assert_eq!(shared.version(), 1);
    }

    fn rejected_rows(n: usize, reason: &str) -> Vec<FailedRow> {
        (0..n)
            .map(|i| FailedRow {
                row_index: i,
                offset: Some(KafkaOffset {
                    topic: Arc::from("dfe-events"),
                    partition: 0,
                    offset: 10 + i as i64,
                    token: None,
                }),
                code: None,
                reason: reason.to_string(),
                row_json: None,
            })
            .collect()
    }

    fn offset(topic: &str, partition: i32, offset: i64) -> KafkaOffset {
        KafkaOffset {
            topic: Arc::from(topic),
            partition,
            offset,
            token: None,
        }
    }

    /// A per-test spool directory for the file-backed DLQ.
    fn dlq_dir(name: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU32, Ordering};
        static SEQ: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "dfe-loader-dlq-{name}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// A REAL file-backed DLQ. No broker, no mock: the entries land as NDJSON,
    /// which is what makes a confirmed write checkable.
    fn file_dlq(dir: &std::path::Path) -> Arc<Dlq> {
        let config = scalo::dlq::DlqConfig {
            enabled: true,
            mode: scalo::dlq::DlqMode::FileOnly,
            file: scalo::dlq::FileDlqConfig {
                enabled: true,
                path: dir.to_path_buf(),
                compress_rotated: scalo::compression::Compression::new(
                    scalo::compression::Codec::None,
                ),
                ..scalo::dlq::FileDlqConfig::default()
            },
            ..scalo::dlq::DlqConfig::default()
        };
        Arc::new(
            Dlq::spawn(&config, "loader", None, CancellationToken::new()).expect("spawn file DLQ"),
        )
    }

    /// Every NDJSON line the file backend has written under `dir`.
    fn spooled_lines(dir: &std::path::Path) -> Vec<String> {
        fn walk(dir: &std::path::Path, out: &mut Vec<String>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, out);
                } else if let Ok(body) = std::fs::read_to_string(&path) {
                    out.extend(body.lines().filter(|l| !l.is_empty()).map(str::to_string));
                }
            }
        }
        let mut out = Vec::new();
        walk(dir, &mut out);
        out
    }

    fn in_30s() -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_secs(30)
    }

    /// The DLQ entries the flush path builds for a batch's rejected rows.
    fn rejected_entries(payloads: &[Bytes], failed: &[FailedRow]) -> Vec<DeadLetter> {
        failed
            .iter()
            .filter_map(|row| rejected_entry("dfe.main", payloads, row))
            .collect()
    }

    /// A cycle with no batch, only rejected records, still commits the offsets
    /// of those the DLQ confirmed, so the partition's backlog clears and a
    /// restart does not replay them into the DLQ. An offset still held keeps
    /// its partition's commit below it.
    #[tokio::test]
    async fn dead_letters_placed_with_no_batch_are_committed() {
        let dir = dlq_dir("dlq-only");
        let dlq = file_dlq(&dir);
        let payloads: Vec<Bytes> = vec![
            Bytes::from_static(b"{\"n\":1}"),
            Bytes::from_static(b"{\"n\":2}"),
        ];
        let dead_letters = rejected_entries(&payloads, &rejected_rows(2, "code 117"));
        let mut orchestrator = Orchestrator::new(Config::default());
        settle(&mut orchestrator, Some(&dlq), dead_letters, in_30s()).await;
        assert_eq!(orchestrator.stats().messages_dlq, 2);

        let committed = orchestrator.cycle_commit(Vec::new(), Vec::new());
        let offsets: Vec<(i32, i64)> = committed.iter().map(|o| (o.partition, o.offset)).collect();
        assert_eq!(offsets, [(0, 10), (0, 11)], "the placed rows' offsets");
        assert!(
            orchestrator.cycle_commit(Vec::new(), Vec::new()).is_empty(),
            "committed once"
        );

        let more = rejected_entries(&payloads, &rejected_rows(2, "code 117"));
        settle(&mut orchestrator, Some(&dlq), more, in_30s()).await;
        let held = vec![KafkaOffset::new("dfe-events", 0, 11)];
        let committed = orchestrator.cycle_commit(Vec::new(), held);
        assert!(
            committed.iter().all(|o| o.offset < 11),
            "a held offset bounds the commit: {committed:?}"
        );
        dlq.shutdown().await.expect("stop the DLQ");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A record refused at intake and a row ClickHouse rejected each commit,
    /// once the DLQ holds them, with the token recv handed out with the record:
    /// every token below has its own topic allocation, so a rebuilt one would
    /// not share it.
    #[tokio::test]
    async fn a_placed_dead_letter_commits_with_the_token_recv_handed_out() {
        let dir = dlq_dir("dlqtoken");
        let dlq = file_dlq(&dir);
        let mut orchestrator = Orchestrator::new(Config::default());
        let refused = scalo::transport::KafkaToken::new(Arc::from("dfe-events"), 2, 40);
        let rejected = scalo::transport::KafkaToken::new(Arc::from("dfe-events"), 3, 70);
        orchestrator.dead_letter_duplicate_header(vec![(
            crate::kafka::KafkaMessage {
                payload: Bytes::from_static(b"{}"),
                topic: Arc::from("dfe-events"),
                partition: 2,
                offset: 40,
                key: None,
                timestamp_ms: None,
                token: Some(refused.clone()),
            },
            "_org_id",
        )]);
        let mut dead_letters = orchestrator.take_queued_dead_letters();
        let row = FailedRow {
            row_index: 0,
            offset: Some(KafkaOffset {
                token: Some(rejected.clone()),
                ..offset("dfe-events", 3, 70)
            }),
            code: None,
            reason: "code 117".to_string(),
            row_json: None,
        };
        dead_letters.extend(rejected_entries(&[Bytes::from_static(b"{}")], &[row]));
        settle(&mut orchestrator, Some(&dlq), dead_letters, in_30s()).await;

        let mut committed = orchestrator.cycle_commit(Vec::new(), Vec::new());
        committed.sort_by_key(|o| o.partition);
        assert_eq!(committed.len(), 2, "{committed:?}");
        for (placed, received) in committed.iter().zip([&refused, &rejected]) {
            let token = placed.commit_token();
            assert_eq!(token, *received);
            assert!(
                Arc::ptr_eq(&token.topic, &received.topic),
                "partition {} committed with a rebuilt token",
                placed.partition
            );
        }
        dlq.shutdown().await.expect("stop the DLQ");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_batch_larger_than_the_dlq_channel_loses_nothing() {
        // buffer.flush_rows defaults to 20_000, far past any queue in the
        // chain, so a non-blocking send would discard most of a rejected batch
        // and the offsets would commit over the top of it.
        let dir = dlq_dir("bigbatch");
        let dlq = file_dlq(&dir);

        let rows = 20_000;
        let payloads: Vec<Bytes> = (0..rows)
            .map(|i| Bytes::from(format!("{{\"n\":{i}}}").into_bytes()))
            .collect();
        let dead_letters =
            rejected_entries(&payloads, &rejected_rows(rows, "server error code 117"));

        assert!(
            matches!(
                place(&dlq, &dead_letters, in_30s()).await,
                Placement::Written
            ),
            "a working DLQ takes every rejected row"
        );

        let spooled = spooled_lines(&dir);
        assert_eq!(
            spooled.len(),
            rows,
            "every rejected row must be durably written before the offsets commit"
        );
        assert!(spooled[0].contains("clickhouse_permanent_reject"));
        assert!(spooled[0].contains("dfe.main"));
        assert!(spooled[0].contains("code 117"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_rejected_row_a_stopped_dlq_refuses_is_held_below_the_commit() {
        // The drain has exited, so the hand-over fails. On Kafka the consumer
        // never reads these rows again, so their offsets must bound the commit.
        let dir = dlq_dir("closed");
        let dlq = file_dlq(&dir);
        dlq.shutdown().await.expect("stop the drain");

        let payloads: Vec<Bytes> = (0..10).map(|_| Bytes::from_static(b"{}")).collect();
        let dead_letters = rejected_entries(&payloads, &rejected_rows(10, "code 117"));
        let mut orchestrator = Orchestrator::new(Config::default());
        settle(&mut orchestrator, Some(&dlq), dead_letters, in_30s()).await;

        assert_eq!(
            orchestrator.unsettled.rows(),
            10,
            "a refused row was dropped"
        );
        assert_eq!(orchestrator.stats().messages_dlq, 0);
        let to_commit = committable_offsets(
            vec![offset("dfe-events", 0, 25)],
            &orchestrator.unsettled.offsets(),
        );
        assert!(
            to_commit.is_empty(),
            "the commit passed rejected rows the DLQ refused: {to_commit:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Settle `dead_letters` as a flush does, less answering the senders,
    /// which needs a transport.
    async fn settle(
        orchestrator: &mut Orchestrator,
        dlq: Option<&Arc<Dlq>>,
        dead_letters: Vec<DeadLetter>,
        expiry: tokio::time::Instant,
    ) {
        if let Some((dlq, kept)) = orchestrator.screen_dead_letters(dlq, dead_letters) {
            orchestrator.place_or_hold(dlq, kept, expiry).await;
        }
    }

    /// Place `dead_letters` with no shutdown in sight.
    async fn place(
        dlq: &Dlq,
        dead_letters: &[DeadLetter],
        expiry: tokio::time::Instant,
    ) -> Placement {
        place_dead_letters(dlq, dead_letters, expiry, &CancellationToken::new()).await
    }

    #[tokio::test]
    async fn a_dlq_that_keeps_refusing_gives_up_at_the_cycle_deadline() {
        // The budget is per flush CYCLE, so the caller hands in an absolute
        // instant: the write is retried until it, and no row is taken as placed.
        let dir = dlq_dir("deadline");
        let dlq = file_dlq(&dir);
        let service = break_the_writer(&dir);
        let payloads: Vec<Bytes> = vec![Bytes::from_static(b"{}")];
        let dead_letters = rejected_entries(&payloads, &rejected_rows(1, "code 117"));

        let recorder = crate::metrics::counting::CountingRecorder::default();
        let _local = metrics::set_default_local_recorder(&recorder);
        let started = std::time::Instant::now();
        let placed = place(
            &dlq,
            &dead_letters,
            tokio::time::Instant::now() + Duration::from_millis(800),
        )
        .await;

        assert!(
            matches!(placed, Placement::GaveUp(_)),
            "a DLQ refusing past the deadline placed the row: {placed:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(5), "gave up late");
        assert!(
            recorder.labelled(crate::metrics::RETRIES_TOTAL, "stage", "dlq") >= 1,
            "a refused write was never retried"
        );
        let _ = std::fs::remove_file(&service);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A burst of resolution requests runs at most `limit` at a time, and a
    /// table already being resolved is not queried again.
    #[tokio::test]
    async fn the_resolver_bounds_its_work_and_skips_a_table_in_flight() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let (req_tx, req_rx) = mpsc::channel(256);
        let (res_tx, mut res_rx) = mpsc::channel(256);
        let shutdown = CancellationToken::new();
        let (r, p, c) = (Arc::clone(&running), Arc::clone(&peak), Arc::clone(&calls));
        let resolver = tokio::spawn(run_resolver(
            move |table| {
                let (running, peak, calls) = (Arc::clone(&r), Arc::clone(&p), Arc::clone(&c));
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    TableResolutionResult {
                        table,
                        comment: None,
                        schema: SchemaResolution::Unavailable,
                        column_directives: None,
                    }
                }
            },
            req_rx,
            res_tx,
            shutdown.clone(),
            3,
        ));
        // 20 distinct tables, the first asked for twice while it runs.
        req_tx.send("dfe.t0".to_string()).await.unwrap();
        for i in 0..20 {
            req_tx.send(format!("dfe.t{i}")).await.unwrap();
        }
        let mut answered = 0;
        while answered < 20 {
            tokio::time::timeout(Duration::from_secs(5), res_rx.recv())
                .await
                .expect("every table is answered")
                .expect("the resolver is running");
            answered += 1;
        }
        assert!(
            peak.load(Ordering::SeqCst) <= 3,
            "peak {}",
            peak.load(Ordering::SeqCst)
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            20,
            "the repeat in flight was queried again"
        );
        shutdown.cancel();
        resolver.await.unwrap();
    }

    /// A pre-warm records no absence for a source table: one the engine
    /// creates just after the routing reload would otherwise lose its rows to
    /// the default table. A failed fetch, and a missing default table, still
    /// reach the event loop.
    #[test]
    fn pre_warm_holds_back_only_an_absent_source_table() {
        let default = "dfe.main";
        for (table, schema, forwarded) in [
            ("dfe.bgp-updates", SchemaResolution::TableNotFound, false),
            ("dfe.bgp-updates", SchemaResolution::Unavailable, true),
            (default, SchemaResolution::TableNotFound, true),
            (default, SchemaResolution::Unavailable, true),
        ] {
            assert_eq!(
                pre_warm_forwards(table, &schema, default),
                forwarded,
                "{table} forwarded should be {forwarded}"
            );
        }
    }

    /// A table that does not exist leaves no directive or computed-column
    /// entry behind, however many such names arrive.
    #[test]
    fn a_missing_table_keeps_no_directives() {
        let col_meta = crate::column_meta::ColumnMetaCache::new(Default::default());
        let mut computed = crate::transform::computed::ComputedColumnCache::new(Default::default());
        for i in 0..100 {
            apply_directives(
                &col_meta,
                &mut computed,
                &format!("dfe.made_up_{i}"),
                Some(rustc_hash::FxHashMap::default()),
                &SchemaResolution::TableNotFound,
            );
        }
        assert_eq!(col_meta.ddl_tables(), 0);
        assert_eq!(computed.tables(), 0);

        let mut comments = rustc_hash::FxHashMap::default();
        comments.insert("ip".to_string(), "@renamed: src_ip".to_string());
        apply_directives(
            &col_meta,
            &mut computed,
            "dfe.real",
            Some(column_directives(comments)),
            &SchemaResolution::Unavailable,
        );
        assert_eq!(
            col_meta.ddl_tables(),
            1,
            "a table that may exist keeps its read"
        );
        // The table turns out not to exist: its entries go.
        apply_directives(
            &col_meta,
            &mut computed,
            "dfe.real",
            None,
            &SchemaResolution::TableNotFound,
        );
        assert_eq!((col_meta.ddl_tables(), computed.tables()), (0, 0));
    }

    #[tokio::test]
    async fn a_failed_read_gives_no_comment_and_no_directive() {
        let config = crate::clickhouse::ClickHouseConfig {
            hosts: vec!["127.0.0.1:1".to_string()],
            ..Default::default()
        };
        let client = ClickHouseQueryClient::new(&config).expect("client");

        let (result, fault) = resolve_table(&client, "dfe.events".to_string()).await;

        assert!(fault.is_some(), "the fault names why");
        assert!(matches!(result.schema, SchemaResolution::Unavailable));
        assert!(result.comment.is_none() && result.column_directives.is_none());
    }

    #[tokio::test]
    async fn a_dlq_with_no_backend_holds_its_rows_rather_than_taking_them() {
        // The config enables a DLQ but no backend starts -- a read-only rootfs
        // on a gRPC-transport pod gets here by config alone. scalo's Dlq then
        // reports enabled and refuses every confirmed write, so the row is
        // held at its source: not counted as placed, not dropped.
        let config = scalo::dlq::DlqConfig {
            enabled: true,
            mode: scalo::dlq::DlqMode::Cascade,
            file: scalo::dlq::FileDlqConfig {
                enabled: false,
                ..scalo::dlq::FileDlqConfig::default()
            },
            kafka: scalo::dlq::KafkaDlqConfig {
                enabled: false,
                ..scalo::dlq::KafkaDlqConfig::default()
            },
            ..scalo::dlq::DlqConfig::default()
        };
        let degraded = Arc::new(
            Dlq::spawn(&config, "loader", None, CancellationToken::new())
                .expect("spawn returns Ok"),
        );
        assert!(
            degraded.write_confirmed(Vec::new()).await.is_err(),
            "a DLQ with no backend refuses a confirmed write"
        );

        let payloads: Vec<Bytes> = vec![Bytes::from_static(b"{\"n\":1}")];
        let dead_letters = rejected_entries(&payloads, &rejected_rows(1, "code 117"));
        let mut orchestrator = Orchestrator::new(Config::default());
        let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
        settle(&mut orchestrator, Some(&degraded), dead_letters, deadline).await;

        assert_eq!(
            orchestrator.stats().messages_dlq,
            0,
            "a DLQ that keeps nothing was counted as taking the row"
        );
        assert_eq!(degraded.dropped(), 0, "the row was dropped, not held");
    }

    #[tokio::test]
    async fn a_dlq_whose_only_file_cannot_open_stops_the_start() {
        let dir = dlq_dir("blocked-file");
        std::fs::create_dir_all(&dir).unwrap();
        let blocker = dir.join("not-a-directory");
        std::fs::write(&blocker, b"").unwrap();
        let mut config = Config {
            transport: "grpc".to_string(),
            ..Config::default()
        };
        config.routing.dlq.file_path = blocker.to_string_lossy().into_owned();

        let Err(crate::Error::Config(message)) = spawn_dlq(&config) else {
            panic!("the start went on without a DLQ");
        };

        assert!(message.contains("not-a-directory"), "{message}");
    }

    #[tokio::test]
    async fn a_grpc_dead_letter_lands_in_the_file_dlq_and_no_kafka_client_is_built() {
        // The gRPC tier runs no broker. A Kafka backend there queues every entry
        // for a broker that is not ours, and scalo's cascade never hands a
        // queued entry on to the file backend.
        let dir = dlq_dir("grpc-file");
        let mut config = Config {
            transport: "grpc".to_string(),
            ..Config::default()
        };
        config.routing.dlq.file_path = dir.to_string_lossy().into_owned();
        assert!(config.is_direct());
        assert_eq!(config.routing.dlq.mode, "cascade", "the shipped default");
        assert!(config.routing.dlq.kafka_enabled, "the shipped default");

        let (dlq_config, kafka) = dlq_backends(&config);
        assert!(
            kafka.is_none(),
            "a Kafka client config reached Dlq::spawn on the gRPC transport"
        );
        assert!(
            !dlq_config.kafka.enabled,
            "the gRPC DLQ asked for a Kafka backend"
        );
        assert!(dlq_config.file.enabled);

        let dlq = spawn_dlq(&config)
            .expect("the config is taken")
            .expect("the gRPC DLQ is on");
        assert!(dlq.is_enabled(), "the file backend built");

        let payloads: Vec<Bytes> = vec![Bytes::from_static(b"{\"n\":1}")];
        let dead_letters = rejected_entries(&payloads, &rejected_rows(1, "code 117"));
        assert!(
            matches!(
                place(&dlq, &dead_letters, in_30s()).await,
                Placement::Written
            ),
            "the gRPC DLQ refused a dead letter"
        );

        let spooled = spooled_lines(&dir);
        assert_eq!(
            spooled.len(),
            1,
            "the dead letter is not in the file DLQ: {spooled:?}"
        );
        assert!(spooled[0].contains("code 117"));
        dlq.shutdown().await.expect("stop the DLQ");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_kafka_transport_keeps_its_kafka_dlq_backend() {
        let config = Config::default();
        assert!(!config.is_direct());

        let (dlq_config, kafka) = dlq_backends(&config);
        assert!(dlq_config.kafka.enabled);
        assert!(
            kafka.is_some(),
            "the Kafka DLQ backend lost its client config"
        );
    }

    #[tokio::test]
    async fn rejected_rows_carry_their_own_reason_and_kafka_source() {
        let dir = dlq_dir("source");
        let dlq = file_dlq(&dir);
        // A value a reason must never carry: scalo logs the reason.
        let refused = "lambda.amazonaws.com";
        let payloads: Vec<Bytes> = vec![
            Bytes::from_static(b"{\"source_ip\":\"10.0.0.1\"}"),
            Bytes::from(format!("{{\"source_ip\":\"{refused}\"}}")),
        ];
        // Salvage isolated row 1 only; row 0 landed.
        let failed = vec![FailedRow {
            row_index: 1,
            offset: Some(KafkaOffset {
                topic: Arc::from("dfe-events"),
                partition: 3,
                offset: 77,
                token: None,
            }),
            code: None,
            reason: "RowBinary encode: encoding error for column 'source_ip': invalid IP address"
                .to_string(),
            row_json: None,
        }];

        let dead_letters = rejected_entries(&payloads, &failed);
        assert_eq!(dead_letters.len(), 1);
        assert_eq!(
            dead_letters[0].reason,
            "clickhouse_permanent_reject table=dfe.main: RowBinary encode: encoding error for column 'source_ip': invalid IP address"
        );
        assert!(
            !dead_letters[0].reason.contains(refused),
            "the reason is logged, so it names the column, never its value"
        );
        assert!(
            String::from_utf8_lossy(&dead_letters[0].payload).contains(refused),
            "the payload carries the row the value is in"
        );
        assert_eq!(dead_letters[0].destination.as_deref(), Some("dfe.main"));
        let source = dead_letters[0]
            .source
            .as_ref()
            .expect("a rejected row names its source");
        assert_eq!(
            (source.topic.as_deref(), source.partition, source.offset),
            (Some("dfe-events"), Some(3), Some(77))
        );
        assert!(
            matches!(
                place(&dlq, &dead_letters, in_30s()).await,
                Placement::Written
            ),
            "a working DLQ takes the row"
        );

        let spooled = spooled_lines(&dir);
        assert_eq!(spooled.len(), 1, "only the isolated row is DLQ'd");
        assert!(spooled[0].contains("invalid IP address"));
        assert!(spooled[0].contains("dfe-events"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_rejected_row_with_no_raw_payload_is_never_dlqd_empty() {
        // raw_only keeps no raw bytes -- and this repo's own guidance
        // recommends it for high-cardinality tables. DLQ'ing an empty entry and
        // committing loses the event from ClickHouse, the DLQ and Kafka at
        // once, so the inserter attaches the promoted row instead.
        let dir = dlq_dir("norawpayload");
        let dlq = file_dlq(&dir);
        let payloads: Vec<Bytes> = vec![Bytes::new()];
        let failed = vec![FailedRow {
            row_index: 0,
            offset: Some(offset("dfe-events", 0, 10)),
            code: None,
            reason: "code 117".to_string(),
            row_json: Some(br#"{"_raw":"{\"user\":\"kaz\"}"}"#.to_vec()),
        }];

        assert!(
            matches!(
                place(&dlq, &rejected_entries(&payloads, &failed), in_30s()).await,
                Placement::Written
            ),
            "a working DLQ takes the row"
        );

        let spooled = spooled_lines(&dir);
        assert_eq!(spooled.len(), 1);
        // The promoted row is a JSON object, so the DLQ writes it under `_json`.
        let entry: serde_json::Value = serde_json::from_str(&spooled[0]).expect("NDJSON entry");
        assert_eq!(
            entry["_json"],
            serde_json::json!({"_raw": "{\"user\":\"kaz\"}"}),
            "the payload must survive, not just the reason: {}",
            spooled[0]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_empty_raw_slot_falls_back_to_the_promoted_row() {
        // raw_payloads[i] is empty under raw_only, extracted_only and the whole
        // legacy_flatten path. The promoted row still holds the bytes as _raw
        // or _json.
        let row_bytes = br#"{"_raw":"{\"user\":\"kaz\"}"}"#.to_vec();
        let failed = FailedRow {
            row_index: 0,
            offset: None,
            code: None,
            reason: "code 117".to_string(),
            row_json: Some(row_bytes.clone()),
        };
        let empty: Vec<Bytes> = vec![Bytes::new()];
        assert_eq!(rejected_payload(&empty, &failed), Some(row_bytes));

        // A raw payload that IS present still wins — no re-serialisation.
        let raw: Vec<Bytes> = vec![Bytes::from_static(b"{\"user\":\"kaz\"}")];
        assert_eq!(
            rejected_payload(&raw, &failed),
            Some(b"{\"user\":\"kaz\"}".to_vec())
        );

        // Nothing at all: no DLQ entry of air, so the flush path counts it lost.
        let nothing = FailedRow {
            row_index: 0,
            offset: None,
            code: None,
            reason: "code 117".to_string(),
            row_json: None,
        };
        assert_eq!(rejected_payload(&empty, &nothing), None);
        assert!(rejected_entries(&empty, &[nothing]).is_empty());
    }

    /// The service directory as a regular file, so every write to it fails.
    fn break_the_writer(dir: &std::path::Path) -> std::path::PathBuf {
        let service = dir.join("loader");
        std::fs::remove_dir_all(&service).expect("remove the DLQ directory");
        std::fs::write(&service, b"not a directory").expect("plant a file");
        service
    }

    #[tokio::test]
    async fn an_earlier_loss_is_not_charged_to_a_later_write() {
        // The drain loses a batch on its own tick while the writer is broken.
        // Once it is fixed, a new set of dead letters is written and confirmed
        // on its own outcome, not refused for the loss before it.
        let dir = dlq_dir("earlierloss");
        let dlq = file_dlq(&dir);
        let service = break_the_writer(&dir);

        dlq.send(DlqEntry::new(
            "loader",
            "clickhouse_permanent_reject",
            b"{\"lost\":1}".to_vec(),
        ))
        .await
        .expect("queued");
        // Well past the drain's flush interval, so its tick writes the entry.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(dlq.dropped() > 0, "the broken writer lost nothing");

        std::fs::remove_file(&service).expect("remove the planted file");
        std::fs::create_dir_all(&service).expect("restore the DLQ directory");
        let dead_letters = vec![DeadLetter::from(DlqEntry::new(
            "loader",
            "clickhouse_permanent_reject",
            b"{\"kept\":1}".to_vec(),
        ))];
        assert!(
            matches!(
                place(&dlq, &dead_letters, in_30s()).await,
                Placement::Written
            ),
            "a working DLQ takes rows written after an earlier loss"
        );
        assert!(
            spooled_lines(&dir)
                .iter()
                .any(|l| l.contains("clickhouse_permanent_reject")),
            "the confirmed entry is not on disk"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn dead_letters_the_dlq_writes_are_placed() {
        let dir = dlq_dir("placed");
        let dlq = file_dlq(&dir);
        let dead_letters: Vec<DeadLetter> = (0..3)
            .map(|n| {
                DeadLetter::from(DlqEntry::new(
                    "loader",
                    "clickhouse_permanent_reject",
                    format!("{{\"n\":{n}}}").into_bytes(),
                ))
            })
            .collect();

        assert!(matches!(
            place(&dlq, &dead_letters, in_30s()).await,
            Placement::Written
        ));
        assert_eq!(spooled_lines(&dir).len(), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn dead_letters_a_stopped_dlq_refuses_come_back_whole() {
        let dir = dlq_dir("refused");
        let dlq = file_dlq(&dir);
        dlq.shutdown().await.expect("stop the drain");
        let dead_letters = vec![DeadLetter::from(DlqEntry::new(
            "loader",
            "clickhouse_permanent_reject",
            b"{}".to_vec(),
        ))];

        let started = std::time::Instant::now();
        assert!(
            matches!(
                place(&dlq, &dead_letters, in_30s()).await,
                Placement::Closed
            ),
            "a stopped DLQ was taken as a home for the rows"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a closed DLQ was retried"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A DLQ whose only backend is Kafka with a `message.max.bytes` of
    /// `ceiling`, dialling a port nothing listens on.
    fn kafka_only_dlq(ceiling: i32) -> Arc<Dlq> {
        let mut kafka = scalo::transport::KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: String::new(),
            ..scalo::transport::KafkaConfig::default()
        };
        kafka.sizing.producer.message_max_bytes = Some(ceiling);
        kafka.sizing.producer.idempotence = Some(false);
        for (key, value) in [
            ("statistics.interval.ms", "0"),
            ("reconnect.backoff.max.ms", "100"),
            ("log_level", "0"),
        ] {
            kafka
                .sizing
                .producer_librdkafka
                .insert(key.to_string(), value.to_string());
        }
        let config = scalo::dlq::DlqConfig {
            enabled: true,
            mode: scalo::dlq::DlqMode::KafkaOnly,
            file: scalo::dlq::FileDlqConfig {
                enabled: false,
                ..scalo::dlq::FileDlqConfig::default()
            },
            kafka: scalo::dlq::KafkaDlqConfig {
                enabled: true,
                send_timeout_ms: 300,
                ..scalo::dlq::KafkaDlqConfig::default()
            },
            // Unset, a payload over the ceiling is cut to fit it.
            max_payload_bytes: Some(usize::MAX),
            ..scalo::dlq::DlqConfig::default()
        };
        Arc::new(
            Dlq::spawn(&config, "loader", Some(&kafka), CancellationToken::new())
                .expect("spawn a Kafka-only DLQ"),
        )
    }

    /// A dead letter for the gRPC record `seq`, with `bytes` of binary payload,
    /// which the DLQ writes as base64.
    fn dead_letter_for(seq: i64, bytes: usize) -> DeadLetter {
        DlqEntry::new("loader", "clickhouse_permanent_reject", vec![0xff; bytes])
            .with_source(scalo::dlq::DlqSource::kafka("main_land", 0, seq))
            .into()
    }

    #[tokio::test]
    async fn a_dead_letter_over_a_kafka_only_dlqs_ceiling_is_dropped_counted_and_not_retried() {
        // 8 000 binary bytes fit a 10 000-byte ceiling raw, and not once base64
        // grows them by a third: no retry can ever land it.
        let dlq = kafka_only_dlq(10_000);
        assert!(dlq.is_enabled(), "the Kafka backend built");
        assert!(dlq.refusal(&dead_letter_for(41, 8_000)).is_some());

        for holds_answers in [false, true] {
            let mut orchestrator = Orchestrator::new(Config::default());
            orchestrator.holds_answers = holds_answers;
            orchestrator.acks.admit(41);

            let recorder = crate::metrics::counting::CountingRecorder::default();
            let _local = metrics::set_default_local_recorder(&recorder);
            let started = std::time::Instant::now();
            settle(
                &mut orchestrator,
                Some(&dlq),
                vec![dead_letter_for(41, 8_000)],
                in_30s(),
            )
            .await;

            assert!(
                started.elapsed() < Duration::from_secs(2),
                "the refused row held the cycle for {:?}",
                started.elapsed()
            );
            assert_eq!(
                recorder.labelled(
                    crate::metrics::DEAD_LETTERS_DROPPED_TOTAL,
                    "reason",
                    "too_large"
                ),
                1,
                "the dropped row was not counted (holds_answers {holds_answers})"
            );
            assert_eq!(
                recorder.total(crate::metrics::RETRIES_TOTAL),
                0,
                "a row no retry can land was retried"
            );
            assert!(
                orchestrator.unsettled.is_empty() && orchestrator.unsettled.offsets().is_empty(),
                "the refused row was held, which pins a Kafka commit for good"
            );
            assert_eq!(orchestrator.stats().messages_dlq, 0);
            let released = orchestrator.acks.take_settled();
            if holds_answers {
                assert_eq!(
                    released,
                    vec![(DeliveryStatus::Dropped, vec![41])],
                    "the sender was not answered as a drop"
                );
            } else {
                assert!(released.is_empty(), "nothing was admitted to release");
                assert_eq!(
                    committed(&mut orchestrator),
                    [41],
                    "the dropped row's offset never commits"
                );
            }
        }
        dlq.shutdown().await.expect("stop the DLQ");
    }

    /// `RefusedEntries` cannot be built outside scalo, so the broker's answer is
    /// stood in for by the predicate `split_refused` takes.
    #[test]
    fn the_entries_a_refusal_names_split_from_the_rest() {
        let entries: Vec<DeadLetter> = (1..=4).map(|seq| dead_letter_for(seq, 8)).collect();
        let named = |entry: &DeadLetter| {
            entry
                .source
                .as_ref()
                .and_then(|s| s.offset)
                .is_some_and(|offset| offset % 2 == 0)
        };

        let (dropped, placed) = split_refused(&entries, named);
        assert_eq!(dropped.len(), 2);
        assert_eq!(placed.len(), 2);
        assert!(dropped.iter().all(named) && !placed.iter().any(named));

        let (dropped, placed) = split_refused(&entries, |_| false);
        assert!(dropped.is_empty() && placed.len() == 4);
    }

    #[test]
    fn a_dead_letter_the_broker_refused_is_counted_lost_and_answered_dropped() {
        for holds_answers in [false, true] {
            let mut orchestrator = Orchestrator::new(Config::default());
            orchestrator.holds_answers = holds_answers;
            orchestrator.acks.admit(41);
            let recorder = crate::metrics::counting::CountingRecorder::default();
            let _local = metrics::set_default_local_recorder(&recorder);

            orchestrator.drop_broker_refused(&[dead_letter_for(41, 8)]);

            assert_eq!(
                recorder.labelled(
                    crate::metrics::DEAD_LETTERS_DROPPED_TOTAL,
                    "reason",
                    "too_large"
                ),
                1,
                "the refused row was not counted (holds_answers {holds_answers})"
            );
            assert_eq!(recorder.total(crate::metrics::RETRIES_TOTAL), 0);
            let released = orchestrator.acks.take_settled();
            if holds_answers {
                assert_eq!(released, vec![(DeliveryStatus::Dropped, vec![41])]);
            } else {
                assert_eq!(released.len(), 0);
            }
        }
    }

    /// The offsets a cycle with no batch commits.
    fn committed(orchestrator: &mut Orchestrator) -> Vec<i64> {
        let commit = orchestrator.cycle_commit(Vec::new(), Vec::new());
        commit.iter().map(|off| off.offset).collect()
    }

    /// A commit made at receipt that the broker refused is owed whole. A row still
    /// held below it would send the partition back over rows already written.
    #[test_case::test_case(true, &[9] ; "committed at receipt")]
    #[test_case::test_case(false, &[4] ; "committed once written")]
    fn a_held_row_lowers_only_a_commit_made_once_written(at_receipt: bool, want: &[i64]) {
        let mut orchestrator = Orchestrator::new(Config::default());
        orchestrator.commits_at_receipt = at_receipt;
        let at = |offset| KafkaOffset::new("events_land", 0, offset);
        orchestrator.ahead.owe(&[at(3), at(9)]);
        let commit = orchestrator.cycle_commit(Vec::new(), vec![at(5)]);
        let commit: Vec<i64> = commit.iter().map(|off| off.offset).collect();
        assert_eq!(commit, want);
    }

    /// The partition's next owner reads a dropped record again, and committing it
    /// from here could move that owner's offset back.
    #[tokio::test]
    async fn a_dropped_record_is_not_committed_once_its_partition_moves() {
        for revoked in [false, true] {
            let mut orchestrator = Orchestrator::new(Config::default());
            let dropped = vec![dead_letter_on("dfe_loader_dlq", 5)];
            settle(&mut orchestrator, None, dropped, in_30s()).await;
            if revoked {
                orchestrator.purge_partition(
                    "dfe_loader_dlq",
                    0,
                    &mut [],
                    &mut BufferManager::new(&crate::config::BufferConfig::default()),
                    &mut PendingSchemaBuffer::new(PendingSchemaConfig::from_schema_config(
                        &crate::config::SchemaConfig::default(),
                    )),
                );
            }
            let commit = committed(&mut orchestrator);
            assert_eq!(commit, if revoked { vec![] } else { vec![5] });
        }
    }

    /// The intake checks a record before autoparse rewrites it, so what the parser
    /// writes has to stay inside the same bounds.
    #[test]
    fn an_autoparsed_record_stays_inside_the_intake_guards() {
        let mut config = Config::default();
        config.routing.external_topics = vec![crate::config::ExternalTopic {
            topic: "dfe.events".to_string(),
            org_id: "acme".to_string(),
            allowed_org_ids: vec![],
            source: "fw".to_string(),
            allowed_sources: vec![],
            autoparse: crate::config::AutoparseConfig {
                enabled: true,
                candidates: None,
            },
        }];
        let parsers = super::super::autoparse::Autoparsers::new(&config);
        let nested = [("<a>", "</a>"), ("<a><a/>", "</a>"), ("<a b='c'>", "</a>")]
            .into_iter()
            .flat_map(|(open, close)| {
                (28..=66).map(move |depth| (open.repeat(depth) + "1" + &close.repeat(depth), false))
            });
        let repeated = [
            "<_org_id _org_id='a'>b</_org_id>",
            "CEF:0|A|F|1.0|100|b|5|_org_id=a _org_id=b",
            "LEEF:1.0|A|F|1.0|100|_source=a\t_source=b",
            r#"{"version":"1.1","host":"h","short_message":"m","__org_id":"a","__org_id":"b"}"#,
        ]
        .map(|record| (record.to_string(), true));
        let mut parsed = 0;
        for (payload, must_parse) in nested.chain(repeated) {
            let mut orchestrator = Orchestrator::new(config.clone());
            orchestrator.received = vec![msg_at(1, payload.as_bytes())];
            orchestrator.split_received(&parsers);
            let record = &orchestrator.waiting[0].payload;
            let rewritten = *record != payload.as_bytes();
            assert!(rewritten || !must_parse, "{payload} was not parsed");
            parsed += usize::from(rewritten);
            assert!(!crate::payload::depth::nests_too_deep(record), "{payload}");
            let twice = crate::payload::header_keys::duplicated_header_key(record);
            assert_eq!(twice, None, "{payload}");
        }
        assert!(parsed > 60, "{parsed} records were parsed");
    }

    /// A dead letter of the record read from `topic` at `offset`.
    fn dead_letter_on(topic: &str, offset: i64) -> DeadLetter {
        DlqEntry::new(
            "loader",
            "clickhouse_permanent_reject table=dfe.dlq",
            b"{}".to_vec(),
        )
        .with_source(scalo::dlq::DlqSource::kafka(topic, 0, offset))
        .into()
    }

    #[tokio::test]
    async fn a_dead_letter_read_from_a_dlq_topic_is_dropped_counted_and_committed() {
        let dir = dlq_dir("dlqload");
        let dlq = file_dlq(&dir);
        let mut orchestrator = Orchestrator::new(Config::default());
        let recorder = crate::metrics::counting::CountingRecorder::default();
        let _local = metrics::set_default_local_recorder(&recorder);

        // A 64-deep record, the deepest a sender takes, is 65 deep under _json.
        let envelope = format!(r#"{{"service":"receiver","_json":{}}}"#, nested_object(64));
        let fan = fan_out_batched_records(
            vec![crate::kafka::KafkaMessage {
                payload: Bytes::from(envelope),
                topic: Arc::from("dfe_loader_dlq"),
                partition: 0,
                offset: 5,
                key: None,
                timestamp_ms: None,
                token: None,
            }],
            usize::MAX,
            PART,
            u64::MAX,
        );
        assert_eq!(
            offsets(&fan.too_deep),
            vec![5],
            "the envelope is refused for its depth"
        );
        orchestrator.dead_letter_too_deep(fan.too_deep);
        // A record that waited past the age cap for an absent dlq table.
        orchestrator.retire_pending(vec![(
            crate::kafka::KafkaMessage {
                payload: Bytes::from_static(br#"{"service":"fetcher","_json":{}}"#),
                topic: Arc::from("dfe_fetcher_dlq"),
                partition: 0,
                offset: 3,
                key: None,
                timestamp_ms: None,
                token: None,
            },
            ExpireReason::AgeExceeded {
                age_ms: 30_000,
                table: "dfe.dlq".to_string(),
            },
        )]);
        let mut dead_letters = orchestrator.take_queued_dead_letters();
        dead_letters.extend([
            dead_letter_on("main_land", 7),
            dead_letter_on("dfe_loader_dlq", 41),
            dead_letter_on("dfe_receiver_dlq", 9),
        ]);
        settle(&mut orchestrator, Some(&dlq), dead_letters, in_30s()).await;

        assert_eq!(
            recorder.labelled(
                crate::metrics::DEAD_LETTERS_DROPPED_TOTAL,
                "reason",
                "dlq_load"
            ),
            4,
            "every dead letter read from a DLQ topic is dropped and counted"
        );
        let spooled = spooled_lines(&dir);
        assert_eq!(
            spooled.len(),
            1,
            "only the data topic's dead letter reaches the DLQ"
        );
        assert!(spooled[0].contains("main_land"), "{}", spooled[0]);
        assert_eq!(orchestrator.stats().messages_dlq, 1);
        assert!(
            orchestrator.unsettled.is_empty(),
            "a dropped dead letter is never held"
        );
        let mut committed: Vec<(String, i64)> = orchestrator
            .cycle_commit(Vec::new(), Vec::new())
            .iter()
            .map(|o| (o.topic.to_string(), o.offset))
            .collect();
        committed.sort_unstable();
        let committed: Vec<(&str, i64)> = committed.iter().map(|(t, o)| (t.as_str(), *o)).collect();
        assert_eq!(
            committed,
            [
                ("dfe_fetcher_dlq", 3),
                ("dfe_loader_dlq", 41),
                ("dfe_receiver_dlq", 9),
                ("main_land", 7)
            ],
            "a dropped dead letter's offset commits, so its DLQ topic shows no lag"
        );
        dlq.shutdown().await.expect("stop the DLQ");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_held_dlq_retry_gives_up_before_a_push_arriving_now_would_expire() {
        let listening = Config {
            transport: "grpc".to_string(),
            grpc: crate::config::GrpcConfig {
                listen: Some("127.0.0.1:0".to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        let transport = TransportBackend::from_config(&listening, None, None)
            .await
            .expect("gRPC backend binds on an ephemeral port");
        // Nobody waits on seq 7, so the bound is a Push admitted now.
        let dead_letters = vec![dead_letter_for(7, 16)];

        // (max_hold_ms, expected give-up from now): the margin comes off a
        // hold long enough to spare it, and a shorter hold runs out in full.
        for (max_hold_ms, give_up_ms) in [(5_000, 4_000), (500, 500)] {
            let mut config = Config::default();
            config.grpc.max_hold_ms = max_hold_ms;
            let orchestrator = Orchestrator::new(config);
            let before = tokio::time::Instant::now();
            let expiry = orchestrator.held_retry_expiry(&transport, &dead_letters, in_30s());
            let after = tokio::time::Instant::now();
            let give_up = Duration::from_millis(give_up_ms);
            assert!(
                expiry >= before + give_up && expiry <= after + give_up,
                "a {max_hold_ms} ms hold gave up {:?} from now, not {give_up:?}",
                expiry - before
            );
        }

        let orchestrator = Orchestrator::new(Config::default());
        let cycle_deadline = tokio::time::Instant::now() + Duration::from_millis(100);
        assert_eq!(
            orchestrator.held_retry_expiry(&transport, &dead_letters, cycle_deadline),
            cycle_deadline,
            "the retry outlived its flush cycle"
        );
        transport.close().await.expect("close the gRPC server");
    }

    #[tokio::test]
    async fn a_dlq_that_refuses_and_recovers_holds_the_rows_then_delivers_them() {
        for holds_answers in [false, true] {
            let dir = dlq_dir(if holds_answers {
                "recoverheld"
            } else {
                "recoverpull"
            });
            let dlq = file_dlq(&dir);
            let service = break_the_writer(&dir);
            let mut orchestrator = Orchestrator::new(Config::default());
            orchestrator.holds_answers = holds_answers;
            orchestrator.acks.admit(7);

            // The writer comes back while the write is being retried.
            let restore = service.clone();
            let restored = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(700)).await;
                std::fs::remove_file(&restore).expect("remove the planted file");
                std::fs::create_dir_all(&restore).expect("restore the DLQ directory");
            });

            let recorder = crate::metrics::counting::CountingRecorder::default();
            let _local = metrics::set_default_local_recorder(&recorder);
            settle(
                &mut orchestrator,
                Some(&dlq),
                vec![dead_letter_for(7, 16)],
                in_30s(),
            )
            .await;
            restored.await.expect("restore task");

            assert!(
                recorder.labelled(crate::metrics::RETRIES_TOTAL, "stage", "dlq") >= 1,
                "the refused write was not retried (holds_answers {holds_answers})"
            );
            assert_eq!(
                orchestrator.stats().messages_dlq,
                1,
                "the row was not written once the DLQ recovered"
            );
            assert!(
                orchestrator.unsettled.is_empty(),
                "a row the DLQ took was left held"
            );
            assert!(
                spooled_lines(&dir)
                    .iter()
                    .any(|l| l.contains("clickhouse_permanent_reject")),
                "the row is not on disk"
            );
            let released = orchestrator.acks.take_settled();
            if holds_answers {
                assert_eq!(
                    released,
                    vec![(DeliveryStatus::Rejected, vec![7])],
                    "the sender was answered before the DLQ took the row, or not at all"
                );
            } else {
                assert_eq!(released, [] as [(DeliveryStatus, Vec<u64>); 0]);
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[tokio::test]
    async fn a_too_deep_record_answers_its_sender_only_once_the_dlq_holds_it() {
        let deep = nested_object(crate::payload::depth::MAX_PARSE_DEPTH + 1);
        for holds_answers in [false, true] {
            let dir = dlq_dir(if holds_answers {
                "deepheld"
            } else {
                "deeppull"
            });
            let dlq = file_dlq(&dir);
            let mut orchestrator = Orchestrator::new(Config::default());
            orchestrator.holds_answers = holds_answers;
            // Record 5 also carried a shallow sibling, which the intake admits
            // on its own.
            if holds_answers {
                orchestrator.acks.admit(5);
            }

            orchestrator
                .dead_letter_too_deep(vec![msg_at(5, deep.as_bytes()), msg_at(6, deep.as_bytes())]);
            orchestrator
                .acks
                .settle(seq_of(5), DeliveryStatus::Delivered);
            assert!(
                orchestrator.acks.take_settled().is_empty(),
                "a sender was answered before its deep record reached the DLQ (holds_answers {holds_answers})"
            );

            let queued = orchestrator.take_queued_dead_letters();
            settle(&mut orchestrator, Some(&dlq), queued, in_30s()).await;

            assert_eq!(orchestrator.stats().messages_dlq, 2);
            let reason = crate::payload::depth::too_deep_reason();
            assert_eq!(
                spooled_lines(&dir)
                    .iter()
                    .filter(|l| l.contains(&reason))
                    .count(),
                2,
                "each deep record is on disk with its reason"
            );
            let released = orchestrator.acks.take_settled();
            if holds_answers {
                assert_eq!(
                    released,
                    vec![(DeliveryStatus::Rejected, vec![5, 6])],
                    "a sender waiting on a deep record was not answered on the DLQ's outcome"
                );
                assert_eq!(orchestrator.acks.open(), 0);
            } else {
                assert!(released.is_empty(), "nothing was admitted to release");
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn a_rejected_batch_is_counted_by_code_and_names_the_rows_with_none() {
        let mut failed = rejected_rows(4, "refused");
        failed[0].code = Some(469);
        failed[1].code = Some(117);
        failed[3].code = Some(469);
        let manager =
            scalo::metrics::MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        let metrics = Metrics::new(&manager);
        let recorder = crate::metrics::counting::CountingRecorder::default();
        let _local = metrics::set_default_local_recorder(&recorder);

        let logged = note_permanent_rejects(Some(&metrics), "dfe.main", &failed);

        let want = [("117", 1), ("469", 2), ("none", 1)];
        assert_eq!(
            logged,
            want.map(|(code, rows)| (code.to_string(), rows)).into()
        );
        let counter = crate::metrics::names::PERMANENT_REJECT_TOTAL;
        for (code, rows) in want {
            assert_eq!(recorder.labelled(counter, "code", code), rows, "{code}");
        }
        assert_eq!(recorder.labelled(counter, "table", "dfe.main"), 4);
    }

    /// Rows 0 and 2 carry payloads; row 1 carries neither a raw payload nor a
    /// serialised row, which the inserter never produces, so it is built here.
    fn a_batch_with_one_unplaceable_row() -> (Vec<Bytes>, Vec<KafkaOffset>, Vec<FailedRow>) {
        let payloads: Vec<Bytes> = vec![
            Bytes::from_static(b"{\"n\":0}"),
            Bytes::new(),
            Bytes::from_static(b"{\"n\":2}"),
        ];
        let batch: Vec<KafkaOffset> = (40..43).map(|off| offset("dfe-events", 0, off)).collect();
        let failed: Vec<FailedRow> = batch
            .iter()
            .enumerate()
            .map(|(row_index, offset)| FailedRow {
                row_index,
                offset: Some(offset.clone()),
                code: None,
                reason: "code 117".to_string(),
                row_json: None,
            })
            .collect();
        (payloads, batch, failed)
    }

    #[test]
    fn a_rejected_row_with_nothing_for_the_dlq_holds_the_commit_below_it_on_kafka() {
        let (payloads, batch, failed) = a_batch_with_one_unplaceable_row();
        let mut dead_letters = Vec::new();
        let unplaceable = queue_rejected("dfe.main", &payloads, &failed, &mut dead_letters);
        assert_eq!(
            dead_letters.len(),
            2,
            "the rows with payloads go to the DLQ"
        );

        let mut orchestrator = Orchestrator::new(Config::default());
        orchestrator.hold_unplaceable("dfe.main", &unplaceable, true);

        let to_commit = committable_offsets(batch, &orchestrator.unsettled.offsets());
        assert_eq!(
            to_commit.iter().map(|o| o.offset).max(),
            Some(40),
            "the commit passed a rejected row that only a Kafka re-read can place"
        );
        assert!(
            orchestrator.unsettled.is_empty(),
            "a row with nothing to retry paused intake"
        );
    }

    #[test]
    fn a_rejected_row_with_nothing_for_the_dlq_holds_nothing_where_nothing_re_delivers() {
        let (payloads, _, failed) = a_batch_with_one_unplaceable_row();
        let mut dead_letters = Vec::new();
        let unplaceable = queue_rejected("dfe.main", &payloads, &failed, &mut dead_letters);

        let mut orchestrator = Orchestrator::new(Config::default());
        orchestrator.hold_unplaceable("dfe.main", &unplaceable, false);

        assert!(
            orchestrator.unsettled.offsets().is_empty(),
            "a floor was held for a row no transport will deliver again"
        );
    }

    #[test]
    fn a_batch_held_for_an_absent_table_is_taken_for_the_default_table() {
        let mut orchestrator = Orchestrator::new(Config::default());
        let mut buffers = staged_buffers();
        for off in 100..105 {
            buffered_row(&mut buffers, "dfe.gone", 0, off);
        }
        for off in 200..205 {
            buffered_row(&mut buffers, "dfe.kept", 1, off);
        }
        // Dead letters read from a DLQ topic, whose table is absent too.
        for off in 300..305 {
            buffers.push(
                "dfe.dlq",
                serde_json::json!({"id": off}).as_object().unwrap().clone(),
                Some(offset("dfe_loader_dlq", 2, off)),
                None,
            );
        }
        for batch in buffers.get_ready_for_flush() {
            orchestrator.unsettled.hold(batch, false);
        }
        let mut absent =
            super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY);
        absent.insert("dfe.gone", std::time::Instant::now());
        absent.insert("dfe.dlq", std::time::Instant::now());

        let held = orchestrator.take_unsettled_for(&absent, "dfe.main");

        let mut taken: Vec<(String, usize, Vec<i64>)> = held
            .batches
            .iter()
            .map(|b| {
                let offsets = b.offsets.iter().map(|o| o.offset).collect();
                (b.table.to_string(), b.rows.len(), offsets)
            })
            .collect();
        taken.sort();
        assert_eq!(
            taken,
            vec![
                ("dfe.dlq".to_string(), 5, (300..305).collect()),
                ("dfe.kept".to_string(), 5, (200..205).collect()),
                ("dfe.main".to_string(), 5, (100..105).collect()),
            ],
            "only the batch for the absent table moves, with its rows and offsets, and dead letters never do"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_dead_letter_batch_is_dropped_only_once_its_table_is_missing_past_the_age_cap() {
        let mut orchestrator = Orchestrator::new(Config::default());
        let recorder = crate::metrics::counting::CountingRecorder::default();
        let _local = metrics::set_default_local_recorder(&recorder);
        let cap = Duration::from_secs(orchestrator.config.schema.pending_max_age_secs);
        let mut buffers = staged_buffers();
        for off in 200..205 {
            buffered_row(&mut buffers, "dfe.kept", 1, off);
        }
        for off in 300..305 {
            buffers.push(
                "dfe.dlq",
                serde_json::json!({"id": off}).as_object().unwrap().clone(),
                Some(offset("dfe_loader_dlq", 2, off)),
                None,
            );
        }
        for batch in buffers.get_ready_for_flush() {
            orchestrator.unsettled.hold(batch, false);
        }
        let absent =
            super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY);
        let dropped = |recorder: &crate::metrics::counting::CountingRecorder| {
            recorder.labelled(
                crate::metrics::DEAD_LETTERS_DROPPED_TOTAL,
                "reason",
                "dlq_load",
            )
        };
        let tables = |held: &Held| {
            let mut out: Vec<String> = held.batches.iter().map(|b| b.table.to_string()).collect();
            out.sort();
            out
        };

        // An outage keeps both past the cap, and one more failure of any other
        // kind starts a missing table's age over.
        let nearly = cap.saturating_sub(Duration::from_secs(1));
        for (waited, missing) in [
            (cap * 10, true),
            (nearly, false),
            (cap, true),
            (nearly, true),
        ] {
            tokio::time::advance(waited).await;
            let held = orchestrator.take_unsettled_for(&absent, "dfe.main");
            assert_eq!(tables(&held), ["dfe.dlq", "dfe.kept"]);
            assert_eq!(dropped(&recorder), 0);
            for batch in held.batches {
                orchestrator.unsettled.hold(batch, missing);
            }
            orchestrator.unsettled.rearm();
        }

        tokio::time::advance(Duration::from_secs(1)).await;
        let held = orchestrator.take_unsettled_for(&absent, "dfe.main");

        assert_eq!(
            tables(&held),
            ["dfe.kept"],
            "a batch for any other table is retried past the cap"
        );
        assert_eq!(dropped(&recorder), 5, "each dropped row is counted");
        assert_eq!(
            committed(&mut orchestrator),
            [304],
            "the dropped rows' last offset commits, so their DLQ topic shows no lag"
        );
    }

    #[test]
    fn a_batch_held_for_a_removed_source_leaves_the_hold_on_the_next_attempt() {
        // A batch for dfe.gone is held after its insert failed. A routing reload
        // lands, ClickHouse answers for each table the loader asks about, and
        // the hold is taken for the next attempt (#280).
        // (named before, named after, ClickHouse has the table,
        //  asked?, table the batch is taken for)
        let cases = [
            // Source removed and its table dropped: the batch follows new
            // records to the default table and its offsets with it.
            (&["gone"][..], &[][..], false, true, "dfe.main"),
            (
                &["gone", "kept"][..],
                &["kept"][..],
                false,
                true,
                "dfe.main",
            ),
            // Still routed, so its table is expected back: hold and retry.
            (&["gone"][..], &["gone"][..], false, false, "dfe.gone"),
            // Source removed but the table is there: it lands where it was routed.
            (&["gone"][..], &[][..], true, true, "dfe.gone"),
            // Routed from the payload, never by name: hold and retry.
            (&[][..], &[][..], false, false, "dfe.gone"),
        ];
        for (before, after, exists, want_asked, want_table) in cases {
            let label = format!("named {before:?} then {after:?}, table exists: {exists}");
            let mut orchestrator = Orchestrator::new(Config::default());
            let cache = SchemaCache::new(300);
            let mut absent =
                super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY)
                    .with_live_recheck(LIVE_ABSENT_RECHECK_FIRST, LIVE_ABSENT_RECHECK_CAP);
            absent.set_live(collect_pre_warm_tables(&routing_naming(before)));
            let mut buffers = staged_buffers();
            for off in 100..105 {
                buffered_row(&mut buffers, "dfe.gone", 0, off);
            }
            for batch in buffers.get_ready_for_flush() {
                orchestrator.unsettled.hold(batch, false);
            }

            let _ = tables_to_warm(&routing_naming(after), &mut absent, &cache);
            let asked = orchestrator.retired_held_tables(&absent, "dfe.main");
            for table in &asked {
                if exists {
                    absent.remove(table);
                } else {
                    record_table_absent(&mut absent, &cache, table, std::time::Instant::now());
                }
            }
            let held = orchestrator.take_unsettled_for(&absent, "dfe.main");

            assert_eq!(!asked.is_empty(), want_asked, "{label}: asked {asked:?}");
            let taken: Vec<(String, Vec<i64>)> = held
                .batches
                .iter()
                .map(|b| {
                    let offsets = b.offsets.iter().map(|o| o.offset).collect();
                    (b.table.to_string(), offsets)
                })
                .collect();
            assert_eq!(
                taken,
                vec![(want_table.to_string(), (100..105).collect())],
                "{label}: the batch keeps every row and offset, so landing it commits past them"
            );
        }
    }

    #[test]
    fn a_table_already_known_absent_or_the_default_is_not_asked_again() {
        // (held table, marked absent, asked?)
        let cases = [
            ("dfe.gone", false, true),
            ("dfe.gone", true, false),
            ("dfe.main", false, false),
        ];
        for (table, marked, want_asked) in cases {
            let mut orchestrator = Orchestrator::new(Config::default());
            let cache = SchemaCache::new(300);
            let mut absent =
                super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY);
            absent.set_live(collect_pre_warm_tables(&routing_naming(&["gone"])));
            absent.set_live(collect_pre_warm_tables(&routing_naming(&[])));
            if marked {
                record_table_absent(&mut absent, &cache, table, std::time::Instant::now());
            }
            let mut buffers = staged_buffers();
            for off in 100..105 {
                buffered_row(&mut buffers, table, 0, off);
            }
            for batch in buffers.get_ready_for_flush() {
                orchestrator.unsettled.hold(batch, false);
            }

            let asked = orchestrator.retired_held_tables(&absent, "dfe.main");

            assert_eq!(!asked.is_empty(), want_asked, "{table}, marked {marked}");
        }
    }

    fn inserter_for(config: &Config) -> Inserter {
        let ch_config: crate::clickhouse::ClickHouseConfig = (&config.clickhouse).into();
        let http_client = Arc::new(ClickHouseQueryClient::new(&ch_config).expect("query client"));
        let ch_client =
            crate::clickhouse::client_http::build_client(&ch_config).expect("insert client");
        build_inserter(config, http_client, ch_client)
    }

    /// A flush out of time before it reaches a batch says nothing of its table, so
    /// a missing one goes on ageing.
    #[tokio::test]
    async fn a_batch_a_flush_never_reached_keeps_its_tables_missing_age() {
        let config = Config {
            transport: "grpc".to_string(),
            grpc: crate::config::GrpcConfig {
                listen: Some("127.0.0.1:0".to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        let transport = TransportBackend::from_config(&config, None, None)
            .await
            .expect("gRPC backend binds on an ephemeral port");
        let inserter = inserter_for(&config);
        let mut orchestrator = Orchestrator::new(config);
        orchestrator.insert_limit = InsertLimit::Until(Some(tokio::time::Instant::now()));
        let batch = FlushBatch {
            table: "dfe.gone".into(),
            rows: vec![serde_json::Map::new()],
            offsets: vec![KafkaOffset::new("t", 0, 7)],
            raw_payloads: Vec::new(),
            reserved: Vec::new(),
        };
        orchestrator.unsettled.hold(batch, true);
        let held = orchestrator.unsettled.take().batches;

        orchestrator
            .flush_batches_transport(&inserter, &transport, None, held, Vec::new())
            .await;

        let expired = orchestrator
            .unsettled
            .take_missing_past(Duration::ZERO, |_| true);
        assert_eq!(expired.len(), 1, "the table's missing age was forgotten");
    }

    #[test]
    fn the_schema_settings_reach_the_inserter() {
        let mut config = Config::default();
        config.schema.cache_ttl_secs = 60;
        config.schema.refresh_on_error = false;

        let inserter = inserter_for(&config);

        assert_eq!(
            inserter.encoder_schema_ttl(),
            Duration::from_secs(60),
            "schema.cache_ttl_secs must reach the RowBinary encoder's cache"
        );
        assert!(!inserter.refreshes_on_error());
    }

    #[test]
    fn the_clickhouse_timeouts_reach_the_inserter() {
        let mut config = Config::default();
        config.clickhouse.request_timeout_ms = 1_500;
        config.clickhouse.insert_timeout_ms = 2_500;

        let inserter = inserter_for(&config);

        assert_eq!(
            inserter.timeouts(),
            crate::clickhouse::Timeouts {
                request: Duration::from_millis(1_500),
                insert: Duration::from_millis(2_500),
            }
        );
    }

    #[test]
    fn the_default_schema_settings_keep_300_s_and_refresh_on_error() {
        let inserter = inserter_for(&Config::default());

        assert_eq!(inserter.encoder_schema_ttl(), Duration::from_secs(300));
        assert!(inserter.refreshes_on_error());
    }

    fn cached_schema(table: &str) -> crate::clickhouse::TableSchema {
        crate::clickhouse::TableSchema {
            database: "dfe".to_string(),
            table: table.to_string(),
            columns: Vec::new(),
            comment: String::new(),
        }
    }

    #[test]
    fn a_dropped_table_leaves_the_background_schema_refresh() {
        // A zero TTL puts every cached schema inside the refresh window at once.
        let cache = SchemaCache::with_config(crate::clickhouse::SchemaCacheConfig {
            ttl_secs: 0,
            ..Default::default()
        });
        cache.insert("dfe.gone".to_string(), cached_schema("dfe.gone"));
        cache.insert("dfe.kept".to_string(), cached_schema("dfe.kept"));
        let mut absent =
            super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY);

        let outcome =
            record_table_absent(&mut absent, &cache, "dfe.gone", std::time::Instant::now());

        assert_eq!(outcome, super::super::types::AbsentOutcome::Recorded);
        assert!(absent.contains("dfe.gone"), "new records still divert");
        assert_eq!(
            cache.tables_needing_refresh(),
            vec!["dfe.kept".to_string()],
            "the dropped table stays on the 60 s refresh for the life of the process"
        );
    }

    fn routing_naming(tables: &[&str]) -> crate::config::RoutingConfig {
        let mut routing = crate::config::RoutingConfig::default();
        for (n, table) in tables.iter().enumerate() {
            routing
                .source_to_table
                .insert(format!("source{n}"), (*table).to_string());
        }
        routing
    }

    #[test]
    fn a_routing_reload_clears_the_absent_mark_of_a_table_it_names() {
        // The reload that adds a source arrives before its table exists, and a
        // later reload finds it. Either way the named table is resolved again
        // rather than trusted absent for the rest of the TTL (#275).
        // (marked absent, routing names, resolved again?)
        let cases = [
            ("acme", &["acme"][..], true),
            ("acme", &["other"][..], false),
            ("acme", &[][..], false),
        ];
        for (marked, named, resolved_again) in cases {
            let cache = SchemaCache::new(300);
            let mut absent =
                super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY)
                    .with_live_recheck(LIVE_ABSENT_RECHECK_FIRST, LIVE_ABSENT_RECHECK_CAP);
            let marked = format!("dfe.{marked}");
            record_table_absent(&mut absent, &cache, &marked, std::time::Instant::now());
            let routing = routing_naming(named);
            let named: Vec<String> = named.iter().map(|t| format!("dfe.{t}")).collect();

            let warm = tables_to_warm(&routing, &mut absent, &cache);

            assert_eq!(
                warm.contains(&marked),
                resolved_again,
                "marked {marked}, routing names {named:?}"
            );
            assert_eq!(
                absent.contains(&marked),
                !resolved_again,
                "marked {marked}, routing names {named:?}"
            );
        }
    }

    fn routing_versions(versions: &[(&str, &str)]) -> crate::config::RoutingConfig {
        let mut routing = routing_naming(&["rcproof"]);
        routing.org_routes = vec![crate::config::OrgRoute {
            org_id: "acme".to_string(),
            database: None,
        }];
        routing.table_schema_versions = Some(
            versions
                .iter()
                .map(|(table, version)| ((*table).to_string(), (*version).to_string()))
                .collect(),
        );
        routing
    }

    #[test]
    fn a_reload_that_moves_a_table_s_schema_version_re_reads_that_table_alone() {
        // A deploy that adds a column moves only the table's version in the
        // loader's config, and a cached schema leaves the column NULL until its TTL.
        let no_versions: crate::config::RoutingConfig =
            serde_json::from_str(r#"{"source_to_table": {"rcproof": "rcproof"}}"#)
                .expect("an overlay with no versions loads");
        assert!(no_versions.table_schema_versions.is_none());

        // (versions before, versions after, tables re-read)
        let cases: [(&[(&str, &str)], &[(&str, &str)], &[&str]); 4] = [
            (
                &[("rcproof", "1.0.0")],
                &[("rcproof", "2.0.0")],
                &["acme.rcproof", "dfe.rcproof"],
            ),
            (&[("rcproof", "1.0.0")], &[("rcproof", "1.0.0")], &[]),
            (
                &[],
                &[("rcproof", "1.0.0")],
                &["acme.rcproof", "dfe.rcproof"],
            ),
            (&[("rcproof", "1.0.0")], &[], &[]),
        ];
        for (before, after, want) in cases {
            let cache = Arc::new(SchemaCache::new(300));
            let inserter = inserter_for(&Config::default()).with_schema_cache(Arc::clone(&cache));
            let cached = ["acme.rcproof", "dfe.main", "dfe.rcproof"];
            for table in cached {
                cache.insert(table.to_string(), cached_schema(table));
            }

            let moved = forget_moved_schemas(
                &routing_versions(before),
                &routing_versions(after),
                &inserter,
            );

            let re_read: Vec<&str> = cached
                .into_iter()
                .filter(|table| cache.get(table).is_none())
                .collect();
            assert_eq!(re_read, want, "versions {before:?} then {after:?}");
            let mut absent =
                super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY);
            let warm = tables_to_warm(&routing_versions(after), &mut absent, &cache);
            let mut want: Vec<String> = want
                .iter()
                .filter(|table| table.starts_with("dfe."))
                .map(|table| (*table).to_string())
                .collect();
            assert_eq!(
                warm, want,
                "the reload's pre-warm reads the moved table again, versions {before:?} then {after:?}"
            );
            assert_eq!(
                listed_to_reread(&routing_versions(after), &moved, &cache),
                want,
                "the listed read, versions {before:?} then {after:?}"
            );
            let read = want
                .iter()
                .map(|_| listed_resolution(cached_schema("rcproof")));
            assert_eq!(not_read(warm, &read.collect()), [] as [String; 0]);

            // A table with no fresh schema is read whether or not its version moved,
            // and a moved one whether or not its schema is fresh.
            cache.invalidate("dfe.main");
            cache.insert("dfe.rcproof".to_string(), cached_schema("rcproof"));
            want.insert(0, "dfe.main".to_string());
            assert_eq!(
                listed_to_reread(&routing_versions(after), &moved, &cache),
                want,
                "the listed read with one table uncached, versions {before:?} then {after:?}"
            );
        }
    }

    /// The start and a reload read every listed table of an engine-written
    /// config, in the default database alone, and a hand-written one reads none.
    #[test]
    fn only_an_engine_written_config_lists_tables_to_read() {
        // (config, tables read)
        let cases: [(serde_json::Value, &[&str]); 3] = [
            (
                serde_json::json!({"source_to_table": {"a": "a"}, "default_table": "main"}),
                &[],
            ),
            (
                serde_json::json!({"table_schema_versions": {}, "default_table": "main"}),
                &["dfe.main"],
            ),
            (
                serde_json::json!({
                    "default_db": "dfe",
                    "org_routes": [{"org_id": "acme"}],
                    "default_table": "main",
                    "source_to_table": {"cisco-ios": "network", "asa": "network"},
                    "table_schema_versions": {"fw": "1.0.0", "network": "1.0.0"},
                    // An older engine's column lists are ignored.
                    "table_schemas": {"old": [{"name": "host", "type": "String"}]},
                }),
                &["dfe.fw", "dfe.main", "dfe.network"],
            ),
        ];
        for (config, want) in cases {
            let routing: crate::config::RoutingConfig =
                serde_json::from_value(config.clone()).expect("routing loads");
            assert_eq!(listed_to_read(&routing, |_, _| true), want, "{config}");
            // `{}` stays apart from an absent key when the config is written out.
            let written = serde_json::to_value(&routing).expect("routing serialises");
            assert_eq!(
                written.get("table_schema_versions").is_some(),
                config.get("table_schema_versions").is_some(),
                "{config}"
            );
        }
    }

    #[test]
    fn a_table_created_after_the_absent_mark_is_diverted_for_seconds_not_a_minute() {
        // Routing names the table at t0 and ClickHouse has no such table yet.
        let cache = SchemaCache::new(300);
        let mut absent =
            super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY)
                .with_live_recheck(LIVE_ABSENT_RECHECK_FIRST, LIVE_ABSENT_RECHECK_CAP);
        let routing = routing_naming(&["acme"]);
        let t0 = std::time::Instant::now();
        absent.set_live(collect_pre_warm_tables(&routing));
        record_table_absent(&mut absent, &cache, "dfe.acme", t0);
        assert!(
            absent.contains("dfe.acme"),
            "rows divert while it is absent"
        );

        let due = absent.expired(t0 + LIVE_ABSENT_RECHECK_FIRST);
        assert_eq!(due, vec!["dfe.acme".to_string()]);
        assert!(
            LIVE_ABSENT_RECHECK_FIRST * 4 < ABSENT_TABLE_TTL,
            "the first recheck is nowhere near the full TTL"
        );
    }

    #[test]
    fn a_genuinely_absent_table_still_falls_back_and_is_not_looked_up_per_row() {
        let cache = SchemaCache::new(300);
        let mut absent =
            super::super::types::AbsentTables::new(ABSENT_TABLE_TTL, ABSENT_TABLE_CAPACITY)
                .with_live_recheck(LIVE_ABSENT_RECHECK_FIRST, LIVE_ABSENT_RECHECK_CAP);
        absent.set_live(collect_pre_warm_tables(&routing_naming(&["gone"])));
        let t0 = std::time::Instant::now();
        record_table_absent(&mut absent, &cache, "dfe.gone", t0);

        // A thousand batches inside the first wait: every one still diverts and
        // none asks ClickHouse.
        for tick in 1..=1000u32 {
            let now = t0 + LIVE_ABSENT_RECHECK_FIRST * tick / 1001;
            assert!(absent.contains("dfe.gone"), "batch {tick} falls back");
            assert!(absent.expired(now).is_empty(), "batch {tick} made a lookup");
        }
    }

    #[test]
    fn a_batch_held_in_an_earlier_cycle_holds_a_later_cycles_commit() {
        // Partition 0: 100..105 failed to insert and wait for another attempt;
        // 105..110 land in a later cycle, which must not commit past them.
        let mut orchestrator = Orchestrator::new(Config::default());
        let mut held = staged_buffers();
        for off in 100..105 {
            buffered_row(&mut held, "dfe.foo", 0, off);
        }
        for batch in held.get_ready_for_flush() {
            orchestrator.unsettled.hold(batch, false);
        }

        let later: Vec<KafkaOffset> = (105..110).map(|off| offset("dfe-events", 0, off)).collect();
        let to_commit = committable_offsets(later, &orchestrator.unsettled.offsets());
        assert!(
            to_commit.is_empty(),
            "a later cycle committed past a held batch: {to_commit:?}"
        );

        // Once the held batch lands it is no longer held, so the next cycle
        // commits.
        let _ = orchestrator.take_unsettled();
        let later: Vec<KafkaOffset> = (105..110).map(|off| offset("dfe-events", 0, off)).collect();
        let to_commit = committable_offsets(later, &orchestrator.unsettled.offsets());
        assert_eq!(to_commit.iter().map(|o| o.offset).max(), Some(109));
    }

    // ========================================================================
    // Cycle-wide commit watermark
    // ========================================================================

    /// The offsets of one cycle that wrote `written` its commit covers, less any
    /// the ledger adds for the row just below a held one.
    fn committable_offsets(
        written: Vec<KafkaOffset>,
        withheld: &[KafkaOffset],
    ) -> Vec<KafkaOffset> {
        let commit = WrittenAhead::default().release(written.clone(), withheld);
        written
            .into_iter()
            .filter(|off| commit.iter().any(|c| c.place() == off.place()))
            .collect()
    }

    #[tokio::test]
    async fn a_withheld_offset_is_never_buried_by_a_committed_one() {
        // The default DFE shape: one topic, one partition, two tables via
        // source_to_table. scalo's build_commit_tpl SETS the partition to the
        // highest offset + 1, so committing dfe.foo's batch on its own stores
        // 103 and offset 101 becomes unreachable -- not in ClickHouse, not in
        // the DLQ, and the consumer resumes past it.
        let foo = vec![offset("dfe-events", 0, 100), offset("dfe-events", 0, 102)];
        let bar = vec![offset("dfe-events", 0, 101)];

        let to_commit = committable_offsets(foo, &bar);

        let highest = to_commit.iter().map(|o| o.offset).max();
        assert_eq!(
            highest,
            Some(100),
            "the watermark must stop below the withheld offset, not at 102"
        );
        assert!(
            to_commit.iter().all(|o| o.offset < 101),
            "nothing at or above the withheld offset may commit"
        );
    }

    #[test]
    fn the_watermark_does_not_depend_on_batch_order() {
        // get_ready_for_flush iterates an FxHashMap, so batch order is
        // nondeterministic. One watermark per cycle cannot rewind.
        let withheld = vec![offset("t", 0, 55)];
        let ascending = committable_offsets(
            vec![offset("t", 0, 50), offset("t", 0, 60), offset("t", 0, 54)],
            &withheld,
        );
        let descending = committable_offsets(
            vec![offset("t", 0, 60), offset("t", 0, 54), offset("t", 0, 50)],
            &withheld,
        );
        let mut a: Vec<i64> = ascending.iter().map(|o| o.offset).collect();
        let mut b: Vec<i64> = descending.iter().map(|o| o.offset).collect();
        a.sort_unstable();
        b.sort_unstable();
        assert_eq!(a, vec![50, 54]);
        assert_eq!(a, b);
    }

    #[test]
    fn a_withhold_on_one_partition_does_not_hold_another() {
        // The watermark is per partition, so a table stuck on partition 0 must
        // not stall partition 1's progress.
        let committable = vec![
            offset("dfe-events", 0, 100),
            offset("dfe-events", 1, 500),
            offset("other", 0, 900),
        ];
        let withheld = vec![offset("dfe-events", 0, 99)];

        let to_commit = committable_offsets(committable, &withheld);
        let mut got: Vec<(i32, i64)> = to_commit
            .iter()
            .map(|o| (o.partition, o.offset))
            .collect::<Vec<_>>();
        got.sort_unstable();
        assert_eq!(got, vec![(0, 900), (1, 500)]);
    }

    #[test]
    fn nothing_withheld_commits_everything() {
        let committable = vec![offset("t", 0, 1), offset("t", 1, 2)];
        assert_eq!(committable_offsets(committable, &[]).len(), 2);
    }

    #[test]
    fn a_topic_only_named_in_the_withheld_pile_blocks_nothing_else() {
        let to_commit = committable_offsets(
            vec![offset("a", 0, 10)],
            &[offset("b", 0, 1), offset("a", 0, 11)],
        );
        assert_eq!(to_commit.len(), 1);
        assert_eq!(to_commit[0].offset, 10);
    }

    // ========================================================================
    // Offsets still held in a buffer
    // ========================================================================

    /// Buffer manager whose thresholds only a 5-row table can trip, so a
    /// sibling table is left buffered exactly as it is in the running pipeline.
    fn staged_buffers() -> BufferManager {
        let mut buffer = Config::default().buffer;
        buffer.flush_rows = 5;
        buffer.flush_age_secs = 3600;
        BufferManager::new(&buffer)
    }

    fn buffered_row(m: &mut BufferManager, table: &str, partition: i32, off: i64) {
        m.push(
            table,
            serde_json::json!({"id": off}).as_object().unwrap().clone(),
            Some(offset("dfe-events", partition, off)),
            None,
        );
    }

    #[test]
    fn a_buffered_offset_holds_the_watermark_below_it() {
        // Partition 0 feeds dfe.foo at 100 and 102 and dfe.bar at 101.
        // Only dfe.foo trips the row threshold, so 101 exists nowhere but
        // memory and a crash would lose it.
        let mut buffers = staged_buffers();
        buffered_row(&mut buffers, "dfe.foo", 0, 100);
        buffered_row(&mut buffers, "dfe.bar", 0, 101);
        buffered_row(&mut buffers, "dfe.foo", 0, 102);
        for off in 103..106 {
            buffered_row(&mut buffers, "dfe.foo", 0, off);
        }

        let flushed = buffers.get_ready_for_flush();
        assert_eq!(flushed.len(), 1, "only dfe.foo reached 5 rows");
        let committable: Vec<KafkaOffset> = flushed.into_iter().flat_map(|b| b.offsets).collect();

        let to_commit = committable_offsets(committable, &buffers.lowest_pending_offsets());

        assert_eq!(
            to_commit.iter().map(|o| o.offset).max(),
            Some(100),
            "the watermark must stop below the offset still in the bar buffer"
        );
    }

    #[test]
    fn an_empty_buffer_leaves_the_watermark_where_it_was() {
        // Nothing buffered means nothing to hold back: the flushed batch
        // commits in full.
        let mut buffers = staged_buffers();
        for off in 100..105 {
            buffered_row(&mut buffers, "dfe.foo", 0, off);
        }

        let flushed = buffers.get_ready_for_flush();
        let committable: Vec<KafkaOffset> = flushed.into_iter().flat_map(|b| b.offsets).collect();
        assert_eq!(committable.len(), 5);

        let still_buffered = buffers.lowest_pending_offsets();
        assert!(still_buffered.is_empty());

        let to_commit = committable_offsets(committable, &still_buffered);
        assert_eq!(to_commit.iter().map(|o| o.offset).max(), Some(104));
    }

    #[test]
    fn two_tables_buffering_different_partitions_hold_only_their_own() {
        // dfe.bar holds partition 1 only, so partition 0 must still advance.
        let mut buffers = staged_buffers();
        for off in 200..205 {
            buffered_row(&mut buffers, "dfe.foo", 0, off);
        }
        buffered_row(&mut buffers, "dfe.bar", 1, 7);

        let flushed = buffers.get_ready_for_flush();
        let committable: Vec<KafkaOffset> = flushed.into_iter().flat_map(|b| b.offsets).collect();

        let to_commit = committable_offsets(committable, &buffers.lowest_pending_offsets());
        let mut got: Vec<(i32, i64)> = to_commit.iter().map(|o| (o.partition, o.offset)).collect();
        got.sort_unstable();
        assert_eq!(
            got,
            vec![(0, 200), (0, 201), (0, 202), (0, 203), (0, 204)],
            "partition 0 commits in full; partition 1 never entered the batch"
        );
    }

    fn waiting_on_a_schema(
        partition: i32,
        off: i64,
    ) -> super::super::pending_schema::PendingSchemaBuffer {
        let mut pending = super::super::pending_schema::PendingSchemaBuffer::new(
            PendingSchemaConfig::from_schema_config(&crate::config::SchemaConfig::default()),
        );
        let msg = crate::kafka::KafkaMessage {
            payload: Bytes::from_static(b"{}"),
            topic: Arc::from("dfe-events"),
            partition,
            offset: off,
            key: None,
            timestamp_ms: None,
            token: None,
        };
        pending
            .enqueue("dfe.unresolved".into(), msg)
            .expect("room to wait");
        pending
    }

    #[test]
    fn a_message_waiting_on_its_schema_holds_the_watermark_below_it() {
        // Partition 0: 100 waits on its schema, 101..105 insert.
        let mut buffers = staged_buffers();
        for off in 101..106 {
            buffered_row(&mut buffers, "dfe.foo", 0, off);
        }
        let pending = waiting_on_a_schema(0, 100);

        let flushed = buffers.get_ready_for_flush();
        let committable: Vec<KafkaOffset> = flushed.into_iter().flat_map(|b| b.offsets).collect();
        let to_commit = committable_offsets(
            committable,
            &unplaced_offsets(std::iter::empty(), &buffers, &pending),
        );

        assert!(
            to_commit.is_empty(),
            "the watermark passed an offset waiting on its schema: {to_commit:?}"
        );
    }

    #[test]
    fn a_message_waiting_on_another_partition_holds_nothing_here() {
        let mut buffers = staged_buffers();
        for off in 101..106 {
            buffered_row(&mut buffers, "dfe.foo", 0, off);
        }
        let pending = waiting_on_a_schema(1, 3);

        let flushed = buffers.get_ready_for_flush();
        let committable: Vec<KafkaOffset> = flushed.into_iter().flat_map(|b| b.offsets).collect();
        let to_commit = committable_offsets(
            committable,
            &unplaced_offsets(std::iter::empty(), &buffers, &pending),
        );

        assert_eq!(to_commit.iter().map(|o| o.offset).max(), Some(105));
    }

    /// Read as reservations: `current_bytes` also counts whatever else the process allocated.
    #[test]
    fn queued_dead_letters_are_tracked_until_taken() {
        let mut orchestrator = Orchestrator::new(Config::default());
        let before = orchestrator.memory_guard().reserved_bytes();
        orchestrator.queue_dead_letters(vec![
            DlqEntry::new("loader", "processing", b"12345".to_vec()).into(),
            DlqEntry::new("loader", "processing", b"678".to_vec()).into(),
        ]);
        assert_eq!(orchestrator.memory_guard().reserved_bytes(), before + 8);

        let taken = orchestrator.take_queued_dead_letters();
        assert_eq!(taken.len(), 2);
        assert_eq!(orchestrator.memory_guard().reserved_bytes(), before);
        assert!(orchestrator.take_queued_dead_letters().is_empty());
    }

    #[tokio::test]
    async fn with_no_dlq_a_dead_letter_is_counted_lost_and_never_held() {
        let mut orchestrator = Orchestrator::new(Config::default());
        settle(
            &mut orchestrator,
            None,
            vec![DlqEntry::new("loader", "processing", b"{}".to_vec()).into()],
            in_30s(),
        )
        .await;
        assert!(
            orchestrator.unsettled.is_empty(),
            "a row with nowhere to go stalled intake"
        );
        assert_eq!(orchestrator.stats().messages_dlq, 0);
    }

    #[tokio::test]
    async fn a_new_dead_letter_joins_the_hold_while_the_dlq_is_refusing() {
        let dir = dlq_dir("joinhold");
        let dlq = file_dlq(&dir);
        let mut orchestrator = Orchestrator::new(Config::default());
        orchestrator.unsettled.hold_dead_letters(vec![
            DlqEntry::new("loader", "processing", b"{}".to_vec()).into(),
        ]);

        settle(
            &mut orchestrator,
            Some(&dlq),
            vec![DlqEntry::new("loader", "processing", b"{}".to_vec()).into()],
            in_30s(),
        )
        .await;

        assert_eq!(
            orchestrator.unsettled.rows(),
            2,
            "the new row joined the hold"
        );
        assert!(
            spooled_lines(&dir).is_empty(),
            "a row went to the DLQ ahead of the ones it refused"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_full_schema_buffer_logs_its_stop_and_resume_as_a_pair() {
        let pending = waiting_on_a_schema(0, 1);
        let mut logged = false;

        log_schema_pause_edge(&mut logged, true, &pending);
        assert!(logged, "the first stop was not logged");
        log_schema_pause_edge(&mut logged, true, &pending);
        assert!(logged, "a stop still in force was logged as over");
        log_schema_pause_edge(&mut logged, false, &pending);
        assert!(!logged, "the resume was not logged");

        // A second stop inside the debounce window goes unlogged, and so does
        // the resume that follows it.
        log_schema_pause_edge(&mut logged, true, &pending);
        assert!(!logged, "a debounced stop was recorded as logged");
        log_schema_pause_edge(&mut logged, false, &pending);
        assert!(!logged);
    }

    #[test]
    fn permanent_reject_is_a_distinct_error_from_a_transient_one() {
        // The flush path branches on this: permanent goes to the DLQ,
        // transient holds the batch for another insert.
        let permanent = crate::Error::ClickHousePermanent("code 117".into());
        let transient = crate::Error::ClickHouse("connection reset".into());
        assert!(matches!(permanent, crate::Error::ClickHousePermanent(_)));
        assert!(!matches!(transient, crate::Error::ClickHousePermanent(_)));
    }

    #[tokio::test]
    async fn pre_warm_retry_succeeds_after_failures() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let shutdown = tokio_util::sync::CancellationToken::new();
        let calls_inner = Arc::clone(&calls);
        let report = pre_warm_with_retry(
            move |tables: Vec<String>| {
                let calls = Arc::clone(&calls_inner);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    // fail rounds 0 and 1, succeed from round 2 (3rd call)
                    tables.into_iter().map(|t| (t, n >= 2)).collect()
                }
            },
            vec!["dfe.late".to_string()],
            Duration::from_secs(10),
            &shutdown,
        )
        .await;
        assert_eq!(report.succeeded, vec!["dfe.late".to_string()]);
        assert_eq!(report.failed, [] as [std::string::String; 0]);
        assert!(report.rounds >= 3);
    }

    #[tokio::test]
    async fn pre_warm_retry_gives_up_at_budget() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let report = pre_warm_with_retry(
            |tables: Vec<String>| async move { tables.into_iter().map(|t| (t, false)).collect() },
            vec!["dfe.never".to_string()],
            Duration::from_millis(800),
            &shutdown,
        )
        .await;
        assert_eq!(report.succeeded, [] as [std::string::String; 0]);
        assert_eq!(report.failed, vec!["dfe.never".to_string()]);
    }

    #[tokio::test]
    async fn pre_warm_retry_cancels_on_shutdown() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let shutdown_clone = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            shutdown_clone.cancel();
        });
        let t0 = std::time::Instant::now();
        let report = pre_warm_with_retry(
            |tables: Vec<String>| async move { tables.into_iter().map(|t| (t, false)).collect() },
            vec!["dfe.x".to_string()],
            Duration::from_secs(60),
            &shutdown,
        )
        .await;
        assert!(
            t0.elapsed() < Duration::from_secs(3),
            "should cancel quickly"
        );
        assert_ne!(report.failed, [] as [std::string::String; 0]);
    }

    // ---- a partition whose lease ended is discarded before any write ----

    /// Payload each read row carries, so the memory guard tracks four bytes of it.
    const READ_PAYLOAD: &[u8] = b"abcd";

    /// Push one row read from `dfe-events`/`partition` at `off`.
    fn read_row(m: &mut BufferManager, table: &str, partition: i32, off: i64) {
        m.push_reserved(
            table,
            serde_json::Map::new(),
            Some(offset("dfe-events", partition, off)),
            Some(Bytes::from_static(READ_PAYLOAD)),
            READ_PAYLOAD.len() as u64,
            1,
        );
    }

    /// A dead letter read from `dfe-events`/`partition` at `off`.
    fn read_dead_letter(partition: i32, off: i64) -> DeadLetter {
        DlqEntry::new("loader", "processing", READ_PAYLOAD.to_vec())
            .with_source(scalo::dlq::DlqSource::kafka("dfe-events", partition, off))
            .into()
    }

    fn offsets_of(batches: &[FlushBatch]) -> Vec<(i32, i64)> {
        let mut out: Vec<(i32, i64)> = batches
            .iter()
            .flat_map(|b| &b.offsets)
            .map(|o| (o.partition, o.offset))
            .collect();
        out.sort_unstable();
        out
    }

    #[test]
    fn a_revoked_partition_is_discarded_from_every_place_that_holds_its_rows() {
        let mut orchestrator = Orchestrator::new(Config::default());
        let before = orchestrator.memory_guard().reserved_bytes();

        // Taken from the buffers for this flush: partition 0 at 1 and 11, 1 at 2.
        let mut taken = staged_buffers();
        read_row(&mut taken, "dfe.foo", 0, 1);
        read_row(&mut taken, "dfe.foo", 1, 2);
        read_row(&mut taken, "dfe.qux", 0, 11);
        let mut batches = taken.flush_all();
        // Still buffering.
        let mut buffers = staged_buffers();
        read_row(&mut buffers, "dfe.bar", 0, 3);
        read_row(&mut buffers, "dfe.bar", 1, 4);
        // Waiting on a schema: partition 0 at 5, a two-byte payload.
        let mut pending = waiting_on_a_schema(0, 5);
        // A batch whose insert failed, held for another attempt.
        let mut failed = staged_buffers();
        read_row(&mut failed, "dfe.baz", 0, 6);
        read_row(&mut failed, "dfe.baz", 1, 7);
        for batch in failed.flush_all() {
            orchestrator.unsettled.hold(batch, false);
        }
        // Split and not yet parsed: partition 0 at 12, 1 at 13. Not yet split: 14 and 15.
        let unparsed = |partition, offset| crate::kafka::KafkaMessage {
            topic: Arc::from("dfe-events"),
            partition,
            key: None,
            ..msg_at(offset, b"{}")
        };
        orchestrator.waiting = vec![unparsed(0, 12), unparsed(1, 13)];
        orchestrator.received = vec![unparsed(0, 14), unparsed(1, 15)];
        // Rows counted on receipt: 4 in this flush, 2 buffered, 1 pending, 2 held, 4 unparsed.
        let record = size_of::<crate::kafka::KafkaMessage>() as u64;
        orchestrator
            .memory_guard
            .add_bytes(4 * 3 + 4 * 2 + (2 + record) + 4 * 2 + 4 * (2 + record));
        // A dead letter the DLQ refused, and two still queued.
        orchestrator.strand_dead_letters(vec![read_dead_letter(0, 8)]);
        orchestrator.queue_dead_letters(vec![read_dead_letter(0, 9), read_dead_letter(1, 10)]);

        let records = orchestrator.discard_partition(
            "dfe-events",
            0,
            &mut batches,
            &mut buffers,
            &mut pending,
        );

        assert_eq!(records, 9, "offsets 1, 11, 3, 5, 6, 8, 9, 12 and 14");
        assert_eq!(offsets(&orchestrator.waiting), [13]);
        assert_eq!(offsets(&orchestrator.received), [15]);
        assert_eq!(
            offsets_of(&batches),
            [(1, 2)],
            "only the other partition's row is written"
        );
        assert_eq!(
            batches.len(),
            1,
            "a batch the discard emptied is not written"
        );
        assert_eq!(offsets_of(&buffers.flush_all()), [(1, 4)]);
        assert_eq!(pending.len(), 0);
        let floors: Vec<(i32, i64)> = orchestrator
            .unsettled
            .offsets()
            .into_iter()
            .map(|o| (o.partition, o.offset))
            .collect();
        assert_eq!(floors, [(1, 7)], "the held batch keeps only its other row");
        assert!(!orchestrator.unsettled.holds_dead_letters());
        let queued = orchestrator.take_queued_dead_letters();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].source.as_ref().and_then(|s| s.offset), Some(10));
        assert_eq!(
            orchestrator.memory_guard().reserved_bytes(),
            before + 4 * 3 + 2 * (2 + record),
            "only the other partition's rows in the flush, the buffer, the hold and the wait are still tracked"
        );
    }

    #[test]
    fn a_discard_of_a_partition_nothing_holds_changes_nothing() {
        let mut orchestrator = Orchestrator::new(Config::default());
        let mut taken = staged_buffers();
        read_row(&mut taken, "dfe.foo", 1, 2);
        let mut batches = taken.flush_all();
        let mut buffers = staged_buffers();
        let mut pending = waiting_on_a_schema(1, 5);

        let records = orchestrator.discard_partition(
            "dfe-events",
            0,
            &mut batches,
            &mut buffers,
            &mut pending,
        );

        assert_eq!(records, 0);
        assert_eq!(offsets_of(&batches), [(1, 2)]);
        assert_eq!(pending.len(), 1);
    }

    /// A record is dropped unparsed once its sender was told to retry, or once
    /// it can't land before that. Any other is kept, and answered on its own
    /// outcome.
    #[tokio::test]
    async fn a_record_that_cannot_land_in_time_is_dropped_unparsed() {
        use scalo::transport::{GrpcConfig, GrpcTransport, SendResult, TransportSender};

        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a free port")
            .port();
        let config = Config {
            transport: "grpc".to_string(),
            grpc: crate::config::GrpcConfig {
                listen: Some(format!("127.0.0.1:{port}")),
                max_hold_ms: 2_000,
                ..Default::default()
            },
            ..Default::default()
        };
        let transport = TransportBackend::from_config(&config, None, None)
            .await
            .expect("gRPC backend");
        let push = || {
            tokio::spawn(async move {
                let client =
                    GrpcTransport::new(&GrpcConfig::client(&format!("http://127.0.0.1:{port}")))
                        .await
                        .expect("gRPC client");
                client.send("", Bytes::from_static(READ_PAYLOAD)).await
            })
        };
        let receive = async || loop {
            let batch = transport.recv(1, u64::MAX).await.expect("recv");
            if let Some(msg) = batch.messages.into_iter().next() {
                return msg;
            }
        };
        let mut orchestrator = Orchestrator::new(config);
        orchestrator.holds_answers = true;
        let before = orchestrator.memory_guard().reserved_bytes();

        // One not split yet, and one split into two records.
        let first = push();
        let whole = receive().await;
        let second = push();
        let split = receive().await;
        let told = [first.await.expect("push"), second.await.expect("push")];
        let waits = push();
        let kept = receive().await;
        let (dropped, still) = ([seq_of(whole.offset), seq_of(split.offset)], kept.offset);
        orchestrator.waiting = vec![msg_at(split.offset, READ_PAYLOAD), split];
        orchestrator.received = vec![whole, kept];
        for msg in &orchestrator.waiting {
            orchestrator.acks.admit(seq_of(msg.offset));
        }
        let bytes = admitted_bytes(&orchestrator.waiting) + admitted_bytes(&orchestrator.received);
        orchestrator.memory_guard.add_bytes(bytes);

        orchestrator.drop_expired(&transport);

        assert!(
            told.iter()
                .all(|answer| matches!(answer, SendResult::Backpressured)),
            "{told:?}"
        );
        assert!(orchestrator.waiting.is_empty());
        assert_eq!(offsets(&orchestrator.received), [still]);
        assert_eq!(
            orchestrator.memory_guard().reserved_bytes(),
            before + admitted_bytes(&orchestrator.received)
        );
        let mut settled = orchestrator.acks.take_settled();
        settled[0].1.sort_unstable();
        assert_eq!(settled, [(DeliveryStatus::Errored, dropped.to_vec())]);
        assert_eq!(orchestrator.acks.open(), 0);
        let seqs = [seq_of(still)];
        transport.release(&seqs, DeliveryStatus::Delivered).await;
        let answer = waits.await.expect("push");
        assert!(matches!(answer, SendResult::Ok), "{answer:?}");

        // Behind an insert that took as long as the hold, a fresh record is kept
        // and one with a quarter of its hold gone is dropped, unless it came with
        // records already parsed.
        orchestrator.store_time = Duration::from_secs(2);
        let late = push();
        orchestrator.received = vec![receive().await];
        let bytes = admitted_bytes(&orchestrator.received);
        orchestrator.memory_guard.add_bytes(bytes);
        orchestrator.drop_expired(&transport);
        assert_eq!(orchestrator.received.len(), 1, "a fresh record is tried");
        tokio::time::sleep(Duration::from_millis(600)).await;
        orchestrator.part_parsed =
            transport.hold_deadline(&[seq_of(orchestrator.received[0].offset)]);
        orchestrator.drop_expired(&transport);
        assert_eq!(
            orchestrator.received.len(),
            1,
            "the rest of a push is tried"
        );
        orchestrator.part_parsed = None;
        orchestrator.drop_expired(&transport);
        assert!(orchestrator.received.is_empty());
        for (status, seqs) in orchestrator.acks.take_settled() {
            transport.release(&seqs, status).await;
        }
        let answer = late.await.expect("push");
        assert!(matches!(answer, SendResult::Backpressured), "{answer:?}");
    }

    #[tokio::test]
    async fn records_of_a_partition_no_longer_held_never_reach_a_buffer() {
        let config = Config {
            transport: "grpc".to_string(),
            grpc: crate::config::GrpcConfig {
                listen: Some("127.0.0.1:0".to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        let transport = TransportBackend::from_config(&config, None, None)
            .await
            .expect("gRPC backend binds on an ephemeral port");
        let mut orchestrator = Orchestrator::new(Config::default());
        let message = |partition: i32, off: i64| crate::kafka::KafkaMessage {
            payload: Bytes::from_static(READ_PAYLOAD),
            topic: Arc::from("dfe-events"),
            partition,
            offset: off,
            key: None,
            timestamp_ms: None,
            token: None,
        };
        let mut messages = vec![message(0, 1), message(1, 2), message(0, 3)];
        let lost = PartitionRead {
            topic: Arc::from("dfe-events"),
            partition: 0,
            lease: None,
        };

        orchestrator.adopt_leases(
            &transport,
            vec![lost],
            &mut messages,
            &mut staged_buffers(),
            &mut waiting_on_a_schema(1, 5),
        );

        let kept: Vec<(i32, i64)> = messages.iter().map(|m| (m.partition, m.offset)).collect();
        assert_eq!(kept, [(1, 2)]);
        assert!(
            orchestrator.leases.is_empty(),
            "no lease to check at the flush"
        );
        transport.close().await.expect("close the gRPC server");
    }
}
