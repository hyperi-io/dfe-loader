// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Sequential batch coordinator.
//!
//! Applies results from the parallel processing phase to mutable state:
//! buffer push, mark_pending, stats, dead letters. Called after
//! `super::processor::MessageProcessor` completes and its borrows are released.

use tracing::debug;

use scalo::dlq::{DlqEntry, DlqSource};
use scalo::memory::MemoryGuard;

use crate::buffer::BufferManager;
use crate::kafka::KafkaMessage;
use crate::metrics::Metrics;
use crate::transform::{ComputedColumnCache, FieldMappingCache};

use super::capture::CaptureOverrides;
use super::pending_schema::{EnqueueOutcome, PendingOverflow, PendingSchemaBuffer};
use super::types::{AbsentTables, ProcessedMessage};
use super::unsettled::DeadLetter;

/// The causes a batch logs by name. Any more share one line, because the table
/// a cause names can come from the record.
const MAX_CAUSES: usize = 16;

/// Why a batch's records went to the DLQ, one entry a cause, so a batch writes
/// a line a cause however many records a sender puts in it.
#[derive(Default)]
pub(crate) struct DlqCauses(Vec<DlqCause>);

struct DlqCause {
    action: &'static str,
    cause: String,
    /// The input check the records failed, which gets a security event as well.
    check: Option<&'static str>,
    /// The first record's own reason and place.
    reason: String,
    first: String,
    dead_letters: u64,
}

impl DlqCauses {
    /// Count a dead letter made from `msg` under `cause`.
    pub(crate) fn count(
        &mut self,
        action: &'static str,
        cause: &str,
        check: Option<&'static str>,
        reason: &str,
        msg: &KafkaMessage,
    ) {
        let known = self
            .0
            .iter()
            .position(|seen| seen.action == action && seen.cause == cause);
        if let Some(at) = known.or((self.0.len() > MAX_CAUSES).then_some(MAX_CAUSES)) {
            self.0[at].dead_letters += 1;
            return;
        }
        let first = msg.location();
        self.0.push(if self.0.len() == MAX_CAUSES {
            DlqCause {
                action: "other",
                cause: String::new(),
                check: None,
                reason: format!(
                    "more than {MAX_CAUSES} causes in one batch, the rest counted here"
                ),
                first,
                dead_letters: 1,
            }
        } else {
            DlqCause {
                action,
                cause: cause.to_string(),
                check,
                reason: reason.to_string(),
                first,
                dead_letters: 1,
            }
        });
    }

    /// Write the batch's lines: `data.dlq_routed` for each cause, and
    /// `input.validation_failure` for each that failed an input check.
    pub(crate) fn log(self) {
        use scalo::logger::security::{SecurityEvent, SecurityOutcome};

        for cause in self.0 {
            let count = format!("dead_letters={}", cause.dead_letters);
            let write = |event, action, reason| {
                SecurityEvent::new(event, action, SecurityOutcome::Failure)
                    .reason(reason)
                    .resource(&cause.first)
                    .detail(&count)
                    .emit();
            };
            write("data.dlq_routed", cause.action, &cause.reason);
            if let Some(check) = cause.check {
                write("input.validation_failure", check, &cause.cause);
            }
        }
    }
}

/// Emit the `data.dlq_routed` security event, naming what was dead-lettered.
pub(crate) fn record_dlq_routed(action: &str, reason: &str, resource: &str) {
    use scalo::logger::security::{SecurityEvent, SecurityOutcome};

    SecurityEvent::new("data.dlq_routed", action, SecurityOutcome::Failure)
        .reason(reason)
        .resource(resource)
        .emit();
}

/// The dead letter for a message only the DLQ can take, naming where it came
/// from and keeping the token it was received with.
pub(crate) fn dead_letter(msg: &KafkaMessage, reason: impl Into<String>) -> DeadLetter {
    let entry = DlqEntry::new("loader", reason, msg.payload.to_vec())
        .with_source(DlqSource::kafka(&*msg.topic, msg.partition, msg.offset));
    DeadLetter::new(entry, msg.token.clone())
}

/// Counters returned from `apply_results` for the orchestrator to update stats.
#[derive(Debug, Default)]
pub struct BatchOutcome {
    pub processed: u64,
    pub errors: u64,
    /// Messages routed into the pending-schema buffer (awaiting resolution).
    pub pending: u64,
    /// Tables seen for the first time that need a resolution request kicked
    /// off by the orchestrator.
    pub needs_resolution: Vec<String>,
    /// Messages only the DLQ can take, for the orchestrator to hand over and
    /// hold until it does.
    pub(crate) dead_letters: Vec<DeadLetter>,
}

/// Applies parallel processing results to mutable state.
///
/// Created per-batch in the orchestrator event loop. Holds `&mut` references
/// to caches, buffers, and stats. The borrow checker ensures this is only
/// constructed after the parallel phase completes (processor dropped).
pub(crate) struct BatchCoordinator<'a> {
    pub buffer_manager: &'a mut BufferManager,
    pub capture_overrides: &'a mut CaptureOverrides,
    pub field_mapping_cache: &'a mut Option<FieldMappingCache>,
    pub computed_column_cache: &'a mut ComputedColumnCache,
    pub metrics: &'a Option<Metrics>,
    pub memory_guard: &'a MemoryGuard,
    pub pending_schema: &'a mut PendingSchemaBuffer,
    /// A table answered absent before is capped from its first held message.
    pub absent_tables: &'a AbsentTables,
}

impl BatchCoordinator<'_> {
    /// Apply parallel processing results sequentially.
    ///
    /// For each `Ok(processed)`: ensure cache entry, mark_pending, buffer push.
    /// For each `Err(e)`: a dead letter in the outcome, memory release.
    ///
    /// Returns counters for the orchestrator to update its own stats.
    pub fn apply_results(
        &mut self,
        results: Vec<crate::Result<ProcessedMessage>>,
        messages: &[KafkaMessage],
    ) -> BatchOutcome {
        self.apply_results_inner(results, messages.iter())
    }

    /// Apply results when the batch was pre-route filtered (references to original messages).
    pub fn apply_results_refs(
        &mut self,
        results: Vec<crate::Result<ProcessedMessage>>,
        messages: &[&KafkaMessage],
    ) -> BatchOutcome {
        self.apply_results_inner(results, messages.iter().copied())
    }

    fn apply_results_inner<'a>(
        &mut self,
        results: Vec<crate::Result<ProcessedMessage>>,
        messages: impl Iterator<Item = &'a KafkaMessage>,
    ) -> BatchOutcome {
        let mut outcome = BatchOutcome::default();
        // Aggregated per table so the counter is touched once per batch, not
        // once per message.
        let mut fallbacks: rustc_hash::FxHashMap<String, u64> = rustc_hash::FxHashMap::default();

        // Records a source's topic routed, because they named no table: a
        // producer defect that routing by topic would otherwise hide. A topic
        // names one table, so the first record's stands for the rest.
        let mut by_topic: rustc_hash::FxHashMap<&str, (String, u64)> =
            rustc_hash::FxHashMap::default();

        let mut causes = DlqCauses::default();
        for (msg, result) in messages.zip(results) {
            match result {
                Ok(mut processed) => {
                    if processed.routed_by_topic {
                        let named = processed.fell_back_from.as_ref();
                        by_topic
                            .entry(&*msg.topic)
                            .or_insert_with(|| (named.unwrap_or(&processed.table).clone(), 0))
                            .1 += 1;
                    }
                    if let Some(original) = processed.fell_back_from.take() {
                        *fallbacks.entry(original).or_insert(0) += 1;
                    }
                    // mark_pending BEFORE ensure_cached — new tables must be queued
                    // for DDL tag resolution before their config-list defaults are cached.
                    // Reversing this order would silently break DDL tag application.
                    self.capture_overrides.mark_pending(&processed.table);
                    self.capture_overrides.ensure_cached(&processed.table);
                    if let Some(fm) = self.field_mapping_cache.as_mut() {
                        fm.mark_pending(&processed.table);
                    }
                    self.computed_column_cache.mark_pending(&processed.table);

                    // The row carries the reservation its message took on receipt.
                    self.buffer_manager.push_reserved(
                        &processed.table,
                        processed.data,
                        Some(processed.kafka_offset),
                        processed.raw_payload,
                        msg.admitted_bytes(),
                        processed.cost,
                    );

                    outcome.processed += 1;
                    if let Some(m) = self.metrics {
                        m.record_processed(&processed.table);
                    }
                }
                Err(crate::Error::SchemaPending { table }) => {
                    match self
                        .pending_schema
                        .enqueue(table.clone(), msg.clone_for_pending())
                    {
                        Ok(EnqueueOutcome::Enqueued) => {
                            outcome.pending += 1;
                        }
                        Ok(EnqueueOutcome::NeedsResolution) => {
                            if self.absent_tables.answered_absent(&table) {
                                let now = std::time::Instant::now();
                                self.pending_schema.record_answer(&table, true, now);
                            }
                            outcome.pending += 1;
                            outcome.needs_resolution.push(table);
                        }
                        Err(PendingOverflow::PerTable(t)) => {
                            // Per-table cap hit: this message overflows to the
                            // DLQ. Other buffered messages for the table stay put.
                            if let Some(m) = self.metrics {
                                m.record_pending_schema_overflow();
                            }
                            let reason = format!("pending_schema_per_table_overflow table={t}");
                            causes.count("pending_schema_overflow", &t, None, &reason, msg);
                            outcome.dead_letters.push(dead_letter(msg, reason));
                            self.memory_guard.release(msg.admitted_bytes());
                        }
                    }
                }
                Err(e) => {
                    outcome.errors += 1;
                    let reason = e.to_string();
                    causes.count(
                        "processing",
                        e.cause().unwrap_or(&reason),
                        e.failed_check(),
                        &reason,
                        msg,
                    );
                    debug!(error = %e, "Message queued for DLQ");
                    outcome.dead_letters.push(dead_letter(msg, reason));
                    self.memory_guard.release(msg.admitted_bytes());
                }
            }
        }

        causes.log();

        for (topic, (table, records)) in by_topic {
            super::processor::log_routing_field_absent(topic, &table, records);
        }

        if let Some(m) = self.metrics {
            for (table, n) in fallbacks {
                m.record_unknown_table_fallback_n(&table, n);
            }
        }

        outcome
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use scalo::memory::{MemoryGuard, MemoryGuardConfig};

    use crate::buffer::{BufferManager, KafkaOffset};
    use crate::config::{BufferConfig, ComputedColumnsConfig, MetadataConfig};
    use crate::kafka::KafkaMessage;
    use crate::pipeline::capture::CaptureOverrides;
    use crate::pipeline::types::{AbsentTables, ProcessedMessage};
    use crate::transform::ComputedColumnCache;

    use super::{BatchCoordinator, BatchOutcome, MAX_CAUSES, record_dlq_routed};

    fn make_kafka_message(
        payload: &[u8],
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> KafkaMessage {
        KafkaMessage {
            payload: Bytes::copy_from_slice(payload),
            topic: Arc::from(topic),
            partition,
            offset,
            key: None,
            timestamp_ms: None,
            token: None,
        }
    }

    fn make_pending() -> crate::pipeline::pending_schema::PendingSchemaBuffer {
        crate::pipeline::pending_schema::PendingSchemaBuffer::new(
            crate::pipeline::pending_schema::PendingSchemaConfig {
                max_per_table: 100,
                max_total: 1000,
                max_age: std::time::Duration::from_secs(30),
                on_full: crate::pipeline::pending_schema::OnFull::DeadLetter,
            },
        )
    }

    fn make_processed(table: &str) -> ProcessedMessage {
        ProcessedMessage {
            table: table.to_string(),
            routed_by_topic: false,
            data: serde_json::Map::new(),
            cost: 0,
            raw_payload: None,
            kafka_offset: KafkaOffset {
                topic: Arc::from("test-topic"),
                partition: 0,
                offset: 1,
                token: None,
            },
            fell_back_from: None,
        }
    }

    static NO_ABSENT_TABLES: std::sync::LazyLock<AbsentTables> =
        std::sync::LazyLock::new(|| AbsentTables::new(std::time::Duration::from_secs(60), 16));

    fn make_coordinator<'a>(
        buffer_manager: &'a mut BufferManager,
        capture_overrides: &'a mut CaptureOverrides,
        field_mapping_cache: &'a mut Option<crate::transform::FieldMappingCache>,
        computed_column_cache: &'a mut ComputedColumnCache,
        metrics: &'a Option<crate::metrics::Metrics>,
        memory_guard: &'a MemoryGuard,
        pending_schema: &'a mut crate::pipeline::pending_schema::PendingSchemaBuffer,
    ) -> BatchCoordinator<'a> {
        BatchCoordinator {
            buffer_manager,
            capture_overrides,
            field_mapping_cache,
            computed_column_cache,
            metrics,
            memory_guard,
            pending_schema,
            absent_tables: &NO_ABSENT_TABLES,
        }
    }

    /// Fields of every `data.dlq_routed` security event, as the log line carries them.
    #[derive(Clone, Default)]
    struct DlqEventCapture {
        events: Arc<std::sync::Mutex<Vec<std::collections::HashMap<String, String>>>>,
    }

    #[derive(Default)]
    struct FieldMap(std::collections::HashMap<String, String>);

    impl tracing::field::Visit for FieldMap {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
    }

    impl tracing::Subscriber for DlqEventCapture {
        fn register_callsite(
            &self,
            _: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::sometimes()
        }

        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = FieldMap::default();
            event.record(&mut fields);
            if fields.0.get("event_type").map(String::as_str) == Some("data.dlq_routed") {
                self.events.lock().expect("capture lock").push(fields.0);
            }
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// Stands in for the global subscriber scalo's logger installs at startup.
    ///
    /// Without one, tracing-core computes a callsite's interest from the calling
    /// thread alone while a single scoped dispatcher is registered. A callsite
    /// first hit on a thread with no dispatcher is then cached as never, and a
    /// capture on another thread never sees it.
    struct ProcessDispatcher;

    impl tracing::Subscriber for ProcessDispatcher {
        fn register_callsite(
            &self,
            _: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::sometimes()
        }

        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, _: &tracing::Event<'_>) {}

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn install_process_dispatcher() {
        static INSTALLED: std::sync::Once = std::sync::Once::new();
        INSTALLED.call_once(|| {
            let _ = tracing::subscriber::set_global_default(ProcessDispatcher);
        });
    }

    #[test]
    fn dlq_routed_event_names_the_record_location() {
        install_process_dispatcher();
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();
        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let messages = vec![make_kafka_message(
            b"\x00\x00\x02",
            "strimzi.cruisecontrol.metrics",
            3,
            42,
        )];
        let results: Vec<crate::Result<ProcessedMessage>> =
            vec![Err(crate::Error::Transform("format rejected".to_string()))];

        let capture = DlqEventCapture::default();
        tracing::subscriber::with_default(capture.clone(), || {
            coord.apply_results(results, &messages);
        });

        let events = capture.events.lock().expect("capture lock");
        assert_eq!(events.len(), 1, "one DLQ'd record, one event: {events:?}");
        let resource = events[0].get("resource").map(String::as_str);
        assert_eq!(
            resource,
            Some("topic=strimzi.cruisecontrol.metrics partition=3 offset=42"),
            "the log line must say which record was dead-lettered: {events:?}"
        );
        let reason = events[0].get("reason").map(String::as_str).unwrap_or("");
        assert!(reason.contains("format rejected"), "{events:?}");
    }

    /// However many records a batch refuses, it writes one line a cause with the
    /// count, and the causes past the cap share one.
    #[test]
    fn a_batch_writes_one_line_a_cause_with_its_count() {
        install_process_dispatcher();
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();
        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );
        let messages: Vec<KafkaMessage> = (0..300)
            .map(|n| make_kafka_message(b"x", "t", 0, n))
            .collect();
        let mut lines = |results: Vec<crate::Result<ProcessedMessage>>| -> Vec<(String, String)> {
            let capture = DlqEventCapture::default();
            tracing::subscriber::with_default(capture.clone(), || {
                coord.apply_results(results, &messages);
            });
            let mut events = capture.events.lock().expect("capture lock");
            events
                .iter_mut()
                .map(|event| {
                    let mut field = |name: &str| event.remove(name).unwrap_or_default();
                    (field("detail"), field("resource"))
                })
                .collect()
        };

        // Two causes, with a text of their own for every record.
        let refused = (0..300)
            .map(|n| {
                let payload = match n % 3 {
                    0 => format!("text {n}"),
                    _ => format!("{}{{\"a\":tru}}", " ".repeat(n)),
                };
                Err(crate::payload::parse::parse_payload(payload.as_bytes())
                    .expect_err("not a record"))
            })
            .collect();
        let line = |count: usize, offset: usize| {
            (
                format!("dead_letters={count}"),
                format!("topic=t partition=0 offset={offset}"),
            )
        };
        assert_eq!(lines(refused), [line(100, 0), line(200, 1)]);

        // A cause of its own for every record.
        let named = (0..300)
            .map(|n| Err(crate::Error::Config(format!("cause {n}"))))
            .collect();
        let named = lines(named);
        assert_eq!(named.len(), MAX_CAUSES + 1);
        assert_eq!(named[MAX_CAUSES], line(300 - MAX_CAUSES, MAX_CAUSES));
    }

    /// The DLQ security callsite is shared by the whole process. A first hit on
    /// a thread with no dispatcher must not hide a later hit from this capture.
    #[test]
    fn dlq_event_reaches_capture_after_first_hit_on_another_thread() {
        install_process_dispatcher();
        let capture = DlqEventCapture::default();
        tracing::subscriber::with_default(capture.clone(), || {
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    record_dlq_routed("processing", "first hit", "topic=t partition=0 offset=1");
                });
            });
            record_dlq_routed("processing", "second hit", "topic=t partition=0 offset=2");
        });

        let events = capture.events.lock().expect("capture lock");
        assert_eq!(
            events.len(),
            1,
            "the second hit must reach the capture: {events:?}"
        );
    }

    // ---- BatchOutcome tests ----

    #[test]
    fn batch_outcome_default_is_all_zeros() {
        let outcome = BatchOutcome::default();
        assert_eq!(outcome.processed, 0);
        assert_eq!(outcome.errors, 0);
        assert_eq!(outcome.pending, 0);
        assert_eq!(outcome.needs_resolution, [] as [std::string::String; 0]);
        assert!(outcome.dead_letters.is_empty());
    }

    // ---- BatchCoordinator tests ----

    #[test]
    fn apply_results_empty_batch() {
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let messages: Vec<KafkaMessage> = vec![];
        let results: Vec<crate::Result<ProcessedMessage>> = vec![];

        let outcome = coord.apply_results(results, &messages);
        assert_eq!(outcome.processed, 0);
        assert_eq!(outcome.errors, 0);
        assert!(outcome.dead_letters.is_empty());
    }

    #[test]
    fn apply_results_all_success() {
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let messages = vec![
            make_kafka_message(b"msg1", "topic", 0, 1),
            make_kafka_message(b"msg2", "topic", 0, 2),
            make_kafka_message(b"msg3", "topic", 0, 3),
        ];
        let results: Vec<crate::Result<ProcessedMessage>> = vec![
            Ok(make_processed("dfe.events")),
            Ok(make_processed("dfe.events")),
            Ok(make_processed("dfe.metrics")),
        ];

        let outcome = coord.apply_results(results, &messages);
        assert_eq!(outcome.processed, 3);
        assert_eq!(outcome.errors, 0);
        assert!(outcome.dead_letters.is_empty());
    }

    #[test]
    fn a_buffered_row_carries_the_bytes_its_message_reserved() {
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let messages = vec![
            make_kafka_message(b"four", "topic", 0, 1),
            make_kafka_message(b"eleven long", "topic", 0, 2),
        ];
        // A capture mode that keeps no payload, and one that keeps less than was read.
        let mut kept_short = make_processed("dfe.events");
        kept_short.raw_payload = Some(Bytes::from_static(b"{}"));
        let results: Vec<crate::Result<ProcessedMessage>> =
            vec![Ok(make_processed("dfe.events")), Ok(kept_short)];

        let outcome = coord.apply_results(results, &messages);
        assert_eq!(outcome.processed, 2);

        let batches = buffer_manager.flush_all();
        assert_eq!(batches.len(), 1);
        let admitted: Vec<u64> = messages.iter().map(KafkaMessage::admitted_bytes).collect();
        assert_eq!(batches[0].reserved, admitted);
        assert_eq!(batches[0].reserved_bytes(), admitted.iter().sum::<u64>());
    }

    #[test]
    fn apply_results_all_errors_become_dead_letters() {
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let received = scalo::transport::KafkaToken::new(Arc::from("topic"), 0, 10);
        let messages = vec![
            KafkaMessage {
                token: Some(received.clone()),
                ..make_kafka_message(b"bad1", "topic", 0, 10)
            },
            make_kafka_message(b"bad2", "topic", 0, 11),
        ];
        let results: Vec<crate::Result<ProcessedMessage>> = vec![
            Err(crate::Error::Transform("parse failed".to_string())),
            Err(crate::Error::Transform("missing field".to_string())),
        ];

        let outcome = coord.apply_results(results, &messages);
        assert_eq!(outcome.processed, 0);
        assert_eq!(outcome.errors, 2);
        assert_eq!(outcome.dead_letters.len(), 2);

        let first = &outcome.dead_letters[0];
        assert_eq!(first.service, "loader");
        assert!(first.reason.contains("parse failed"));
        assert_eq!(&first.payload[..], b"bad1");
        let source = first
            .source
            .as_ref()
            .expect("a dead letter names its source");
        assert_eq!(source.topic.as_deref(), Some("topic"));
        assert_eq!((source.partition, source.offset), (Some(0), Some(10)));
        let token = first
            .token
            .as_ref()
            .expect("the dead letter keeps its token");
        assert!(
            Arc::ptr_eq(&token.topic, &received.topic),
            "the dead letter rebuilt the token recv handed out"
        );

        assert!(outcome.dead_letters[1].reason.contains("missing field"));
    }

    #[test]
    fn apply_results_mixed_success_and_failure() {
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let messages = vec![
            make_kafka_message(b"good1", "topic", 0, 1),
            make_kafka_message(b"bad1", "topic", 0, 2),
            make_kafka_message(b"good2", "topic", 0, 3),
            make_kafka_message(b"bad2", "topic", 0, 4),
            make_kafka_message(b"good3", "topic", 0, 5),
        ];
        let results: Vec<crate::Result<ProcessedMessage>> = vec![
            Ok(make_processed("dfe.events")),
            Err(crate::Error::Transform("parse error".to_string())),
            Ok(make_processed("dfe.metrics")),
            Err(crate::Error::Schema("schema mismatch".to_string())),
            Ok(make_processed("dfe.events")),
        ];

        let outcome = coord.apply_results(results, &messages);
        assert_eq!(outcome.processed, 3);
        assert_eq!(outcome.errors, 2);
        let offsets: Vec<Option<i64>> = outcome
            .dead_letters
            .iter()
            .map(|e| e.source.as_ref().and_then(|s| s.offset))
            .collect();
        assert_eq!(offsets, vec![Some(2), Some(4)]);
    }

    #[test]
    fn apply_results_keeps_every_failed_message_however_many_fail() {
        // More failures than a bounded hand-off could hold, and none may drop.
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let messages: Vec<KafkaMessage> = (0..2_000)
            .map(|n| make_kafka_message(b"e", "topic", 0, n))
            .collect();
        let results: Vec<crate::Result<ProcessedMessage>> = (0..2_000)
            .map(|n| Err(crate::Error::Transform(format!("err{n}"))))
            .collect();

        let outcome = coord.apply_results(results, &messages);
        assert_eq!(outcome.errors, 2_000);
        assert_eq!(outcome.dead_letters.len(), 2_000);
    }

    #[test]
    fn apply_results_memory_released_on_error() {
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        // The lease ledger, not current_bytes, which also moves with the host's own usage.

        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        // 50-byte payload — memory should be released on error
        let messages = vec![make_kafka_message(&[0u8; 50], "topic", 0, 1)];
        let results: Vec<crate::Result<ProcessedMessage>> =
            vec![Err(crate::Error::Transform("fail".to_string()))];
        guard.add_bytes(messages[0].admitted_bytes() + 50);

        coord.apply_results(results, &messages);
        assert_eq!(
            guard.reserved_bytes(),
            50,
            "all the failed message was tracked as must be released"
        );
    }

    #[test]
    fn apply_results_refs_works_like_apply_results() {
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let msg1 = make_kafka_message(b"ref1", "topic", 0, 1);
        let msg2 = make_kafka_message(b"ref2", "topic", 0, 2);
        let messages: Vec<&KafkaMessage> = vec![&msg1, &msg2];
        let results: Vec<crate::Result<ProcessedMessage>> = vec![
            Ok(make_processed("dfe.events")),
            Err(crate::Error::Transform("parse fail".to_string())),
        ];

        let outcome = coord.apply_results_refs(results, &messages);
        assert_eq!(outcome.processed, 1);
        assert_eq!(outcome.errors, 1);
        assert_eq!(outcome.dead_letters.len(), 1);
    }

    #[test]
    fn apply_results_more_results_than_messages_ignores_extras() {
        // zip() stops at the shorter iterator — excess results are ignored
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let messages = vec![make_kafka_message(b"only_one", "topic", 0, 1)];
        let results: Vec<crate::Result<ProcessedMessage>> = vec![
            Ok(make_processed("dfe.events")),
            Ok(make_processed("dfe.metrics")), // excess — should be ignored
            Ok(make_processed("dfe.metrics")), // excess — should be ignored
        ];

        let outcome = coord.apply_results(results, &messages);
        assert_eq!(outcome.processed, 1); // Only 1 message matched
    }

    #[test]
    fn apply_results_more_messages_than_results_ignores_extras() {
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 1_073_741_824,
            ..Default::default()
        });
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut field_mapping_cache = None;
        let mut computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let mut pending = make_pending();

        let mut coord = make_coordinator(
            &mut buffer_manager,
            &mut capture_overrides,
            &mut field_mapping_cache,
            &mut computed_column_cache,
            &None,
            &guard,
            &mut pending,
        );

        let messages = vec![
            make_kafka_message(b"m1", "topic", 0, 1),
            make_kafka_message(b"m2", "topic", 0, 2),
            make_kafka_message(b"m3", "topic", 0, 3), // excess
        ];
        let results: Vec<crate::Result<ProcessedMessage>> = vec![Ok(make_processed("dfe.events"))];

        let outcome = coord.apply_results(results, &messages);
        assert_eq!(outcome.processed, 1);
    }

    #[test]
    fn schema_pending_routes_to_buffer_not_dlq() {
        let mut buffer_manager = BufferManager::new(&BufferConfig::default());
        let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
        let mut fmc: Option<crate::transform::FieldMappingCache> = None;
        let mut ccc = ComputedColumnCache::new(ComputedColumnsConfig::default());
        let metrics: Option<crate::metrics::Metrics> = None;
        let guard = MemoryGuard::new(MemoryGuardConfig {
            limit_bytes: 64 * 1024 * 1024,
            ..Default::default()
        });
        let mut pending = crate::pipeline::pending_schema::PendingSchemaBuffer::new(
            crate::pipeline::pending_schema::PendingSchemaConfig {
                max_per_table: 100,
                max_total: 1000,
                max_age: std::time::Duration::from_secs(30),
                on_full: crate::pipeline::pending_schema::OnFull::DeadLetter,
            },
        );

        let outcome = {
            let mut coord = make_coordinator(
                &mut buffer_manager,
                &mut capture_overrides,
                &mut fmc,
                &mut ccc,
                &metrics,
                &guard,
                &mut pending,
            );
            let messages = [make_kafka_message(b"a", "t", 0, 0)];
            let results: Vec<crate::Result<ProcessedMessage>> =
                vec![Err(crate::Error::SchemaPending {
                    table: "dfe.t1".into(),
                })];
            coord.apply_results(results, &messages)
        };

        assert_eq!(outcome.pending, 1);
        assert_eq!(outcome.errors, 0);
        assert_eq!(outcome.needs_resolution, vec!["dfe.t1".to_string()]);
        assert_eq!(pending.len(), 1);
        assert!(outcome.dead_letters.is_empty(), "nothing should go to DLQ");
    }

    /// What ClickHouse said about `dfe.t1` before a poll batch for it arrives.
    enum Before {
        Nothing,
        FetchFailed,
        AnsweredAbsent,
    }

    #[test]
    fn a_poll_batch_over_the_per_table_cap_waits_only_for_its_first_fetch() {
        use crate::clickhouse::{SchemaCache, TableSchema};
        use crate::pipeline::pending_schema::{OnFull, PendingSchemaBuffer, PendingSchemaConfig};

        // (case, before the batch, records held, offsets dead-lettered)
        let cases = [
            (
                "new table, first fetch not back",
                Before::Nothing,
                5,
                vec![],
            ),
            (
                "fetch failed, still held",
                Before::FetchFailed,
                2,
                vec![11, 12, 13, 14],
            ),
            (
                "answered absent, being re-checked",
                Before::AnsweredAbsent,
                2,
                vec![12, 13, 14],
            ),
        ];
        for (case, before, held, dead_lettered) in cases {
            let mut buffer_manager = BufferManager::new(&BufferConfig::default());
            let mut capture_overrides = CaptureOverrides::new(&MetadataConfig::default());
            let mut fmc: Option<crate::transform::FieldMappingCache> = None;
            let mut ccc = ComputedColumnCache::new(ComputedColumnsConfig::default());
            let guard = MemoryGuard::new(MemoryGuardConfig {
                limit_bytes: 64 * 1024 * 1024,
                ..Default::default()
            });
            let mut pending = PendingSchemaBuffer::new(PendingSchemaConfig {
                max_per_table: 2,
                max_total: 1000,
                max_age: std::time::Duration::from_secs(30),
                on_full: OnFull::DeadLetter,
            });
            let mut absent = AbsentTables::new(std::time::Duration::ZERO, 16);
            let pending_for = |offsets: std::ops::Range<i64>| {
                let messages: Vec<KafkaMessage> = offsets
                    .map(|n| make_kafka_message(b"r", "t", 0, n))
                    .collect();
                let results: Vec<crate::Result<ProcessedMessage>> = messages
                    .iter()
                    .map(|_| {
                        Err(crate::Error::SchemaPending {
                            table: "dfe.t1".into(),
                        })
                    })
                    .collect();
                (messages, results)
            };

            match before {
                Before::Nothing => {}
                Before::FetchFailed => {
                    let (messages, results) = pending_for(0..1);
                    make_coordinator(
                        &mut buffer_manager,
                        &mut capture_overrides,
                        &mut fmc,
                        &mut ccc,
                        &None,
                        &guard,
                        &mut pending,
                    )
                    .apply_results(results, &messages);
                    pending.record_answer("dfe.t1", false, std::time::Instant::now());
                }
                Before::AnsweredAbsent => {
                    let now = std::time::Instant::now();
                    absent.insert("dfe.t1", now);
                    assert_eq!(absent.expired(now), vec!["dfe.t1".to_string()], "{case}");
                }
            }

            // One poll batch of five records for the table.
            let (messages, results) = pending_for(10..15);
            let outcome = BatchCoordinator {
                buffer_manager: &mut buffer_manager,
                capture_overrides: &mut capture_overrides,
                field_mapping_cache: &mut fmc,
                computed_column_cache: &mut ccc,
                metrics: &None,
                memory_guard: &guard,
                pending_schema: &mut pending,
                absent_tables: &absent,
            }
            .apply_results(results, &messages);

            assert_eq!(pending.len_per_table("dfe.t1"), held, "{case}");
            let offsets: Vec<i64> = outcome
                .dead_letters
                .iter()
                .filter_map(|e| e.source.as_ref().and_then(|s| s.offset))
                .collect();
            assert_eq!(offsets, dead_lettered, "{case}");
            assert!(
                outcome
                    .dead_letters
                    .iter()
                    .all(|e| e.reason.contains("pending_schema_per_table_overflow")),
                "{case}"
            );

            // The schema resolves, and every held record loads into the table.
            let schema_cache = SchemaCache::new(300);
            schema_cache.insert(
                "dfe.t1".into(),
                TableSchema {
                    database: "dfe".into(),
                    table: "t1".into(),
                    columns: vec![],
                    comment: String::new(),
                },
            );
            let ready = pending.take_ready(&schema_cache, &absent);
            assert_eq!(ready.len(), held, "{case}");
            let results: Vec<crate::Result<ProcessedMessage>> =
                ready.iter().map(|_| Ok(make_processed("dfe.t1"))).collect();
            let loaded = make_coordinator(
                &mut buffer_manager,
                &mut capture_overrides,
                &mut fmc,
                &mut ccc,
                &None,
                &guard,
                &mut pending,
            )
            .apply_results(results, &ready);
            assert_eq!(loaded.processed, held as u64, "{case}");
            assert!(loaded.dead_letters.is_empty(), "{case}");
            assert_eq!(buffer_manager.stats().pending_rows, held, "{case}");
        }
    }
}
