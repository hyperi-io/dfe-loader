// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Parallel-safe message processor.
//!
//! `MessageProcessor` holds only `&` references to immutable dependencies.
//! Its `process` method is pure computation — no
//! mutable state, no I/O, no `.await`. Safe for rayon `par_iter` via
//! [`AdaptiveWorkerPool::process_batch`](scalo::worker::AdaptiveWorkerPool::process_batch).
//!
//! Created per-batch in the orchestrator's event loop. Borrows are released
//! before the sequential phase begins — the borrow checker enforces this.

use std::borrow::Cow;
use std::sync::Arc;

use bytes::Bytes;
use serde_json::Value;
use tracing::{debug, error, trace, warn};

use crate::clickhouse::SchemaSnapshot;
use crate::clickhouse::TableSchema;
use crate::clickhouse::error::cut_text;
use crate::column_meta::ColumnMetaCache;
use crate::config::{CaptureMode, Config};
use crate::metrics::names;
use crate::payload::{LeadingBytes, opens_json_document};
use crate::routing::{RouteResult, Router, TableChoice, TenantReplaced};
use crate::transform::extractor::{NO_COLUMN_MATCHED, PlanSnapshot};
use crate::transform::{
    ComputedColumnCache, FieldMappingCache, HeaderExtractor, TableComputedColumns,
    TableFieldMapping, Transformer,
};

use super::capture::CaptureOverrides;
use super::enrichment::EnrichmentPipeline;
use super::types::ProcessedMessage;

/// Immutable processing context for parallel message processing.
///
/// All fields are `&` references to `Sync` types. Created per-batch,
/// dropped before the sequential phase. The borrow checker enforces
/// that no mutable access to these dependencies occurs during processing.
pub struct MessageProcessor<'a> {
    pub config: &'a Config,
    pub router: &'a Router,
    pub transformer: &'a Transformer,
    pub extractor: &'a HeaderExtractor,
    pub json_primary_mode: bool,
    pub enrichment: &'a EnrichmentPipeline,
    /// The schema cache and extraction plans, taken once a batch.
    pub schemas: SchemaSnapshot,
    pub plans: PlanSnapshot,
    pub col_meta_cache: &'a ColumnMetaCache,
    pub field_mapping_cache: Option<&'a FieldMappingCache>,
    pub computed_column_cache: &'a ComputedColumnCache,
    pub capture_overrides: &'a CaptureOverrides,
    /// Tables ClickHouse has confirmed absent; their messages re-route to
    /// `default_table` instead of buffering until the pending-schema age cap.
    /// Entries expire, so a table that later appears is resolved again.
    pub absent_tables: &'a super::types::AbsentTables,
    /// Pre-built `db.table` for the routing default.
    pub default_table: &'a str,
}

/// Report a header pass that promoted nothing, at most once a minute.
///
/// The table name goes in the log, never in a metric label: it comes from a
/// payload field with no allowlist, so labelling it would let untrusted input
/// grow the label set without bound.
fn log_header_pass_skipped(table: &str, reason: &str) {
    metrics::counter!(names::HEADER_PASS_SKIPPED_TOTAL).increment(1);
    static SKIPPED_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    if scalo::logger::log_debounced(&SKIPPED_TS, 60_000) {
        error!(
            table = %table,
            reason = reason,
            "Header pass promoted no columns, rejecting the message (max 1 per 60s)"
        );
    }
}

/// Count the tenant fields the external-topic policy replaced.
///
/// The topic is the policy's, as the config lists it, so the label set is the
/// config's.
fn count_external_replaced(replaced: TenantReplaced<'_>) {
    let topic = || replaced.topic.to_string();
    if replaced.org_id {
        metrics::counter!(names::EXTERNAL_ORG_ID_REPLACED_TOTAL, "topic" => topic()).increment(1);
    }
    if replaced.source {
        metrics::counter!(names::EXTERNAL_SOURCE_REPLACED_TOTAL, "topic" => topic()).increment(1);
    }
}

/// Most unstored field names one log line holds, and the longest name it holds.
const UNSTORED_LOGGED: (usize, usize) = (8, 128);

/// The field names a log line shows. The sender picks both their number and
/// their length.
fn shown_fields(fields: &[String]) -> Vec<Cow<'_, str>> {
    let (most, longest) = UNSTORED_LOGGED;
    fields
        .iter()
        .take(most)
        .map(|field| cut_text(field, longest))
        .collect()
}

/// Report payload fields that land nowhere, at most once a minute, so a source
/// field a table has no column for is not lost unseen.
fn log_fields_unstored(table: &str, fields: &[String]) {
    metrics::counter!(names::FIELDS_UNSTORED_TOTAL).increment(fields.len() as u64);
    static UNSTORED_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    if scalo::logger::log_debounced(&UNSTORED_TS, 60_000) {
        warn!(
            table = %table,
            fields = ?shown_fields(fields),
            total = fields.len(),
            "Payload fields match no column and the table has no _json column, so they are not stored (max 1 per 60s)"
        );
    }
}

/// One topic's state for the routing-field warning.
#[derive(Default)]
struct RoutingFieldWarn {
    last_logged_ms: std::sync::atomic::AtomicU64,
    /// Records seen since the last line, so a rate-limited warning still
    /// reports the volume behind it rather than one record a minute.
    records: std::sync::atomic::AtomicU64,
}

/// Report records that named no table on a source's own topic, at most once a
/// minute per topic.
///
/// The topic stays out of the metric labels for the same reason the table does
/// above: on the gRPC transport it arrives in request metadata.
pub(crate) fn log_routing_field_absent(topic: &str, table: &str, count: u64) {
    metrics::counter!(names::ROUTING_FIELD_ABSENT_TOTAL).increment(count);

    // Keyed by topic so a second broken source is not hidden by the first; the
    // subscribed topic set bounds the map.
    static WARN: std::sync::LazyLock<
        parking_lot::Mutex<rustc_hash::FxHashMap<String, Arc<RoutingFieldWarn>>>,
    > = std::sync::LazyLock::new(|| parking_lot::Mutex::new(rustc_hash::FxHashMap::default()));

    let slot = Arc::clone(WARN.lock().entry(topic.to_string()).or_default());
    slot.records
        .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
    if scalo::logger::log_debounced(&slot.last_logged_ms, 60_000) {
        let records = slot.records.swap(0, std::sync::atomic::Ordering::Relaxed);
        warn!(
            topic = %topic,
            table = %table,
            records = records,
            reason = "no_routing_field",
            "Records named no table on a source topic and were routed by topic name (max 1 per 60s per topic)"
        );
    }
}

/// The `table` label a fallback from an unlisted table counts under. The name
/// the record gave is left out, so record values can't add labels.
pub(crate) const UNLISTED_TABLE: &str = "unlisted";

/// Say at most once a minute that records named a table no deployed source
/// owns and landed in the default table.
fn log_unlisted_table(topic: &str) {
    static WARNED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    if scalo::logger::log_debounced(&WARNED, 60_000) {
        scalo::logger::security::input_validation_failure(
            "routing",
            "record named a table no deployed source owns",
            None,
        );
        warn!(
            topic = %topic,
            reason = "unlisted_table",
            "Records named a table no deployed source owns and landed in the default table (max 1 per 60s)"
        );
    }
}

/// Whether the capture alone fills a row of this table: `_json` under the
/// modes that splice the payload into it, the raw column under `raw_only`.
fn capture_fills_row(schema: &TableSchema, mode: CaptureMode, raw_output: &str) -> bool {
    let has = |name: &str| schema.columns.iter().any(|col| col.name == name);
    match mode {
        CaptureMode::Full | CaptureMode::JsonOnly => has("_json"),
        CaptureMode::RawOnly => has(raw_output),
        CaptureMode::ExtractedOnly => false,
    }
}

impl MessageProcessor<'_> {
    /// Process a single Kafka message through the full pipeline.
    ///
    /// Pure computation — no mutable state, safe for `par_iter`.
    /// Returns `ProcessedMessage` on success or an error for DLQ routing.
    ///
    /// Steps:
    /// 1. Refuse a payload that does not open a JSON object or array
    /// 2. Parse (sonic-rs), then hold an external topic's record to its own tenant
    /// 3. Route to table
    /// 4. Extract/transform (json_primary or legacy_flatten path)
    /// 5. Apply capture config (pure derivation, no cache mutation)
    /// 6. Apply field mapping (read-only cache lookup)
    /// 7. Evaluate computed columns / CEL expressions (read-only)
    /// 8. Enrichment (GeoIP + reputation + risk, in-memory lookups)
    pub fn process(&self, msg: &crate::kafka::KafkaMessage) -> crate::Result<ProcessedMessage> {
        if tracing::enabled!(tracing::Level::TRACE) {
            trace!(
                msg_size = msg.payload.len(),
                topic = %msg.topic,
                partition = msg.partition,
                offset = msg.offset,
                "Processing message"
            );
        }

        // Step 1: Refuse anything that is not JSON before the parser sees it
        if !opens_json_document(&msg.payload) {
            return Err(crate::Error::NotJson {
                leading: LeadingBytes::of(&msg.payload),
            });
        }

        // Step 2: Parse payload to JSON Value
        let mut value: Value = sonic_rs::from_slice(&msg.payload).map_err(|e| {
            // A batch the fan-out could not split reads as trailing
            // characters, so the shape is named instead (#184).
            if crate::payload::has_ndjson_boundary(&msg.payload) {
                return crate::Error::Refused {
                    check: "json_parse",
                    reason: "payload holds more than one JSON record and did not split into whole \
                             records"
                        .into(),
                };
            }
            crate::Error::from(e)
        })?;

        // An array the fan-out left alone is not a batch of records, and the
        // capture would hand it to a per-row JSON column, so it is named here
        // rather than coming back as an encode error on an empty column (#128).
        if value.is_array() {
            return Err(crate::Error::Refused {
                check: "payload_shape",
                reason: "payload is a JSON array, not a record object".into(),
            });
        }

        // An external pipeline writes this topic with no receiver in front, so
        // the record is held to its source's own tenant and source before
        // anything reads them to route or fill a column. So is a dead letter
        // from such a topic, whichever app wrote it.
        let replaced = self.router.enforce_external_tenant(&msg.topic, &mut value);
        if replaced.any() {
            count_external_replaced(replaced);
        }

        // Step 3: Route to table (db.table), falling back to the source the
        // topic names when the record carries no routing field (#184).
        let (result, choice) = self.router.route_value_on_topic(&value, &msg.topic);
        let routed = match result {
            RouteResult::Table(t) => {
                if tracing::enabled!(tracing::Level::TRACE) {
                    trace!(table = %t, "Message routed");
                }
                t
            }
            RouteResult::Dlq(reason) => {
                debug!(reason = %reason, "Routing to DLQ");
                return Err(crate::Error::Refused {
                    check: "routing",
                    reason: format!("no table to route to: {reason}"),
                });
            }
        };

        // An unknown source lands in the default table rather than the DLQ, and a
        // dead letter waits for its own. The emptiness check keeps the common
        // case free of a hash lookup.
        let (table, fell_back_from) = if choice == TableChoice::Unlisted {
            log_unlisted_table(&msg.topic);
            (routed, Some(UNLISTED_TABLE.to_string()))
        } else if choice != TableChoice::Pinned
            && !self.absent_tables.is_empty()
            && self.absent_tables.contains(&routed)
        {
            (self.default_table.to_string(), Some(routed))
        } else {
            (routed, None)
        };

        // Only a processed record reaches the batch's count of the records a
        // topic routed, so one that fails below is counted here.
        let count_failed = || {
            if choice == TableChoice::Topic {
                let named = fell_back_from.as_ref().unwrap_or(&table);
                log_routing_field_absent(&msg.topic, named, 1);
            }
        };

        // Step 4: Build the promoted field map.
        //
        // json_primary path: HeaderExtractor SIMD scan + zero-copy _json.
        // Legacy fallback: full flatten + Transformer path.

        // json_primary: a schema cache miss is NOT a silent transformer
        // fallback. Return SchemaPending so the coordinator buffers the message
        // until the background resolver populates the schema (#36). The extractor
        // is the only path that applies @renamed directives; the transformer path
        // below would drop them, NULLing the renamed columns. legacy_flatten
        // still uses the transformer path.
        let extractor_schema = if self.json_primary_mode {
            match self.schemas.get(&table) {
                Some(schema) => Some(schema),
                None => return Err(crate::Error::SchemaPending { table }),
            }
        } else {
            None
        };

        // Resolve capture mode for this table (DDL > per-table config > global).
        let capture_mode = self.capture_overrides.derive_config(&table).mode;

        let (mut data, raw_payload, stage_inputs) = if let Some(schema) = extractor_schema {
            // The `topic_name` fallback labels a record that carries no _source
            // of its own, so the topic's source is derived once for the message
            // and every column holding the marker resolves to it (#187).
            let topic_source = self.router.derive_source_from_topic(&msg.topic);
            // The field mapping, computed columns and enrichment read fields
            // no column may hold.
            let mapping_inputs = self
                .field_mapping_cache
                .and_then(|cache| cache.get(&table))
                .into_iter()
                .flat_map(TableFieldMapping::source_fields);
            let computed_inputs = self
                .computed_column_cache
                .get(&table)
                .into_iter()
                .flat_map(TableComputedColumns::inputs);
            let ip_fields: &[String] = if self.enrichment.is_active() {
                &self.enrichment.ip_fields
            } else {
                &[]
            };
            let promoted = self.extractor.extract_value(
                value,
                &table,
                schema,
                self.col_meta_cache,
                &self.plans,
                Some(topic_source.as_str()),
                mapping_inputs
                    .chain(computed_inputs)
                    .chain(ip_fields.iter().map(String::as_str)),
            );

            // A header pass that promoted nothing would land a row of type
            // defaults — no _source, no _tags, _timestamp at epoch zero (#144),
            // unless the capture alone fills the row. Every rejection is logged
            // and counted here, the one site that sees them all; the extractor
            // supplies the reason (#145).
            let raw_output = self.config.metadata.raw_output.as_str();
            if let Some(reason) = promoted.empty_reason
                && !schema.columns.is_empty()
                && !(reason == NO_COLUMN_MATCHED
                    && capture_fills_row(schema, capture_mode, raw_output))
            {
                log_header_pass_skipped(&table, reason);
                count_failed();
                return Err(crate::Error::Transform(format!(
                    "header pass promoted no columns for {table}"
                )));
            }
            if !promoted.unstored.is_empty() {
                log_fields_unstored(&table, &promoted.unstored);
            }
            let stage_inputs = promoted.stage_inputs;
            let sourced_json = promoted.sourced_json;
            let mut promoted = promoted.fields;
            // A `_json` a directive filled is the column's value, so no splice replaces it.
            // A copy, because the buffer holds it until the row flushes and a view would
            // hold the transport's whole received batch with it.
            let splice = || -> Option<Bytes> {
                (!sourced_json).then(|| Bytes::copy_from_slice(&msg.payload))
            };

            // raw_payload carries Kafka bytes for the zero-copy _json splice, so
            // every mode that populates _json passes it.
            // raw_only: _raw set below from payload bytes, no _json splice needed.
            // extracted_only: neither -- no raw payload passed to inserter.
            // json_only and extracted_only keep _raw NULL, so a raw field the
            // header pass promoted is dropped, as on the legacy path.
            let raw: Option<Bytes> = match capture_mode {
                CaptureMode::Full => splice(),
                CaptureMode::JsonOnly => {
                    promoted.remove(raw_output);
                    splice()
                }
                CaptureMode::RawOnly => None,
                CaptureMode::ExtractedOnly => {
                    promoted.remove(raw_output);
                    None
                }
            };
            (promoted, raw, stage_inputs)
        } else {
            // Legacy flatten path
            let common_header = self.config.metadata.enabled;

            // Every row lands in a tenant, the deployment default when it carries none.
            let org_id_owned = if common_header {
                Some(self.router.org_id_or_default(&value).to_string())
            } else {
                None
            };

            let source_owned = if common_header && self.config.metadata.capture_source {
                Some(self.router.extract_source_from_value(&value).map_or_else(
                    || self.router.derive_source_from_topic(&msg.topic),
                    std::string::ToString::to_string,
                ))
            } else {
                None
            };

            let transform_result = self
                .transformer
                .transform_with_raw(value, org_id_owned.as_deref(), source_owned.as_deref())
                .inspect_err(|_| count_failed())?;
            let mut d = transform_result.data;

            // Apply capture mode to legacy path
            if common_header {
                match capture_mode {
                    CaptureMode::Full => {
                        // _json: inject full payload as string (legacy path)
                        if let Ok(json_str) = std::str::from_utf8(&msg.payload) {
                            d.insert("_json".to_string(), Value::String(json_str.to_string()));
                        }
                        // _raw: the transformer applies @renamed; the raw
                        // payload capture below fills it when @renamed did not.
                    }
                    CaptureMode::RawOnly => {
                        // _json: not populated
                        // _raw: transformer may have extracted from raw_source_fields,
                        // but we want the full Kafka payload instead — overwrite it
                        d.remove(self.transformer.raw_output());
                    }
                    CaptureMode::JsonOnly => {
                        // _json: inject full payload as string (legacy path)
                        if let Ok(json_str) = std::str::from_utf8(&msg.payload) {
                            d.insert("_json".to_string(), Value::String(json_str.to_string()));
                        }
                        // _raw stays NULL, so drop anything @renamed extracted into it.
                        d.remove(self.transformer.raw_output());
                    }
                    CaptureMode::ExtractedOnly => {
                        // Neither _json nor _raw
                        d.remove(self.transformer.raw_output());
                    }
                }
            }

            (d, None, Vec::new())
        };

        // Only `raw_only` writes the payload to `_raw`: a payload that reaches
        // here is JSON, which `_json` holds under `full`.
        if capture_mode == CaptureMode::RawOnly
            && let Ok(raw_str) = std::str::from_utf8(&msg.payload)
        {
            data.insert(
                self.config.metadata.raw_output.clone(),
                Value::String(raw_str.to_string()),
            );
        }

        // Step 5: Apply per-table field mapping (read-only cache lookup)
        if let Some(fm_cache) = self.field_mapping_cache
            && let Some(mapping) = fm_cache.get(&table)
        {
            mapping.apply(&mut data);
        }

        // Step 6: Apply computed columns / CEL expressions (read-only)
        if let Some(computed) = self.computed_column_cache.get(&table) {
            computed.evaluate(&mut data);
        }

        // Step 7: Enrichment (GeoIP + reputation + risk, in-memory)
        let fields_before = data.len();
        self.enrichment.enrich(&mut data);
        if tracing::enabled!(tracing::Level::TRACE) {
            let enrichments_added = data.len().saturating_sub(fields_before);
            if enrichments_added > 0 {
                trace!(
                    table = %table,
                    enrichments_added = enrichments_added,
                    "Message enriched"
                );
            }
        }

        // The fields read only for those stages hold no column.
        for field in &stage_inputs {
            data.remove(field);
        }

        // Build offset for commit tracking
        let kafka_offset = msg.kafka_offset();

        debug!(table = %table, fields = data.len(), "Message processed");
        Ok(ProcessedMessage {
            table,
            cost: crate::payload::cost::row_cost(&data),
            data,
            raw_payload,
            kafka_offset,
            fell_back_from,
            routed_by_topic: choice == TableChoice::Topic,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use serde_json::json;

    use crate::clickhouse::SchemaCache;
    use crate::column_meta::{ColumnDirectivesConfig, ColumnMetaCache};
    use crate::config::{CaptureMode, ComputedColumnsConfig, Config};
    use crate::kafka::KafkaMessage;
    use crate::metrics::counting::counted;
    use crate::pipeline::capture::CaptureOverrides;
    use crate::pipeline::enrichment::EnrichmentPipeline;
    use crate::routing::Router;
    use crate::transform::{ComputedColumnCache, HeaderExtractor, Transformer};

    use super::{MessageProcessor, shown_fields};

    /// Helper: build all dependencies from default configs for processor tests.
    struct TestHarness {
        config: Config,
        router: Router,
        transformer: Transformer,
        extractor: HeaderExtractor,
        enrichment: EnrichmentPipeline,
        schema_cache: Arc<SchemaCache>,
        col_meta_cache: ColumnMetaCache,
        computed_column_cache: ComputedColumnCache,
        capture_overrides: CaptureOverrides,
        absent_tables: crate::pipeline::types::AbsentTables,
        default_table: String,
    }

    impl TestHarness {
        fn new() -> Self {
            Self::with_config(Config::default())
        }

        fn with_config(config: Config) -> Self {
            let router = Router::with_metadata(&config.routing, &config.metadata)
                .with_pinned_topics(&config.dlq_load.topics, &config.dlq_load.table);
            let transformer = Transformer::new(
                &config.timestamp_dq,
                &config.metadata,
                &config.field_sanitization,
            );
            let extractor =
                HeaderExtractor::new(&config.metadata, &config.routing, &config.timestamp_dq);
            let enrichment = EnrichmentPipeline {
                ip_fields: config.enrichment.ip_fields.clone(),
                geoip: None,
                reputation: None,
                risk: None,
            };
            let schema_cache = Arc::new(SchemaCache::new(300));
            let col_meta_cache = ColumnMetaCache::new(ColumnDirectivesConfig::default());
            let computed_column_cache = ComputedColumnCache::new(ComputedColumnsConfig::default());
            let capture_overrides = CaptureOverrides::new(&config.metadata);
            let default_table = format!(
                "{}.{}",
                config.routing.default_db, config.routing.default_table
            );

            Self {
                config,
                router,
                transformer,
                extractor,
                enrichment,
                schema_cache,
                col_meta_cache,
                computed_column_cache,
                capture_overrides,
                absent_tables: crate::pipeline::types::AbsentTables::new(
                    std::time::Duration::from_secs(60),
                    16,
                ),
                default_table,
            }
        }

        fn processor(&self) -> MessageProcessor<'_> {
            MessageProcessor {
                config: &self.config,
                router: &self.router,
                transformer: &self.transformer,
                extractor: &self.extractor,
                json_primary_mode: false, // legacy path for unit tests (no schema)
                enrichment: &self.enrichment,
                schemas: self.schema_cache.snapshot(),
                plans: self.extractor.plans(&self.col_meta_cache),
                col_meta_cache: &self.col_meta_cache,
                field_mapping_cache: None,
                computed_column_cache: &self.computed_column_cache,
                capture_overrides: &self.capture_overrides,
                absent_tables: &self.absent_tables,
                default_table: &self.default_table,
            }
        }

        fn processor_json_primary(&self) -> MessageProcessor<'_> {
            MessageProcessor {
                config: &self.config,
                router: &self.router,
                transformer: &self.transformer,
                extractor: &self.extractor,
                json_primary_mode: true,
                enrichment: &self.enrichment,
                schemas: self.schema_cache.snapshot(),
                plans: self.extractor.plans(&self.col_meta_cache),
                col_meta_cache: &self.col_meta_cache,
                field_mapping_cache: None,
                computed_column_cache: &self.computed_column_cache,
                capture_overrides: &self.capture_overrides,
                absent_tables: &self.absent_tables,
                default_table: &self.default_table,
            }
        }

        fn make_msg(&self, payload: &[u8]) -> KafkaMessage {
            self.make_msg_on("test-events", payload)
        }

        fn make_msg_on(&self, topic: &str, payload: &[u8]) -> KafkaMessage {
            KafkaMessage {
                payload: Bytes::copy_from_slice(payload),
                topic: Arc::from(topic),
                partition: 0,
                offset: 1,
                key: None,
                timestamp_ms: Some(1700000000000),
                token: None,
            }
        }

        /// Hand processed results to the batch coordinator, as the pipeline
        /// does, and give its outcome and the rows it buffered for ClickHouse.
        fn coordinate(
            &self,
            results: Vec<crate::Result<crate::pipeline::types::ProcessedMessage>>,
            msgs: &[KafkaMessage],
        ) -> (crate::pipeline::coordinator::BatchOutcome, u64) {
            use scalo::memory::{MemoryGuard, MemoryGuardConfig};

            use crate::buffer::BufferManager;
            use crate::pipeline::coordinator::BatchCoordinator;
            use crate::pipeline::pending_schema::{
                OnFull, PendingSchemaBuffer, PendingSchemaConfig,
            };

            let guard = MemoryGuard::new(MemoryGuardConfig {
                limit_bytes: 1_073_741_824,
                ..Default::default()
            });
            let mut buffer_manager = BufferManager::new(&self.config.buffer);
            let mut capture_overrides = CaptureOverrides::new(&self.config.metadata);
            let mut field_mapping_cache = None;
            let mut computed_column_cache =
                ComputedColumnCache::new(ComputedColumnsConfig::default());
            let mut pending = PendingSchemaBuffer::new(PendingSchemaConfig {
                max_per_table: 100,
                max_total: 1000,
                max_age: std::time::Duration::from_secs(30),
                on_full: OnFull::DeadLetter,
            });
            let outcome = BatchCoordinator {
                buffer_manager: &mut buffer_manager,
                capture_overrides: &mut capture_overrides,
                field_mapping_cache: &mut field_mapping_cache,
                computed_column_cache: &mut computed_column_cache,
                metrics: &None,
                memory_guard: &guard,
                pending_schema: &mut pending,
                absent_tables: &self.absent_tables,
            }
            .apply_results(results, msgs);
            let buffered = buffer_manager.stats().pending_rows as u64;
            (outcome, buffered)
        }
    }

    // ========================================================================
    // Format detection and parsing
    // ========================================================================

    #[test]
    fn shown_fields_bounds_the_names_a_sender_picks() {
        let mut fields: Vec<String> = (0..30).map(|n| format!("field_{n}")).collect();
        fields[1] = "k".repeat(1 << 20);
        let shown = shown_fields(&fields);
        assert_eq!(shown.len(), 8);
        assert_eq!(shown[0], "field_0");
        assert_eq!(shown[1], "... (1048576 bytes)");
    }

    #[test]
    fn process_valid_json_produces_processed_message() {
        let harness = TestHarness::new();
        let proc = harness.processor();
        let payload = serde_json::to_vec(&json!({
            "event_category": "security",
            "action": "login",
            "user": "alice"
        }))
        .expect("serialize");

        let msg = harness.make_msg(&payload);
        let result = proc.process(&msg);

        assert!(
            result.is_ok(),
            "Processing valid JSON failed: {:?}",
            result.err()
        );
        let processed = result.expect("processed");
        assert!(
            !processed.table.is_empty(),
            "Processed message should have a non-empty table"
        );
        assert!(
            processed.data.contains_key("action"),
            "Flattened data should contain 'action' field"
        );
    }

    #[test]
    fn process_invalid_json_returns_error() {
        let harness = TestHarness::new();
        let proc = harness.processor();
        let msg = harness.make_msg(b"{not valid json at all!!!}");

        let result = proc.process(&msg);
        assert!(result.is_err(), "Processing invalid JSON should fail");
        // Use pattern match since ProcessedMessage has no Debug impl
        match result {
            Err(e) => {
                let err_msg = format!("{e}");
                assert!(
                    err_msg.contains("JSON parse error") || err_msg.contains("parse"),
                    "Error should mention JSON parsing, got: {err_msg}"
                );
            }
            Ok(_) => panic!("Invalid JSON must not produce Ok"),
        }
    }

    #[test]
    fn process_empty_payload_returns_error() {
        let harness = TestHarness::new();
        let proc = harness.processor();
        let msg = harness.make_msg(b"");

        let reason = proc
            .process(&msg)
            .err()
            .expect("Empty payload should fail")
            .to_string();
        assert!(
            reason.contains("payload is not JSON") && reason.contains("empty payload"),
            "an empty record must say it was empty, got: {reason}"
        );
    }

    /// A Cruise Control metrics record: a serde version and class id where
    /// JSON wants `{`, followed by bytes that must stay out of the reason.
    const CRUISE_CONTROL_RECORD: &[u8] = &[
        0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0x8c, 0xde, 0xad, 0xbe, 0xef,
    ];

    #[test]
    fn a_binary_record_is_refused_as_not_json_with_its_leading_bytes() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        let err = proc
            .process(&harness.make_msg(CRUISE_CONTROL_RECORD))
            .err()
            .expect("a binary record must be rejected");
        assert!(matches!(err, crate::Error::NotJson { .. }), "got {err:?}");
        let reason = err.to_string();

        assert!(
            reason.contains("payload is not JSON"),
            "reason must name the case, got: {reason}"
        );
        assert!(
            reason.contains("00 00 02 00 00 00 01 8c"),
            "reason must carry the first 8 bytes as hex, got: {reason}"
        );
        assert!(
            !reason.contains("de ad"),
            "reason must stop at 8 bytes, got: {reason}"
        );
    }

    /// `{"event_category": "x"}` as a MessagePack map: fixmap(1), fixstr(14)
    /// "event_category", fixstr(1) "x".
    const MESSAGEPACK_RECORD: &[u8] = b"\x81\xaeevent_category\xa1x";

    #[test]
    fn a_messagepack_record_is_dead_lettered_as_not_json() {
        let harness = TestHarness::new();
        let proc = harness.processor();
        let msg = harness.make_msg(MESSAGEPACK_RECORD);

        let err = proc
            .process(&msg)
            .err()
            .expect("a MessagePack record must be refused, never loaded");
        assert!(matches!(err, crate::Error::NotJson { .. }), "got {err:?}");
        let reason = err.to_string();
        assert!(
            reason.contains("payload is not JSON, leading bytes 81 ae 65 76 65 6e 74 5f"),
            "reason must name the refusal and the first 8 bytes, got: {reason}"
        );

        // The refusal takes the path every permanent failure takes: one dead
        // letter with the reason and the original bytes, one error counted,
        // nothing buffered for ClickHouse.
        let (outcome, buffered) = harness.coordinate(vec![Err(err)], std::slice::from_ref(&msg));

        assert_eq!(outcome.errors, 1, "the refusal is counted");
        assert_eq!(outcome.processed, 0, "the record was loaded");
        assert_eq!(outcome.pending, 0, "the record waits on a schema");
        assert_eq!(outcome.dead_letters.len(), 1);
        assert_eq!(outcome.dead_letters[0].reason, reason);
        assert_eq!(
            outcome.dead_letters[0].payload, MESSAGEPACK_RECORD,
            "the DLQ keeps the bytes that arrived"
        );
        assert_eq!(buffered, 0);

        // No format lock: the next JSON record on the same processor loads.
        let json = serde_json::to_vec(&json!({"event_category": "x"})).expect("serialize");
        assert!(
            proc.process(&harness.make_msg(&json)).is_ok(),
            "a refused record changed how the next JSON record is handled"
        );
    }

    /// A broken record in a newline-separated batch is dead-lettered as its own
    /// bytes, and the records around it load.
    #[test]
    fn a_broken_record_in_a_batch_is_dead_lettered_alone() {
        let harness = TestHarness::new();
        let proc = harness.processor();
        let records = crate::payload::split_ndjson(b"{\"a\":1}\n{\"b\":tru}\n{\"c\":3}\n")
            .expect("three records is a batch");
        let msgs: Vec<_> = records.iter().map(|r| harness.make_msg(r)).collect();
        let results = msgs.iter().map(|m| proc.process(m)).collect();

        let (outcome, buffered) = harness.coordinate(results, &msgs);

        assert_eq!(outcome.errors, 1);
        assert_eq!(outcome.dead_letters.len(), 1, "only the broken record");
        assert_eq!(&outcome.dead_letters[0].payload[..], br#"{"b":tru}"#);
        assert!(
            outcome.dead_letters[0].reason.contains("JSON parse error"),
            "{}",
            outcome.dead_letters[0].reason
        );
        assert_eq!(outcome.processed + outcome.pending, 2);
        assert_eq!(buffered, outcome.processed);
    }

    #[test]
    fn process_truncated_json_returns_error() {
        let harness = TestHarness::new();
        let proc = harness.processor();
        let msg = harness.make_msg(b"{\"key\": \"val");

        let result = proc.process(&msg);
        assert!(result.is_err(), "Truncated JSON should fail parsing");
    }

    // ========================================================================
    // capture_mode: verify the ACTION (which columns the processor writes)
    // ALIGNS with the cascade setting -- not merely that the config parsed.
    // Offline: asserts the produced row, no ClickHouse required.
    // ========================================================================

    fn config_with_capture_mode(mode: CaptureMode) -> Config {
        let mut config = Config::default();
        config.metadata.capture_mode = mode;
        config
    }

    fn capture_sample_payload() -> Vec<u8> {
        serde_json::to_vec(&json!({
            "event_category": "security",
            "action": "login",
            "user": "alice"
        }))
        .expect("serialize")
    }

    #[test]
    fn capture_mode_full_action_populates_json() {
        let harness = TestHarness::with_config(config_with_capture_mode(CaptureMode::Full));
        let proc = harness.processor();
        let processed = proc
            .process(&harness.make_msg(&capture_sample_payload()))
            .expect("processed");
        assert!(
            processed.data.contains_key("_json"),
            "capture_mode=full must populate _json in the written row"
        );
    }

    #[test]
    fn capture_mode_raw_only_action_sets_raw_not_json() {
        let harness = TestHarness::with_config(config_with_capture_mode(CaptureMode::RawOnly));
        let proc = harness.processor();
        let payload = capture_sample_payload();
        let processed = proc
            .process(&harness.make_msg(&payload))
            .expect("processed");

        assert!(
            !processed.data.contains_key("_json"),
            "capture_mode=raw_only must NOT populate _json"
        );
        let raw = processed
            .data
            .get("_raw")
            .and_then(|v| v.as_str())
            .expect("capture_mode=raw_only must populate _raw");
        assert_eq!(
            raw.as_bytes(),
            payload.as_slice(),
            "_raw must be the full original payload"
        );
    }

    #[test]
    fn capture_mode_json_only_action_sets_json_not_raw() {
        let harness = TestHarness::with_config(config_with_capture_mode(CaptureMode::JsonOnly));
        let proc = harness.processor();
        let payload = capture_sample_payload();
        let processed = proc
            .process(&harness.make_msg(&payload))
            .expect("processed");

        let json = processed
            .data
            .get("_json")
            .and_then(|v| v.as_str())
            .expect("capture_mode=json_only must populate _json");
        assert_eq!(
            json.as_bytes(),
            payload.as_slice(),
            "_json must be the full original payload"
        );
        assert!(
            !processed.data.contains_key("_raw"),
            "capture_mode=json_only must NOT populate _raw"
        );
    }

    #[test]
    fn capture_mode_extracted_only_action_sets_neither() {
        let harness =
            TestHarness::with_config(config_with_capture_mode(CaptureMode::ExtractedOnly));
        let proc = harness.processor();
        let processed = proc
            .process(&harness.make_msg(&capture_sample_payload()))
            .expect("processed");
        assert!(
            !processed.data.contains_key("_json"),
            "capture_mode=extracted_only must NOT populate _json"
        );
        assert!(
            !processed.data.contains_key("_raw"),
            "capture_mode=extracted_only must NOT populate _raw"
        );
    }

    // ========================================================================
    // routing: verify the routing config drives the ACTUAL landing table,
    // not just that the fields parsed. Offline.
    // ========================================================================

    #[test]
    fn routing_config_drives_actual_table() {
        let mut config = Config::default();
        config.routing.table_fields = vec!["event_category".to_string()];
        config.routing.default_db = "dfe".to_string();
        config.routing.default_table = "fallback".to_string();
        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let routed = serde_json::to_vec(&json!({"event_category": "auth", "action": "x"}))
            .expect("serialize");
        let processed = proc.process(&harness.make_msg(&routed)).expect("processed");
        assert_eq!(
            processed.table, "dfe.auth",
            "table_fields=event_category must route to dfe.auth"
        );

        let unrouted = serde_json::to_vec(&json!({"action": "x"})).expect("serialize");
        let fallback = proc
            .process(&harness.make_msg(&unrouted))
            .expect("processed");
        assert_eq!(
            fallback.table, "dfe.fallback",
            "missing table field must fall back to default_table"
        );
    }

    // ========================================================================
    // Routing
    // ========================================================================

    #[test]
    fn process_routes_to_table_from_event_category() {
        let mut config = Config::default();
        config.routing.table_fields = vec!["event_category".to_string()];
        config.routing.default_db = "dfe".to_string();
        config.routing.default_table = "main".to_string();

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "network",
            "src_ip": "10.0.0.1"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert_eq!(processed.table, "dfe.network");
    }

    #[test]
    fn process_routes_to_default_when_no_table_field() {
        let mut config = Config::default();
        config.routing.table_fields = vec!["event_category".to_string()];
        config.routing.default_db = "dfe".to_string();
        config.routing.default_table = "unrouted".to_string();

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({"action": "test"})).expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert_eq!(processed.table, "dfe.unrouted");
    }

    #[test]
    fn process_absent_table_falls_back_to_default_table() {
        let mut config = Config::default();
        config.routing.table_fields = vec!["_source".to_string()];
        config.routing.default_db = "dfe".to_string();
        config.routing.default_table = "main".to_string();

        let mut harness = TestHarness::with_config(config);
        harness
            .absent_tables
            .insert("dfe.acme_widgets", std::time::Instant::now());
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({"_source": "acme_widgets"})).expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert_eq!(
            processed.table, "dfe.main",
            "an unknown source must land in the default table, not the DLQ"
        );
        assert_eq!(
            processed.fell_back_from.as_deref(),
            Some("dfe.acme_widgets"),
            "the rewrite must be countable, not invisible after the first backlog"
        );
    }

    #[test]
    fn process_unknown_table_not_yet_confirmed_absent_keeps_its_route() {
        // Nothing is in the absent set, so routing is untouched — a ClickHouse
        // outage must never silently redirect a source to the default table.
        let mut config = Config::default();
        config.routing.table_fields = vec!["_source".to_string()];
        config.routing.default_db = "dfe".to_string();
        config.routing.default_table = "main".to_string();

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({"_source": "acme_widgets"})).expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert_eq!(processed.table, "dfe.acme_widgets");
    }

    /// Once dfe-engine lists its deployed tables, a record naming another lands in
    /// the default table, counted under one label whatever name it gave.
    #[test]
    fn a_record_naming_a_table_no_source_owns_lands_in_the_default_table() {
        let mut config = Config::default();
        config.routing.table_fields = vec!["_source".to_string()];
        config.routing.table_schema_versions =
            Some([("fw".to_string(), "1.0.0".to_string())].into());
        let harness = TestHarness::with_config(config);
        let proc = harness.processor();
        // (source, table landed in, fallback counted under)
        for (source, table, counted) in [
            ("repository", "dfe.main", Some(super::UNLISTED_TABLE)),
            ("schema_lock", "dfe.main", Some(super::UNLISTED_TABLE)),
            ("fw", "dfe.fw", None),
        ] {
            let payload = serde_json::to_vec(&json!({"_source": source})).expect("serialize");
            let processed = proc
                .process(&harness.make_msg(&payload))
                .expect("should succeed");
            assert_eq!(processed.table, table, "{source}");
            assert_eq!(processed.fell_back_from.as_deref(), counted, "{source}");
        }
    }

    /// Routing config matching a deployment: `_source` names the table, the
    /// landing table is `dfe.main`.
    fn config_routing_by_source() -> Config {
        let mut config = Config::default();
        config.routing.table_fields = vec!["_source".to_string()];
        config.routing.default_db = "dfe".to_string();
        config.routing.default_table = "main".to_string();
        config
    }

    #[test]
    fn a_record_with_no_routing_field_on_a_source_topic_lands_in_that_source_table() {
        // The elastic case: the transform emits ECS, which carries no _source,
        // and `cisco-ios_load` is the output topic of exactly one source (#184).
        let harness = TestHarness::with_config(config_routing_by_source());
        let proc = harness.processor();
        let payload = serde_json::to_vec(&json!({
            "event": {"code": "IPACCESSLOGRP", "action": "deny"},
            "observer": {"vendor": "Cisco"}
        }))
        .expect("serialize");

        let processed = proc
            .process(&harness.make_msg_on("cisco-ios_load", &payload))
            .expect("should succeed");
        assert_eq!(
            processed.table, "dfe.cisco-ios",
            "the topic names the source, so the row lands in that source's table"
        );
    }

    #[test]
    fn a_record_with_no_routing_field_on_a_source_topic_is_counted() {
        let harness = TestHarness::with_config(config_routing_by_source());
        let proc = harness.processor();
        let payload = serde_json::to_vec(&json!({"message": "no source here"})).expect("serialize");

        // Routing by topic covers for the producer, so the count is what says
        // the producer stopped naming the table.
        let hits = counted("dfe_loader_routing_field_absent_total", || {
            let msg = harness.make_msg_on("elastic_load", &payload);
            let processed = proc.process(&msg).expect("should succeed");
            assert_eq!(processed.table, "dfe.elastic");
            let msgs = [msg.clone_for_pending(), msg.clone_for_pending(), msg];
            let results = msgs.iter().map(|m| proc.process(m)).collect();
            harness.coordinate(results, &msgs);
        });
        assert_eq!(hits, 3, "three records in the batch, three counted");

        // One that fails once it is routed never reaches the batch's count.
        harness.schema_cache.insert(
            "dfe.elastic".to_string(),
            probe_schema("dfe.elastic", &[("absent", "")]),
        );
        let hits = counted("dfe_loader_routing_field_absent_total", || {
            let msg = harness.make_msg_on("elastic_load", &payload);
            let failed = harness.processor_json_primary().process(&msg);
            assert!(failed.is_err(), "no column takes a field of the record");
            harness.coordinate(vec![failed], &[msg]);
        });
        assert_eq!(hits, 1, "a failed record is counted once");
    }

    #[test]
    fn the_landing_topic_still_falls_back_to_the_landing_table() {
        // Landing records genuinely carry no source, and `main_land` strips to
        // the default table, so the fallback is right there.
        let harness = TestHarness::with_config(config_routing_by_source());
        let proc = harness.processor();
        let unnamed = serde_json::to_vec(&json!({"message": "no source here"})).expect("serialize");

        let hits = counted("dfe_loader_routing_field_absent_total", || {
            let msg = harness.make_msg_on("main_land", &unnamed);
            let processed = proc.process(&msg).expect("should succeed");
            assert_eq!(processed.table, "dfe.main");
            harness.coordinate(vec![Ok(processed)], &[msg]);
        });
        assert_eq!(hits, 0, "ordinary landing traffic is not a producer defect");
    }

    #[test]
    fn a_topic_with_no_source_suffix_still_falls_back_to_the_landing_table() {
        // An arbitrary topic name is not `{source}_land` or `{source}_load`, so
        // it names no source to route by.
        let harness = TestHarness::with_config(config_routing_by_source());
        let proc = harness.processor();
        let unnamed = serde_json::to_vec(&json!({"message": "no source here"})).expect("serialize");

        let hits = counted("dfe_loader_routing_field_absent_total", || {
            let msg = harness.make_msg_on("dfe.events", &unnamed);
            let processed = proc.process(&msg).expect("should succeed");
            assert_eq!(processed.table, "dfe.main");
            harness.coordinate(vec![Ok(processed)], &[msg]);
        });
        assert_eq!(hits, 0);
    }

    #[test]
    fn a_record_that_names_its_table_is_not_counted() {
        let harness = TestHarness::with_config(config_routing_by_source());
        let proc = harness.processor();
        let named = serde_json::to_vec(&json!({"_source": "elastic"})).expect("serialize");

        let hits = counted("dfe_loader_routing_field_absent_total", || {
            let msg = harness.make_msg_on("elastic_load", &named);
            let processed = proc.process(&msg).expect("should succeed");
            assert_eq!(processed.table, "dfe.elastic");
            harness.coordinate(vec![Ok(processed)], &[msg]);
        });
        assert_eq!(hits, 0, "the record named its own table");
    }

    #[test]
    fn process_nested_table_field_via_dot_notation() {
        let mut config = Config::default();
        config.routing.table_fields = vec![
            "tags.event.category".to_string(),
            "event_category".to_string(),
        ];
        config.routing.default_db = "dfe".to_string();
        config.routing.default_table = "main".to_string();

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "tags": {
                "event": {
                    "category": "endpoint"
                }
            },
            "action": "test"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert_eq!(processed.table, "dfe.endpoint");
    }

    // ========================================================================
    // Capture mode
    // ========================================================================

    #[test]
    fn process_full_capture_includes_json_field() {
        let mut config = Config::default();
        config.metadata.enabled = true;
        config.metadata.capture_mode = CaptureMode::Full;
        config.routing.table_fields = vec!["type".to_string()];
        config.routing.default_table = "events".to_string();

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "type": "auth",
            "user": "bob"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert!(
            processed.data.contains_key("_json"),
            "Full capture should inject _json field. Keys: {:?}",
            processed.data.keys().collect::<Vec<_>>()
        );
    }

    #[test]
    fn process_extracted_only_omits_json_and_raw() {
        let mut config = Config::default();
        config.metadata.enabled = true;
        config.metadata.capture_mode = CaptureMode::ExtractedOnly;
        config.routing.table_fields = vec!["type".to_string()];
        config.routing.default_table = "events".to_string();

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "type": "metric",
            "value": 42
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert!(
            !processed.data.contains_key("_json"),
            "ExtractedOnly should not have _json"
        );
        assert!(
            !processed.data.contains_key("_raw"),
            "ExtractedOnly should not have _raw"
        );
    }

    // ========================================================================
    // Kafka offset tracking
    // ========================================================================

    #[test]
    fn process_preserves_kafka_offset() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({"event_category": "test"})).expect("serialize");
        let mut msg = harness.make_msg(&payload);
        msg.partition = 7;
        msg.offset = 42;

        let processed = proc.process(&msg).expect("should succeed");
        assert_eq!(processed.kafka_offset.partition, 7);
        assert_eq!(processed.kafka_offset.offset, 42);
        assert_eq!(&*processed.kafka_offset.topic, "test-events");
    }

    // ========================================================================
    // Complex payloads
    // ========================================================================

    #[test]
    fn process_deeply_nested_json() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "deep",
            "level1": {
                "level2": {
                    "level3": {
                        "level4": {
                            "level5": "leaf_value"
                        }
                    }
                }
            },
            "tags": {
                "env": "prod",
                "region": "ap-southeast-2"
            }
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let result = proc.process(&msg);
        assert!(
            result.is_ok(),
            "Deeply nested JSON should process: {:?}",
            result.err()
        );
        let processed = result.expect("processed");
        assert!(
            processed.data.len() > 3,
            "Flattened data should have more than 3 fields, got {}",
            processed.data.len()
        );
    }

    #[test]
    fn process_unicode_field_values() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "i18n",
            "user": "\u{1F600}emoji_user",
            "message": "日本語テスト",
            "path": "C:\\Windows\\System32",
            "newlines": "line1\nline2\ttab"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let result = proc.process(&msg);
        assert!(
            result.is_ok(),
            "Unicode payload should process: {:?}",
            result.err()
        );
        let processed = result.expect("processed");
        assert!(processed.data.contains_key("message"));
    }

    // ========================================================================
    // CaptureMode — RawOnly variant
    // ========================================================================

    #[test]
    fn process_raw_only_capture_writes_full_payload_to_raw() {
        let mut config = Config::default();
        config.metadata.enabled = true;
        config.metadata.capture_mode = CaptureMode::RawOnly;
        config.metadata.raw_output = "_raw".to_string();
        config.routing.table_fields = vec!["type".to_string()];
        config.routing.default_table = "events".to_string();

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let original_json = json!({
            "type": "syslog",
            "message": "original payload text",
            "severity": 3
        });
        let payload = serde_json::to_vec(&original_json).expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");

        // _raw must contain the ENTIRE Kafka payload as UTF-8 string
        assert!(
            processed.data.contains_key("_raw"),
            "RawOnly mode must populate _raw. Keys: {:?}",
            processed.data.keys().collect::<Vec<_>>()
        );
        let raw_value = processed.data["_raw"]
            .as_str()
            .expect("_raw should be string");
        // Payload bytes as UTF-8 string (unchanged)
        assert!(
            raw_value.contains("syslog") && raw_value.contains("original payload text"),
            "_raw should contain original JSON payload: {raw_value}"
        );

        // _json must NOT be present in RawOnly mode
        assert!(
            !processed.data.contains_key("_json"),
            "RawOnly should not populate _json"
        );
    }

    #[test]
    fn process_raw_only_preserves_raw_payload_not_passed_to_inserter() {
        // In the legacy path (no schema cache), RawOnly writes to _raw via UTF-8.
        // raw_payload (Bytes) is None for RawOnly/ExtractedOnly in json_primary;
        // in legacy it's also None.
        let mut config = Config::default();
        config.metadata.enabled = true;
        config.metadata.capture_mode = CaptureMode::RawOnly;

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({"event_category": "x"})).expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert!(
            processed.raw_payload.is_none(),
            "RawOnly: raw_payload Arc should be None (legacy path)"
        );
    }

    #[test]
    fn process_full_capture_preserves_raw_and_injects_json() {
        let mut config = Config::default();
        config.metadata.enabled = true;
        config.metadata.capture_mode = CaptureMode::Full;

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "auth",
            "action": "login"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");

        // Full mode injects _json (as string in legacy path)
        assert!(
            processed.data.contains_key("_json"),
            "Full mode should populate _json in legacy path"
        );
        let json_val = processed.data["_json"]
            .as_str()
            .expect("_json should be string in legacy path");
        assert!(
            json_val.contains("action") && json_val.contains("login"),
            "_json should contain original JSON: {json_val}"
        );
    }

    // ========================================================================
    // DLQ routing on invalid messages
    // ========================================================================

    #[test]
    fn a_payload_that_is_not_json_is_refused_for_the_dlq() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        // Totally invalid JSON should route to DLQ via error return
        let msg = harness.make_msg(b"\xff\xff\xff not valid anything \xff");
        let result = proc.process(&msg);

        match result {
            Err(e) => {
                let em = format!("{e}");
                assert!(
                    matches!(e, crate::Error::NotJson { .. }) && em.contains("payload is not JSON"),
                    "Error should indicate a format problem for DLQ routing: {em}"
                );
            }
            Ok(_) => panic!("Invalid payload must fail (DLQ-bound)"),
        }
    }

    #[test]
    fn a_top_level_array_is_named_rather_than_encoded() {
        // The reported failure was a ClickHouse encode error naming an empty
        // column and quoting the whole array back (#128). An array the fan-out
        // left alone is not a batch of records, so it is refused by shape.
        let harness = TestHarness::new();
        let proc = harness.processor();

        for payload in [b"[1, 2, 3]".as_slice(), br#"[{"a": 1}]"#.as_slice()] {
            match proc.process(&harness.make_msg(payload)) {
                Err(e) => assert!(
                    format!("{e}").contains("JSON array, not a record object"),
                    "the error must name the shape: {e}"
                ),
                Ok(_) => panic!("an array is not a record and must not be buffered"),
            }
        }
    }

    // ========================================================================
    // Enrichment integration (None enricher — no-op path)
    // ========================================================================

    #[test]
    fn process_with_none_enricher_leaves_data_unenriched() {
        let harness = TestHarness::new(); // enrichment pipeline has all None

        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "net",
            "src_ip": "8.8.8.8",
            "action": "deny"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");

        // No enrichment components configured → no geo/rep/risk fields
        assert!(
            !processed.data.contains_key("geo_country_code"),
            "No GeoIP configured → no geo fields"
        );
        assert!(
            !processed.data.contains_key("rep_is_vpn"),
            "No reputation configured → no rep fields"
        );
        assert!(
            !processed.data.contains_key("risk_score"),
            "No risk scorer configured → no risk fields"
        );

        // Original fields preserved
        assert_eq!(
            processed.data.get("src_ip").and_then(|v| v.as_str()),
            Some("8.8.8.8")
        );
        assert_eq!(
            processed.data.get("action").and_then(|v| v.as_str()),
            Some("deny")
        );
    }

    #[test]
    fn process_with_reputation_enricher_integrates() {
        // End-to-end: processor → enrichment pipeline injects rep fields
        use crate::enrich::reputation::{ReputationEnricher, ThreatSource, ThreatType};
        use std::net::IpAddr;

        let mut enricher = ReputationEnricher::new();
        let addr: IpAddr = "192.0.2.77".parse().expect("valid IP");
        enricher.add_ip(addr, ThreatType::Tor, ThreatSource::TorProject);

        let mut config = Config::default();
        config.enrichment.ip_fields = vec!["src_ip".to_string()];

        let harness = {
            let mut h = TestHarness::with_config(config);
            h.enrichment = EnrichmentPipeline {
                ip_fields: vec!["src_ip".to_string()],
                geoip: None,
                reputation: Some(enricher),
                risk: None,
            };
            h
        };
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "net",
            "src_ip": "192.0.2.77"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");

        // Tor detection was injected by the enrichment pipeline
        assert_eq!(
            processed
                .data
                .get("rep_is_tor")
                .and_then(serde_json::Value::as_bool),
            Some(true),
            "Expected rep_is_tor=true. Keys: {:?}",
            processed.data.keys().collect::<Vec<_>>()
        );
    }

    // ========================================================================
    // Field mapping applied — read-only cache path
    // ========================================================================

    #[test]
    fn process_without_field_mapping_cache_works() {
        // field_mapping_cache=None is the common case — test it doesn't panic
        let harness = TestHarness::new();
        let proc = harness.processor();
        // field_mapping_cache=None is the default in the harness

        let payload = serde_json::to_vec(&json!({
            "event_category": "events",
            "original_field": "value"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        // Without a field mapping cache, fields pass through unchanged
        assert_eq!(
            processed
                .data
                .get("original_field")
                .and_then(|v| v.as_str()),
            Some("value")
        );
    }

    // ========================================================================
    // Computed columns (empty config — no-op path)
    // ========================================================================

    #[test]
    fn process_empty_computed_columns_is_noop() {
        // Default ComputedColumnsConfig has no columns — should not modify data
        let harness = TestHarness::new();
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "metrics",
            "value": 42
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");

        // With no computed columns configured, original fields untouched.
        // Other transforms may add _org_id, _timestamp_*, etc. (common header).
        assert_eq!(
            processed
                .data
                .get("value")
                .and_then(serde_json::Value::as_i64),
            Some(42)
        );
    }

    // ========================================================================
    // raw_payload preservation across capture modes (legacy path)
    // ========================================================================

    #[test]
    fn process_legacy_path_raw_payload_always_none() {
        // Legacy path (no schema cache) never populates raw_payload Arc.
        // It's only set by the json_primary extractor path.
        for mode in [
            CaptureMode::Full,
            CaptureMode::RawOnly,
            CaptureMode::ExtractedOnly,
        ] {
            let mut config = Config::default();
            config.metadata.enabled = true;
            config.metadata.capture_mode = mode;

            let harness = TestHarness::with_config(config);
            let proc = harness.processor();

            let payload = serde_json::to_vec(&json!({"event_category": "x"})).expect("serialize");
            let msg = harness.make_msg(&payload);

            let processed = proc.process(&msg).expect("should succeed");
            assert!(
                processed.raw_payload.is_none(),
                "Legacy path raw_payload should always be None for mode {mode:?}"
            );
        }
    }

    #[test]
    fn process_extracted_only_mode_omits_both_json_and_raw() {
        let mut config = Config::default();
        config.metadata.enabled = true;
        config.metadata.capture_mode = CaptureMode::ExtractedOnly;

        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "metrics",
            "metric_name": "cpu_pct",
            "value": 42.5
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");

        assert!(
            !processed.data.contains_key("_json"),
            "ExtractedOnly must not contain _json. Keys: {:?}",
            processed.data.keys().collect::<Vec<_>>()
        );
        assert!(
            !processed.data.contains_key("_raw"),
            "ExtractedOnly must not contain _raw. Keys: {:?}",
            processed.data.keys().collect::<Vec<_>>()
        );

        // Schema fields (the "extracted") should still be present
        assert!(processed.data.contains_key("metric_name"));
        assert!(processed.data.contains_key("value"));
    }

    // ========================================================================
    // Multiple partitions / offsets — ensure offsets passed through correctly
    // ========================================================================

    #[test]
    fn process_records_correct_offset_across_many_messages() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        for (partition, offset) in [(0i32, 100i64), (1, 200), (5, 999_999), (3, i64::MAX)] {
            let payload = serde_json::to_vec(&json!({"event_category": "x"})).expect("serialize");
            let mut msg = harness.make_msg(&payload);
            msg.partition = partition;
            msg.offset = offset;

            let processed = proc.process(&msg).expect("should succeed");
            assert_eq!(processed.kafka_offset.partition, partition);
            assert_eq!(processed.kafka_offset.offset, offset);
        }
    }

    // ========================================================================
    // Routing: DLQ path
    // ========================================================================

    #[test]
    fn process_malformed_json_goes_to_error() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        // Truncated JSON
        let payload = b"{\"event_category\":";
        let msg = harness.make_msg(payload);
        let result = proc.process(&msg);
        assert!(result.is_err());
    }

    #[test]
    fn process_large_json_payload() {
        // Sanity check: processor doesn't choke on large payloads
        let harness = TestHarness::new();
        let proc = harness.processor();

        let mut big = json!({"event_category": "big_table"});
        // Add a big string field
        big["payload"] = json!("x".repeat(100_000));
        let payload = serde_json::to_vec(&big).expect("serialize");
        let msg = harness.make_msg(&payload);
        let processed = proc.process(&msg).expect("should succeed");
        // Should still produce a valid ProcessedMessage
        assert!(!processed.data.is_empty());
    }

    #[test]
    fn process_json_with_deeply_nested_routing_field() {
        // Router should extract routing field from deep dot path
        let mut config = Config::default();
        config.routing.table_fields = vec!["level1.level2.level3.table_name".into()];
        let harness = TestHarness::with_config(config);
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "level1": {
                "level2": {
                    "level3": {
                        "table_name": "deep_table"
                    }
                }
            }
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        // Table should be routed to deep_table
        assert!(
            processed.table.contains("deep_table"),
            "Got: {}",
            processed.table
        );
    }

    #[test]
    fn process_unicode_payload_preserved() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({
            "event_category": "unicode",
            "message": "Hello, 世界! 🔥",
            "user": "Zoë"
        }))
        .expect("serialize");
        let msg = harness.make_msg(&payload);

        let processed = proc.process(&msg).expect("should succeed");
        assert_eq!(
            processed.data.get("message").and_then(|v| v.as_str()),
            Some("Hello, 世界! 🔥")
        );
    }

    // ========================================================================
    // Multiple offsets / partitions — ensures correct topic propagation
    // ========================================================================

    #[test]
    fn process_kafka_offset_topic_shared() {
        let harness = TestHarness::new();
        let proc = harness.processor();

        let payload = serde_json::to_vec(&json!({"event_category": "x"})).expect("serialize");
        let mut msg = harness.make_msg(&payload);
        msg.topic = Arc::from("special-topic");

        let processed = proc.process(&msg).expect("should succeed");
        assert_eq!(&*processed.kafka_offset.topic, "special-topic");
    }

    #[test]
    fn process_empty_json_object() {
        // Empty {} object — routes to default, no enrichable fields
        let harness = TestHarness::new();
        let proc = harness.processor();

        let payload = b"{}";
        let msg = harness.make_msg(payload);
        let processed = proc.process(&msg).expect("should succeed");
        // Table should route to default
        assert_ne!(processed.table, "");
    }

    #[test]
    fn process_string_instead_of_object_still_works() {
        // Non-object JSON payload — the transformer wraps/errors gracefully
        let harness = TestHarness::new();
        let proc = harness.processor();

        // A JSON string
        let payload = b"\"just a string\"";
        let msg = harness.make_msg(payload);
        let result = proc.process(&msg);
        // Should either process (router with default) or error — both are valid
        // depending on the non-object handling in transformer.
        // What matters: no panic.
        let _ = result;
    }

    // ========================================================================
    // json_primary mode: SchemaPending on cache miss (#36)
    // ========================================================================

    #[test]
    fn process_json_primary_cache_miss_returns_schema_pending() {
        let harness = TestHarness::new();
        let proc = harness.processor_json_primary();
        // schema_cache is empty -> any routed table misses.
        let msg = harness.make_msg(br#"{"event_category":"security","action":"login"}"#);
        match proc.process(&msg) {
            Err(crate::Error::SchemaPending { table }) => {
                assert!(
                    !table.is_empty(),
                    "SchemaPending should carry the routed table"
                );
            }
            Ok(_) => panic!("expected SchemaPending, got Ok(ProcessedMessage)"),
            Err(e) => panic!("expected SchemaPending, got Err({e:?})"),
        }
    }

    #[test]
    fn process_legacy_flatten_does_not_return_schema_pending() {
        // Default harness uses json_primary_mode = false (legacy transformer path).
        let harness = TestHarness::new();
        let proc = harness.processor();
        let msg = harness.make_msg(br#"{"event_category":"security","action":"login"}"#);
        let result = proc.process(&msg);
        assert!(
            result.is_ok(),
            "legacy_flatten must not return SchemaPending: {:?}",
            result.err()
        );
    }

    /// Regression test for #36: a column with an `@renamed` directive must be
    /// populated via the extractor path. The bug was that a schema cache miss
    /// in json_primary mode silently fell through to the transformer (which
    /// ignores `@renamed`), NULLing the renamed column. Now a miss buffers
    /// (`SchemaPending`); once the schema is cached the extractor applies the
    /// rename. This proves the previously-lost data is correct.
    #[test]
    fn json_primary_applies_renamed_after_schema_cached_36() {
        use rustc_hash::FxHashMap;

        use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};
        use crate::column_meta::ColumnDirectives;

        let harness = TestHarness::new();
        let msg = harness.make_msg(br#"{"src_field":"hello"}"#);

        // 1) Schema not cached → buffered (SchemaPending), NOT silently
        //    transformed. Discover the routed table from the error.
        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before schema cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got Err({e:?})"),
        };

        // 2) Cache a schema whose `dst_field` column is @renamed from src_field.
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "dst_field".to_string(),
            ColumnDirectives {
                renamed: vec!["src_field".to_string()],
                ..Default::default()
            },
        );
        harness.col_meta_cache.apply_ddl(&table, ddl);

        let (db, tbl) = table.split_once('.').expect("db.table");
        let schema = TableSchema {
            database: db.to_string(),
            table: tbl.to_string(),
            columns: vec![ColumnInfo {
                name: "dst_field".to_string(),
                type_name: "String".to_string(),
                parsed_type: ParsedType::parse("String"),
                position: 0,
                default_kind: String::new(),
                default_expression: String::new(),
                comment: String::new(),
                is_in_primary_key: false,
                is_in_sorting_key: false,
            }],
            comment: String::new(),
        };
        harness.schema_cache.insert(table.clone(), schema);

        // 3) Reprocess: extractor path applies @renamed → dst_field populated
        //    from src_field. Before #36's fix this column would have been NULL.
        let processed = harness
            .processor_json_primary()
            .process(&msg)
            .expect("extractor path should succeed once schema is cached");
        assert_eq!(
            processed.data.get("dst_field"),
            Some(&serde_json::Value::String("hello".to_string())),
            "@renamed must map src_field → dst_field"
        );
        assert!(
            !processed.data.contains_key("src_field"),
            "source field should be renamed away, not left at top level"
        );
    }

    /// Regression test for #187: the topic the message arrived on has to reach
    /// the extractor, or the `topic_name` fallback dfe-schemas ships on every
    /// timeseries table resolves nowhere and `_source` lands NULL.
    #[test]
    fn json_primary_labels_source_from_the_message_topic_187() {
        use rustc_hash::FxHashMap;

        use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};
        use crate::column_meta::parse_directives;

        let harness = TestHarness::new();
        let msg = harness.make_msg_on("cisco-ios_load", br#"{"message":"ecs, no source"}"#);

        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before schema cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got Err({e:?})"),
        };

        // Verbatim from dfe-schemas common-header/timeseries.yaml.
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "_source".to_string(),
            parse_directives(
                "@source: first(_source) | topic_name - Data source label (e.g. beats, syslog, crowdstrike-edr)",
            ),
        );
        harness.col_meta_cache.apply_ddl(&table, ddl);

        let (db, tbl) = table.split_once('.').expect("db.table");
        let schema = TableSchema {
            database: db.to_string(),
            table: tbl.to_string(),
            columns: vec![ColumnInfo {
                name: "_source".to_string(),
                type_name: "LowCardinality(String)".to_string(),
                parsed_type: ParsedType::parse("LowCardinality(String)"),
                position: 0,
                default_kind: String::new(),
                default_expression: String::new(),
                comment: String::new(),
                is_in_primary_key: false,
                is_in_sorting_key: false,
            }],
            comment: String::new(),
        };
        harness.schema_cache.insert(table.clone(), schema);

        let processed = harness
            .processor_json_primary()
            .process(&msg)
            .expect("extractor path should succeed once schema is cached");
        assert_eq!(
            processed.data.get("_source"),
            Some(&serde_json::Value::String("cisco-ios".to_string())),
            "the _load suffix is stripped and the topic's source labels the row"
        );
    }

    // ========================================================================
    // The tenant is `_org_id` alone, else the default org, on both paths.
    // ========================================================================

    /// Header columns as the DFE profiles shipped them, `_org_id` pointed at the
    /// sender's own `org_id` by directive.
    const HEADER_COLUMNS: &[(&str, &str)] = &[
        (
            "_org_id",
            "@source: org_id - Organisation id for row-level security",
        ),
        (
            "_source",
            "@source: first(_source) | topic_name - Data source label",
        ),
        ("message", ""),
    ];

    fn process_on_path(
        harness: &TestHarness,
        json_primary: bool,
        topic: &str,
        payload: &[u8],
    ) -> crate::pipeline::types::ProcessedMessage {
        let processor = if json_primary {
            harness.processor_json_primary()
        } else {
            harness.processor()
        };
        processor
            .process(&harness.make_msg_on(topic, payload))
            .expect("processed")
    }

    #[test]
    fn a_sender_org_id_never_sets_the_tenant() {
        let harness = TestHarness::new();
        apply_resolution(&harness, "dfe.main", HEADER_COLUMNS);

        for json_primary in [true, false] {
            let processed = process_on_path(
                &harness,
                json_primary,
                "main_land",
                br#"{"org_id":"someone-else","message":"x"}"#,
            );
            assert_eq!(
                processed.data.get("_org_id"),
                Some(&json!("default")),
                "json_primary={json_primary}"
            );
            let stamped = process_on_path(
                &harness,
                json_primary,
                "main_land",
                br#"{"org_id":"someone-else","_org_id":"acme","message":"x"}"#,
            );
            assert_eq!(
                stamped.data.get("_org_id"),
                Some(&json!("acme")),
                "json_primary={json_primary}"
            );
        }
    }

    #[test]
    fn a_null_or_empty_org_lands_in_the_default_org() {
        let harness = TestHarness::new();
        apply_resolution(&harness, "dfe.main", HEADER_COLUMNS);

        for json_primary in [true, false] {
            for payload in [
                br#"{"message":"x"}"#.as_slice(),
                br#"{"_org_id":null,"message":"x"}"#.as_slice(),
                br#"{"_org_id":"","message":"x"}"#.as_slice(),
            ] {
                let processed = process_on_path(&harness, json_primary, "main_land", payload);
                assert_eq!(
                    processed.data.get("_org_id"),
                    Some(&json!("default")),
                    "json_primary={json_primary} {}",
                    String::from_utf8_lossy(payload)
                );
            }
        }
    }

    #[test]
    fn an_empty_source_lands_in_the_default_table_not_the_dlq() {
        let harness = TestHarness::new();
        assert!(
            harness.config.routing.dlq.enabled,
            "the DLQ is on by default, which an empty table name used to reach"
        );
        apply_resolution(&harness, "dfe.main", HEADER_COLUMNS);

        for json_primary in [true, false] {
            for payload in [
                br#"{"_source":"","message":"x"}"#.as_slice(),
                br#"{"_source":null,"message":"x"}"#.as_slice(),
            ] {
                let processed = process_on_path(&harness, json_primary, "main_land", payload);
                assert_eq!(processed.table, "dfe.main", "json_primary={json_primary}");
                assert_eq!(
                    processed.data.get("_source"),
                    Some(&json!("main")),
                    "json_primary={json_primary}: the topic labels a record with no source"
                );
            }
        }
    }

    // ========================================================================
    // capture_mode=Full: `_json` holds a JSON payload, and `_raw` only a raw
    // field the record carried itself, so the payload is never stored twice.
    // ========================================================================

    #[test]
    fn capture_mode_full_stores_a_json_payload_in_json_alone() {
        let harness = TestHarness::with_config(config_with_capture_mode(CaptureMode::Full));
        let proc = harness.processor();
        let payload = capture_sample_payload();
        let processed = proc
            .process(&harness.make_msg(&payload))
            .expect("processed");

        let json = processed
            .data
            .get("_json")
            .and_then(|v| v.as_str())
            .expect("Full mode must populate _json");
        assert_eq!(json.as_bytes(), payload.as_slice());
        assert!(
            !processed.data.contains_key("_raw"),
            "a JSON payload landed in _raw as well as _json: {:?}",
            processed.data.get("_raw")
        );
    }

    /// Only `raw_only` writes the payload to `_raw`, and a text payload is
    /// refused under every mode, so no mode stores the payload twice.
    #[test]
    fn only_raw_only_writes_the_payload_to_raw() {
        let syslog = b"<134>Sep 29 10:00:00 edge-01 sshd[42]: Accepted publickey";
        let payload = capture_sample_payload();
        for (mode, writes) in [
            (CaptureMode::RawOnly, true),
            (CaptureMode::Full, false),
            (CaptureMode::JsonOnly, false),
            (CaptureMode::ExtractedOnly, false),
        ] {
            let harness = TestHarness::with_config(config_with_capture_mode(mode));
            let proc = harness.processor();
            let processed = proc
                .process(&harness.make_msg(&payload))
                .expect("processed");
            let raw = processed.data.get("_raw").and_then(|v| v.as_str());
            assert_eq!(raw.is_some(), writes, "{mode:?}: {raw:?}");
            if let Some(raw) = raw {
                assert_eq!(raw.as_bytes(), payload.as_slice(), "{mode:?}");
            }
            assert!(
                proc.process(&harness.make_msg(syslog)).is_err(),
                "{mode:?}: a text payload is refused"
            );
        }
    }

    #[test]
    fn capture_mode_full_does_not_clobber_renamed_raw() {
        // A logoriginal field is @renamed → _raw by the transformer; the raw
        // payload capture must not overwrite it.
        let mut config = config_with_capture_mode(CaptureMode::Full);
        config.metadata.raw_source_fields = vec!["logoriginal".to_string()];
        let harness = TestHarness::with_config(config);
        let proc = harness.processor();
        let payload = serde_json::to_vec(&json!({
            "event_category": "security",
            "logoriginal": "the original syslog line"
        }))
        .expect("serialize");
        let processed = proc
            .process(&harness.make_msg(&payload))
            .expect("processed");

        assert_eq!(
            processed.data.get("_raw").and_then(|v| v.as_str()),
            Some("the original syslog line"),
            "an @renamed _raw must survive — payload capture must not clobber it"
        );
    }

    #[test]
    fn capture_mode_full_capture_raw_disabled_leaves_raw_absent() {
        let mut config = config_with_capture_mode(CaptureMode::Full);
        config.metadata.capture_raw = false;
        let harness = TestHarness::with_config(config);
        let proc = harness.processor();
        let processed = proc
            .process(&harness.make_msg(&capture_sample_payload()))
            .expect("processed");

        assert!(
            !processed.data.contains_key("_raw"),
            "capture_raw=false must leave _raw absent even in Full mode"
        );
    }

    /// Process `payload` on the json_primary path, the default, against a
    /// cached schema of `action` and `_raw` columns.
    fn process_json_primary_with_raw_column(
        harness: &TestHarness,
        payload: &[u8],
    ) -> super::ProcessedMessage {
        use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};

        let msg = harness.make_msg(payload);

        // Schema miss buffers first — discover the routed table.
        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before schema cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got Err({e:?})"),
        };

        let column = |name: &str, position| ColumnInfo {
            name: name.to_string(),
            type_name: "String".to_string(),
            parsed_type: ParsedType::parse("String"),
            position,
            default_kind: String::new(),
            default_expression: String::new(),
            comment: String::new(),
            is_in_primary_key: false,
            is_in_sorting_key: false,
        };
        let (db, tbl) = table.split_once('.').expect("db.table");
        harness.schema_cache.insert(
            table.clone(),
            TableSchema {
                database: db.to_string(),
                table: tbl.to_string(),
                columns: vec![column("action", 0), column("_raw", 1)],
                comment: String::new(),
            },
        );

        harness
            .processor_json_primary()
            .process(&msg)
            .expect("extractor path should succeed once schema is cached")
    }

    #[test]
    fn json_primary_full_stores_a_json_payload_in_json_alone() {
        let harness = TestHarness::with_config(config_with_capture_mode(CaptureMode::Full));
        let payload = br#"{"event_category":"security","action":"login"}"#;

        let processed = process_json_primary_with_raw_column(&harness, payload);

        assert_eq!(
            processed.raw_payload.as_deref(),
            Some(payload.as_slice()),
            "_json is spliced from the payload bytes"
        );
        assert!(
            !processed.data.contains_key("_raw"),
            "a JSON payload landed in _raw as well as _json: {:?}",
            processed.data.get("_raw")
        );
    }

    #[test]
    fn json_primary_full_keeps_the_raw_line_a_receiver_captured() {
        let harness = TestHarness::with_config(config_with_capture_mode(CaptureMode::Full));
        let line = "<134>Sep 29 10:00:00 edge-01 sshd[42]: Accepted publickey";
        let payload = serde_json::to_vec(&json!({
            "event_category": "security",
            "action": "login",
            "_raw": line
        }))
        .expect("serialize");

        let processed = process_json_primary_with_raw_column(&harness, &payload);

        assert_eq!(
            processed.data.get("_raw").and_then(|v| v.as_str()),
            Some(line),
            "the source's own raw line is what _raw holds"
        );
    }

    /// #180: a raw field the header pass promoted must not survive a mode whose
    /// contract is `_raw` = NULL.
    #[test]
    fn json_primary_json_only_and_extracted_only_leave_raw_empty_180() {
        let line = "<134>Sep 29 10:00:00 edge-01 sshd[42]: Accepted publickey";
        let payload = serde_json::to_vec(&json!({
            "event_category": "security",
            "action": "login",
            "_raw": line
        }))
        .expect("serialize");

        for (mode, splices_json) in [
            (CaptureMode::JsonOnly, true),
            (CaptureMode::ExtractedOnly, false),
        ] {
            let harness = TestHarness::with_config(config_with_capture_mode(mode));
            let processed = process_json_primary_with_raw_column(&harness, &payload);

            assert!(
                !processed.data.contains_key("_raw"),
                "{mode:?} must leave _raw empty, got {:?}",
                processed.data.get("_raw")
            );
            assert_eq!(
                processed.data.get("action").and_then(|v| v.as_str()),
                Some("login"),
                "{mode:?} still promotes the schema columns"
            );
            assert_eq!(
                processed.raw_payload.is_some(),
                splices_json,
                "{mode:?} splices _json from the payload bytes only when it writes _json"
            );
        }
    }

    #[test]
    fn json_primary_raw_only_still_writes_the_whole_payload_to_raw() {
        let harness = TestHarness::with_config(config_with_capture_mode(CaptureMode::RawOnly));
        let payload = br#"{"event_category":"security","action":"login"}"#;

        let processed = process_json_primary_with_raw_column(&harness, payload);

        assert_eq!(
            processed.data.get("_raw").and_then(|v| v.as_str()),
            std::str::from_utf8(payload).ok()
        );
        assert!(processed.raw_payload.is_none(), "raw_only splices no _json");
    }

    /// Regression for #144: a header pass that promotes nothing must reject the
    /// message. It used to fall through and land a row of type defaults — no
    /// `_source`, no `_tags`, `_timestamp` at epoch zero — which reads as data
    /// while carrying none.
    #[test]
    fn json_primary_rejects_a_message_whose_header_pass_promoted_nothing_144() {
        use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};

        let harness = TestHarness::new();
        // Parses as JSON, carries no routing field, and matches no column, so
        // the extractor has nothing to promote from it.
        let msg = harness.make_msg(br#"{"a":1,"b":2}"#);

        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before schema cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got Err({e:?})"),
        };

        let (db, tbl) = table.split_once('.').expect("db.table");
        harness.schema_cache.insert(
            table.clone(),
            TableSchema {
                database: db.to_string(),
                table: tbl.to_string(),
                columns: vec![ColumnInfo {
                    name: "message".to_string(),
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
            },
        );

        match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::Transform(reason)) => assert!(
                reason.contains("promoted no columns"),
                "the rejection must name the cause, got: {reason}"
            ),
            Ok(_) => panic!("a header-less row must not be handed on for insert"),
            Err(e) => panic!("expected a Transform rejection, got Err({e:?})"),
        }
    }

    /// The silent half of #144: a payload that parses, IS an object, and simply
    /// matches no column. The extractor never spoke about this one, so the DLQ
    /// rejection carried no log and no counter.
    #[test]
    fn json_primary_rejects_a_valid_object_that_matches_no_column() {
        use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};

        let harness = TestHarness::new();
        let msg = harness.make_msg(br#"{"event_category":"security","other":1}"#);

        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before schema cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got Err({e:?})"),
        };

        // Only `message`, which the payload does not carry.
        let (db, tbl) = table.split_once('.').expect("db.table");
        harness.schema_cache.insert(
            table.clone(),
            TableSchema {
                database: db.to_string(),
                table: tbl.to_string(),
                columns: vec![ColumnInfo {
                    name: "message".to_string(),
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
            },
        );

        match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::Transform(reason)) => assert!(
                reason.contains("promoted no columns"),
                "the rejection must name the cause, got: {reason}"
            ),
            Ok(_) => panic!("a row of type defaults must not be handed on for insert"),
            Err(e) => panic!("expected a Transform rejection, got Err({e:?})"),
        }
    }

    // ========================================================================
    // #182 — a changed column COMMENT must reach a table that keeps taking
    // traffic, because rewriting the COMMENT is how a column directive ships.
    // Both probe fields ride in every payload at distinguishable values, so the
    // landed value names which directive is in force.
    // ========================================================================

    const PROBE_OLD_COMMENT: &str =
        "@source: probe_old_field - Promoted from _json.probe.promote.value";
    const PROBE_NEW_COMMENT: &str =
        "@source: probe_alt_field - Promoted from _json.probe.promote.value";
    const PROBE_PAYLOAD: &[u8] =
        br#"{"probe_old_field":"old-cf4c862c128","probe_alt_field":"new-9f1c33b0d41","in_json":"copy-d024c547a4"}"#;

    /// `system.columns` as the resolver reads it: column name -> COMMENT.
    fn probe_schema(table: &str, columns: &[(&str, &str)]) -> crate::clickhouse::TableSchema {
        use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};

        let (db, tbl) = table.split_once('.').expect("db.table");
        TableSchema {
            database: db.to_string(),
            table: tbl.to_string(),
            columns: columns
                .iter()
                .enumerate()
                .map(|(i, (name, comment))| ColumnInfo {
                    name: (*name).to_string(),
                    type_name: "String".to_string(),
                    parsed_type: ParsedType::parse("String"),
                    position: i as u64 + 1,
                    default_kind: String::new(),
                    default_expression: String::new(),
                    comment: (*comment).to_string(),
                    is_in_primary_key: false,
                    is_in_sorting_key: false,
                })
                .collect(),
            comment: String::new(),
        }
    }

    /// Apply a resolver result the way the orchestrator's resolution arm does:
    /// the parsed column directives first, then the schema.
    fn apply_resolution(harness: &TestHarness, table: &str, columns: &[(&str, &str)]) {
        use crate::column_meta::parse_directives;

        let directives = columns
            .iter()
            .map(|(name, comment)| ((*name).to_string(), parse_directives(comment)))
            .collect();
        harness.col_meta_cache.apply_ddl(table, directives);
        harness
            .schema_cache
            .insert(table.to_string(), probe_schema(table, columns));
    }

    fn landed_probe_value(harness: &TestHarness, msg: &KafkaMessage) -> Option<String> {
        harness
            .processor_json_primary()
            .process(msg)
            .expect("the extractor path must succeed once the schema is cached")
            .data
            .get("probe_promote_value")
            .and_then(|v| v.as_str())
            .map(std::string::ToString::to_string)
    }

    #[tokio::test(start_paused = true)]
    async fn ddl_comment_change_reaches_a_hot_table_182() {
        use std::time::Duration;

        use tokio::sync::mpsc;

        let harness = TestHarness::new();
        let msg = harness.make_msg(PROBE_PAYLOAD);

        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before schema cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got Err({e:?})"),
        };

        let warm = &[("probe_promote_value", PROBE_OLD_COMMENT), ("in_json", "")];
        apply_resolution(&harness, &table, warm);

        // Control: the pre-ALTER directive is live, so only the COMMENT changes
        // from here.
        assert_eq!(
            landed_probe_value(&harness, &msg).as_deref(),
            Some("old-cf4c862c128"),
            "the pre-ALTER directive must be in force before the ALTER"
        );

        // ALTER TABLE ... COMMENT COLUMN probe_promote_value '@source: probe_alt_field ...'
        let altered = &[("probe_promote_value", PROBE_NEW_COMMENT), ("in_json", "")];

        // The table keeps taking traffic, so it never misses the cache. Only the
        // refresh pass can re-request it.
        let (tx, mut rx) = mpsc::channel(8);
        let _handle = harness.schema_cache.start_background_refresh(tx);
        // Let the loop arm its first sleep before the clock moves under it.
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(305)).await;

        let requested = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("the refresh pass must re-request a hot table (#182)")
            .expect("the resolver channel must stay open");
        assert_eq!(requested, table);

        apply_resolution(&harness, &requested, altered);

        assert_eq!(
            landed_probe_value(&harness, &msg).as_deref(),
            Some("new-9f1c33b0d41"),
            "the changed COMMENT must be in force without a restart (#182)"
        );

        harness.schema_cache.shutdown();
    }

    /// A column added to a hot table is the same defect: its COMMENT carries the
    /// directive, and a refresh that fetched only the column set left the new
    /// column present and empty.
    #[tokio::test(start_paused = true)]
    async fn new_column_on_a_hot_table_gets_its_directive_182() {
        use std::time::Duration;

        use tokio::sync::mpsc;

        let harness = TestHarness::new();
        let msg = harness.make_msg(PROBE_PAYLOAD);

        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before schema cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got Err({e:?})"),
        };

        apply_resolution(&harness, &table, &[("in_json", "")]);
        assert_eq!(
            landed_probe_value(&harness, &msg),
            None,
            "the column does not exist yet"
        );

        // ALTER TABLE ... ADD COLUMN probe_promote_value String COMMENT '@source: ...'
        let added = &[("in_json", ""), ("probe_promote_value", PROBE_NEW_COMMENT)];

        // Fetching the column set alone is what the refresh used to do: the
        // column arrives, its directive does not, and the column lands empty.
        harness
            .schema_cache
            .insert(table.clone(), probe_schema(&table, added));
        assert_eq!(
            landed_probe_value(&harness, &msg),
            None,
            "a schema-only refresh leaves the new column with no directive"
        );

        let (tx, mut rx) = mpsc::channel(8);
        let _handle = harness.schema_cache.start_background_refresh(tx);
        // Let the loop arm its first sleep before the clock moves under it.
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(305)).await;

        let requested = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("the refresh pass must re-request a hot table (#182)")
            .expect("the resolver channel must stay open");
        apply_resolution(&harness, &requested, added);

        assert_eq!(
            landed_probe_value(&harness, &msg).as_deref(),
            Some("new-9f1c33b0d41"),
            "a column added to a hot table must get its directive (#182)"
        );

        harness.schema_cache.shutdown();
    }

    /// Cache a schema of `columns` (name, type) for the table `payload` routes
    /// to, then process it on the json_primary path.
    fn json_primary_against(
        harness: &TestHarness,
        payload: &[u8],
        columns: &[(&str, &str)],
    ) -> crate::Result<super::ProcessedMessage> {
        json_primary_on_topic(harness, "test-events", payload, columns)
    }

    /// [`json_primary_against`] for a message on `topic`.
    fn json_primary_on_topic(
        harness: &TestHarness,
        topic: &str,
        payload: &[u8],
        columns: &[(&str, &str)],
    ) -> crate::Result<super::ProcessedMessage> {
        use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};

        let msg = harness.make_msg_on(topic, payload);
        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before the schema is cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got {e:?}"),
        };
        let (db, tbl) = table.split_once('.').expect("db.table");
        harness.schema_cache.insert(
            table.clone(),
            TableSchema {
                database: db.to_string(),
                table: tbl.to_string(),
                columns: columns
                    .iter()
                    .enumerate()
                    .map(|(i, (name, ty))| ColumnInfo {
                        name: (*name).to_string(),
                        type_name: (*ty).to_string(),
                        parsed_type: ParsedType::parse(ty),
                        position: i as u64 + 1,
                        default_kind: String::new(),
                        default_expression: String::new(),
                        comment: String::new(),
                        is_in_primary_key: false,
                        is_in_sorting_key: false,
                    })
                    .collect(),
                comment: String::new(),
            },
        );
        harness.processor_json_primary().process(&msg)
    }

    /// Enrichment reads its IP field even when no column is named after it,
    /// and the field does not reach the row.
    #[test]
    fn json_primary_enriches_from_a_field_no_column_holds() {
        use crate::enrich::reputation::{ReputationEnricher, ThreatSource, ThreatType};
        use std::net::IpAddr;

        let mut enricher = ReputationEnricher::new();
        let addr: IpAddr = "192.0.2.77".parse().expect("valid IP");
        enricher.add_ip(addr, ThreatType::Tor, ThreatSource::TorProject);
        let mut harness = TestHarness::new();
        harness.enrichment = EnrichmentPipeline {
            ip_fields: vec!["src_ip".to_string()],
            geoip: None,
            reputation: Some(enricher),
            risk: None,
        };

        let processed = json_primary_against(
            &harness,
            br#"{"event_category":"net","action":"allow","src_ip":"192.0.2.77"}"#,
            &[("action", "String"), ("rep_is_tor", "Bool")],
        )
        .unwrap_or_else(|e| panic!("processed: {e:?}"));
        assert_eq!(
            processed
                .data
                .get("rep_is_tor")
                .and_then(serde_json::Value::as_bool),
            Some(true),
            "{:?}",
            processed.data
        );
        assert!(
            !processed.data.contains_key("src_ip"),
            "{:?}",
            processed.data
        );
    }

    /// A table of only `_json` and server-filled columns takes a record whose
    /// fields match no column, because the capture fills the row.
    #[test]
    fn json_primary_accepts_a_json_only_table() {
        let harness = TestHarness::new();
        let processed = match json_primary_against(
            &harness,
            br#"{"event_category":"audit","a":1}"#,
            &[("_uuid", "UUID"), ("_json", "JSON")],
        ) {
            Ok(processed) => processed,
            Err(e) => panic!("the capture fills the row: {e:?}"),
        };
        assert!(
            processed.raw_payload.is_some(),
            "_json is spliced from the payload"
        );
    }

    /// A computed column reads its CEL inputs even when no column is named
    /// after them, and the inputs do not reach the row.
    #[test]
    fn json_primary_computes_from_a_field_no_column_holds() {
        let mut computed = ComputedColumnsConfig::default();
        computed.columns.insert(
            "risk_band".to_string(),
            r#"risk_score > 80 ? "high" : "low""#.to_string(),
        );
        let mut harness = TestHarness::new();
        harness.computed_column_cache = ComputedColumnCache::new(computed);
        let payload = br#"{"event_category":"net","action":"allow","risk_score":95}"#;
        let table = match harness
            .processor_json_primary()
            .process(&harness.make_msg(payload))
        {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(_) => panic!("expected SchemaPending before the schema is cached, got Ok"),
            Err(e) => panic!("expected SchemaPending, got {e:?}"),
        };
        harness
            .computed_column_cache
            .build_and_cache(&table, &harness.col_meta_cache);

        let processed = json_primary_against(
            &harness,
            payload,
            &[("action", "String"), ("risk_band", "String")],
        )
        .unwrap_or_else(|e| panic!("processed: {e:?}"));
        assert_eq!(
            processed
                .data
                .get("risk_band")
                .and_then(serde_json::Value::as_str),
            Some("high"),
            "{:?}",
            processed.data
        );
        assert!(
            !processed.data.contains_key("risk_score"),
            "{:?}",
            processed.data
        );
    }

    // ========================================================================
    // Tenant policy on external-pipeline topics
    // ========================================================================

    const EXTERNAL_TOPIC: &str = "ext_land";
    const ORG_REPLACED: &str = "loader_external_org_id_replaced_total";
    const SOURCE_REPLACED: &str = "loader_external_source_replaced_total";

    /// `ext_land` belongs to source `ext` of tenant `acme`, which may also carry
    /// tenant `partner` and source `ext-extra`.
    fn config_with_external_topic() -> Config {
        let mut config = Config::default();
        config.routing.external_topics = vec![crate::config::ExternalTopic {
            topic: EXTERNAL_TOPIC.to_string(),
            org_id: "acme".to_string(),
            allowed_org_ids: vec!["partner".to_string()],
            source: "ext".to_string(),
            allowed_sources: vec!["ext-extra".to_string()],
            autoparse: crate::config::AutoparseConfig::default(),
        }];
        config
    }

    /// What one record came out as, and how often each field was replaced.
    struct Policed {
        table: String,
        org_id: Option<String>,
        source: Option<String>,
        org_replaced: u64,
        source_replaced: u64,
        topic_label_org: u64,
    }

    fn police(harness: &TestHarness, topic: &str, payload: &str) -> Policed {
        let recorder = crate::metrics::counting::CountingRecorder::default();
        let msg = harness.make_msg_on(topic, payload.as_bytes());
        let processed = metrics::with_local_recorder(&recorder, || {
            harness
                .processor()
                .process(&msg)
                .unwrap_or_else(|e| panic!("a tenant mismatch must never reject: {e:?}"))
        });
        let text = |field: &str| {
            processed
                .data
                .get(field)
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        };
        Policed {
            table: processed.table.clone(),
            org_id: text("_org_id"),
            source: text("_source"),
            org_replaced: recorder.total(ORG_REPLACED),
            source_replaced: recorder.total(SOURCE_REPLACED),
            topic_label_org: recorder.labelled(ORG_REPLACED, "topic", topic),
        }
    }

    #[test]
    fn an_external_topic_keeps_only_an_allowed_org_id() {
        let harness = TestHarness::with_config(config_with_external_topic());
        // (payload, the tenant the row carries, replacements counted)
        let cases = [
            (r#"{"_source":"ext"}"#, "acme", 1),
            (r#"{"_source":"ext","_org_id":null}"#, "acme", 1),
            (r#"{"_source":"ext","_org_id":""}"#, "acme", 1),
            (r#"{"_source":"ext","_org_id":7}"#, "acme", 1),
            (r#"{"_source":"ext","_org_id":"victim"}"#, "acme", 1),
            (r#"{"_source":"ext","_org_id":"partner"}"#, "partner", 0),
            (r#"{"_source":"ext","_org_id":"acme"}"#, "acme", 0),
        ];
        for (payload, want, replaced) in cases {
            let row = police(&harness, EXTERNAL_TOPIC, payload);
            assert_eq!(row.org_id.as_deref(), Some(want), "{payload}");
            assert_eq!(row.org_replaced, replaced, "{payload}");
            assert_eq!(
                row.topic_label_org, replaced,
                "counted per topic: {payload}"
            );
            assert_eq!(row.source_replaced, 0, "{payload}");
        }
    }

    #[test]
    fn an_external_topic_keeps_only_an_allowed_source() {
        let harness = TestHarness::with_config(config_with_external_topic());
        // (payload, the source and table the row lands in, replacements counted)
        let cases = [
            (r#"{"x":1}"#, "ext", 1),
            (r#"{"_source":null}"#, "ext", 1),
            (r#"{"_source":""}"#, "ext", 1),
            (r#"{"_source":"someone-elses-table"}"#, "ext", 1),
            (r#"{"_source":"ext-extra"}"#, "ext-extra", 0),
            (r#"{"_source":"ext"}"#, "ext", 0),
        ];
        for (payload, want, replaced) in cases {
            let row = police(&harness, EXTERNAL_TOPIC, payload);
            assert_eq!(row.source.as_deref(), Some(want), "{payload}");
            assert_eq!(row.table, format!("dfe.{want}"), "{payload}");
            assert_eq!(row.source_replaced, replaced, "{payload}");
            assert_eq!(
                row.org_replaced, 1,
                "no org named, so the source's own: {payload}"
            );
        }
    }

    #[test]
    fn a_topic_not_listed_is_trusted_as_it_arrives() {
        let harness = TestHarness::with_config(config_with_external_topic());
        let row = police(
            &harness,
            "other_land",
            r#"{"_org_id":"victim","_source":"someone-elses-table"}"#,
        );
        assert_eq!(row.org_id.as_deref(), Some("victim"));
        assert_eq!(row.source.as_deref(), Some("someone-elses-table"));
        assert_eq!(row.table, "dfe.someone-elses-table");
        assert_eq!((row.org_replaced, row.source_replaced), (0, 0));
    }

    #[test]
    fn the_org_replacement_follows_a_nested_org_id_field() {
        let mut config = config_with_external_topic();
        config.routing.org_id_field = Some("tags.event.org_id".to_string());
        let harness = TestHarness::with_config(config);
        let row = police(
            &harness,
            EXTERNAL_TOPIC,
            r#"{"_source":"ext","tags":{"event":{"org_id":"victim"}}}"#,
        );
        assert_eq!(row.org_id.as_deref(), Some("acme"));
        assert_eq!(row.org_replaced, 1);
    }

    #[test]
    fn the_source_replacement_covers_every_field_that_can_name_the_source() {
        let mut config = config_with_external_topic();
        config.metadata.source_fields = vec!["source_name".to_string()];
        config.routing.table_fields = vec!["route".to_string(), "source_name".to_string()];
        let harness = TestHarness::with_config(config);
        let row = police(
            &harness,
            EXTERNAL_TOPIC,
            r#"{"route":"someone-elses-table","source_name":"also-theirs"}"#,
        );
        assert_eq!(row.table, "dfe.ext", "{}", row.table);
        assert_eq!(row.source.as_deref(), Some("ext"));
        assert_eq!(row.source_replaced, 1, "one record, one count");
    }

    #[test]
    fn the_json_primary_path_gets_the_replaced_tenant_and_source() {
        let harness = TestHarness::with_config(config_with_external_topic());
        let processed = json_primary_on_topic(
            &harness,
            EXTERNAL_TOPIC,
            br#"{"_org_id":"victim","_source":"someone-elses-table","id":1}"#,
            &[("_org_id", "String"), ("_source", "Nullable(String)")],
        )
        .unwrap_or_else(|e| panic!("processed: {e:?}"));
        assert_eq!(processed.table, "dfe.ext");
        let text = |field: &str| {
            processed
                .data
                .get(field)
                .and_then(serde_json::Value::as_str)
        };
        assert_eq!(text("_org_id"), Some("acme"), "{:?}", processed.data);
        assert_eq!(text("_source"), Some("ext"), "{:?}", processed.data);
    }

    // ========================================================================
    // Dead letters loaded from a DLQ topic
    // ========================================================================

    /// The dlq table's columns as dfe-schemas renders them: name, type, COMMENT.
    const DLQ_COLUMNS: &[(&str, &str, &str)] = &[
        (
            "_timestamp",
            "DateTime64(3)",
            "@source: timestamp | now() - Event timestamp",
        ),
        (
            "_org_id",
            "LowCardinality(String)",
            "@source: _org_id - Tenant",
        ),
        (
            "_source",
            "LowCardinality(Nullable(String))",
            "@source: first(_source) | topic_name - Data source label",
        ),
        ("_raw", "Nullable(String)", "Raw payload text"),
        (
            "_json",
            "JSON",
            "@source: _json - The original payload as structured JSON, empty for a raw entry",
        ),
        (
            "service",
            "LowCardinality(String)",
            "Service that dead-lettered the record",
        ),
        ("reason", "String", "Why the record was rejected"),
        ("attempts", "UInt32", "Delivery attempts"),
        ("destination", "LowCardinality(String)", "Table or topic"),
        (
            "source_topic",
            "Nullable(String)",
            "@source: source.topic - Topic",
        ),
        (
            "source_partition",
            "Nullable(Int32)",
            "@source: source.partition - Partition",
        ),
        (
            "source_offset",
            "Nullable(Int64)",
            "@source: source.offset - Offset",
        ),
        (
            "raw_encoding",
            "LowCardinality(Nullable(String))",
            "@source: _raw_encoding - Encoding of a raw entry",
        ),
    ];

    /// Process a DLQ entry read from `topic` against the dlq table, cached with
    /// its column directives once a first pass names the table.
    fn load_dead_letter(
        harness: &TestHarness,
        topic: &str,
        entry: &serde_json::Value,
    ) -> super::ProcessedMessage {
        use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};
        use crate::column_meta::parse_directives;

        let msg = harness.make_msg_on(topic, &serde_json::to_vec(entry).expect("serialize"));
        let table = match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => table,
            Ok(row) => return row,
            Err(e) => panic!("a dead letter loads: {e:?}"),
        };
        let (db, tbl) = table.split_once('.').expect("db.table");
        harness.col_meta_cache.apply_ddl(
            &table,
            DLQ_COLUMNS
                .iter()
                .map(|(name, _, comment)| ((*name).to_string(), parse_directives(comment)))
                .collect(),
        );
        harness.schema_cache.insert(
            table.clone(),
            TableSchema {
                database: db.to_string(),
                table: tbl.to_string(),
                columns: DLQ_COLUMNS
                    .iter()
                    .enumerate()
                    .map(|(i, (name, ty, comment))| ColumnInfo {
                        name: (*name).to_string(),
                        type_name: (*ty).to_string(),
                        parsed_type: ParsedType::parse(ty),
                        position: i as u64 + 1,
                        default_kind: String::new(),
                        default_expression: String::new(),
                        comment: (*comment).to_string(),
                        is_in_primary_key: false,
                        is_in_sorting_key: false,
                    })
                    .collect(),
                comment: String::new(),
            },
        );
        harness
            .processor_json_primary()
            .process(&msg)
            .unwrap_or_else(|e| panic!("a dead letter loads: {e:?}"))
    }

    #[test]
    fn a_dead_letter_lands_in_the_dlq_table_with_its_original_under_json() {
        let harness = TestHarness::new();
        let original = json!({
            "_org_id": "acme",
            "_source": "aws-cloudtrail",
            "sourceIPAddress": "lambda.amazonaws.com"
        });
        // The entry scalo writes for a refused event: the original under
        // _json, its header copied beside it.
        let event = json!({
            "timestamp": 1_762_740_000_000_i64,
            "service": "loader",
            "reason": "clickhouse_permanent_reject table=dfe.aws-cloudtrail: invalid IP address",
            "attempts": 0,
            "destination": "dfe.aws-cloudtrail",
            "source": {"topic": "aws-cloudtrail_land", "partition": 2, "offset": 42},
            "_org_id": "acme",
            "_source": "aws-cloudtrail",
            "_json": original
        });
        // A payload that was not one JSON object, from a sender with no header.
        let raw = json!({
            "timestamp": 1_762_740_000_000_i64,
            "service": "receiver",
            "reason": "payload is not JSON",
            "attempts": 1,
            "_raw": "AAH/",
            "_raw_encoding": "base64"
        });
        // (entry, _org_id, _source, _json, raw_encoding, source_topic)
        let cases = [
            (
                &event,
                "acme",
                "aws-cloudtrail",
                original.clone(),
                None,
                Some("aws-cloudtrail_land"),
            ),
            (
                &raw,
                "default",
                "dfe_loader_dlq",
                json!({}),
                Some("base64"),
                None,
            ),
        ];
        for (entry, org, source, json_column, encoding, source_topic) in cases {
            let row = load_dead_letter(&harness, "dfe_loader_dlq", entry);
            let text = |field: &str| row.data.get(field).and_then(serde_json::Value::as_str);

            assert_eq!(
                row.table, "dfe.dlq",
                "the copied _source never routes it: {entry}"
            );
            assert!(
                row.raw_payload.is_none(),
                "the envelope is not spliced into _json"
            );
            assert_eq!(row.data.get("_json"), Some(&json_column), "{entry}");
            assert_eq!(text("_org_id"), Some(org), "{entry}");
            assert_eq!(text("_source"), Some(source), "{entry}");
            assert_eq!(
                text("_timestamp"),
                Some("2025-11-10T02:00:00.000Z"),
                "{entry}"
            );
            assert_eq!(text("raw_encoding"), encoding, "{entry}");
            assert_eq!(text("source_topic"), source_topic, "{entry}");
            assert_eq!(text("service"), entry["service"].as_str(), "{entry}");
            assert_eq!(row.data.get("attempts"), entry.get("attempts"), "{entry}");
        }
    }

    /// A dead letter is held to the tenants of the topic its record came from,
    /// whichever app wrote it, and keeps the rest of its entry.
    #[test]
    fn a_dead_letter_from_an_external_topic_keeps_only_an_allowed_org_id() {
        let entry = |topic: &str, org: Option<&str>| {
            let mut entry = json!({
                "timestamp": 1_762_740_000_000_i64,
                "service": "loader",
                "reason": crate::payload::depth::too_deep_reason(),
                "attempts": 0,
                "source": {"topic": topic, "partition": 2, "offset": 42},
                "_source": "ext",
                "_raw": "{}"
            });
            if let Some(org) = org {
                entry["_org_id"] = org.into();
            }
            entry
        };
        // (source topic, the tenant claimed, the tenant the row carries, replacements counted)
        let cases = [
            (EXTERNAL_TOPIC, Some("victim"), "acme", 1),
            (EXTERNAL_TOPIC, None, "acme", 1),
            (EXTERNAL_TOPIC, Some("partner"), "partner", 0),
            (EXTERNAL_TOPIC, Some("acme"), "acme", 0),
            ("other_land", Some("victim"), "victim", 0),
        ];
        for dlq_topic in ["dfe_loader_dlq", "dfe_transform_dlq"] {
            let harness = TestHarness::with_config(config_with_external_topic());
            // The first load caches the table.
            load_dead_letter(&harness, dlq_topic, &entry("other_land", None));
            for (topic, claimed, want, replaced) in cases {
                let recorder = crate::metrics::counting::CountingRecorder::default();
                let row = metrics::with_local_recorder(&recorder, || {
                    load_dead_letter(&harness, dlq_topic, &entry(topic, claimed))
                });
                let text = |field: &str| row.data.get(field).and_then(serde_json::Value::as_str);
                assert_eq!(row.table, "dfe.dlq");
                assert_eq!(text("_org_id"), Some(want), "{topic} {claimed:?}");
                assert_eq!(text("source_topic"), Some(topic), "{topic} {claimed:?}");
                assert_eq!(text("service"), Some("loader"));
                assert_eq!(
                    recorder.labelled(ORG_REPLACED, "topic", EXTERNAL_TOPIC),
                    replaced,
                    "{topic} {claimed:?}"
                );
                assert_eq!(recorder.total(ORG_REPLACED), replaced);
            }
        }
    }

    #[test]
    fn a_dead_letter_never_falls_back_to_the_default_table() {
        let mut harness = TestHarness::new();
        harness
            .absent_tables
            .insert("dfe.dlq", std::time::Instant::now());
        let entry = br#"{"service":"loader","_source":"auth","_json":{"_source":"auth"}}"#;
        let msg = harness.make_msg_on("dfe_loader_dlq", entry);
        match harness.processor_json_primary().process(&msg) {
            Err(crate::Error::SchemaPending { table }) => assert_eq!(table, "dfe.dlq"),
            Ok(processed) => panic!("processed into {}", processed.table),
            Err(e) => panic!("expected SchemaPending, got {e:?}"),
        }
    }

    #[test]
    fn a_json_column_with_no_directive_still_takes_the_whole_payload() {
        let harness = TestHarness::new();
        let processed = json_primary_on_topic(
            &harness,
            "dfe_loader_dlq",
            br#"{"service":"loader","_json":{"a":1}}"#,
            &[("_json", "JSON"), ("service", "String")],
        )
        .unwrap_or_else(|e| panic!("processed: {e:?}"));
        assert_eq!(processed.table, "dfe.dlq");
        assert!(
            processed.raw_payload.is_some() && !processed.data.contains_key("_json"),
            "with no directive the payload is spliced, as for every other table"
        );
    }
}
