// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! dfe-loader: High-performance Kafka to `ClickHouse` data loader
//!
//! This library provides a pipeline for consuming JSON events from Kafka,
//! transforming them, and inserting into `ClickHouse` with high throughput.

// A broken intra-doc link or a malformed code block ships wrong docs silently.
#![warn(rustdoc::broken_intra_doc_links)]
#![warn(rustdoc::private_intra_doc_links)]
#![warn(rustdoc::invalid_codeblock_attributes)]
#![warn(rustdoc::invalid_rust_codeblocks)]
#![warn(rustdoc::bare_urls)]

pub mod buffer;
pub mod clickhouse;
pub mod column_meta;
pub mod config;
pub mod datetime;
pub mod enrich;
pub mod error;
mod heap;
pub mod kafka;
pub mod metrics;
pub mod payload;
pub mod pipeline;
pub mod routing;
pub mod schema;
pub mod transform;

pub use error::{Error, Result};

/// Crate-private hot paths for the instruction-count bench, never an API.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
pub mod bench_internals {
    use std::sync::Arc;
    use std::time::Duration;

    use scalo::worker::AdaptiveWorkerPool;

    use crate::clickhouse::{SchemaCache, SharedSchemaCache, TableSchema};
    use crate::column_meta::{ColumnDirectivesConfig, ColumnMetaCache};
    use crate::config::Config;
    use crate::kafka::KafkaMessage;
    use crate::pipeline::capture::CaptureOverrides;
    use crate::pipeline::enrichment::EnrichmentPipeline;
    use crate::pipeline::orchestrator::{self, FanOut, Stages};
    use crate::pipeline::processor::MessageProcessor;
    use crate::pipeline::types::{AbsentTables, ProcessedMessage};
    use crate::transform::ComputedColumnCache;

    /// What the intake made of one received batch.
    pub struct Intake {
        /// The records, one message each.
        pub messages: Vec<KafkaMessage>,
        /// Records taken out before a parse.
        pub rejected: usize,
        /// Records the JSON-array and newline-separated messages expanded into.
        pub expanded: u64,
    }

    impl From<FanOut> for Intake {
        fn from(fan: FanOut) -> Self {
            Self {
                rejected: fan.too_deep.len()
                    + fan.too_costly.len()
                    + fan.duplicated.len()
                    + fan.over_cap.len(),
                expanded: fan.array_records + fan.ndjson_records,
                messages: fan.messages,
            }
        }
    }

    /// What one record may take parsed in a pod with a 512 MiB limit.
    const PARSE_BOUND: u64 = 152_000_000;

    /// The first slice of a received batch through the intake's split, depth guard, memory
    /// bound and header-key check, then the first slice of its records to parse.
    #[inline]
    pub fn fan_out(mut batch: Vec<KafkaMessage>) -> Intake {
        let next = orchestrator::take_slice(&mut batch, PARSE_BOUND);
        let mut fan =
            orchestrator::fan_out_batched_records(next, usize::MAX, usize::MAX, PARSE_BOUND);
        fan.messages = orchestrator::take_slice(&mut fan.messages, PARSE_BOUND);
        fan.into()
    }

    /// The intake's split alone, before the checks on each record.
    #[inline]
    pub fn split(batch: Vec<KafkaMessage>) -> Intake {
        orchestrator::split_batched_records(batch, usize::MAX, usize::MAX).into()
    }

    /// The per-message stages as the event loop builds them: the router, the
    /// extractor, the capture, and the table schemas already resolved.
    pub struct Processor {
        config: Config,
        stages: Stages,
        enrichment: EnrichmentPipeline,
        schema_cache: SharedSchemaCache,
        col_meta_cache: ColumnMetaCache,
        computed_column_cache: ComputedColumnCache,
        capture_overrides: CaptureOverrides,
        absent_tables: AbsentTables,
        json_primary_mode: bool,
    }

    impl Processor {
        /// Build the stages from `config`, with `schemas` in the schema cache and
        /// enrichment and field mapping off.
        #[must_use]
        pub fn new(config: Config, schemas: Vec<TableSchema>) -> Self {
            let schema_cache: SharedSchemaCache = Arc::new(SchemaCache::new(86_400));
            for schema in schemas {
                schema_cache.insert(format!("{}.{}", schema.database, schema.table), schema);
            }
            Self {
                stages: Stages::new(&config, &config.dlq_load),
                enrichment: EnrichmentPipeline {
                    ip_fields: config.enrichment.ip_fields.clone(),
                    geoip: None,
                    reputation: None,
                    risk: None,
                },
                schema_cache,
                col_meta_cache: ColumnMetaCache::new(ColumnDirectivesConfig::default()),
                computed_column_cache: ComputedColumnCache::new(config.computed_columns.clone()),
                capture_overrides: CaptureOverrides::new(&config.metadata),
                absent_tables: AbsentTables::new(Duration::from_secs(60), 16),
                json_primary_mode: config.payload.pipeline_mode != "legacy_flatten",
                config,
            }
        }

        /// One message through parse, route, extract and capture, as the event
        /// loop's parallel phase runs it.
        pub fn process(&self, msg: &KafkaMessage) -> crate::Result<ProcessedMessage> {
            self.processor().process(msg)
        }

        /// A batch through the same stages on `pool`, as the event loop runs it.
        pub fn process_batch(
            &self,
            pool: &AdaptiveWorkerPool,
            batch: &[KafkaMessage],
        ) -> Vec<crate::Result<ProcessedMessage>> {
            let processor = self.processor();
            pool.process_batch(batch, |msg| processor.process(msg))
        }

        fn processor(&self) -> MessageProcessor<'_> {
            MessageProcessor {
                config: &self.config,
                router: &self.stages.router,
                transformer: &self.stages.transformer,
                extractor: &self.stages.extractor,
                json_primary_mode: self.json_primary_mode,
                enrichment: &self.enrichment,
                schemas: self.schema_cache.snapshot(),
                plans: self.stages.extractor.plans(&self.col_meta_cache),
                col_meta_cache: &self.col_meta_cache,
                field_mapping_cache: None,
                computed_column_cache: &self.computed_column_cache,
                capture_overrides: &self.capture_overrides,
                absent_tables: &self.absent_tables,
                default_table: &self.stages.default_table,
            }
        }
    }
}
