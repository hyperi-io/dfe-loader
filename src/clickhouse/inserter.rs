// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-loader
// File:      src/clickhouse/inserter.rs
// Purpose:   Batch inserter for ClickHouse with retry and salvage
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Batch inserter for `ClickHouse` with format-aware dispatch.
//!
//! Handles batch inserts with retry logic using `Vec<Map<String, Value>>`.
//! - `RowBinary`: `DynamicInsert` — schema-reflected binary encoding over HTTP or
//!   the native protocol (default)
//! - `JsonEachRow`: `InsertFormatted` — NDJSON body, HTTP alone (fallback)
//!
//! ## Error Classification
//!
//! Errors are classified to determine retry strategy:
//! - **Transient** (Server/Protocol): Geometric backoff retry, never DLQ
//! - **Data**: DLQ the rows at fault, store the rest
//! - **Fatal**: Don't retry, fail immediately
//!
//! ## Rows at Fault (Data Errors Only)
//!
//! A value its column can't hold is refused by the encoder, which says which row
//! it was. That row is left out of the INSERT, so one pass finds every such row.
//!
//! A refusal by the server names no row, so the batch is split in half until each
//! refused row is alone. Splitting stops at the caller's deadline, and the rows
//! not reached come back as batches of their own, to be held.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rustc_hash::FxHashSet;
use scalo::backoff::Backoff;
use serde_json::{Map, Value};
use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep};
use tracing::{debug, error, info, trace, warn};

use crate::Result;
use crate::buffer::{FlushBatch, KafkaOffset};
use dfe_clickhouse::dynamic::{
    ColumnDef, DynamicError, DynamicInsert, DynamicSchema, DynamicSchemaCache, InsertTimeouts,
    SchemaRefresh, fetch_dynamic_schema, fetch_dynamic_schema_tcp, needs_shaping, shape_for_type,
    shaping_changes,
};
use dfe_clickhouse::sql;

use crate::clickhouse::client_http::{ChClient, ReadBound, insert_sink, parse_db_table};
use crate::clickhouse::config::{InsertFormat, Timeouts};
use crate::clickhouse::error::{
    ERROR_TEXT_CAP, ErrorCategory, classify_dynamic_error, classify_json_insert_error, cut_text,
    error_text, is_missing_table_code, is_server_refusal, retries, server_code,
};
use crate::clickhouse::{ClickHouseQueryClient, SchemaCache};

/// What [`Inserter::dynamic_verdict`] decided about one failed attempt.
enum DynamicVerdict {
    /// Hand this error back now.
    Return(crate::Error),
    /// Drop the cached schemas and try again, with this as the last error.
    Retry(crate::Error),
}

/// A table's columns now, beside the ones its rows were encoded against.
enum TableNow {
    Unchanged,
    /// Other columns, or none.
    Changed,
    /// The read failed, so nothing says the cached columns are old.
    Unread,
}

/// Configuration for the inserter
pub struct InserterConfig {
    /// Maximum retries for transient errors (geometric backoff)
    pub max_retries: u32,
    /// Base delay for geometric backoff (doubles each retry), +/-20% jitter
    pub base_retry_delay_ms: u64,
    /// Cap no geometric backoff wait passes
    pub max_retry_delay_ms: u64,
    /// Maximum depth for binary-split salvage (prevents infinite recursion)
    pub max_salvage_depth: u32,
    /// Maximum concurrent inserts
    pub max_concurrent_inserts: usize,
}

impl Default for InserterConfig {
    fn default() -> Self {
        Self {
            max_retries: 5,
            base_retry_delay_ms: 100,
            max_retry_delay_ms: 30_000,
            max_salvage_depth: 20,
            max_concurrent_inserts: 8,
        }
    }
}

impl InserterConfig {
    /// Calculate backoff delay for a given attempt (jittered geometric backoff).
    ///
    /// Delay = `min(base * 2^attempt, max_delay)`, +/-20%, never above
    /// `max_delay`.
    #[must_use]
    pub fn backoff_delay(&self, attempt: u32) -> Duration {
        calc_backoff(self.base_retry_delay_ms, attempt, self.max_retry_delay_ms)
    }
}

/// Jittered geometric backoff on scalo's schedule: `min(base_ms * 2^attempt,
/// max_ms)` +/-20%, never above `max_ms`, so loader pods retrying one
/// recovering server do not all arrive at once.
fn calc_backoff(base_ms: u64, attempt: u32, max_ms: u64) -> Duration {
    Backoff::new(
        Duration::from_millis(base_ms),
        Duration::from_millis(max_ms),
    )
    .delay(attempt.saturating_add(1))
}

/// What the flush path must do with a batch's Kafka offsets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchDisposition {
    /// Every row is either in `ClickHouse` or in `InsertResult::failed`.
    /// Commit once the failed rows are somewhere durable.
    Settled,
    /// Something can still clear. Withhold the offsets and let Kafka
    /// re-deliver -- the safe direction, since the payload is still in Kafka.
    Retry(String),
    /// The caller's deadline passed before these rows were inserted. Withhold
    /// the offsets and insert them on a later flush.
    Unfinished,
}

/// Result of a batch insert with salvage
#[derive(Debug)]
pub struct InsertResult {
    /// The batch, whole on a `Retry` so it can be held and inserted again. Once
    /// `Settled` its rows are dropped, and its offsets and raw payloads stay.
    pub batch: FlushBatch,
    /// Number of rows successfully inserted
    pub inserted: usize,
    /// Rows `ClickHouse` can never accept, with their Kafka offsets and reason
    pub failed: Vec<FailedRow>,
    /// Whether the batch's offsets may be committed.
    pub disposition: BatchDisposition,
    /// Whether `ClickHouse` itself answered any attempt for this batch.
    answered: bool,
    /// Whether the batch came back because its table does not exist.
    table_missing: bool,
    /// The batch's other rows, where some are settled and some must be held.
    /// Each result has its own rows, and `batch` none of them.
    pub rest: Vec<InsertResult>,
}

impl InsertResult {
    /// A batch whose rows are all in `ClickHouse` or in `failed`.
    pub fn settled(mut batch: FlushBatch, inserted: usize, failed: Vec<FailedRow>) -> Self {
        // A flush cycle keeps every result until its last table is done.
        batch.rows = Vec::new();
        Self {
            batch,
            inserted,
            failed,
            disposition: BatchDisposition::Settled,
            answered: inserted > 0,
            table_missing: false,
            rest: Vec::new(),
        }
    }

    /// A batch whose offsets must be withheld, because its rows can still land.
    pub fn retry(batch: FlushBatch, reason: impl Into<String>) -> Self {
        Self::held(batch, BatchDisposition::Retry(reason.into()))
    }

    /// A batch with no row stored or dead-lettered.
    fn held(batch: FlushBatch, disposition: BatchDisposition) -> Self {
        Self {
            batch,
            inserted: 0,
            failed: Vec::new(),
            disposition,
            answered: false,
            table_missing: false,
            rest: Vec::new(),
        }
    }

    /// Whether the flush path may commit this batch's offsets once the failed
    /// rows are accepted by the DLQ.
    #[must_use]
    pub fn is_settled(&self) -> bool {
        self.disposition == BatchDisposition::Settled
    }

    /// Record that `ClickHouse` answered an attempt for this batch.
    #[must_use]
    pub fn with_server_answer(mut self, answered: bool) -> Self {
        self.answered |= answered;
        self
    }

    /// Whether `ClickHouse` answered: a row landed, or an attempt failed with
    /// the server's own error code. A refused, reset or timed-out connection
    /// and a row the encoder refused before sending are no answer.
    #[must_use]
    pub fn reached_server(&self) -> bool {
        self.answered
    }

    /// Whether `ClickHouse` answered that the batch's table does not exist. An
    /// outage is no such answer.
    #[must_use]
    pub fn table_missing(&self) -> bool {
        self.table_missing
    }
}

/// How a `RowBinary` insert whose table has no columns to read is reported.
const NO_TABLE: &str = "RowBinary table: ";

/// How a `RowBinary` row this loader could not encode is reported.
const LOCAL_ENCODE: &str = "RowBinary encode: ";

/// How a `JSONEachRow` row this loader could not serialise is reported.
const LOCAL_SERIALISE: &str = "JSON serialisation error: ";

/// The error code of the server's own refusal, or `None` for a fault on the
/// connection and one the loader raised before sending.
fn refusal_code(err: &crate::Error) -> Option<i32> {
    match err {
        crate::Error::ClickHouse(message) | crate::Error::ClickHousePermanent(message)
            if !message.starts_with(LOCAL_ENCODE) && !message.starts_with(LOCAL_SERIALISE) =>
        {
            server_code(message)
        }
        _ => None,
    }
}

/// Whether `err` carries the server's own error code.
fn answered_by_server(err: &crate::Error) -> bool {
    refusal_code(err).is_some()
}

/// Whether `err` is `ClickHouse` answering that the table does not exist.
fn names_missing_table(err: &crate::Error) -> bool {
    match err {
        crate::Error::ClickHouse(message) => {
            message.starts_with(NO_TABLE) || refusal_code(err).is_some_and(is_missing_table_code)
        }
        _ => false,
    }
}

/// The rows of a batch one insert carries, by index. Part of a batch is
/// [`unmerged`](ChClient::unmerged), so a refusal is about its rows alone.
#[derive(Debug, Clone, Copy)]
enum Carried<'a> {
    /// This many, from the first.
    All(usize),
    These(&'a [usize]),
}

impl<'a> Carried<'a> {
    fn len(self) -> usize {
        match self {
            Self::All(count) => count,
            Self::These(rows) => rows.len(),
        }
    }

    fn rows(self) -> impl Iterator<Item = usize> + use<'a> {
        (0..self.len()).map(move |nth| match self {
            Self::All(_) => nth,
            Self::These(rows) => rows[nth],
        })
    }
}

/// A row the encoder refused, by index, and why.
type Refusal = (usize, String);

/// What became of the rows one insert carried.
#[derive(Debug, Default)]
struct Inserted {
    stored: usize,
    /// Refused by the encoder against the columns the table has now.
    refused: Vec<Refusal>,
    /// Rows neither stored nor refused, and the error that left them so.
    open: Option<(Vec<usize>, crate::Error)>,
}

/// Rows of a batch to hold, and why.
struct HeldRows {
    rows: Vec<usize>,
    disposition: BatchDisposition,
    table_missing: bool,
}

/// Running state of one batch's inserts.
#[derive(Default)]
struct Salvage {
    inserted: usize,
    /// Rows found at fault -- these go to the DLQ.
    failed: Vec<FailedRow>,
    held: Vec<HeldRows>,
    /// Whether `ClickHouse` answered any attempt.
    answered: bool,
}

impl Salvage {
    /// The result for `batch`. Rows still to insert get results of their own, so
    /// what is settled is never inserted again.
    fn into_result(mut self, mut batch: FlushBatch) -> InsertResult {
        let answered = self.answered;
        if self.held.is_empty() {
            return InsertResult::settled(batch, self.inserted, self.failed)
                .with_server_answer(answered);
        }
        let mut open = vec![false; batch.rows.len()];
        for &row in self.held.iter().flat_map(|held| &held.rows) {
            open[row] = true;
        }
        let settled: Vec<usize> = (0..open.len()).filter(|&row| !open[row]).collect();
        let mut rest: Vec<InsertResult> = self
            .held
            .into_iter()
            .map(|held| {
                let mut result = InsertResult::held(batch.take_rows(&held.rows), held.disposition);
                result.table_missing = held.table_missing;
                result.with_server_answer(answered)
            })
            .collect();
        if settled.is_empty()
            && let Some(mut first) = rest.pop()
        {
            first.rest = rest;
            return first;
        }
        // A failed row's index is its place in the batch it comes back with.
        for row in &mut self.failed {
            if let Ok(place) = settled.binary_search(&row.row_index) {
                row.row_index = place;
            }
        }
        let settled = batch.take_rows(&settled);
        let mut result =
            InsertResult::settled(settled, self.inserted, self.failed).with_server_answer(answered);
        result.rest = rest;
        result
    }
}

/// Whether `deadline` has passed. `None` never does.
fn past(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|at| Instant::now() >= at)
}

/// Whether the encoder refused one value, which leaves the insert as it was and
/// ready for the next row. An error that names no column can be the insert's own.
fn refuses_a_value(e: &DynamicError) -> bool {
    matches!(e, DynamicError::EncodingError { column, code: None, .. } if !column.is_empty())
}

/// A row that failed to insert
#[derive(Debug)]
pub struct FailedRow {
    /// Row index in the original batch
    pub row_index: usize,
    /// Kafka offset for this row (if available)
    pub offset: Option<KafkaOffset>,
    /// The server's code, where `ClickHouse` rather than the encoder refused it.
    pub code: Option<i32>,
    /// Error message
    pub reason: String,
    /// The promoted row, serialised, for the DLQ to carry when the batch's
    /// parallel raw-payload slot is empty. Filled by `rejected_row_bytes`.
    pub row_json: Option<Vec<u8>>,
}

impl FailedRow {
    /// Row `row_index` of `batch`, with what its dead letter has to hold.
    fn of(batch: &FlushBatch, row_index: usize, code: Option<i32>, reason: String) -> Self {
        Self {
            row_index,
            offset: batch.offsets.get(row_index).cloned(),
            code,
            reason,
            row_json: rejected_row_bytes(
                batch.raw_payloads.get(row_index),
                batch.rows.get(row_index),
            ),
        }
    }
}

/// Whether binary-split salvage can actually isolate this failure to a row.
///
/// Only a data error belongs to a row. Anything else -- an unreachable sink, a
/// missing GRANT, a column type this build cannot encode -- is equally true of
/// every row in the slice, so splitting on it issues ~2N inserts against
/// something already struggling and isolates nothing.
fn is_salvageable(err: &crate::Error) -> bool {
    matches!(err, crate::Error::ClickHousePermanent(_))
}

/// The bytes a permanently rejected row must carry to the DLQ.
///
/// `raw_payloads[i]` is empty for every capture mode that keeps no raw bytes:
/// `raw_only` and `extracted_only`, and the whole `legacy_flatten` path.
/// DLQ'ing an empty entry for those and then committing
/// the offset loses the event from `ClickHouse`, the DLQ and Kafka at once, so
/// fall back to the promoted row -- under `raw_only` it still holds the payload
/// as `_raw`, under `legacy_flatten` full capture as `_json`.
///
/// Returns `None` when the raw slot already has the bytes: the flush path reads
/// those directly and re-serialising would only duplicate them.
fn rejected_row_bytes(raw: Option<&Bytes>, row: Option<&Map<String, Value>>) -> Option<Vec<u8>> {
    if raw.is_some_and(|p| !p.is_empty()) {
        return None;
    }
    row.and_then(|r| serde_json::to_vec(r).ok())
}

/// Handles batch inserts to `ClickHouse` with retry logic.
///
/// All fields are `Copy` primitives or `Arc`-wrapped — `Clone` is `O(fields)` with
/// cheap reference-count increments. Used to move a per-task inserter into `tokio::spawn`
/// without reconstructing fields manually.
///
/// ## Error Handling Strategy
///
/// - **Transient errors** (overload, network): Geometric backoff retry
/// - **Data errors** (type mismatch, corrupt): Binary-split salvage → DLQ bad rows
/// - **Fatal errors** (auth, schema): Fail immediately, no retry
#[derive(Clone)]
pub struct Inserter {
    /// `RowBinary` inserts go over either protocol, `JSONEachRow` over HTTP only.
    ch_client: ChClient,
    /// Schema cache for the dynamic RowBinary path, shared across
    /// `DynamicInsert` instances and invalidated on schema-mismatch recovery.
    dynamic_schema_cache: Arc<DynamicSchemaCache>,
    /// Insert format — `RowBinary` (schema-reflected) or `JSONEachRow`
    insert_format: InsertFormat,
    max_retries: u32,
    base_retry_delay_ms: u64,
    max_retry_delay_ms: u64,
    max_salvage_depth: u32,
    /// Semaphore for limiting concurrent inserts
    semaphore: Arc<Semaphore>,
    /// Schema cache invalidated on a schema-drift insert error
    schema_cache: Option<Arc<SchemaCache>>,
    /// Whether a schema-drift insert error drops the cached schema
    /// (`schema.refresh_on_error`).
    refresh_on_error: bool,
    /// Bounds on inserts.
    timeouts: Timeouts,
    /// Bound on schema reads, shared with `http_client`.
    read_bound: Arc<ReadBound>,
    /// The configured database, for a table named without one.
    database: Arc<str>,
}

impl Inserter {
    /// Create a new inserter.
    ///
    /// The `ch_client` handles ALL inserts — `RowBinary` via `DynamicInsert`,
    /// `JSONEachRow` via `InsertFormatted`. The `http_client` supplies the bound
    /// on schema reads.
    pub fn new(
        http_client: Arc<ClickHouseQueryClient>,
        ch_client: impl Into<ChClient>,
        config: InserterConfig,
    ) -> Self {
        Self {
            read_bound: http_client.read_bound(),
            database: Arc::from(http_client.database()),
            ch_client: ch_client.into(),
            dynamic_schema_cache: DynamicSchemaCache::new(Duration::from_secs(
                crate::config::SchemaConfig::default().cache_ttl_secs,
            )),
            insert_format: InsertFormat::default(),
            max_retries: config.max_retries,
            base_retry_delay_ms: config.base_retry_delay_ms,
            max_retry_delay_ms: config.max_retry_delay_ms,
            max_salvage_depth: config.max_salvage_depth,
            semaphore: Arc::new(Semaphore::new(config.max_concurrent_inserts.max(1))),
            schema_cache: None,
            refresh_on_error: true,
            timeouts: Timeouts::default(),
        }
    }

    /// Set the bounds on inserts (`clickhouse.request_timeout_ms` and
    /// `clickhouse.insert_timeout_ms`). Schema reads run under the query
    /// client's widening bound.
    #[must_use]
    pub fn with_timeouts(mut self, timeouts: Timeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// The bounds on inserts.
    #[cfg(test)]
    pub(crate) fn timeouts(&self) -> Timeouts {
        self.timeouts
    }

    /// Set the insert format.
    ///
    /// - `RowBinary` (default): schema-reflected binary via `DynamicInsert`.
    ///   `ClickHouse` parses only `JSON` columns, which travel as text.
    /// - `JsonEachRow`: NDJSON via `InsertFormatted`. Self-describing fallback.
    #[must_use]
    pub fn with_insert_format(mut self, format: InsertFormat) -> Self {
        self.insert_format = format;
        self
    }

    /// Set the schema cache for cache invalidation on schema-drift errors.
    ///
    /// When set, the inserter invalidates this cache on data errors that
    /// suggest the RowBinary encoding used a stale schema (e.g., "Cannot
    /// parse JSON", "type mismatch", "INCORRECT_DATA"). This forces a
    /// fresh schema fetch on the next insert attempt.
    #[must_use]
    pub fn with_schema_cache(mut self, schema_cache: Arc<SchemaCache>) -> Self {
        self.schema_cache = Some(schema_cache);
        self
    }

    /// Set whether a schema-drift insert error drops the cached schema so the
    /// retry re-reads it (default `true`).
    ///
    /// With `false` both the `RowBinary` encoder's cache and the loader's
    /// [`SchemaCache`] keep the stale schema until its TTL expires, so the
    /// retries run against it. A schema fetch that failed is still discarded.
    #[must_use]
    pub fn with_refresh_on_error(mut self, enabled: bool) -> Self {
        self.refresh_on_error = enabled;
        self
    }

    /// Set how long the `RowBinary` encoder serves a fetched schema
    /// (`schema.cache_ttl_secs`, default 300 s).
    ///
    /// Replaces the encoder's cache, so it belongs with construction, before the
    /// first insert or clone.
    #[must_use]
    pub fn with_schema_ttl(mut self, ttl: Duration) -> Self {
        self.dynamic_schema_cache = DynamicSchemaCache::new(ttl);
        self
    }

    /// The `RowBinary` encoder's schema TTL.
    #[cfg(test)]
    pub(crate) fn encoder_schema_ttl(&self) -> Duration {
        self.dynamic_schema_cache.ttl()
    }

    /// Whether a schema-drift insert error drops the cached schema.
    #[cfg(test)]
    pub(crate) fn refreshes_on_error(&self) -> bool {
        self.refresh_on_error
    }

    /// The key the encoder's schema cache holds `table` under, `db.tbl` even when
    /// `table` names no database.
    fn encoder_key(&self, table: &str) -> String {
        let (db, tbl) = parse_db_table(table, &self.database);
        format!("{db}.{tbl}")
    }

    /// Drop `table`'s schema from the encoder's cache and the loader's, so the
    /// next insert and the next record each read the columns `ClickHouse` has now.
    pub fn forget_schema(&self, table: &str) {
        self.dynamic_schema_cache
            .invalidate(&self.encoder_key(table));
        if let Some(cache) = &self.schema_cache {
            cache.invalidate(table);
        }
    }

    /// The table's columns whose values can need shaping (JSON, `Point`,
    /// `Array`), read through the same schema cache the RowBinary path fills.
    ///
    /// A schema that cannot be fetched returns none and the rows go unshaped,
    /// for the server to accept or refuse as sent.
    async fn shaped_columns(&self, table: &str) -> Vec<ColumnDef> {
        let (db, tbl) = parse_db_table(table, &self.database);
        match self.cached_schema(db, tbl).await {
            Ok(schema) => schema
                .columns
                .iter()
                .filter(|c| needs_shaping(&c.ty))
                .cloned()
                .collect(),
            Err(e) => {
                warn!(table = %table, error = %e, "Schema fetch failed, columns not shaped");
                Vec::new()
            }
        }
    }

    /// `db.tbl`'s schema from the encoder's cache, else read from
    /// `system.columns` under the widening read bound and cached.
    async fn cached_schema(
        &self,
        db: &str,
        tbl: &str,
    ) -> std::result::Result<Arc<DynamicSchema>, DynamicError> {
        let full = format!("{db}.{tbl}");
        if let Some(schema) = self.dynamic_schema_cache.get(&full) {
            return Ok(schema);
        }
        let fetched = self.read_schema(db, tbl).await?;
        self.dynamic_schema_cache
            .insert(&full, Arc::clone(&fetched));
        Ok(fetched)
    }

    /// Read `db.tbl`'s schema now, over whichever protocol inserts go over.
    ///
    /// Boxed: the native read reaches down through the pool's connect, and an
    /// unboxed chain of those futures overflows a 2 MiB stack in a debug build.
    async fn read_schema(
        &self,
        db: &str,
        tbl: &str,
    ) -> std::result::Result<Arc<DynamicSchema>, DynamicError> {
        match &self.ch_client {
            ChClient::Http(client) => {
                self.read_bound
                    .run(Box::pin(fetch_dynamic_schema(client, db, tbl, None)))
                    .await
            }
            ChClient::Native(client) => {
                self.read_bound
                    .run(Box::pin(fetch_dynamic_schema_tcp(client, db, tbl, None)))
                    .await
            }
        }
    }

    /// Read `db.tbl`'s columns from `ClickHouse` and compare them with
    /// `encoded_against`. With no schema to compare, the answer is `Changed`.
    async fn compare_table(
        &self,
        db: &str,
        tbl: &str,
        encoded_against: Option<&DynamicSchema>,
    ) -> TableNow {
        let Some(encoded_against) = encoded_against else {
            return TableNow::Changed;
        };
        match self.read_schema(db, tbl).await {
            Ok(now) if now.same_columns(encoded_against) => TableNow::Unchanged,
            Ok(_) | Err(DynamicError::EmptySchema { .. }) => TableNow::Changed,
            Err(e) => {
                let text = e.to_string();
                warn!(
                    db,
                    table = tbl,
                    error = %cut_text(&text, ERROR_TEXT_CAP),
                    "Columns could not be read to confirm refused rows, holding the rows"
                );
                TableNow::Unread
            }
        }
    }

    /// The client an insert of `carried` goes through.
    fn client_for(&self, carried: Carried<'_>) -> ChClient {
        match carried {
            Carried::All(_) => self.ch_client.clone(),
            Carried::These(_) => self.ch_client.unmerged(),
        }
    }

    /// A dynamic insert for `db.tbl` on this inserter's client, against the
    /// cached schema, with its bounds and refresh policy.
    async fn open_dynamic_insert(
        &self,
        db: &str,
        tbl: &str,
        carried: Carried<'_>,
    ) -> std::result::Result<DynamicInsert, DynamicError> {
        let schema = self.cached_schema(db, tbl).await?;
        let insert = match self.client_for(carried) {
            // The schema is cached now, so the insert reads it from there.
            ChClient::Http(client) => {
                DynamicInsert::http(client, db, tbl, Arc::clone(&self.dynamic_schema_cache))
            }
            ChClient::Native(client) => DynamicInsert::tcp(client, db, tbl, schema)
                .with_schema_cache(Arc::clone(&self.dynamic_schema_cache)),
        };
        let refresh = if self.refresh_on_error {
            SchemaRefresh::OnMismatch
        } else {
            SchemaRefresh::AtExpiry
        };
        Ok(insert
            .with_timeouts(InsertTimeouts::new(
                Some(self.timeouts.request),
                Some(self.timeouts.insert),
            ))
            .with_schema_refresh(refresh))
    }

    /// What one dynamic-insert failure means for the batch: return it now,
    /// or drop the cached schemas and try again.
    ///
    /// A refusal by the server is read by its code, never the rows it echoes:
    /// a retryable code returns the batch to be held, and any other code is
    /// the rows' own only once the table is shown unchanged since they were
    /// encoded. A changed table is drift, and one that can't be read returns the
    /// batch to be held with its cached schema kept.
    async fn dynamic_verdict(
        &self,
        table: &str,
        e: &DynamicError,
        encoded_against: Option<&DynamicSchema>,
    ) -> DynamicVerdict {
        let (db, tbl) = parse_db_table(table, &self.database);
        // Every decision reads the whole text. The error handed back holds the cut.
        let text = format!("RowBinary insert: {e}");
        let message = cut_text(&text, ERROR_TEXT_CAP).into_owned();
        // A transport failure or a schema mismatch can carry the server's own
        // answer, and that answer is read like any other refusal.
        let answered = matches!(
            e,
            DynamicError::Transport { .. } | DynamicError::SchemaMismatch { .. }
        ) && e.server_code().is_some();
        // Another attempt inside this cycle only keeps the event loop
        // blocked, so a timeout or a dropped connection goes back to be held.
        if e.is_timed_out() || (matches!(e, DynamicError::Transport { .. }) && !answered) {
            return DynamicVerdict::Return(crate::Error::ClickHouse(message));
        }
        if classify_dynamic_error(e) == ErrorCategory::Fatal {
            error!(table = %table, error = %message, "Fatal error, not retrying");
            return DynamicVerdict::Return(crate::Error::ClickHouse(message));
        }
        if is_server_refusal(e) || answered {
            return match e.server_code() {
                Some(code) if retries(code, &text) => {
                    DynamicVerdict::Return(crate::Error::ClickHouse(message))
                }
                Some(_) => match self.compare_table(db, tbl, encoded_against).await {
                    TableNow::Unchanged => {
                        debug!(
                            table = %table,
                            error = %e,
                            "Server refused the rows against a current schema, returning for salvage"
                        );
                        DynamicVerdict::Return(crate::Error::ClickHousePermanent(message))
                    }
                    TableNow::Changed => DynamicVerdict::Retry(crate::Error::ClickHouse(message)),
                    TableNow::Unread => DynamicVerdict::Return(crate::Error::ClickHouse(message)),
                },
                // No code: nothing was decided about the rows.
                None => DynamicVerdict::Return(crate::Error::ClickHouse(message)),
            };
        }
        match e {
            // The cached schema is stale, the read failed, or the table is
            // still being created: a fault of the moment, cleared by a fresh
            // schema.
            DynamicError::EmptySchema { .. } => {
                DynamicVerdict::Retry(crate::Error::ClickHouse(format!("{NO_TABLE}{e}")))
            }
            DynamicError::SchemaMismatch { .. } | DynamicError::SchemaFetch { .. } => {
                DynamicVerdict::Retry(crate::Error::ClickHouse(message))
            }
            // Only an encoding failure against the table's current columns is a
            // verdict on the payload.
            _ if classify_dynamic_error(e) == ErrorCategory::Data => {
                let message = format!("{LOCAL_ENCODE}{e}");
                match self.compare_table(db, tbl, encoded_against).await {
                    TableNow::Unchanged => {
                        DynamicVerdict::Return(crate::Error::ClickHousePermanent(message))
                    }
                    TableNow::Changed => DynamicVerdict::Retry(crate::Error::ClickHouse(message)),
                    TableNow::Unread => DynamicVerdict::Return(crate::Error::ClickHouse(message)),
                }
            }
            // A type this build cannot encode is a loader gap, so those offsets
            // are withheld and the rows come back.
            _ => DynamicVerdict::Return(crate::Error::ClickHouse(format!("{LOCAL_ENCODE}{e}"))),
        }
    }

    /// Calculate backoff delay for a given attempt.
    fn backoff_delay(&self, attempt: u32) -> Duration {
        calc_backoff(self.base_retry_delay_ms, attempt, self.max_retry_delay_ms)
    }

    /// The wait before the attempt after `attempt`, or `None` where that was the
    /// last or the wait would end past `deadline`.
    fn next_wait(&self, attempt: u32, deadline: Option<Instant>) -> Option<Duration> {
        let delay = self.backoff_delay(attempt);
        let in_time = deadline.is_none_or(|at| Instant::now() + delay < at);
        (attempt < self.max_retries && in_time).then_some(delay)
    }

    /// Native-protocol connection pool stats, or `None` over HTTP, whose client
    /// exposes no pool status.
    pub fn pool_stats(&self) -> Option<crate::clickhouse::PoolStats> {
        let ChClient::Native(client) = &self.ch_client else {
            return None;
        };
        let status = client.pool().status();
        Some(crate::clickhouse::PoolStats {
            max_size: status.max_size,
            size: status.size,
            available: status.available,
            waiting: status.waiting,
        })
    }

    /// Insert rows into a table with error-aware retry.
    ///
    /// Dispatches based on `insert_format`:
    /// - `RowBinary`: schema-reflected binary via `dfe_clickhouse::dynamic::DynamicInsert`
    /// - `JsonEachRow`: HTTP `JSONEachRow` via `ClickHouseQueryClient`
    ///
    /// - **Transient errors**: Geometric backoff retry up to `max_retries`
    /// - **Data errors**: Returned at once. The rows the encoder took may be stored
    /// - **Fatal errors**: Returns immediately (no retry)
    ///
    /// `raw_payloads` is parallel to `rows` -- used for zero-copy `_json` splice.
    /// For RowBinary: passed to `DynamicInsert::write_map_with_raw()` for direct
    /// byte encoding (no row cloning). For JSONEachRow: spliced into NDJSON body.
    pub async fn insert_rows(
        &self,
        table: &str,
        rows: &[Map<String, Value>],
        raw_payloads: &[Bytes],
    ) -> Result<usize> {
        let mut done = self
            .insert_carried(table, rows, raw_payloads, Carried::All(rows.len()), None)
            .await;
        if let Some((_, e)) = done.open {
            return Err(e);
        }
        match done.refused.pop() {
            Some((_, reason)) => Err(crate::Error::ClickHousePermanent(reason)),
            None => Ok(done.stored),
        }
    }

    /// Insert the rows `carried` picks, in the configured format. No attempt
    /// after the first starts past `deadline`, and the rows left come back open.
    async fn insert_carried(
        &self,
        table: &str,
        rows: &[Map<String, Value>],
        raw_payloads: &[Bytes],
        carried: Carried<'_>,
        deadline: Option<Instant>,
    ) -> Inserted {
        if carried.len() == 0 {
            return Inserted::default();
        }
        debug!(
            table = %table,
            rows = carried.len(),
            format = ?self.insert_format,
            "Insert started"
        );
        let started = std::time::Instant::now();
        let done = match self.insert_format {
            InsertFormat::RowBinary => {
                self.insert_rows_rowbinary(table, rows, raw_payloads, carried, deadline)
                    .await
            }
            InsertFormat::JsonEachRow => {
                let outcome = self
                    .insert_rows_json(table, rows, raw_payloads, carried, deadline)
                    .await;
                match outcome {
                    Ok(stored) => Inserted {
                        stored,
                        ..Inserted::default()
                    },
                    Err(e) => Inserted {
                        open: Some((carried.rows().collect(), e)),
                        ..Inserted::default()
                    },
                }
            }
        };
        if done.open.is_none() {
            debug!(
                table = %table,
                rows = done.stored,
                duration_ms = started.elapsed().as_millis(),
                "Insert completed"
            );
        }
        done
    }

    /// `RowBinary` insert path -- schema-reflected binary encoding via `DynamicInsert`.
    ///
    /// `ClickHouse` receives pre-columnarised data, zero server-side JSON parsing.
    /// On schema mismatch, invalidates cache and retries with fresh schema. Rows
    /// the encoder refused are retried the same way, on their own, where the table
    /// has changed since they were encoded. Where it can't be read they come back
    /// open and the cached schema stays.
    ///
    /// `raw_payloads` is parallel to `rows` -- non-empty entries are passed to
    /// `DynamicInsert::write_map_with_raw()` for zero-copy `_json` encoding.
    async fn insert_rows_rowbinary(
        &self,
        table: &str,
        rows: &[Map<String, Value>],
        raw_payloads: &[Bytes],
        carried: Carried<'_>,
        deadline: Option<Instant>,
    ) -> Inserted {
        let (db, tbl) = parse_db_table(table, &self.database);
        let mut done = Inserted::default();
        // The rows a retry carries, once an attempt has stored the others.
        let mut left: Option<Vec<usize>> = None;
        let mut attempt = 0;
        loop {
            let carrying = left.as_deref().map_or(carried, Carried::These);
            let mut refused = Vec::new();
            // Boxed: once per attempt, and inline the insert's future would size
            // every caller's to match.
            let outcome =
                Box::pin(self.attempt_rowbinary(table, rows, raw_payloads, carrying, &mut refused))
                    .await;
            let (error, schema_unread) = match outcome {
                Ok((stored, encoded_against)) => {
                    done.stored += stored;
                    let Some((_, reason)) = refused.first() else {
                        return done;
                    };
                    let error = crate::Error::ClickHouse(reason.clone());
                    let now = self
                        .compare_table(db, tbl, encoded_against.as_deref())
                        .await;
                    if matches!(now, TableNow::Unchanged) {
                        done.refused = refused;
                        return done;
                    }
                    let rows: Vec<usize> = refused.into_iter().map(|(row, _)| row).collect();
                    if matches!(now, TableNow::Unread) {
                        done.open = Some((rows, error));
                        return done;
                    }
                    left = Some(rows);
                    (error, false)
                }
                Err((e, encoded_against)) => {
                    let verdict = self
                        .dynamic_verdict(table, &e, encoded_against.as_deref())
                        .await;
                    match verdict {
                        DynamicVerdict::Return(error) => {
                            let mut open: Vec<usize> = carrying.rows().collect();
                            // A permanent error comes back only against an
                            // unchanged table, so the encoder's refusals stand.
                            if is_salvageable(&error) {
                                let at_fault: FxHashSet<usize> =
                                    refused.iter().map(|(row, _)| *row).collect();
                                open.retain(|row| !at_fault.contains(row));
                                done.refused = refused;
                            }
                            done.open = Some((open, error));
                            return done;
                        }
                        DynamicVerdict::Retry(error) => (
                            error,
                            matches!(
                                e,
                                DynamicError::SchemaFetch { .. } | DynamicError::EmptySchema { .. }
                            ),
                        ),
                    }
                }
            };
            // The retry encodes against the table as it is now. A schema read
            // that failed is dropped whatever the setting.
            if self.refresh_on_error || schema_unread {
                self.forget_schema(table);
            }
            let Some(delay) = self.next_wait(attempt, deadline) else {
                done.open = Some((left.unwrap_or_else(|| carried.rows().collect()), error));
                return done;
            };
            warn!(
                table = %table,
                attempt,
                error = %cut_text(&error.to_string(), ERROR_TEXT_CAP),
                delay_ms = delay.as_millis(),
                refresh_on_error = self.refresh_on_error,
                "Schema issue during the insert, retrying against the table's current schema"
            );
            sleep(delay).await;
            attempt += 1;
        }
    }

    /// One RowBinary INSERT of the rows `carried` picks, returning how many it
    /// stored. A row with a value the encoder refuses is left out of it and added
    /// to `refused`. The schema the rows were encoded against comes back either
    /// way, so a refusal can be told from drift.
    async fn attempt_rowbinary(
        &self,
        table: &str,
        rows: &[Map<String, Value>],
        raw_payloads: &[Bytes],
        carried: Carried<'_>,
        refused: &mut Vec<Refusal>,
    ) -> std::result::Result<
        (usize, Option<Arc<DynamicSchema>>),
        (DynamicError, Option<Arc<DynamicSchema>>),
    > {
        let (db, tbl) = parse_db_table(table, &self.database);
        let mut insert = self
            .open_dynamic_insert(db, tbl, carried)
            .await
            .map_err(|e| (e, None))?;
        for i in carried.rows() {
            let row = &rows[i];
            if tracing::enabled!(tracing::Level::TRACE) {
                trace!(table = %table, row_index = i, columns = row.len(), "Encoding row");
            }
            // Zero-copy _json: the raw Kafka payload goes straight to the
            // encoder when the extractor path provides it.
            let raw = raw_payloads.get(i).filter(|r| !r.is_empty());
            let written = match raw {
                Some(raw_bytes) => insert.write_map_with_raw(row, ("_json", raw_bytes)).await,
                None => insert.write_map(row).await,
            };
            if let Err(e) = written {
                if !refuses_a_value(&e) {
                    return Err((e, insert.schema().cloned()));
                }
                refused.push((i, format!("{LOCAL_ENCODE}{e}")));
            }
        }
        let encoded_against = insert.schema().cloned();
        // Over HTTP nothing has been sent yet. A native INSERT is open by now, and
        // dropping it would cost its connection.
        if insert.rows_written() == 0 && matches!(self.ch_client, ChClient::Http(_)) {
            return Ok((0, encoded_against));
        }
        match insert.end().await {
            Ok(count) => Ok((
                usize::try_from(count).unwrap_or(carried.len() - refused.len()),
                encoded_against,
            )),
            Err(e) => Err((e, encoded_against)),
        }
    }

    /// `JSONEachRow` insert path — NDJSON via the client's `InsertFormatted`.
    ///
    /// Serialises `Map<String, Value>` rows as NDJSON and sends them over HTTP.
    /// `raw_payloads` enables zero-copy `_json` splice.
    async fn insert_rows_json(
        &self,
        table: &str,
        rows: &[Map<String, Value>],
        raw_payloads: &[Bytes],
        carried: Carried<'_>,
        deadline: Option<Instant>,
    ) -> Result<usize> {
        let (db, tbl) = parse_db_table(table, &self.database);

        // This path serialises the row map as it stands, so a value bound for a
        // JSON, `Point`, `Array` or date-time column is shaped here, as the
        // encoder does for RowBinary. A hoisted `tags` array reaching a JSON
        // column unshaped is code 117, and a zoned timestamp is code 27.
        let shaped_columns = self.shaped_columns(table).await;

        // Serialise rows as NDJSON — sonic_rs for SIMD-accelerated encoding.
        let estimated_size = carried.len() * 256;
        let mut body = Vec::with_capacity(estimated_size);
        for idx in carried.rows() {
            let row = &rows[idx];
            let shaped = shape_row(row, &shaped_columns);
            let row = shaped.as_ref().unwrap_or(row);
            match raw_payloads.get(idx) {
                // Zero-copy `_json` splice; an empty entry (or none at all) is
                // a transformer-path row carrying its own `_json`, or no `_json`.
                Some(raw) if !raw.is_empty() => write_row_with_json(&mut body, row, raw)?,
                _ => {
                    sonic_rs::to_writer(&mut body, row).map_err(|e| {
                        crate::Error::ClickHousePermanent(format!("{LOCAL_SERIALISE}{e}"))
                    })?;
                    body.push(b'\n');
                }
            }
        }

        // Escaped because the table can come from a record's `_source`, held to
        // the deployed tables only in a config with `routing.table_schema_versions`.
        let sql = format!(
            "INSERT INTO {}.{} FORMAT JSONEachRow",
            sql::identifier(db),
            sql::identifier(tbl)
        );
        let body = Bytes::from(body); // Cheap clone for retries (ref-counted)

        let client = self.client_for(carried);
        let mut attempt = 0;
        loop {
            // HTTP only: config validation refuses `json_each_row` over native.
            let ChClient::Http(client) = &client else {
                return Err(crate::Error::ClickHouse(
                    "JSONEachRow insert: insert_format json_each_row needs protocol http".into(),
                ));
            };
            // A date-like string in `_json` stays a String, as on the RowBinary path.
            let mut insert = insert_sink(client, sql.clone(), self.timeouts)
                .with_setting("input_format_try_infer_dates", "0")
                .with_setting("input_format_try_infer_datetimes", "0");

            // One INSERT carries one verdict, and which call surfaces it is an
            // accident of buffering: the client queues the body on a channel, so
            // a server rejection reaches a small batch at end() and a large one
            // at send(), where the closed channel makes it return the response
            // error instead. Classifying only one of them is what let a
            // rejected JSON batch read as retryable and come back forever.
            // Bytes clone is O(1).
            let outcome = match insert.send(body.clone()).await {
                Ok(()) => insert.end().await,
                Err(e) => Err(e),
            };

            let Err(e) = outcome else {
                return Ok(carried.len());
            };

            let text = error_text(&e);
            let message = format!("JSONEachRow insert: {text}");
            // Another attempt inside this cycle only keeps the event loop
            // blocked, so a timed-out insert goes back to be held.
            if matches!(e, clickhouse::error::Error::TimedOut) {
                warn!(table = %table, error = %text, "Insert timed out, returning the batch to be held");
                return Err(crate::Error::ClickHouse(message));
            }
            if classify_json_insert_error(&e) == ErrorCategory::Data {
                debug!(
                    table = %table,
                    error = %text,
                    "Server rejected the payload, returning for salvage"
                );
                return Err(crate::Error::ClickHousePermanent(message));
            }
            let Some(delay) = self.next_wait(attempt, deadline) else {
                error!(
                    table = %table,
                    attempts = attempt + 1,
                    error = %text,
                    "Transient error outlasted its retries, returning the batch to be held"
                );
                return Err(crate::Error::ClickHouse(message));
            };
            warn!(
                table = %table,
                attempt,
                delay_ms = delay.as_millis(),
                error = %text,
                "Transient error, backing off"
            );
            sleep(delay).await;
            attempt += 1;
        }
    }

    /// Insert a `FlushBatch` with error-aware retry and salvage, however long
    /// that takes.
    ///
    /// Error handling strategy:
    /// - **Transient errors**: Retried with geometric backoff, then held
    /// - **Data errors**: the rows at fault go to the DLQ and the rest land
    /// - **Fatal errors**: Hold the entire batch (no salvage, no DLQ)
    pub async fn insert_with_salvage(&self, batch: FlushBatch) -> InsertResult {
        self.salvage(batch, None).await
    }

    /// [`insert_with_salvage`](Self::insert_with_salvage), starting no insert once
    /// `deadline` has passed.
    ///
    /// The rows not inserted by then come back split as far as they were, so each
    /// call leaves smaller batches and a refused row is always found.
    async fn salvage(&self, batch: FlushBatch, deadline: Option<Instant>) -> InsertResult {
        if past(deadline) {
            return InsertResult::held(batch, BatchDisposition::Unfinished);
        }
        let mut out = Salvage::default();
        // One row under a deadline goes unmerged from the start: merged first and
        // then asked again, a slow server could hold it at each deadline for ever.
        let alone = (deadline.is_some() && batch.rows.len() == 1).then(|| vec![0]);
        let mut refused_before = false;
        // Popped from the end. `None` is the whole batch.
        let mut queue: Vec<(Option<Vec<usize>>, u32)> = vec![(alone, 0)];
        while let Some((rows, depth)) = queue.pop() {
            let whole = rows.is_none();
            let rows = match rows {
                Some(rows) if past(deadline) => {
                    out.held.push(HeldRows {
                        rows,
                        disposition: BatchDisposition::Unfinished,
                        table_missing: false,
                    });
                    continue;
                }
                rows => rows,
            };
            let carried = rows
                .as_deref()
                .map_or(Carried::All(batch.rows.len()), Carried::These);
            let done = self
                .insert_carried(
                    &batch.table,
                    &batch.rows,
                    &batch.raw_payloads,
                    carried,
                    deadline,
                )
                .await;
            out.inserted += done.stored;
            for (row, reason) in done.refused {
                out.failed.push(FailedRow::of(&batch, row, None, reason));
            }
            let Some((mut open, e)) = done.open else {
                continue;
            };
            out.answered |= answered_by_server(&e);
            if !std::mem::replace(&mut refused_before, true) {
                note_max_dynamic_paths(&batch.table, &e);
            }
            // Only a permanent rejection can be put down to a row. Splitting
            // anything else issues 2N inserts against a sink that is already
            // struggling, for rows that were never at fault.
            if !is_salvageable(&e) {
                out.held.push(HeldRows {
                    rows: open,
                    table_missing: names_missing_table(&e),
                    disposition: BatchDisposition::Retry(e.to_string()),
                });
                continue;
            }
            if open.len() <= 1 {
                // The server may have merged it with another INSERT, so it is asked
                // again by itself.
                if whole && !open.is_empty() {
                    queue.push((Some(open), 0));
                    continue;
                }
                for row in open {
                    out.failed
                        .push(FailedRow::of(&batch, row, refusal_code(&e), e.to_string()));
                }
                continue;
            }
            if depth >= self.max_salvage_depth {
                error!(
                    table = %batch.table,
                    depth,
                    rows = open.len(),
                    "Max salvage depth exceeded, marking all rows as failed"
                );
                for row in open {
                    let reason = "Max salvage depth exceeded".to_string();
                    out.failed.push(FailedRow::of(&batch, row, None, reason));
                }
                continue;
            }
            if depth == 0 {
                info!(
                    table = %batch.table,
                    rows = open.len(),
                    error = %e,
                    "Server refused rows of the batch, splitting it to find which"
                );
            }
            let right = open.split_off(open.len() / 2);
            queue.push((Some(right), depth + 1));
            queue.push((Some(open), depth + 1));
        }
        out.into_result(batch)
    }

    /// Insert multiple batches with salvage, `max_concurrent_inserts` at a time,
    /// and hand each back with its result, as it finishes. No insert starts once
    /// `deadline` has passed, and the rows left then come back `Unfinished`.
    pub async fn insert_batches_with_salvage(
        &self,
        batches: Vec<FlushBatch>,
        deadline: Option<Instant>,
    ) -> Vec<InsertResult> {
        let mut inserts: tokio::task::JoinSet<_> = batches
            .into_iter()
            .map(|batch| {
                let inserter = self.clone();
                async move {
                    // Never closed, so a permit always comes.
                    let _permit = inserter.semaphore.acquire().await;
                    inserter.salvage(batch, deadline).await
                }
            })
            .collect();
        let mut results = Vec::with_capacity(inserts.len());
        while let Some(insert) = inserts.join_next().await {
            match insert {
                Ok(mut result) => {
                    let rest = std::mem::take(&mut result.rest);
                    results.push(result);
                    results.extend(rest);
                }
                // The rows go with their task, so a panic in one is the caller's.
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                // Only a runtime shutting down cancels an insert, and it drops this call next.
                Err(_) => std::future::pending().await,
            }
        }
        results
    }
}

/// Count an insert that hit `max_dynamic_paths`, and say how to raise it.
fn note_max_dynamic_paths(table: &str, e: &crate::Error) {
    use std::sync::atomic::AtomicU64;
    static MAX_PATHS_TS: AtomicU64 = AtomicU64::new(0);
    if !crate::clickhouse::error::is_max_dynamic_paths_error(&e.to_string()) {
        return;
    }
    // Metric: always (dashboards need accurate count)
    metrics::counter!(
        crate::metrics::names::JSON_MAX_PATHS_EXCEEDED_TOTAL,
        "table" => table.to_string()
    )
    .increment(1);
    // Log: debounced at 5 min (operator guidance, not spam)
    if scalo::logger::log_debounced(&MAX_PATHS_TS, 300_000) {
        warn!(
            table = %table,
            "Table _json column hit max_dynamic_paths limit. \
             Paths beyond the limit are stored in shared data (slower queries). \
             Fix: ALTER TABLE {table} MODIFY COLUMN \
             _json JSON(max_dynamic_paths = 4096). \
             Note: requires empty column. \
             Consider capture_mode = 'raw_only' for high-cardinality tables."
        );
    }
}

/// Shape a row's values for the JSONEachRow body, cloning the row only when a
/// value must change.
fn shape_row(row: &Map<String, Value>, shaped_columns: &[ColumnDef]) -> Option<Map<String, Value>> {
    let changes = shaped_columns.iter().any(|col| {
        row.get(&col.name)
            .is_some_and(|value| shaping_changes(value, &col.ty))
    });
    if !changes {
        return None;
    }
    let mut shaped = row.clone();
    for col in shaped_columns {
        if let Some(value) = shaped.get_mut(&col.name) {
            shape_for_type(value, &col.ty);
        }
    }
    Some(shaped)
}

/// Serialise one promoted-column row extended with a `_json` field.
///
/// Splices the raw payload bytes directly as the `_json` value — zero-copy for
/// the fast path. No parsing of `raw` is required: `ClickHouse` receives the raw
/// JSON bytes verbatim and ingests them into the native JSON column.
///
/// Handles the empty-map edge case: `{}` + splice → `{"_json": raw}`.
/// Non-empty maps: strip trailing `}`, append `,"_json": raw}`.
fn write_row_with_json(body: &mut Vec<u8>, row: &Map<String, Value>, raw: &[u8]) -> Result<()> {
    if row.is_empty() {
        body.extend_from_slice(b"{\"_json\":");
        body.extend_from_slice(raw);
        body.push(b'}');
    } else {
        sonic_rs::to_writer(&mut *body, row)
            .map_err(|e| crate::Error::ClickHousePermanent(format!("{LOCAL_SERIALISE}{e}")))?;
        let last = body.len() - 1;
        debug_assert_eq!(body[last], b'}', "sonic_rs must produce a closing brace");
        body[last] = b',';
        body.extend_from_slice(b"\"_json\":");
        body.extend_from_slice(raw);
        body.push(b'}');
    }
    body.push(b'\n');
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A two-row batch for `default.t`, at offsets 100 and 101.
    fn two_rows() -> FlushBatch {
        FlushBatch {
            table: "default.t".into(),
            rows: vec![
                serde_json::json!({ "id": 1 }).as_object().unwrap().clone(),
                serde_json::json!({ "id": 2 }).as_object().unwrap().clone(),
            ],
            offsets: vec![
                KafkaOffset::new("events", 0, 100),
                KafkaOffset::new("events", 0, 101),
            ],
            raw_payloads: vec![Bytes::from_static(b"{}"); 2],
            reserved: vec![16, 16],
        }
    }

    #[test]
    fn a_settled_batch_drops_its_rows_alone_and_a_retry_keeps_them() {
        let settled = InsertResult::settled(two_rows(), 2, Vec::new());
        let retry = InsertResult::retry(two_rows(), "connection reset by peer");
        assert!(settled.is_settled() && !retry.is_settled());
        for (result, rows) in [(settled, 0), (retry, 2)] {
            assert_eq!(result.batch.rows.len(), rows, "{:?}", result.disposition);
            assert_eq!(result.batch.offsets.len(), 2);
            assert_eq!(result.batch.raw_payloads.len(), 2);
            assert_eq!(result.batch.reserved_bytes(), 32);
        }
    }

    #[test_case::test_case(
        crate::Error::ClickHouse("RowBinary insert: server error code 252: Too many parts".into()), true
        ; "server_code_on_the_retry_list"
    )]
    #[test_case::test_case(
        crate::Error::ClickHousePermanent("JSONEachRow insert: Code: 469. DB::Exception: Constraint".into()), true
        ; "server_refusal_of_the_rows"
    )]
    #[test_case::test_case(
        crate::Error::ClickHouse("RowBinary insert: transport: error trying to connect: Connection refused".into()), false
        ; "connection_refused"
    )]
    #[test_case::test_case(crate::Error::ClickHouse("JSONEachRow insert: timeout".into()), false ; "timed_out")]
    #[test_case::test_case(
        crate::Error::ClickHousePermanent(format!("{LOCAL_ENCODE}column kind: enum value is not one of the column's members")), false
        ; "encoder_refused_the_row"
    )]
    #[test_case::test_case(
        crate::Error::ClickHousePermanent(format!("{LOCAL_ENCODE}column note: cannot encode \"Code: 117\"")), false
        ; "encoder_message_echoing_a_code"
    )]
    #[test_case::test_case(
        crate::Error::ClickHousePermanent(format!("{LOCAL_SERIALISE}key must be a string")), false
        ; "serialiser_refused_the_row"
    )]
    #[test_case::test_case(crate::Error::Buffer("Max retries exceeded".into()), false ; "not_a_clickhouse_error")]
    fn only_the_servers_own_code_reads_as_an_answer(err: crate::Error, answered: bool) {
        assert_eq!(answered_by_server(&err), answered, "{err}");
    }

    #[test_case::test_case(InsertResult::settled(two_rows(), 3, Vec::new()), true ; "rows_landed")]
    #[test_case::test_case(InsertResult::settled(two_rows(), 0, Vec::new()), false ; "nothing_landed")]
    #[test_case::test_case(InsertResult::settled(two_rows(), 2, Vec::new()), true ; "salvage_landed_some")]
    #[test_case::test_case(
        InsertResult::settled(two_rows(), 0, Vec::new()).with_server_answer(true), true
        ; "rows_refused_by_the_server"
    )]
    #[test_case::test_case(InsertResult::retry(two_rows(), "connection reset by peer"), false ; "connection_reset")]
    #[test_case::test_case(
        InsertResult::retry(two_rows(), "connection reset by peer").with_server_answer(true), true
        ; "salvage_saw_an_answer_before_the_reset"
    )]
    #[test_case::test_case(
        InsertResult::retry(two_rows(), "server error code 252").with_server_answer(false), false
        ; "a_reason_alone_is_no_evidence"
    )]
    fn only_an_answer_from_the_server_reads_as_reached(result: InsertResult, reached: bool) {
        assert_eq!(
            result.reached_server(),
            reached,
            "{:?} with {} inserted",
            result.disposition,
            result.inserted
        );
    }

    #[test_case::test_case("RowBinary table: table 'dfe.dlq' has no columns or does not exist", true ; "no_columns")]
    #[test_case::test_case("JSONEachRow insert: server error code 60: Unknown table dfe.dlq", true ; "unknown_table")]
    #[test_case::test_case("RowBinary insert: server error code 81: Unknown database dfe", true ; "unknown_database")]
    #[test_case::test_case("RowBinary insert: server error code 241: Memory limit, row Code: 60", false ; "another_code")]
    #[test_case::test_case("RowBinary insert: connection reset by peer", false ; "no_answer")]
    fn only_the_servers_word_makes_a_table_missing(message: &str, missing: bool) {
        assert_eq!(
            names_missing_table(&crate::Error::ClickHouse(message.to_string())),
            missing
        );
    }

    /// A loopback server that takes every connection and never answers.
    async fn server_that_never_answers() -> std::net::SocketAddr {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut discard = [0u8; 4096];
                    while matches!(socket.read(&mut discard).await, Ok(n) if n > 0) {}
                });
            }
        });
        addr
    }

    /// An inserter for `default.t` at `addr` with 300 ms bounds and the table's
    /// schema already cached, so the insert is the first request it sends.
    fn inserter_with_short_bounds(addr: std::net::SocketAddr, format: InsertFormat) -> Inserter {
        let config = crate::clickhouse::ClickHouseConfig {
            hosts: vec![addr.to_string()],
            transport: crate::clickhouse::Transport::Http,
            database: "default".to_string(),
            request_timeout_ms: 300,
            insert_timeout_ms: 300,
            ..Default::default()
        };
        let http_client = Arc::new(ClickHouseQueryClient::new(&config).unwrap());
        let ch_client = crate::clickhouse::client_http::build_client(&config).unwrap();
        let inserter = Inserter::new(http_client, ch_client, InserterConfig::default())
            .with_insert_format(format)
            .with_timeouts(config.timeouts());
        inserter.dynamic_schema_cache.insert(
            "default.t",
            Arc::new(DynamicSchema::from_columns(
                "default.t",
                vec![ColumnDef::with_default_kind("id", "UInt64", "")],
            )),
        );
        inserter
    }

    #[test]
    fn forgetting_a_schema_drops_that_table_from_both_caches() {
        let schema_cache = Arc::new(SchemaCache::new(300));
        let inserter =
            inserter_with_short_bounds(([127, 0, 0, 1], 9).into(), InsertFormat::RowBinary)
                .with_schema_cache(Arc::clone(&schema_cache));
        inserter.dynamic_schema_cache.insert(
            "default.other",
            Arc::new(DynamicSchema::from_columns(
                "default.other",
                vec![ColumnDef::with_default_kind("id", "UInt64", "")],
            )),
        );
        for table in ["default.t", "default.other"] {
            schema_cache.insert(
                table.to_string(),
                crate::clickhouse::TableSchema {
                    database: "default".to_string(),
                    table: table.to_string(),
                    columns: Vec::new(),
                    comment: String::new(),
                },
            );
        }

        inserter.forget_schema("default.t");

        assert!(inserter.dynamic_schema_cache.get("default.t").is_none());
        assert!(schema_cache.get("default.t").is_none());
        assert!(inserter.dynamic_schema_cache.get("default.other").is_some());
        assert!(schema_cache.get("default.other").is_some());
    }

    /// The encoder's refusal of a value is told by the error's variant, never by
    /// its words.
    #[test_case::test_case("n", None, true ; "a value")]
    #[test_case::test_case("type mismatch", None, true ; "a column named like drift")]
    #[test_case::test_case("incorrect_data", None, true ; "a column named like a server code")]
    #[test_case::test_case("", None, false ; "no column named")]
    #[test_case::test_case("n", Some(117), false ; "the server's refusal")]
    fn only_the_encoder_naming_a_column_refuses_a_value(
        column: &str,
        code: Option<i32>,
        refused: bool,
    ) {
        let e = DynamicError::EncodingError {
            code,
            column: column.into(),
            message: "UInt8 value out of range".into(),
        };
        assert_eq!(refuses_a_value(&e), refused);
        let unsupported = DynamicError::UnsupportedType {
            column: column.into(),
            type_str: "Nested".into(),
        };
        assert!(!refuses_a_value(&unsupported));
    }

    /// Requests a [`fake_server`] has answered.
    #[derive(Default)]
    struct Answered {
        inserts: std::sync::atomic::AtomicUsize,
        reads: std::sync::atomic::AtomicUsize,
    }

    /// A server that answers each INSERT after `delay`, with success or with
    /// `refusal`, and fails every read at once with no code.
    async fn fake_server(
        refusal: Option<&'static str>,
        delay: Duration,
    ) -> (std::net::SocketAddr, Arc<Answered>) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let answered = Arc::new(Answered::default());
        let counts = Arc::clone(&answered);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let counts = Arc::clone(&counts);
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let insert = loop {
                        let mut chunk = [0u8; 4096];
                        match socket.read(&mut chunk).await {
                            Ok(n) if n > 0 => request.extend_from_slice(&chunk[..n]),
                            _ => return,
                        }
                        let text = String::from_utf8_lossy(&request);
                        let insert = text.lines().next().is_some_and(|l| l.contains("INSERT"));
                        // An INSERT's body is chunked, so it ends in an empty chunk.
                        let end = if insert { "0\r\n\r\n" } else { "\r\n\r\n" };
                        if text.contains(end) {
                            break insert;
                        }
                    };
                    let error = if insert {
                        tokio::time::sleep(delay).await;
                        counts.inserts.fetch_add(1, Ordering::SeqCst);
                        refusal
                    } else {
                        counts.reads.fetch_add(1, Ordering::SeqCst);
                        Some("not now")
                    };
                    let status = error.map_or("200 OK", |_| "500 Internal Server Error");
                    let body = error.unwrap_or_default();
                    let reply = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(reply.as_bytes()).await;
                });
            }
        });
        (addr, answered)
    }

    /// While the table can't be read, the row the encoder refused is held alone:
    /// the rows beside it are stored, and both caches keep the schema that the
    /// table's next rows are encoded against.
    #[tokio::test]
    async fn an_unread_table_holds_the_refused_row_alone_and_keeps_its_schema() {
        let (addr, answered) = fake_server(None, Duration::ZERO).await;
        let schema_cache = Arc::new(SchemaCache::new(300));
        schema_cache.insert(
            "default.t".to_string(),
            crate::clickhouse::TableSchema {
                database: "default".to_string(),
                table: "t".to_string(),
                columns: Vec::new(),
                comment: String::new(),
            },
        );
        let inserter = inserter_with_short_bounds(addr, InsertFormat::RowBinary)
            .with_schema_cache(Arc::clone(&schema_cache));
        let mut batch = numbered(3);
        batch.raw_payloads.clear();
        batch.rows = [serde_json::json!(1), "0x1f".into(), 3.into()]
            .map(|id| row_map(serde_json::json!({ "id": id })))
            .into();

        let result = inserter.insert_with_salvage(batch).await;

        assert!(result.is_settled(), "{:?}", result.disposition);
        assert_eq!((result.inserted, result.failed.len()), (2, 0));
        let [held] = result.rest.as_slice() else {
            panic!("expected one held row, got {:?}", result.rest);
        };
        assert!(matches!(held.disposition, BatchDisposition::Retry(_)));
        let offsets: Vec<i64> = held.batch.offsets.iter().map(|o| o.offset).collect();
        assert_eq!(offsets, [101]);
        assert!(inserter.dynamic_schema_cache.get("default.t").is_some());
        assert!(schema_cache.get("default.t").is_some());
        let inserts = answered.inserts.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(inserts, 1);
    }

    /// Past its deadline a flush starts no other attempt, whatever would have
    /// brought one on, and the rows left come back to be held.
    #[test_case::test_case(
        InsertFormat::JsonEachRow, Some("Code: 159. DB::Exception: Timeout exceeded"), 2, (1, 0)
        ; "a_transient_refusal"
    )]
    #[test_case::test_case(
        InsertFormat::RowBinary, Some("Code: 159. DB::Exception: Timeout exceeded"), 2, (0, 1)
        ; "a_schema_that_cant_be_read"
    )]
    #[test_case::test_case(
        InsertFormat::JsonEachRow, Some("Code: 469. DB::Exception: Constraint violated"), 2, (1, 0)
        ; "a_refusal_to_split"
    )]
    #[tokio::test]
    async fn no_attempt_starts_past_the_deadline(
        format: InsertFormat,
        refusal: Option<&'static str>,
        rows: usize,
        (inserts, reads): (usize, usize),
    ) {
        use std::sync::atomic::Ordering;
        let (addr, answered) = fake_server(refusal, Duration::from_millis(60)).await;
        let inserter = inserter_with_short_bounds(addr, format);
        if format == InsertFormat::RowBinary {
            inserter.forget_schema("default.t");
        }
        let mut batch = numbered(rows);
        batch.raw_payloads.clear();

        let deadline = Instant::now() + Duration::from_millis(50);
        let results = inserter
            .insert_batches_with_salvage(vec![batch], Some(deadline))
            .await;

        assert_eq!(answered.inserts.load(Ordering::SeqCst), inserts);
        // The JSONEachRow path reads no schema that is cached.
        assert_eq!(answered.reads.load(Ordering::SeqCst), reads);
        let held: usize = results.iter().map(|result| result.batch.rows.len()).sum();
        assert_eq!(held, rows);
        assert!(results.iter().all(|result| !result.is_settled()));
    }

    /// One row under a deadline is sent by itself from the start, so the server's
    /// refusal stands however late it comes.
    #[tokio::test]
    async fn a_refused_row_is_settled_by_one_insert_however_slow() {
        let refusal = Some("Code: 469. DB::Exception: Constraint violated");
        let (addr, answered) = fake_server(refusal, Duration::from_millis(60)).await;
        let inserter = inserter_with_short_bounds(addr, InsertFormat::JsonEachRow);
        let mut batch = numbered(1);
        batch.raw_payloads.clear();

        let deadline = Instant::now() + Duration::from_millis(50);
        let results = inserter
            .insert_batches_with_salvage(vec![batch], Some(deadline))
            .await;

        let inserts = answered.inserts.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(inserts, 1);
        assert!(results[0].is_settled(), "{:?}", results[0].disposition);
        assert_eq!(results[0].failed[0].code, Some(469));
    }

    /// A table that can't be read is not shown unchanged, so the row the encoder
    /// refused is held and never dead-lettered.
    #[tokio::test]
    async fn a_row_refused_against_an_unread_table_is_held() {
        let addr = server_that_never_answers().await;
        let inserter = inserter_with_short_bounds(addr, InsertFormat::RowBinary);
        let refused = DynamicError::EncodingError {
            code: None,
            column: String::new(),
            message: "a row over the cap".into(),
        };
        let verdict = inserter
            .dynamic_verdict(
                "default.t",
                &refused,
                Some(&DynamicSchema::from_columns("default.t", Vec::new())),
            )
            .await;
        assert!(matches!(
            verdict,
            DynamicVerdict::Return(crate::Error::ClickHouse(_))
        ));
    }

    #[tokio::test]
    async fn a_limit_of_no_inserts_at_once_still_inserts() {
        let addr = server_that_never_answers().await;
        let short = inserter_with_short_bounds(addr, InsertFormat::JsonEachRow);
        let query = crate::clickhouse::ClickHouseConfig {
            hosts: vec![addr.to_string()],
            request_timeout_ms: 300,
            ..Default::default()
        };
        let http_client = Arc::new(ClickHouseQueryClient::new(&query).unwrap());
        let config = InserterConfig {
            max_concurrent_inserts: 0,
            max_retries: 0,
            ..InserterConfig::default()
        };
        let inserter = Inserter::new(http_client, short.ch_client.clone(), config)
            .with_insert_format(InsertFormat::JsonEachRow)
            .with_timeouts(short.timeouts);
        let results = tokio::time::timeout(
            Duration::from_secs(10),
            inserter.insert_batches_with_salvage(vec![two_rows()], None),
        )
        .await
        .expect("the batch waited for a permit that never comes");
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn an_insert_the_server_never_answers_comes_back_to_be_held_within_its_bound() {
        for format in [InsertFormat::RowBinary, InsertFormat::JsonEachRow] {
            let inserter = inserter_with_short_bounds(server_that_never_answers().await, format);
            let mut batch = two_rows();
            batch.raw_payloads.clear();

            let started = std::time::Instant::now();
            let result =
                tokio::time::timeout(Duration::from_secs(10), inserter.insert_with_salvage(batch))
                    .await
                    .unwrap_or_else(|_| panic!("{format}: an unanswered insert ran past 10 s"));
            let elapsed = started.elapsed();

            assert!(
                !result.is_settled(),
                "{format}: an unanswered insert settled"
            );
            assert!(result.failed.is_empty(), "{format}: rows went to the DLQ");
            let BatchDisposition::Retry(reason) = &result.disposition else {
                panic!("{format}: expected a retry, got {:?}", result.disposition);
            };
            assert!(reason.contains("time"), "{format}: reason {reason}");
            let held = result.batch;
            assert_eq!(
                held.rows.len(),
                2,
                "{format}: rows missing from the held batch"
            );
            assert_eq!(
                held.offsets.iter().map(|o| o.offset).collect::<Vec<_>>(),
                vec![100, 101],
                "{format}: offsets missing from the held batch"
            );
            // One 300 ms attempt; retrying inside the cycle would take seconds.
            assert!(
                elapsed >= Duration::from_millis(250) && elapsed < Duration::from_secs(2),
                "{format}: the insert came back after {elapsed:?}, not after one 300 ms bound"
            );
        }
    }

    /// A batch of `count` rows at offsets 100 up, each with its number as its
    /// payload and its reservation.
    fn numbered(count: usize) -> FlushBatch {
        let numbers = 0..count;
        FlushBatch {
            table: "default.t".into(),
            rows: numbers
                .clone()
                .map(|n| row_map(serde_json::json!({ "n": n })))
                .collect(),
            offsets: numbers
                .clone()
                .map(|n| KafkaOffset::new("events", 0, 100 + n as i64))
                .collect(),
            raw_payloads: numbers.clone().map(|n| n.to_string().into()).collect(),
            reserved: numbers.map(|n| n as u64).collect(),
        }
    }

    /// Settled and held rows part ways with their own offsets, payloads and
    /// reservations, and a failed row still points at its own.
    #[test]
    fn held_rows_leave_a_batch_with_what_is_theirs() {
        let batch = numbered(6);
        let held = |rows: &[usize], disposition| HeldRows {
            rows: rows.to_vec(),
            disposition,
            table_missing: false,
        };
        let failed = [1, 5].map(|row| FailedRow::of(&batch, row, None, "refused".into()));
        let salvage = Salvage {
            inserted: 1,
            failed: failed.into(),
            held: vec![
                held(&[0, 4], BatchDisposition::Unfinished),
                held(&[2], BatchDisposition::Retry("reset".into())),
            ],
            answered: true,
        };

        let settled = salvage.into_result(batch);

        assert!(settled.is_settled() && settled.inserted == 1);
        for row in &settled.failed {
            let offset = row.offset.as_ref().expect("its offset").offset;
            assert_eq!(settled.batch.offsets[row.row_index].offset, offset);
            assert_eq!(
                settled.batch.raw_payloads[row.row_index],
                (offset - 100).to_string()
            );
        }
        let offsets = |batch: &FlushBatch| batch.offsets.iter().map(|o| o.offset).collect();
        let parted: Vec<Vec<i64>> = std::iter::once(&settled)
            .chain(&settled.rest)
            .map(|result| offsets(&result.batch))
            .collect();
        assert_eq!(parted, [vec![101, 103, 105], vec![100, 104], vec![102]]);
        assert_eq!(settled.batch.reserved_bytes(), 9);
        for held in &settled.rest {
            assert!(!held.is_settled() && held.reached_server());
            assert_eq!(held.batch.rows.len(), held.batch.offsets.len());
            assert!(held.batch.rows.iter().all(|row| !row.is_empty()));
        }
    }

    /// Offsets are empty on the gRPC path and payloads in `extracted_only`.
    #[test]
    fn rows_are_taken_from_a_batch_with_empty_companions() {
        let mut batch = numbered(3);
        batch.offsets.clear();
        batch.raw_payloads.clear();
        let taken = batch.take_rows(&[1, 2]);
        assert_eq!(taken.rows.len(), 2);
        assert!(taken.offsets.is_empty() && taken.raw_payloads.is_empty());
        assert_eq!(taken.reserved, [1, 2]);
    }

    #[tokio::test]
    async fn a_batch_reached_after_the_deadline_comes_back_whole_and_unsent() {
        let inserter =
            inserter_with_short_bounds(server_that_never_answers().await, InsertFormat::RowBinary);
        let results = inserter
            .insert_batches_with_salvage(vec![numbered(3)], Some(Instant::now()))
            .await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].disposition, BatchDisposition::Unfinished);
        assert_eq!(results[0].batch.rows.len(), 3);
        assert!(!results[0].reached_server());
    }

    /// A jittered delay lies within 20% of `step`.
    #[track_caller]
    fn assert_jittered(delay: Duration, step_ms: u64) {
        let (least, most) = (step_ms - step_ms / 5, step_ms + step_ms / 5);
        assert!(
            delay >= Duration::from_millis(least) && delay <= Duration::from_millis(most),
            "{delay:?} is outside the jittered step [{least}ms, {most}ms]"
        );
    }

    #[test]
    fn test_backoff_delay_geometric() {
        let config = InserterConfig {
            base_retry_delay_ms: 100,
            max_retry_delay_ms: 30_000,
            ..Default::default()
        };

        for (attempt, step_ms) in [(0, 100), (1, 200), (2, 400), (3, 800), (4, 1600), (5, 3200)] {
            assert_jittered(config.backoff_delay(attempt), step_ms);
        }
    }

    #[test]
    fn test_backoff_delay_capped() {
        let config = InserterConfig {
            base_retry_delay_ms: 100,
            max_retry_delay_ms: 1000,
            ..Default::default()
        };

        assert_jittered(config.backoff_delay(10), 1000);
        assert_jittered(config.backoff_delay(20), 1000);
    }

    #[test]
    fn two_retries_of_the_same_attempt_do_not_wait_in_lockstep() {
        // Loader pods retrying one recovering server must spread out.
        let delays: std::collections::BTreeSet<Duration> =
            (0..20).map(|_| calc_backoff(100, 3, 30_000)).collect();
        assert!(
            delays.len() > 1,
            "twenty retries of one attempt all waited {delays:?}"
        );
        for delay in delays {
            assert_jittered(delay, 800);
        }
    }

    // ========================================================================
    // JSONEachRow rows are shaped for their JSON columns (#139)
    // ========================================================================

    fn tags_json_column() -> Vec<ColumnDef> {
        vec![ColumnDef::new("_tags", "JSON")]
    }

    fn row_map(value: Value) -> Map<String, Value> {
        value
            .as_object()
            .expect("test row must be an object")
            .clone()
    }

    #[test]
    fn test_shape_row_wraps_an_ecs_tags_array() {
        let row = row_map(
            serde_json::json!({"message": "x", "_tags": ["preserve_original_event", "forwarded"]}),
        );

        let shaped = shape_row(&row, &tags_json_column()).expect("the array must be shaped");

        assert_eq!(
            shaped.get("_tags").unwrap(),
            &serde_json::json!({"list": ["preserve_original_event", "forwarded"]})
        );
        assert_eq!(shaped.get("message").unwrap(), "x", "the rest is untouched");
    }

    #[test]
    fn test_shape_row_does_not_clone_a_row_it_would_not_change() {
        let row = row_map(serde_json::json!({"message": "x", "_tags": {"env": "prod"}}));

        assert!(
            shape_row(&row, &tags_json_column()).is_none(),
            "an object needs no shaping, so the row must not be cloned"
        );
        assert!(
            shape_row(&row, &[]).is_none(),
            "a table with no shaped column must not be cloned either"
        );
    }

    #[test]
    fn test_shape_row_wraps_broken_object_text() {
        let row = row_map(serde_json::json!({"_tags": "{not json"}));

        let shaped = shape_row(&row, &tags_json_column()).expect("broken text must be shaped");

        assert_eq!(
            shaped.get("_tags").unwrap(),
            &serde_json::json!({"value": "{not json"}),
            "text that does not parse is stored as the string it is"
        );
    }

    #[test]
    fn test_shape_row_gives_a_point_and_a_single_array_value_their_column_forms() {
        let columns = vec![
            ColumnDef::new("source_geo_location", "Point"),
            ColumnDef::new("related_ip", "Array(IPv6)"),
        ];
        let row = row_map(serde_json::json!({
            "source_geo_location": {"lat": 41.12, "lon": -71.34},
            "related_ip": "10.0.0.1",
        }));

        let shaped = shape_row(&row, &columns).expect("both values need shaping");

        assert_eq!(
            shaped.get("source_geo_location").unwrap(),
            &serde_json::json!([-71.34, 41.12]),
            "a JSONEachRow Point reads [lon, lat]"
        );
        assert_eq!(
            shaped.get("related_ip").unwrap(),
            &serde_json::json!(["10.0.0.1"])
        );
    }

    #[test]
    fn test_shape_row_leaves_values_already_in_their_column_form() {
        let columns = vec![
            ColumnDef::new("p", "Point"),
            ColumnDef::new("ips", "Array(IPv6)"),
        ];
        let row = row_map(serde_json::json!({"p": [-71.34, 41.12], "ips": ["10.0.0.1"]}));

        assert!(shape_row(&row, &columns).is_none());
    }

    #[test]
    fn test_only_json_point_and_array_columns_are_shaped() {
        for (ty, shaped) in [
            ("JSON", true),
            ("Point", true),
            ("Array(String)", true),
            ("Ring", true),
            ("Map(String, JSON)", true),
            ("Map(String, Point)", true),
            ("Map(String, String)", false),
            ("String", false),
            ("Nullable(IPv6)", false),
        ] {
            assert_eq!(
                needs_shaping(&dfe_clickhouse::dynamic::ParsedType::parse(ty)),
                shaped,
                "{ty}"
            );
        }
    }

    #[test]
    fn test_write_row_with_json_splices_raw_payload() {
        // Extractor-path row: _json is NOT in the map, raw bytes are spliced in.
        let row = serde_json::json!({"severity": "high", "_org_id": "acme"});
        let row_map = row.as_object().unwrap();
        let raw = br#"{"severity":"high","extra":"ignored"}"#;

        let mut body = Vec::new();
        write_row_with_json(&mut body, row_map, raw).unwrap();

        let line = std::str::from_utf8(&body).unwrap();
        assert!(line.ends_with('\n'), "must end with newline");
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();

        // _json must be present and contain the raw payload
        assert_eq!(
            parsed.get("_json").unwrap(),
            &serde_json::json!({"severity":"high","extra":"ignored"})
        );
        // Original fields must still be present
        assert_eq!(parsed.get("severity").unwrap(), "high");
        assert_eq!(parsed.get("_org_id").unwrap(), "acme");
    }

    #[test]
    fn test_write_row_with_json_empty_row() {
        // Edge case: empty row map with only raw payload.
        let row_map = serde_json::Map::new();
        let raw = br#"{"event":"login"}"#;

        let mut body = Vec::new();
        write_row_with_json(&mut body, &row_map, raw).unwrap();

        let line = std::str::from_utf8(&body).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(
            parsed.get("_json").unwrap(),
            &serde_json::json!({"event":"login"})
        );
    }

    #[test]
    fn test_json_insert_mixed_batch_raw_payloads() {
        // Simulate a mixed batch: extractor-path rows (non-empty raw) and
        // transformer-path rows (empty raw). Verifies that empty raw entries
        // produce normal JSON serialisation (no _json splice).
        let extractor_row = serde_json::json!({"severity": "high"});
        let transformer_row = serde_json::json!({"severity": "low", "_json": "{}"});

        let rows = [
            extractor_row.as_object().unwrap().clone(),
            transformer_row.as_object().unwrap().clone(),
        ];
        let raw_payloads: [Bytes; 2] = [
            Bytes::from_static(br#"{"severity":"high","detail":"x"}"#),
            Bytes::from_static(b""), // empty = transformer path
        ];

        // Build NDJSON body the same way insert_rows_json does
        let mut body = Vec::new();
        for (row, raw) in rows.iter().zip(raw_payloads.iter()) {
            if raw.is_empty() {
                sonic_rs::to_writer(&mut body, row).unwrap();
                body.push(b'\n');
            } else {
                write_row_with_json(&mut body, row, raw).unwrap();
            }
        }

        let output = std::str::from_utf8(&body).unwrap();
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 2);

        // Line 0: extractor path — _json spliced from raw
        let line0: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert!(
            line0.get("_json").is_some(),
            "extractor row must have _json"
        );

        // Line 1: transformer path — _json already in map, no splice
        let line1: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(line1.get("_json").unwrap(), "{}");
        assert_eq!(line1.get("severity").unwrap(), "low");
    }

    // ============================================================
    // calc_backoff -- geometric growth, cap, jitter, overflow protection
    // ============================================================

    #[test]
    fn test_calc_backoff_attempt_zero() {
        assert_jittered(calc_backoff(100, 0, 30_000), 100);
    }

    #[test]
    fn test_calc_backoff_geometric_progression() {
        // Each attempt doubles the step: base * 2^attempt, then jitter.
        for (attempt, step_ms) in (0..8).zip([50, 100, 200, 400, 800, 1600, 3200, 6400]) {
            assert_jittered(calc_backoff(50, attempt, 60_000), step_ms);
        }
    }

    #[test]
    fn test_calc_backoff_capped_at_max() {
        // Once base * 2^attempt exceeds max_ms, the step stays at max_ms.
        assert_jittered(calc_backoff(100, 16, 500), 500);
        assert_jittered(calc_backoff(100, 20, 1000), 1000);
    }

    #[test]
    fn test_calc_backoff_attempt_clamped_to_16() {
        // scalo's schedule stops doubling after 16, so a huge attempt cannot overflow.
        assert_jittered(calc_backoff(100, 100, 10_000), 10_000);
        assert_jittered(calc_backoff(100, u32::MAX, 10_000), 10_000);
    }

    #[test]
    fn test_calc_backoff_huge_base_is_held_to_max() {
        assert_jittered(calc_backoff(u64::MAX, 16, 1000), 1000);
    }

    #[test]
    fn test_calc_backoff_zero_base() {
        // 0 * anything = 0, and so is its jitter -- valid but weird config
        assert_eq!(calc_backoff(0, 5, 30_000), Duration::ZERO);
    }

    #[test]
    fn test_calc_backoff_zero_max_clamps_to_zero() {
        // max=0 clamps every delay to 0
        assert_eq!(calc_backoff(100, 5, 0), Duration::ZERO);
    }

    #[test]
    fn test_calc_backoff_max_less_than_base() {
        // Unusual: max < base. The first step is already max.
        assert_jittered(calc_backoff(1000, 0, 100), 100);
    }

    // ============================================================
    // InserterConfig — defaults and boundary backoffs
    // ============================================================

    #[test]
    fn test_inserter_config_default_full_values() {
        let config = InserterConfig::default();
        assert_eq!(config.max_retries, 5);
        assert_eq!(config.base_retry_delay_ms, 100);
        assert_eq!(config.max_retry_delay_ms, 30_000);
        assert_eq!(config.max_salvage_depth, 20);
        assert_eq!(config.max_concurrent_inserts, 8);
    }

    #[test]
    fn test_inserter_config_backoff_at_default_max_retries() {
        let config = InserterConfig::default();
        // With defaults, the step at max_retries (5) is 100 * 2^5 = 3200ms
        assert_jittered(config.backoff_delay(5), 3200);
    }

    #[test]
    fn test_inserter_config_backoff_eventually_caps() {
        let config = InserterConfig::default();
        // 100 * 2^9 = 51200 > 30000, cap applies
        assert_jittered(config.backoff_delay(9), 30_000);
        assert_jittered(config.backoff_delay(100), 30_000);
    }

    // ============================================================
    // FailedRow — construction with optional offset
    // ============================================================

    #[test]
    fn test_failed_row_with_offset() {
        let offset = KafkaOffset {
            topic: Arc::from("events"),
            partition: 3,
            offset: 12345,
            token: None,
        };
        let row = FailedRow {
            row_index: 7,
            offset: Some(offset.clone()),
            code: None,
            reason: "Type mismatch".to_string(),
            row_json: None,
        };
        assert_eq!(row.row_index, 7);
        assert!(row.offset.is_some());
        let ko = row.offset.unwrap();
        assert_eq!(&*ko.topic, "events");
        assert_eq!(ko.partition, 3);
        assert_eq!(ko.offset, 12345);
    }

    #[test]
    fn test_failed_row_no_offset() {
        let row = FailedRow {
            row_index: 0,
            offset: None,
            code: None,
            reason: "No offset (manual insert path)".to_string(),
            row_json: None,
        };
        assert!(row.offset.is_none());
    }

    #[test]
    fn a_row_with_no_raw_payload_carries_its_own_bytes() {
        // raw_only, extracted_only and legacy_flatten all leave
        // raw_payloads[i] empty. Without the fallback the DLQ entry is empty
        // and the offset commits over the top of it.
        let mut row = Map::new();
        row.insert("_raw".to_string(), Value::String("{\"a\":1}".to_string()));
        let empty: Bytes = Bytes::new();

        let bytes = rejected_row_bytes(Some(&empty), Some(&row)).expect("row must be serialised");
        let back: Value = serde_json::from_slice(&bytes).expect("valid JSON");
        assert_eq!(back["_raw"], "{\"a\":1}");
    }

    #[test]
    fn a_row_that_still_has_its_raw_payload_is_not_re_serialised() {
        let mut row = Map::new();
        row.insert("n".to_string(), Value::from(1));
        let raw: Bytes = Bytes::from_static(b"{\"n\":1}");
        assert_eq!(rejected_row_bytes(Some(&raw), Some(&row)), None);
    }

    #[test]
    fn only_a_data_error_is_worth_splitting() {
        // Splitting a transient failure issues ~2N inserts into a sink that is
        // already struggling, and isolates nothing.
        assert!(is_salvageable(&crate::Error::ClickHousePermanent(
            "code 117".into()
        )));
        assert!(!is_salvageable(&crate::Error::ClickHouse(
            "connection reset by peer".into()
        )));
        assert!(!is_salvageable(&crate::Error::Buffer("closed".into())));
    }

    #[test]
    fn test_failed_row_unicode_reason() {
        let row = FailedRow {
            row_index: 1,
            offset: None,
            code: None,
            reason: "Erreur: données invalides 世界 🚫".to_string(),
            row_json: None,
        };
        assert!(row.reason.contains("世界"));
        assert!(row.reason.contains("🚫"));
    }

    // ============================================================
    // InsertFormat — serde round-trip and variant coverage
    // ============================================================

    #[test]
    fn test_insert_format_default_is_row_binary() {
        assert_eq!(InsertFormat::default(), InsertFormat::RowBinary);
    }

    #[test]
    fn test_insert_format_serde_roundtrip_rowbinary() {
        let fmt = InsertFormat::RowBinary;
        let s = serde_json::to_string(&fmt).unwrap();
        assert_eq!(s, "\"rowbinary\"");
        let back: InsertFormat = serde_json::from_str(&s).unwrap();
        assert_eq!(back, fmt);
    }

    #[test]
    fn test_insert_format_serde_roundtrip_jsoneachrow() {
        let fmt = InsertFormat::JsonEachRow;
        let s = serde_json::to_string(&fmt).unwrap();
        assert_eq!(s, "\"jsoneachrow\"");
        let back: InsertFormat = serde_json::from_str(&s).unwrap();
        assert_eq!(back, fmt);
    }

    #[test]
    fn test_insert_format_serde_aliases() {
        // Aliases from the config — verified via actual YAML/JSON input
        let cases = [
            ("\"rowbinary\"", InsertFormat::RowBinary),
            ("\"row_binary\"", InsertFormat::RowBinary),
            ("\"binary\"", InsertFormat::RowBinary),
            ("\"jsoneachrow\"", InsertFormat::JsonEachRow),
            ("\"json\"", InsertFormat::JsonEachRow),
            ("\"json_each_row\"", InsertFormat::JsonEachRow),
        ];
        for (input, expected) in cases {
            let parsed: InsertFormat = serde_json::from_str(input).unwrap();
            assert_eq!(parsed, expected, "alias {input} should map to {expected:?}");
        }
    }

    #[test]
    fn test_insert_format_invalid_variant_fails() {
        // Unknown variants must error — prevents silent typos in config
        let result: std::result::Result<InsertFormat, _> = serde_json::from_str("\"arrow\"");
        assert!(result.is_err());
        // `native` is a protocol spelling, and the protocol key rejects it too.
        let result: std::result::Result<InsertFormat, _> = serde_json::from_str("\"native\"");
        assert!(result.is_err());
        let result: std::result::Result<InsertFormat, _> = serde_json::from_str("42");
        assert!(result.is_err());
    }

    // ============================================================
    // write_row_with_json — splice behaviour for complex inputs
    // ============================================================

    #[test]
    fn test_write_row_with_json_contains_escapes() {
        // Row with escaped characters: JSON must round-trip correctly after splice.
        let mut row = serde_json::Map::new();
        row.insert(
            "message".to_string(),
            serde_json::Value::String("line1\nline2\t\"quoted\"".to_string()),
        );
        row.insert(
            "path".to_string(),
            serde_json::Value::String("C:\\Users\\test".to_string()),
        );
        let raw = br#"{"raw_key":"raw \"value\""}"#;

        let mut body = Vec::new();
        write_row_with_json(&mut body, &row, raw).unwrap();
        let line = std::str::from_utf8(&body).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();

        assert_eq!(parsed.get("message").unwrap(), "line1\nline2\t\"quoted\"");
        assert_eq!(parsed.get("path").unwrap(), "C:\\Users\\test");
        assert!(parsed.get("_json").is_some());
        assert_eq!(
            parsed.get("_json").unwrap().get("raw_key").unwrap(),
            "raw \"value\""
        );
    }

    #[test]
    fn test_write_row_with_json_unicode_content() {
        // Unicode keys/values — UTF-8 should pass through unchanged.
        let mut row = serde_json::Map::new();
        row.insert(
            "ユーザー".to_string(),
            serde_json::Value::String("日本語".to_string()),
        );
        row.insert(
            "emoji".to_string(),
            serde_json::Value::String("🔥🚀".to_string()),
        );
        let raw = "{\"地域\":\"東京\",\"status\":\"✅\"}".as_bytes();

        let mut body = Vec::new();
        write_row_with_json(&mut body, &row, raw).unwrap();
        let line = std::str::from_utf8(&body).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();

        assert_eq!(parsed.get("ユーザー").unwrap(), "日本語");
        assert_eq!(parsed.get("emoji").unwrap(), "🔥🚀");
        assert_eq!(parsed.get("_json").unwrap().get("地域").unwrap(), "東京");
    }

    #[test]
    fn test_write_row_with_json_nested_structure() {
        // Deeply nested Map values — splice must still produce valid JSON.
        let row_val = serde_json::json!({
            "level1": {
                "level2": {
                    "level3": {
                        "deep": [1, 2, [3, [4, 5]]]
                    }
                }
            },
            "arr": [null, true, false, 3.14, "string"]
        });
        let row = row_val.as_object().unwrap();
        let raw = br#"{"outer":{"inner":42}}"#;

        let mut body = Vec::new();
        write_row_with_json(&mut body, row, raw).unwrap();
        let line = std::str::from_utf8(&body).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();

        assert_eq!(
            parsed["level1"]["level2"]["level3"]["deep"][2][1][1],
            serde_json::json!(5)
        );
        assert_eq!(parsed["arr"][3], serde_json::json!(3.14));
        assert_eq!(parsed["_json"]["outer"]["inner"], serde_json::json!(42));
    }

    #[test]
    fn test_write_row_with_json_large_map() {
        // Large map: 1000 keys. Splice must handle large allocations correctly.
        let mut row = serde_json::Map::new();
        for i in 0..1000 {
            row.insert(format!("key_{i}"), serde_json::Value::from(i));
        }
        let raw = br#"{"summary":"lots"}"#;

        let mut body = Vec::new();
        write_row_with_json(&mut body, &row, raw).unwrap();

        let line = std::str::from_utf8(&body).unwrap();
        assert!(line.ends_with('\n'));
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(parsed.as_object().unwrap().len(), 1001); // 1000 + _json
        assert_eq!(parsed.get("key_500").unwrap(), 500);
        assert_eq!(parsed.get("_json").unwrap().get("summary").unwrap(), "lots");
    }

    #[test]
    fn test_write_row_with_json_raw_is_array() {
        // The raw payload can be any valid JSON value, including arrays or scalars.
        // This is a fuzz-style input: verify splicing doesn't break on non-object raw.
        let mut row = serde_json::Map::new();
        row.insert("id".to_string(), serde_json::Value::from(1));
        let raw = b"[1,2,3]";

        let mut body = Vec::new();
        write_row_with_json(&mut body, &row, raw).unwrap();
        let line = std::str::from_utf8(&body).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();

        // _json is the literal raw bytes parsed as JSON — here an array.
        assert!(parsed.get("_json").unwrap().is_array());
        assert_eq!(parsed["_json"][0], serde_json::json!(1));
    }

    #[test]
    fn test_write_row_with_json_empty_raw_produces_invalid_json() {
        // Edge case: empty raw bytes. The splice produces {"_json":} which is NOT
        // valid JSON — callers must filter empty raw (insert_rows_json does this).
        // We verify the observable byte output matches the documented behaviour.
        let row = serde_json::Map::new();
        let raw: &[u8] = b"";

        let mut body = Vec::new();
        write_row_with_json(&mut body, &row, raw).unwrap();
        let line = std::str::from_utf8(&body).unwrap();
        // Empty map path: {"_json": + empty raw + } = {"_json":}
        assert_eq!(line.trim_end(), r#"{"_json":}"#);
        // This is INTENTIONALLY invalid — confirms caller must filter empty raw.
        assert!(serde_json::from_str::<serde_json::Value>(line.trim()).is_err());
    }

    #[test]
    fn test_write_row_with_json_appends_newline() {
        // NDJSON format requires trailing newline — check both paths (empty + non-empty map).
        let empty_row = serde_json::Map::new();
        let raw = br#"{"k":1}"#;
        let mut body1 = Vec::new();
        write_row_with_json(&mut body1, &empty_row, raw).unwrap();
        assert_eq!(body1.last(), Some(&b'\n'));

        let mut nonempty_row = serde_json::Map::new();
        nonempty_row.insert("x".to_string(), serde_json::Value::from(1));
        let mut body2 = Vec::new();
        write_row_with_json(&mut body2, &nonempty_row, raw).unwrap();
        assert_eq!(body2.last(), Some(&b'\n'));
    }

    #[test]
    fn test_write_row_with_json_null_and_bool_values() {
        // Row with null, true, false — common for timestamps/flags.
        let row_val = serde_json::json!({
            "deleted_at": null,
            "active": true,
            "hidden": false,
            "count": 0
        });
        let row = row_val.as_object().unwrap();
        let raw = br#"{"note":"ok"}"#;

        let mut body = Vec::new();
        write_row_with_json(&mut body, row, raw).unwrap();
        let parsed: serde_json::Value =
            serde_json::from_str(std::str::from_utf8(&body).unwrap().trim()).unwrap();

        assert!(parsed.get("deleted_at").unwrap().is_null());
        assert_eq!(parsed.get("active").unwrap(), true);
        assert_eq!(parsed.get("hidden").unwrap(), false);
        assert_eq!(parsed.get("count").unwrap(), 0);
    }

    #[test]
    fn test_write_row_with_json_splice_position_correct() {
        // Whitebox check: the last byte before newline should be '}',
        // and the splice should not leave the body malformed (e.g. trailing comma).
        let row_val = serde_json::json!({"a": 1});
        let row = row_val.as_object().unwrap();
        let raw = br#"{"b":2}"#;

        let mut body = Vec::new();
        write_row_with_json(&mut body, row, raw).unwrap();

        // Last byte is newline, second-to-last is '}' (the final brace of the object).
        assert_eq!(body[body.len() - 1], b'\n');
        assert_eq!(body[body.len() - 2], b'}');
    }
}
