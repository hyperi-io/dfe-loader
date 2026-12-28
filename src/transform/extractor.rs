// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Schema-guided SIMD field extractor for the `json_primary` pipeline mode.
//!
//! Parses the raw payload **once** with `sonic_rs::from_slice`, then performs
//! O(1) hash lookups for each schema column. A missing column costs one lookup
//! here, where `get_from_slice` per column rescans the whole document.
//!
//! ## What this does NOT do
//!
//! - No flattening: a dotted source path is walked in place, never materialised
//! - No `_json` injection: that is spliced zero-copy at serialisation time
//! - No coercion: the `RowBinary` encoder reshapes values at insert
//!
//! ## Column handling
//!
//! | Column | Behaviour |
//! |---|---|
//! | `_uuid`, `_timestamp_load` | Skipped: ClickHouse DEFAULT generates these |
//! | `_json` | Skipped: zero-copy splice at serialisation time, unless a `@source` directive names the field it reads, `{}` when that field is absent |
//! | `_org_id` | `routing.org_id_field` alone, never a directive. Absent, null or empty is `routing.default_org_id` |
//! | `_source` | A null or empty value reads as absent, so the column's fallback applies |
//! | `_timestamp_received` | The first hop's `_timestamp_received` stamp, then the directive's fields, then current UTC time |
//! | `DateTime`/`DateTime64` | A zoned value moved to UTC text, every fraction digit kept |
//! | `@skip` directive | Excluded from insert |
//! | `@source:host.name` | Dotted path descends the parsed payload |
//! | `@renamed:first(a/b/c)` | First-match source field lookup |
//! | `@default:value` | Applied when all source fields are absent |
//! | `@source:field \| now()` | Fallback resolved to the ingest timestamp |
//! | `@source:field \| topic_name` | Fallback resolved to the source the message topic names |
//!
//! ## Source fields more than one column reads
//!
//! A column takes its source field by moving it out of the parsed payload, so
//! a field two columns read would reach only the first of them. The per-table
//! plan counts every column's source paths once and copies the shared ones, so
//! `_timestamp` and a meta `timestamp` column both fill from one input field.

use std::sync::Arc;

use jiff::Timestamp;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::{Map, Value};
use tracing::{debug, warn};

use crate::datetime::{self, utc_text};

use crate::clickhouse::TableSchema;
use crate::column_meta::{ColumnDirectives, ColumnMetaCache, TOPIC_NAME_MARKER};
use crate::config::{MetadataConfig, RoutingConfig, TimestampDqConfig};
use crate::metrics::names;
use crate::transform::timestamp::{TimestampResult, TimestampValidator};

/// The reason a payload that parsed promoted nothing.
pub const NO_COLUMN_MATCHED: &str = "no schema column matched the payload";

/// The outcome of one header pass.
///
/// `empty_reason` is `Some` exactly when no column was promoted, so the caller
/// that rejects the message logs why without re-deriving it.
pub struct HeaderExtraction {
    /// Promoted columns, keyed by destination column name, then the stage inputs.
    pub fields: Map<String, Value>,
    /// Why nothing was promoted.
    pub empty_reason: Option<&'static str>,
    /// The fields taken only for a later stage, which no column holds. The
    /// caller removes them once those stages have run.
    pub stage_inputs: Vec<String>,
    /// The payload's top-level fields that land nowhere: no column took them
    /// and the table has no `_json` column. DFE's own `_` fields are left out.
    pub unstored: Vec<String>,
    /// Whether a directive filled `_json`, which then takes no payload splice.
    pub sourced_json: bool,
}

impl HeaderExtraction {
    fn empty(reason: &'static str) -> Self {
        Self {
            fields: Map::new(),
            empty_reason: Some(reason),
            stage_inputs: Vec::new(),
            unstored: Vec::new(),
            sourced_json: false,
        }
    }
}

/// The source paths one column reads, in the order the extractor tries them.
///
/// Both the extraction loop and the table plan resolve a column through
/// `sources_for`, so a column cannot be counted as claiming one path and then
/// read from another.
pub(super) enum Sources<'a> {
    /// The column takes no value from the payload.
    None,
    /// Try each path in order, and the first one present wins.
    List(&'a [String]),
    /// Try the first path, then the second when there is one.
    Pair(&'a str, Option<&'a str>),
    /// Try each compiled-in path, then each listed path the compiled-in ones
    /// do not already name.
    FixedThen(&'static [&'static str], &'a [String]),
}

impl<'a> Sources<'a> {
    /// Visit each source path in order, stopping at the first `f` accepts.
    #[inline]
    pub(super) fn try_each(&self, mut f: impl FnMut(&'a str) -> bool) -> bool {
        match *self {
            Sources::None => false,
            Sources::List(paths) => paths.iter().any(|path| f(path.as_str())),
            Sources::Pair(first, second) => f(first) || second.is_some_and(f),
            Sources::FixedThen(fixed, listed) => {
                fixed.iter().any(|path| f(path))
                    || listed
                        .iter()
                        .filter(|path| !fixed.contains(&path.as_str()))
                        .any(|path| f(path.as_str()))
            }
        }
    }
}

/// The receive stamp DFE's first hop writes, read ahead of any directive so a
/// column whose header predates it still records when DFE received the event.
static RECEIVED_STAMPS: &[&str] = &["_timestamp_received"];

/// The paths a header column reads when its table carries no directive for it.
///
/// `_timestamp_received` reads the first hop's stamp, and any other `_foo`
/// reads `foo`, then `_foo`. The legacy transformer reads the event time and
/// the receive stamp through this, so both paths agree on an undirected table.
pub(super) fn undirected_sources(name: &str) -> Sources<'_> {
    match name {
        "_timestamp_received" => Sources::FixedThen(RECEIVED_STAMPS, &[]),
        _ if name.starts_with('_') => Sources::Pair(&name[1..], Some(name)),
        _ => Sources::Pair(name, None),
    }
}

/// The extraction plans at one instant.
pub struct PlanSnapshot {
    ddl_version: u64,
    plans: Arc<FxHashMap<String, Arc<TablePlan>>>,
}

/// `table`'s plan in `plans`, where it still describes `schema` and the directives.
fn current_plan<'a>(
    plans: &'a FxHashMap<String, Arc<TablePlan>>,
    table: &str,
    schema: &TableSchema,
    ddl_version: u64,
) -> Option<&'a Arc<TablePlan>> {
    plans
        .get(table)
        .filter(|plan| plan.is_current(schema, ddl_version))
}

/// Per-table extraction state derived from the schema and its directives.
///
/// Built on the first row of a table and reused by every row after it, so
/// resolving the shared source fields never reaches the per-row path.
struct TablePlan {
    /// Column names the plan was built from.
    columns: Box<[String]>,
    /// DDL generation the plan was built from.
    ddl_version: u64,
    /// Each column's directives, in the schema's column order.
    directives: Box<[ColumnDirectives]>,
    /// Whether `ClickHouse` generates each column, in the same order.
    generated: Box<[bool]>,
    /// The columns a row fills whatever its record holds.
    filled: usize,
    /// Source paths more than one column of this table reads.
    contended: FxHashSet<Box<str>>,
    /// Whether the table has a `_json` column to keep the whole payload in.
    stores_payload: bool,
    /// Whether a directive fills the table's `_json` column from one field.
    sources_json: bool,
}

impl TablePlan {
    /// Whether the plan still describes this schema and directive generation.
    ///
    /// An ALTER that adds, drops or renames a column changes the name list, and
    /// a changed COMMENT bumps the DDL generation. Either rebuilds the plan
    /// rather than leaving a new collision undetected. A column that starts or
    /// stops being generated shows in neither, so
    /// [`forget_regenerated`](HeaderExtractor::forget_regenerated) drops the plan.
    fn is_current(&self, schema: &TableSchema, ddl_version: u64) -> bool {
        self.ddl_version == ddl_version
            && self.columns.len() == schema.columns.len()
            && self
                .columns
                .iter()
                .zip(&schema.columns)
                .all(|(name, col)| *name == col.name)
    }
}

/// Schema-guided SIMD field extractor.
///
/// Created once from config at startup. The only mutable state is the per-table
/// plan cache, behind an `RwLock` -- safe to share across tasks.
pub struct HeaderExtractor {
    /// Field name in source data to extract for `_org_id` (RLS column).
    org_id_field: String,
    /// Tenant written when `org_id_field` is absent, null or empty.
    default_org_id: String,
    /// Field names to check for `_source` value (first match wins).
    source_fields: Vec<String>,
    /// Whether to extract `_source`.
    capture_source: bool,
    /// Whether the common header (all `_`-prefixed columns) is enabled.
    metadata_enabled: bool,
    /// The bounds `_timestamp` is held to, `None` when `timestamp_dq` is off.
    timestamp_dq: Option<TimestampValidator>,
    /// The tags column, and the fields it reads (first match wins).
    tags_output: String,
    tags_fields: Vec<String>,
    /// Whether the tags column is left empty.
    drop_tags: bool,
    /// The raw-line column, and the fields it reads when `capture_raw` is on:
    /// the record's own raw field, then `raw_source_fields`.
    raw_output: String,
    raw_sources: Option<Vec<String>>,
    /// Per-table plans, built on first use and rebuilt when the table changes.
    plans: RwLock<Arc<FxHashMap<String, Arc<TablePlan>>>>,
}

impl HeaderExtractor {
    /// Create from config.
    pub fn new(
        metadata: &MetadataConfig,
        routing: &RoutingConfig,
        timestamp_dq: &TimestampDqConfig,
    ) -> Self {
        let raw_sources = metadata.capture_raw.then(|| {
            let own = &metadata.raw_output;
            let mut sources = vec![
                own.strip_prefix('_').unwrap_or(own).to_string(),
                own.clone(),
            ];
            sources.dedup();
            for field in &metadata.raw_source_fields {
                if !sources.contains(field) {
                    sources.push(field.clone());
                }
            }
            sources
        });
        Self {
            org_id_field: routing
                .org_id_field
                .clone()
                .unwrap_or_else(|| "_org_id".to_string()),
            default_org_id: routing.default_org_id.clone(),
            source_fields: metadata.source_fields.clone(),
            capture_source: metadata.capture_source,
            metadata_enabled: metadata.enabled,
            timestamp_dq: timestamp_dq
                .enabled
                .then(|| TimestampValidator::new(timestamp_dq)),
            tags_output: metadata.tags_output.clone(),
            tags_fields: metadata.tags_fields.clone(),
            drop_tags: metadata.drop_tags,
            raw_output: metadata.raw_output.clone(),
            raw_sources,
            plans: RwLock::default(),
        }
    }

    /// Resolve the source paths a column reads.
    ///
    /// Mirrors the branch order of `extract()`: the columns `ClickHouse`
    /// generates, then `_org_id` and `_timestamp_received`, then `@skip`, then
    /// `@source`/`@renamed`, then the column-name rules. `_timestamp` takes the
    /// same path as any column, so its directive alone names the fields it reads.
    fn sources_for<'a>(&'a self, name: &'a str, renamed: &'a [String], skip: bool) -> Sources<'a> {
        if matches!(name, "_uuid" | "_timestamp_load") {
            return Sources::None;
        }
        // `_json` holds the whole payload unless a directive names the field it reads.
        if name == "_json" {
            return if skip || renamed.is_empty() {
                Sources::None
            } else {
                Sources::List(renamed)
            };
        }
        // The tenant comes from `org_id_field` alone, so no directive can point it at a sender field.
        if name == "_org_id" {
            return Sources::Pair(&self.org_id_field, None);
        }
        // _timestamp_received reads the edge stamp ahead of its directive.
        if name == "_timestamp_received" {
            return Sources::FixedThen(RECEIVED_STAMPS, renamed);
        }
        if skip || self.drops(name) {
            return Sources::None;
        }
        if !renamed.is_empty() {
            return Sources::List(renamed);
        }
        if self.metadata_enabled {
            if name == self.tags_output && !self.tags_fields.is_empty() {
                return Sources::List(&self.tags_fields);
            }
            if name == self.raw_output
                && let Some(sources) = &self.raw_sources
            {
                return Sources::List(sources);
            }
        }
        match name {
            "_source" if self.capture_source && self.metadata_enabled => {
                Sources::List(&self.source_fields)
            }
            _ => undirected_sources(name),
        }
    }

    /// Whether `drop_tags` leaves this column empty.
    fn drops(&self, name: &str) -> bool {
        self.metadata_enabled && self.drop_tags && name == self.tags_output
    }

    /// `_timestamp` held to `timestamp_dq`: an instant inside the bounds lands
    /// as UTC text, anything else as the ingest time.
    fn checked_timestamp(
        &self,
        validator: &TimestampValidator,
        value: &Value,
        now: &Timestamp,
    ) -> String {
        // Whether the value named an instant, so a rejection is the bounds' and not the text's.
        let (result, named_instant) = match value {
            Value::String(text) => match datetime::parse(text).ok().and_then(instant_time) {
                Some(dt) => (validator.check_bounds_with_now(dt, *now), true),
                None => (validator.validate_with_now(text, *now), false),
            },
            Value::Number(n) => match datetime::epoch_instant(n) {
                Some(dt) => (validator.check_bounds_with_now(dt, *now), true),
                None => (
                    TimestampResult::Invalid(format!("Invalid epoch: {n}")),
                    false,
                ),
            },
            _ => (
                TimestampResult::Invalid("Timestamp must be string or number".into()),
                false,
            ),
        };
        match result {
            TimestampResult::Valid(dt) | TimestampResult::Corrected(dt, _) => utc_text(&dt),
            TimestampResult::Invalid(reason) => {
                debug!(reason = %reason, "_timestamp replaced with the ingest time");
                count_timestamp_replaced(
                    if named_instant {
                        OUT_OF_BOUNDS
                    } else {
                        UNPARSEABLE
                    },
                    "_timestamp",
                );
                utc_text(now)
            }
        }
    }

    /// `_timestamp` with `timestamp_dq` off: a value the insert cannot read
    /// lands as the ingest time, every other value as it came.
    fn unchecked_timestamp(map: &mut Map<String, Value>, name: &str, now: &Timestamp) {
        if map.get(name).is_some_and(is_readable_datetime) {
            normalise_datetime(map, name);
        } else if let Some(value) = map.get_mut(name) {
            count_timestamp_replaced(UNPARSEABLE, name);
            *value = Value::String(utc_text(now));
        }
    }

    /// A date-time column other than `_timestamp`: a value the insert cannot
    /// read is left out, so the column's own NULL or DEFAULT applies, and every
    /// other value is normalised as it came.
    fn keep_readable_datetime(map: &mut Map<String, Value>, name: &str) {
        if map.get(name).is_some_and(is_readable_datetime) {
            normalise_datetime(map, name);
        } else if map.remove(name).is_some() {
            count_timestamp_replaced(UNPARSEABLE, name);
        }
    }

    /// Get this table's plan, rebuilding it when the table changed under it.
    fn plan_for(
        &self,
        table: &str,
        schema: &TableSchema,
        col_meta: &ColumnMetaCache,
    ) -> Arc<TablePlan> {
        let ddl_version = col_meta.ddl_version();
        if let Some(plan) = current_plan(&self.plans.read(), table, schema, ddl_version) {
            return Arc::clone(plan);
        }
        let plan = Arc::new(self.build_plan(table, schema, col_meta, ddl_version));
        Arc::make_mut(&mut self.plans.write()).insert(table.to_string(), Arc::clone(&plan));
        plan
    }

    /// Drop `table`'s plan where `schema`, read again, generates other columns
    /// than the plan was built for.
    pub fn forget_regenerated(&self, table: &str, schema: &TableSchema) {
        let mut plans = self.plans.write();
        let changed = plans.get(table).is_some_and(|plan| {
            !schema
                .columns
                .iter()
                .map(is_generated)
                .eq(plan.generated.iter().copied())
        });
        if changed {
            Arc::make_mut(&mut plans).remove(table);
        }
    }

    /// The plans built so far, for one batch to read without a lock a record.
    #[must_use]
    pub fn plans(&self, col_meta: &ColumnMetaCache) -> PlanSnapshot {
        PlanSnapshot {
            ddl_version: col_meta.ddl_version(),
            plans: Arc::clone(&self.plans.read()),
        }
    }

    /// Find the source paths more than one column of this table reads.
    ///
    /// A `first(a/b/c)` column claims every path in its list because which one
    /// it takes is a property of the row, so a path any two columns could reach
    /// is counted as shared.
    fn build_plan(
        &self,
        table: &str,
        schema: &TableSchema,
        col_meta: &ColumnMetaCache,
        ddl_version: u64,
    ) -> TablePlan {
        let mut claims: FxHashMap<Box<str>, u32> = FxHashMap::default();
        let mut sources_json = false;
        let directives: Box<[ColumnDirectives]> = schema
            .columns
            .iter()
            .map(|col| col_meta.get(table, &col.name))
            .collect();
        for (col, directives) in schema.columns.iter().zip(&directives) {
            if is_generated(col) {
                continue;
            }
            let sources = self.sources_for(&col.name, &directives.renamed, directives.skip);
            if col.name == "_json" {
                sources_json = !matches!(sources, Sources::None);
            }
            sources.try_each(|path| {
                if let Some(count) = claims.get_mut(path) {
                    *count += 1;
                } else {
                    claims.insert(Box::from(path), 1);
                }
                false
            });
        }

        let contended: FxHashSet<Box<str>> = claims
            .into_iter()
            .filter_map(|(path, count)| (count > 1).then_some(path))
            .collect();
        if !contended.is_empty() {
            debug!(
                table = %table,
                paths = contended.len(),
                "Source fields read by more than one column are copied, not moved"
            );
        }

        // Counted high where a directive skips the column: a spare slot, not a missing one.
        let filled = schema
            .columns
            .iter()
            .zip(&directives)
            .filter(|(col, directives)| {
                matches!(
                    col.name.as_str(),
                    "_org_id" | "_timestamp" | "_timestamp_received"
                ) || directives.default.is_some()
                    || (sources_json && col.name == "_json")
            })
            .count();

        TablePlan {
            columns: schema.columns.iter().map(|col| col.name.clone()).collect(),
            ddl_version,
            directives,
            generated: schema.columns.iter().map(is_generated).collect(),
            filled,
            contended,
            stores_payload: !sources_json && schema.columns.iter().any(|col| col.name == "_json"),
            sources_json,
        }
    }

    /// Extract promoted fields from raw JSON bytes using schema column guidance.
    ///
    /// Parses the payload once with `sonic_rs::from_slice`, then performs O(1)
    /// hash lookups per schema column. Returns only promoted fields: `_json` is
    /// NOT included (spliced zero-copy at serialisation time).
    ///
    /// Column directives are read from `col_meta` with full config cascade:
    /// per-table config > global config > DDL `@directive` annotations.
    ///
    /// A pass that promotes nothing carries the reason back to the caller. The
    /// caller owns the rejection, so it owns the log and the counter (#145).
    ///
    /// `topic_source` is the source this message's topic names, which the
    /// `topic_name` fallback resolves to. `None` or an empty label leaves that
    /// fallback unresolved and the column absent.
    pub fn extract(
        &self,
        raw: &[u8],
        table: &str,
        schema: &TableSchema,
        col_meta: &ColumnMetaCache,
        topic_source: Option<&str>,
    ) -> HeaderExtraction {
        match sonic_rs::from_slice::<Value>(raw) {
            Ok(value) => self.extract_value(
                value,
                table,
                schema,
                col_meta,
                &self.plans(col_meta),
                topic_source,
                std::iter::empty(),
            ),
            Err(e) => {
                debug!(table = %table, error = %e, "Payload parse failed, skipping extraction");
                HeaderExtraction::empty("payload did not parse")
            }
        }
    }

    /// [`extract`](Self::extract) over a payload already parsed, which it
    /// takes apart rather than copies.
    ///
    /// `stage_inputs` names fields a later stage reads (a field mapping's
    /// sources, the enrichment IP fields). One no column took is carried in
    /// the fields under its own name, and listed in `stage_inputs`.
    pub fn extract_value<'s>(
        &self,
        value: Value,
        table: &str,
        schema: &TableSchema,
        col_meta: &ColumnMetaCache,
        plans: &PlanSnapshot,
        topic_source: Option<&str>,
        stage_inputs: impl IntoIterator<Item = &'s str>,
    ) -> HeaderExtraction {
        // Ingest time is stamped to the millisecond.
        let now = datetime::ingest_now();
        // A table the snapshot lacks, or that changed since, takes the lock.
        let rebuilt;
        let snapshot = current_plan(&plans.plans, table, schema, plans.ddl_version);
        let plan: &TablePlan = if let Some(plan) = snapshot {
            plan
        } else {
            rebuilt = self.plan_for(table, schema, col_meta);
            &rebuilt
        };
        let contended = &plan.contended;

        // Every column lookup is a hash operation on this map. Each take_path
        // call moves the value out of `parsed` into the output map, with no
        // Value::clone() except for the source fields `plan.contended` names,
        // which more than one column reads. A payload that is not an object
        // names the reason, and the caller rejects it (#144).
        let Value::Object(mut parsed) = value else {
            return HeaderExtraction::empty("payload is not a JSON object");
        };
        // Sized by what this record can fill, since the row is held until its insert.
        let mut map = Map::with_capacity(schema.columns.len().min(parsed.len() + plan.filled));

        for (col, directives) in schema.columns.iter().zip(&plan.directives) {
            let name = &col.name;

            // ClickHouse generates these, so source data never fills them.
            if matches!(name.as_str(), "_uuid" | "_timestamp_load") || is_generated(col) {
                continue;
            }

            // _json: the payload is spliced in later, unless a directive names its field.
            if name == "_json" {
                if plan.sources_json {
                    let found = self
                        .sources_for(name, &directives.renamed, directives.skip)
                        .try_each(|path| take_path(&mut parsed, path, name, &mut map, contended));
                    if !found {
                        map.insert(name.clone(), Value::Object(Map::new()));
                    }
                }
                continue;
            }

            // _org_id: every row lands in a tenant, the deployment default when it carries none.
            if name == "_org_id" {
                let found = self
                    .sources_for(name, &[], false)
                    .try_each(|path| take_present(&mut parsed, path, name, &mut map, contended));
                if !found {
                    map.insert(name.clone(), Value::String(self.default_org_id.clone()));
                }
                continue;
            }

            // _timestamp_received: the edge's receive stamp, else the ingest time.
            if name == "_timestamp_received" {
                if self.metadata_enabled {
                    let found = self
                        .sources_for(name, &directives.renamed, false)
                        .try_each(|path| take_path(&mut parsed, path, name, &mut map, contended));
                    let stamp = map.get(name.as_str());
                    if found && stamp.is_some_and(|v| !v.is_null() && !is_readable_datetime(v)) {
                        count_timestamp_replaced(UNPARSEABLE, name);
                        map.insert(name.clone(), Value::String(utc_text(&now)));
                    } else if found && !stamp.is_some_and(Value::is_null) {
                        normalise_datetime(&mut map, name);
                    } else {
                        map.insert(name.clone(), Value::String(utc_text(&now)));
                    }
                }
                continue;
            }

            // _timestamp: the fields its directive names, fall back to now() if missing.
            // The column is NOT Nullable and has no DEFAULT, so omitting it would
            // produce 1970-01-01 00:00:00.000 (epoch zero).
            if name == "_timestamp" {
                let found = self
                    .sources_for(name, &directives.renamed, directives.skip)
                    .try_each(|path| take_path(&mut parsed, path, name, &mut map, contended));
                if !found {
                    map.insert(name.clone(), Value::String(utc_text(&now)));
                } else if let Some(validator) = &self.timestamp_dq {
                    let checked = self.checked_timestamp(validator, &map[name.as_str()], &now);
                    map.insert(name.clone(), Value::String(checked));
                } else {
                    Self::unchecked_timestamp(&mut map, name, &now);
                }
                continue;
            }

            if directives.skip || self.drops(name) {
                continue;
            }

            // Priority: @renamed directive > per-column defaults > column name.
            // A null or empty _source names no source, so its fallback applies.
            let take = if name == "_source" {
                take_present
            } else {
                take_path
            };
            let found = self
                .sources_for(name, &directives.renamed, directives.skip)
                .try_each(|path| take(&mut parsed, path, name, &mut map, contended));

            // Apply column default when all source fields were absent.
            if !found
                && let Some(ref default) = directives.default
                && let Some(value) = resolve_default(default, &now, topic_source)
            {
                map.insert(name.clone(), value);
            } else if found && is_datetime(col) {
                Self::keep_readable_datetime(&mut map, name);
            }
        }

        debug!(table = %table, fields = map.len(), "Extracted promoted fields");
        // A valid object whose fields match no column promotes nothing too.
        let empty_reason = map.is_empty().then_some(NO_COLUMN_MATCHED);
        let mut taken = Vec::new();
        let unshared = FxHashSet::default();
        for path in stage_inputs {
            if !map.contains_key(path) && take_path(&mut parsed, path, path, &mut map, &unshared) {
                taken.push(path.to_string());
            }
        }
        let unstored = if plan.stores_payload || parsed.is_empty() {
            Vec::new()
        } else {
            unstored_fields(&parsed, contended)
        };
        HeaderExtraction {
            fields: map,
            empty_reason,
            stage_inputs: taken,
            unstored,
            sourced_json: plan.sources_json,
        }
    }
}

/// The fields left in `parsed` that hold data no column took: not a DFE `_`
/// field, not a path a column copied, and not an object a column emptied.
fn unstored_fields(parsed: &Map<String, Value>, contended: &FxHashSet<Box<str>>) -> Vec<String> {
    parsed
        .iter()
        .filter(|(key, value)| {
            !key.starts_with('_')
                && !contended.contains(key.as_str())
                && !matches!(value, Value::Object(object) if object.is_empty())
        })
        .map(|(key, _)| key.clone())
        .collect()
}

/// Whether `ClickHouse` computes the column and refuses a supplied value.
#[inline]
fn is_generated(col: &crate::clickhouse::types::ColumnInfo) -> bool {
    matches!(col.default_kind.as_str(), "MATERIALIZED" | "ALIAS")
}

/// `reason` label of a `_timestamp` the insert could not read.
const UNPARSEABLE: &str = "unparseable";
/// `reason` label of a `_timestamp` that named an instant outside `timestamp_dq`'s bounds.
const OUT_OF_BOUNDS: &str = "out_of_bounds";

/// Count a date-time value the loader replaced or left out, and say so at most once a minute.
///
/// `column` is a schema column name, so the label set is bounded by the tables' DDL and never
/// by record values. The original value stays in `_json` and `_raw` where the table captures them.
fn count_timestamp_replaced(reason: &'static str, column: &str) {
    metrics::counter!(
        names::TIMESTAMP_REPLACED_TOTAL,
        "reason" => reason,
        "column" => column.to_string()
    )
    .increment(1);
    static REPLACED_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    if scalo::logger::log_debounced(&REPLACED_TS, 60_000) {
        warn!(
            reason = reason,
            column = column,
            "date-time value replaced or left out (max 1 per 60s), see dfe_loader_timestamp_replaced_total"
        );
    }
}

/// Whether the insert reads the value as a date-time once [`normalise_datetime`] has run: text in
/// the form `datetime::parse` reads, numeric text, or an epoch number. A null is the insert's own
/// default.
fn is_readable_datetime(value: &Value) -> bool {
    match value {
        Value::String(text) => {
            let text = text.trim();
            datetime::parse(text).is_ok() || text.parse::<i64>().is_ok()
        }
        Value::Number(n) => {
            datetime::whole_epoch(n).is_some() || datetime::epoch_instant(n).is_some()
        }
        Value::Null => true,
        _ => false,
    }
}

/// The instant a fractional epoch number names. The encoder refuses a fractional number.
fn fractional_epoch(value: &Value) -> Option<Timestamp> {
    match value {
        Value::Number(n) if datetime::whole_epoch(n).is_none() => datetime::epoch_instant(n),
        _ => None,
    }
}

/// The instant parsed date-time text names.
fn instant_time(instant: datetime::UtcInstant) -> Option<Timestamp> {
    Timestamp::new(instant.secs, i32::try_from(instant.nanos).ok()?).ok()
}

/// Whether a column takes a `ClickHouse` date-time text value.
///
/// `TypeTag` is resolved once when the schema is parsed, so this is a
/// discriminant compare rather than the two `&str` compares a category costs.
#[inline]
fn is_datetime(col: &crate::clickhouse::types::ColumnInfo) -> bool {
    use dfe_clickhouse::dynamic::TypeTag;
    matches!(col.parsed_type.tag, TypeTag::DateTime | TypeTag::DateTime64)
}

/// Rewrite a zoned date-time as UTC text, every fraction digit kept, and a
/// fractional epoch as the UTC text of the instant it names, so the insert
/// reads the instant whatever the column's timezone. Zone-less text and whole
/// epoch numbers are left alone.
#[inline]
fn normalise_datetime(map: &mut Map<String, Value>, name: &str) {
    if let Some(value) = map.get_mut(name) {
        match fractional_epoch(value) {
            Some(at) => *value = Value::String(utc_text(&at)),
            None => datetime::normalise_zoned(value),
        }
    }
}

/// Resolve a parsed `@default` / `@source` fallback against this message's context.
///
/// `now()`, `uuid()` and `topic_name` are the fallbacks that cannot be
/// parse-time constants, so they travel as literal markers and are resolved
/// here. `uuid()` is v7 to match the time-ordered form the schemas use.
///
/// The parser has already rejected any fallback outside the documented
/// vocabulary, so nothing reaching here is a stray field name.
///
/// `None` leaves the column absent: a `topic_name` with no topic to resolve
/// against must stay NULL rather than stamp the marker text into a dimension.
#[inline]
fn resolve_default(default: &Value, now: &Timestamp, topic_source: Option<&str>) -> Option<Value> {
    match default.as_str() {
        Some("now()") => Some(Value::String(utc_text(now))),
        Some("uuid()") => Some(Value::String(uuid::Uuid::now_v7().to_string())),
        Some(TOPIC_NAME_MARKER) => topic_source
            .filter(|source| !source.is_empty())
            .map(|source| Value::String(source.to_string())),
        _ => Some(default.clone()),
    }
}

/// Remove a source field from the parsed object, descending a dotted path.
///
/// A flat key (and a payload already flattened to literal dotted keys) takes a
/// single hash lookup. On a miss each `.` is tried as the split between an
/// object key and the rest, left to right, so a literal dotted key nested inside
/// an object (`ResourceAttributes.service.name`) resolves as well as a nested
/// ECS payload. Nothing is allocated either way.
#[inline]
fn remove_path(parsed: &mut Map<String, Value>, path: &str) -> Option<Value> {
    if let Some(v) = parsed.remove(path) {
        return Some(v);
    }
    remove_split(parsed, path)
}

/// The miss path of `remove_path`: descend into each object a prefix of `path` names.
fn remove_split(parsed: &mut Map<String, Value>, path: &str) -> Option<Value> {
    for (dot, _) in path.match_indices('.') {
        if let Some(Value::Object(child)) = parsed.get_mut(&path[..dot])
            && let Some(v) = remove_path(child, &path[dot + 1..])
        {
            return Some(v);
        }
    }
    None
}

/// Read a source field without removing it, descending a dotted path.
///
/// The borrowing twin of `remove_path`, for a field a later column still reads.
#[inline]
pub(crate) fn get_path<'a>(parsed: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    if let Some(v) = parsed.get(path) {
        return Some(v);
    }
    get_split(parsed, path)
}

/// [`get_path`] over any JSON value, `None` unless it is an object.
#[inline]
pub(crate) fn get_value_path<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    get_path(value.as_object()?, path)
}

/// The miss path of `get_path`: descend into each object a prefix of `path` names.
fn get_split<'a>(parsed: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    for (dot, _) in path.match_indices('.') {
        if let Some(Value::Object(child)) = parsed.get(&path[..dot])
            && let Some(v) = get_path(child, &path[dot + 1..])
        {
            return Some(v);
        }
    }
    None
}

/// Take a source field into the output map, moving it unless it is shared.
///
/// A null reads as absent, so `first()` tries the next path and `@default` applies.
///
/// A path in `contended` is copied rather than taken, so a meta column reading
/// the same field after a common-header column still finds it.
///
/// `contended` is empty for every table with no shared source field, so the
/// ordinary column costs one `is_empty` check and keeps the move.
#[inline]
fn take_path(
    parsed: &mut Map<String, Value>,
    source: &str,
    dest: &str,
    map: &mut Map<String, Value>,
    contended: &FxHashSet<Box<str>>,
) -> bool {
    if !contended.is_empty() && contended.contains(source) {
        let Some(value) = get_path(parsed, source).filter(|v| !v.is_null()) else {
            return false;
        };
        map.insert(dest.to_string(), value.clone());
        return true;
    }
    match remove_path(parsed, source) {
        Some(Value::Null) | None => false,
        Some(value) => {
            map.insert(dest.to_string(), value);
            true
        }
    }
}

/// Whether a header value is absent in all but name: null or empty text.
#[inline]
fn is_blank(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => false,
    }
}

/// `take_path` for a header field where null and empty text read as absent.
///
/// An uncontended blank is dropped as it is removed: no later column reads it.
#[inline]
fn take_present(
    parsed: &mut Map<String, Value>,
    source: &str,
    dest: &str,
    map: &mut Map<String, Value>,
    contended: &FxHashSet<Box<str>>,
) -> bool {
    if !contended.is_empty() && contended.contains(source) {
        let Some(value) = get_path(parsed, source).filter(|v| !is_blank(v)) else {
            return false;
        };
        map.insert(dest.to_string(), value.clone());
        return true;
    }
    match remove_path(parsed, source) {
        Some(value) if !is_blank(&value) => {
            map.insert(dest.to_string(), value);
            true
        }
        Some(_) | None => false,
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clickhouse::types::{ColumnInfo, ParsedType};
    use crate::column_meta::{ColumnDirectivesConfig, ColumnMetaCache};
    use crate::config::{MetadataConfig, RoutingConfig};

    fn make_schema(columns: &[&str]) -> TableSchema {
        TableSchema {
            database: "dfe".to_string(),
            table: "events".to_string(),
            columns: columns
                .iter()
                .enumerate()
                .map(|(i, name)| ColumnInfo {
                    name: name.to_string(),
                    type_name: "String".to_string(),
                    parsed_type: ParsedType::parse("String"),
                    position: (i as u64) + 1,
                    default_kind: String::new(),
                    default_expression: String::new(),
                    comment: String::new(),
                    is_in_primary_key: false,
                    is_in_sorting_key: false,
                })
                .collect(),
            comment: String::new(),
        }
    }

    fn empty_col_meta() -> ColumnMetaCache {
        ColumnMetaCache::new(ColumnDirectivesConfig::default())
    }

    fn default_extractor() -> HeaderExtractor {
        let metadata = MetadataConfig::default();
        let routing = RoutingConfig::default();
        HeaderExtractor::new(&metadata, &routing, &TimestampDqConfig::default())
    }

    #[test]
    fn test_extracts_matching_schema_column() {
        let extractor = default_extractor();
        let raw = br#"{"severity": "high", "src_ip": "1.2.3.4", "extra": "ignored"}"#;
        let schema = make_schema(&["severity", "src_ip"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;

        assert_eq!(map.get("severity"), Some(&Value::String("high".into())));
        assert_eq!(map.get("src_ip"), Some(&Value::String("1.2.3.4".into())));
        assert!(
            !map.contains_key("extra"),
            "non-schema field must not be promoted"
        );
    }

    #[test]
    fn test_skips_uuid_and_timestamp_load() {
        let extractor = default_extractor();
        let raw = br#"{"_uuid": "abc", "_timestamp_load": "2026-01-01"}"#;
        let schema = make_schema(&["_uuid", "_timestamp_load"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert!(
            map.is_empty(),
            "_uuid and _timestamp_load must never be injected"
        );
    }

    #[test]
    fn the_json_column_is_spliced_unless_a_directive_names_its_field() {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let schema = make_schema(&["_json", "service"]);
        // (column COMMENT, payload, the _json value taken, whether it is sourced)
        let cases: [(&str, &[u8], Option<Value>, bool); 5] = [
            ("", br#"{"_json": "anything"}"#, None, false),
            (
                "@source: _json - The original payload",
                br#"{"_json": {"a": {"b": 1}}, "service": "loader"}"#,
                Some(serde_json::json!({"a": {"b": 1}})),
                true,
            ),
            (
                "@source: _json - empty for a raw entry",
                br#"{"_raw": "AAH/", "service": "receiver"}"#,
                Some(serde_json::json!({})),
                true,
            ),
            (
                "@source: first(record/_json)",
                br#"{"_json": {"x": 1}, "record": {"y": 2}}"#,
                Some(serde_json::json!({"y": 2})),
                true,
            ),
            ("@skip", br#"{"_json": {"a": 1}}"#, None, false),
        ];
        for (comment, raw, want, sourced) in cases {
            // Its own extractor and cache each, so no case reads another's plan.
            let extractor = default_extractor();
            let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
            let mut ddl = FxHashMap::default();
            ddl.insert("_json".to_string(), parse_directives(comment));
            col_meta.apply_ddl("dfe.dlq", ddl);

            let extraction = extractor.extract(raw, "dfe.dlq", &schema, &col_meta, None);
            assert_eq!(extraction.fields.get("_json"), want.as_ref(), "{comment}");
            assert_eq!(extraction.sourced_json, sourced, "{comment}");
        }
    }

    #[test]
    fn test_injects_timestamp_received() {
        let extractor = default_extractor();
        let raw = br"{}";
        let schema = make_schema(&["_timestamp_received"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert!(
            map.contains_key("_timestamp_received"),
            "_timestamp_received must always be injected"
        );
        // Verify format: "YYYY-MM-DD HH:MM:SS.mmm"
        if let Some(Value::String(ts)) = map.get("_timestamp_received") {
            assert!(ts.len() >= 19, "timestamp must be at least 19 chars: {ts}");
        }
    }

    /// The header row for one payload, through a table of `columns` whose
    /// `_timestamp_received` column carries `directive` as its `@renamed` list, or none.
    fn received_row(raw: &[u8], directive: Option<&str>, columns: &[&str]) -> Map<String, Value> {
        use crate::column_meta::ColumnDirectivesEntry;
        use rustc_hash::FxHashMap;

        let mut config = ColumnDirectivesConfig::default();
        if let Some(renamed) = directive {
            let mut table_cols = FxHashMap::default();
            table_cols.insert(
                "_timestamp_received".to_string(),
                ColumnDirectivesEntry {
                    renamed: Some(renamed.to_string()),
                    ..Default::default()
                },
            );
            config.tables.insert("dfe.events".to_string(), table_cols);
        }
        default_extractor()
            .extract(
                raw,
                "dfe.events",
                &make_schema(columns),
                &ColumnMetaCache::new(config),
                None,
            )
            .fields
    }

    /// `_timestamp_received` for one payload, through a table whose column
    /// carries `directive` as its `@renamed` list, or none.
    fn received_for(raw: &[u8], directive: Option<&str>) -> Option<Value> {
        received_row(raw, directive, &["_timestamp_received", "event"])
            .remove("_timestamp_received")
    }

    /// Whether `value` is the ingest-time fallback rather than a stamp the payload carried.
    fn is_ingest_time(value: Option<&Value>) -> bool {
        let before = Timestamp::now() - jiff::SignedDuration::from_secs(5);
        let Some(Value::String(ts)) = value else {
            return false;
        };
        ts.len() == "YYYY-MM-DDTHH:MM:SS.fffZ".len()
            && ts.parse::<Timestamp>().is_ok_and(|parsed| parsed >= before)
    }

    #[test]
    fn timestamp_received_takes_the_first_hop_stamp_234() {
        // The first hop stamps epoch milliseconds, and the encoder converts the number.
        let raw = br#"{"event":"x","_timestamp_received":1759700000123}"#;
        assert_eq!(
            received_for(raw, None),
            Some(Value::from(1_759_700_000_123_u64))
        );
    }

    #[test]
    fn timestamp_received_reads_no_other_spelling_without_a_directive() {
        // Only `_timestamp_received` is a receive stamp, so these fall back to the ingest time.
        let payloads: [&[u8]; 3] = [
            br#"{"event":"x","_timestamp_receiver":1759700099999}"#,
            br#"{"event":"x","timestamp_received":"2024-01-01T00:00:00Z"}"#,
            br#"{"event":"x","received_at":"2024-01-01T00:00:00Z"}"#,
        ];
        for raw in payloads {
            assert!(
                is_ingest_time(received_for(raw, None).as_ref()),
                "{} set the receive time",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn timestamp_received_normalises_an_rfc3339_stamp_234() {
        let raw = br#"{"event":"x","_timestamp_received":"2024-01-01T00:00:00.250Z"}"#;
        assert_eq!(
            received_for(raw, None),
            Some(Value::String("2024-01-01T00:00:00.250Z".into()))
        );
    }

    #[test]
    fn timestamp_received_edge_stamp_beats_an_older_header_directive_234() {
        // The 1.0.0 header names neither edge stamp, and the edge stamp still wins.
        let raw = br#"{"event":"x","received_at":"2024-01-01T00:00:00Z","_timestamp_received":1759700000123}"#;
        let directive = Some("first(timestamp_received/received_at)");
        assert_eq!(
            received_for(raw, directive),
            Some(Value::from(1_759_700_000_123_u64))
        );

        // With no edge stamp the directive's own fields still apply.
        let raw = br#"{"event":"x","received_at":"2024-01-01T00:00:00Z"}"#;
        assert_eq!(
            received_for(raw, directive),
            Some(Value::String("2024-01-01T00:00:00.000Z".into()))
        );
    }

    #[test]
    fn timestamp_received_falls_back_to_now_without_a_stamp_234() {
        let payloads: [&[u8]; 2] = [
            br#"{"event":"x"}"#,
            br#"{"event":"x","_timestamp_received":null}"#,
        ];
        for raw in payloads {
            assert!(
                is_ingest_time(received_for(raw, None).as_ref()),
                "no ingest-time fallback for {}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn timestamp_received_stamp_is_not_taken_from_another_column_234() {
        // A meta column reading the same key gets its own copy of it.
        let raw = br#"{"received_at":"2024-01-01T00:00:00Z"}"#;
        let map = received_row(
            raw,
            Some("received_at"),
            &["_timestamp_received", "received_at"],
        );
        assert_eq!(
            map.get("_timestamp_received"),
            Some(&Value::String("2024-01-01T00:00:00.000Z".into()))
        );
        assert_eq!(
            map.get("received_at"),
            Some(&Value::String("2024-01-01T00:00:00Z".into()))
        );
    }

    #[test]
    fn test_extracts_org_id_from_routing_field() {
        let extractor = default_extractor(); // org_id_field = "_org_id"
        let raw = br#"{"_org_id": "acme", "data": "x"}"#;
        let schema = make_schema(&["_org_id"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("_org_id"), Some(&Value::String("acme".into())));
    }

    #[test]
    fn test_a_payload_org_id_field_is_not_the_tenant_by_default() {
        let extractor = default_extractor();
        let raw = br#"{"org_id": "vendor-field", "data": "x"}"#;
        let schema = make_schema(&["_org_id"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("_org_id"), Some(&Value::String("default".into())));
    }

    #[test]
    fn an_absent_null_or_empty_org_lands_in_the_default_org() {
        let extractor = default_extractor();
        let schema = make_schema(&["_org_id", "message"]);
        let col_meta = empty_col_meta();

        for raw in [
            br#"{"message": "no tenant"}"#.as_slice(),
            br#"{"_org_id": null, "message": "null tenant"}"#.as_slice(),
            br#"{"_org_id": "", "message": "empty tenant"}"#.as_slice(),
        ] {
            let map = extractor
                .extract(raw, "dfe.events", &schema, &col_meta, None)
                .fields;
            assert_eq!(
                map.get("_org_id"),
                Some(&Value::String("default".into())),
                "{}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn the_default_org_is_the_configured_one() {
        let routing = RoutingConfig {
            default_org_id: "tenant-zero".to_string(),
            ..RoutingConfig::default()
        };
        let extractor = HeaderExtractor::new(
            &MetadataConfig::default(),
            &routing,
            &TimestampDqConfig::default(),
        );
        let map = extractor
            .extract(
                br#"{"_org_id": ""}"#,
                "dfe.events",
                &make_schema(&["_org_id"]),
                &empty_col_meta(),
                None,
            )
            .fields;
        assert_eq!(
            map.get("_org_id"),
            Some(&Value::String("tenant-zero".into()))
        );
    }

    /// The header profiles once pointed `_org_id` at the sender's `org_id` by
    /// directive, which let a sender pick its own tenant.
    #[test]
    fn a_directive_cannot_point_the_tenant_at_a_sender_field() {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        let schema = make_schema(&["_org_id", "message"]);
        let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "_org_id".to_string(),
            parse_directives("@source: org_id - Organisation id for row-level security"),
        );
        col_meta.apply_ddl("dfe.events", ddl);

        let sender_only = br#"{"org_id": "someone-else", "message": "x"}"#;
        let map = extractor
            .extract(sender_only, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("_org_id"), Some(&Value::String("default".into())));

        let stamped = br#"{"org_id": "someone-else", "_org_id": "acme", "message": "x"}"#;
        let map = extractor
            .extract(stamped, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("_org_id"), Some(&Value::String("acme".into())));
    }

    #[test]
    fn a_meta_column_reading_the_tenant_keeps_its_copy() {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        let schema = make_schema(&["_org_id", "tenant"]);
        let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let mut ddl = FxHashMap::default();
        ddl.insert("tenant".to_string(), parse_directives("@source: _org_id"));
        col_meta.apply_ddl("dfe.events", ddl);

        let map = extractor
            .extract(
                br#"{"_org_id": "acme"}"#,
                "dfe.events",
                &schema,
                &col_meta,
                None,
            )
            .fields;
        assert_eq!(map.get("_org_id"), Some(&Value::String("acme".into())));
        assert_eq!(map.get("tenant"), Some(&Value::String("acme".into())));
    }

    #[test]
    fn a_blank_source_takes_the_topic_fallback() {
        let extractor = default_extractor();
        let schema = make_schema(&["_source"]);
        let col_meta = timeseries_source_col_meta("dfe.main");

        for raw in [
            br#"{"_source": "", "message": "x"}"#.as_slice(),
            br#"{"_source": null, "message": "x"}"#.as_slice(),
        ] {
            let map = extractor
                .extract(raw, "dfe.main", &schema, &col_meta, Some("cisco-ios"))
                .fields;
            assert_eq!(
                map.get("_source"),
                Some(&Value::String("cisco-ios".into())),
                "{}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn a_blank_source_with_no_fallback_leaves_the_column_absent() {
        let extractor = default_extractor();
        let schema = make_schema(&["_source", "message"]);

        for raw in [
            br#"{"_source": "", "message": "x"}"#.as_slice(),
            br#"{"_source": null, "message": "x"}"#.as_slice(),
        ] {
            let map = extractor
                .extract(raw, "dfe.events", &schema, &empty_col_meta(), None)
                .fields;
            assert!(
                !map.contains_key("_source"),
                "a blank source must not land as a value: {:?}",
                map.get("_source")
            );
        }
    }

    #[test]
    fn test_skip_directive_excludes_column() {
        use crate::column_meta::{ColumnDirectives, ColumnDirectivesConfig, ColumnMetaCache};
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        let raw = br#"{"debug_info": "verbose"}"#;
        let schema = make_schema(&["debug_info"]);

        let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "debug_info".to_string(),
            ColumnDirectives {
                skip: true,
                ..Default::default()
            },
        );
        col_meta.apply_ddl("dfe.events", ddl);

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert!(
            !map.contains_key("debug_info"),
            "skipped column must not be promoted"
        );
    }

    #[test]
    fn test_renamed_directive_first_match() {
        use crate::column_meta::{ColumnDirectivesConfig, ColumnDirectivesEntry, ColumnMetaCache};
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        // Source data has "src_ip" but not "source_ip"
        let raw = br#"{"src_ip": "10.0.0.1"}"#;
        let schema = make_schema(&["source.ip"]);

        // Config says source.ip comes from first(source_ip/src_ip)
        let mut config = ColumnDirectivesConfig::default();
        let mut table_cols = FxHashMap::default();
        table_cols.insert(
            "source.ip".to_string(),
            ColumnDirectivesEntry {
                renamed: Some("first(source_ip/src_ip)".to_string()),
                ..Default::default()
            },
        );
        config.tables.insert("dfe.events".to_string(), table_cols);
        let col_meta = ColumnMetaCache::new(config);

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("source.ip"),
            Some(&Value::String("10.0.0.1".into()))
        );
    }

    #[test]
    fn test_default_applied_when_field_absent() {
        use crate::column_meta::{ColumnDirectives, ColumnDirectivesConfig, ColumnMetaCache};
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        let raw = br#"{"other": "data"}"#;
        let schema = make_schema(&["severity"]);

        let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "severity".to_string(),
            ColumnDirectives {
                default: Some(Value::String("unknown".into())),
                ..Default::default()
            },
        );
        col_meta.apply_ddl("dfe.events", ddl);

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("severity"), Some(&Value::String("unknown".into())));
    }

    #[test]
    fn test_numeric_and_bool_values() {
        let extractor = default_extractor();
        let raw = br#"{"count": 42, "is_active": true, "ratio": 0.75}"#;
        let schema = make_schema(&["count", "is_active", "ratio"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("count"), Some(&serde_json::json!(42)));
        assert_eq!(map.get("is_active"), Some(&serde_json::json!(true)));
        assert_eq!(map.get("ratio"), Some(&serde_json::json!(0.75)));
    }

    #[test]
    fn test_underscore_column_tries_stripped_name_first() {
        // _source column: try "source" (stripped) before "_source"
        let raw = br#"{"_source": "fw", "source": "auth"}"#;
        let schema = make_schema(&["_source"]);

        // Disable capture_source so it falls through to the general _ handling
        let metadata = MetadataConfig {
            capture_source: false,
            ..Default::default()
        };
        let extractor = HeaderExtractor::new(
            &metadata,
            &RoutingConfig::default(),
            &TimestampDqConfig::default(),
        );
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("_source"), Some(&Value::String("auth".into())));
    }

    #[test]
    fn test_timestamp_fallback_to_now_when_missing() {
        // _timestamp is NOT Nullable and has no DEFAULT, so omitting it produces
        // epoch zero (1970-01-01 00:00:00.000). The extractor must inject now().
        let extractor = default_extractor();
        let raw = br#"{"severity": "high"}"#; // No "timestamp" or "_timestamp" field
        let schema = make_schema(&["_timestamp", "severity"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;

        // _timestamp must be present (not omitted)
        assert!(
            map.contains_key("_timestamp"),
            "_timestamp must be injected when source field is missing"
        );
        // Must be a valid timestamp string, not epoch zero
        if let Some(Value::String(ts)) = map.get("_timestamp") {
            assert!(
                !ts.starts_with("1970"),
                "_timestamp must not be epoch zero, got: {ts}"
            );
            assert!(ts.len() >= 19, "timestamp must be at least 19 chars: {ts}");
            // Verify it starts with a recent year (2026+)
            assert!(
                ts.starts_with("202"),
                "_timestamp should be current time, got: {ts}"
            );
        } else {
            panic!("_timestamp must be a string value");
        }
    }

    // ========================================================================
    // Nested ECS payloads via @source dotted paths
    // ========================================================================

    /// The dfe-schemas filebeat meta schema, as the loader sees it after the
    /// engine has joined each column's expr and comment into the DDL COMMENT.
    fn filebeat_col_meta() -> ColumnMetaCache {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let comments = [
            (
                "timestamp",
                "@source: @timestamp - Event timestamp (ECS @timestamp)",
            ),
            (
                "host_name",
                "@source: host.name - Host the event was collected from",
            ),
            ("agent_type", "@source: agent.type - Shipping agent type"),
            (
                "log_file_path",
                "@source: log.file.path - Source file the line was read from",
            ),
            (
                "source_ip",
                "@source: source.ip - Source address (ECS source.ip)",
            ),
            (
                "process_pid",
                "@source: process.pid - Process ID (ECS process.pid)",
            ),
            ("message", "@source: message - Log line content"),
        ];
        let mut ddl = FxHashMap::default();
        for (col, comment) in comments {
            ddl.insert(col.to_string(), parse_directives(comment));
        }
        let cache = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        cache.apply_ddl("dfe.filebeat", ddl);
        cache
    }

    const FILEBEAT_PAYLOAD: &[u8] = br#"{
        "@timestamp": "2026-08-18T04:11:00.123Z",
        "host": {"name": "web-01", "os": {"family": "debian"}},
        "agent": {"type": "filebeat", "version": "8.17.0"},
        "log": {"file": {"path": "/var/log/syslog"}},
        "source": {"ip": "10.0.0.9"},
        "process": {"name": "sshd", "pid": 4242},
        "message": "Accepted password for svc-ingest",
        "ecs": {"version": "8.11.0"}
    }"#;

    #[test]
    fn test_nested_ecs_paths_populate_typed_columns() {
        let extractor = default_extractor();
        let schema = make_schema(&[
            "timestamp",
            "host_name",
            "agent_type",
            "log_file_path",
            "message",
        ]);
        let col_meta = filebeat_col_meta();

        let map = extractor
            .extract(FILEBEAT_PAYLOAD, "dfe.filebeat", &schema, &col_meta, None)
            .fields;

        assert_eq!(
            map.get("host_name"),
            Some(&Value::String("web-01".into())),
            "host.name must descend the nested payload"
        );
        assert_eq!(
            map.get("agent_type"),
            Some(&Value::String("filebeat".into())),
            "agent.type must descend the nested payload"
        );
        assert_eq!(
            map.get("log_file_path"),
            Some(&Value::String("/var/log/syslog".into())),
            "log.file.path must descend two levels"
        );
        assert_eq!(
            map.get("timestamp"),
            Some(&Value::String("2026-08-18T04:11:00.123Z".into())),
            "@timestamp must survive the directive sigil"
        );
        assert_eq!(
            map.get("message"),
            Some(&Value::String("Accepted password for svc-ingest".into())),
            "the flat column must keep working"
        );
    }

    #[test]
    fn test_nested_path_moves_non_string_leaf() {
        let extractor = default_extractor();
        let schema = make_schema(&["process_pid", "source_ip"]);
        let col_meta = filebeat_col_meta();

        let map = extractor
            .extract(FILEBEAT_PAYLOAD, "dfe.filebeat", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("process_pid"), Some(&serde_json::json!(4242)));
        assert_eq!(
            map.get("source_ip"),
            Some(&Value::String("10.0.0.9".into()))
        );
    }

    #[test]
    fn test_dotted_path_misses_leave_column_absent() {
        let extractor = default_extractor();
        // "host" is a scalar here, so host.name cannot resolve.
        let raw = br#"{"host": "web-01", "agent": {}}"#;
        let schema = make_schema(&["host_name", "agent_type"]);
        let col_meta = filebeat_col_meta();

        let map = extractor
            .extract(raw, "dfe.filebeat", &schema, &col_meta, None)
            .fields;
        assert!(!map.contains_key("host_name"));
        assert!(!map.contains_key("agent_type"));
    }

    #[test]
    fn test_literal_dotted_key_still_matches() {
        // A payload already flattened upstream keeps working: the literal key
        // is the fast path, tried before any descent.
        let extractor = default_extractor();
        let raw = br#"{"host.name": "web-02"}"#;
        let schema = make_schema(&["host_name"]);
        let col_meta = filebeat_col_meta();

        let map = extractor
            .extract(raw, "dfe.filebeat", &schema, &col_meta, None)
            .fields;
        assert_eq!(map.get("host_name"), Some(&Value::String("web-02".into())));
    }

    /// `(payload, path, found, payload left after removing it)`.
    const PATH_CASES: &[(&str, &str, Option<&str>, &str)] = &[
        // Top-level literal dotted key and plain nesting keep working.
        (r#"{"a.b":1}"#, "a.b", Some("1"), r"{}"),
        (
            r#"{"a":{"b":{"c":2}}}"#,
            "a.b.c",
            Some("2"),
            r#"{"a":{"b":{}}}"#,
        ),
        (
            r#"{"a":{"b":{"c":2}}}"#,
            "a",
            Some(r#"{"b":{"c":2}}"#),
            r"{}",
        ),
        // A literal dotted key nested in an object.
        (r#"{"a":{"b.c":3}}"#, "a.b.c", Some("3"), r#"{"a":{}}"#),
        (r#"{"a":{"b.c.d":4}}"#, "a.b.c.d", Some("4"), r#"{"a":{}}"#),
        // A literal dotted key holding an object, then plain nesting.
        (r#"{"a.b":{"c":5}}"#, "a.b.c", Some("5"), r#"{"a.b":{}}"#),
        // Literal, then literal again, then a plain segment.
        (
            r#"{"a.b":{"c.d":{"e":6}}}"#,
            "a.b.c.d.e",
            Some("6"),
            r#"{"a.b":{"c.d":{}}}"#,
        ),
        // The exact key wins over a nested path to the same dotted name.
        (
            r#"{"a.b":1,"a":{"b":2}}"#,
            "a.b",
            Some("1"),
            r#"{"a":{"b":2}}"#,
        ),
        // A split that names an object without the rest falls through to the next one.
        (
            r#"{"a":{"x":1},"a.b":{"c":7}}"#,
            "a.b.c",
            Some("7"),
            r#"{"a":{"x":1},"a.b":{}}"#,
        ),
        // Misses leave the payload alone.
        (r#"{"a":{"b":1}}"#, "z", None, r#"{"a":{"b":1}}"#),
        (r#"{"a":{"b":1}}"#, "a.z", None, r#"{"a":{"b":1}}"#),
        (r#"{"a":{"b":1}}"#, "a.b.c", None, r#"{"a":{"b":1}}"#),
        (
            r#"{"a":"s","a.b":null}"#,
            "a.b.c",
            None,
            r#"{"a":"s","a.b":null}"#,
        ),
        (r#"{"a":[{"b":1}]}"#, "a.b", None, r#"{"a":[{"b":1}]}"#),
        (r#"{"a":{"b.c":3}}"#, "a.b", None, r#"{"a":{"b.c":3}}"#),
    ];

    #[test]
    fn test_remove_and_get_path_resolve_literal_dotted_keys_at_any_depth() {
        for (payload, path, found, left) in PATH_CASES {
            let parsed: Map<String, Value> = serde_json::from_str(payload).unwrap();
            let expected: Option<Value> = found.map(|f| serde_json::from_str(f).unwrap());
            let left: Map<String, Value> = serde_json::from_str(left).unwrap();

            assert_eq!(
                get_path(&parsed, path),
                expected.as_ref(),
                "get_path({path}) on {payload}"
            );

            let mut owned = parsed.clone();
            assert_eq!(
                remove_path(&mut owned, path),
                expected,
                "remove_path({path}) on {payload}"
            );
            assert_eq!(
                owned, left,
                "payload left after remove_path({path}) on {payload}"
            );
        }
    }

    /// The first record dfe-receiver emits in hyperdx mode, copied from the
    /// dfe-schemas `otlp_logs_receiver_hyperdx.ndjson` fixture.
    const OTLP_HYPERDX_RECORD: &[u8] = br#"{"Timestamp":"2026-10-28 02:11:05.000000000","ObservedTimestamp":"2026-10-28 02:11:05.000000000","TraceId":"cef7083db6ea01b762ad95bfbef5cae8","SpanId":"458e193cc6b0b179","SeverityText":"WARN","SeverityNumber":13,"Body":"request complete method=GET path=/api/v1/health status=200","ServiceName":"checkout-api","LogAttributes":{"http.status":"200"},"ResourceAttributes":{"service.name":"checkout-api","service.instance.id":"instance-1","host.name":"app-01","telemetry.sdk.language":"python"},"ScopeName":"probe","ScopeVersion":"","_timestamp_received":1793153633254,"_source":"main","_org_id":"default"}"#;

    /// The matching generic-mode record, where the same attributes sit under `resource`.
    const OTLP_GENERIC_RECORD: &[u8] = br#"{"_signal":"log","_timestamp":"2026-10-28T02:11:05.000000000Z","_observed_timestamp":"2026-10-28T02:11:05.000000000Z","trace_id":"cef7083db6ea01b762ad95bfbef5cae8","span_id":"458e193cc6b0b179","severity_text":"WARN","severity_number":13,"body":"request complete method=GET path=/api/v1/health status=200","attributes":{"http.status":"200"},"resource":{"service.name":"checkout-api","service.instance.id":"instance-1","host.name":"app-01","telemetry.sdk.language":"python"},"scope_name":"probe","scope_version":"","_timestamp_received":1793153674658,"_source":"main","_org_id":"default"}"#;

    #[test]
    fn test_otlp_resource_attributes_with_dotted_names_map_to_columns() {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let cases: [(&[u8], &str, &str); 2] = [
            (
                OTLP_HYPERDX_RECORD,
                "ResourceAttributes",
                "dfe.otel_logs_hyperdx",
            ),
            (OTLP_GENERIC_RECORD, "resource", "dfe.otel_logs_generic"),
        ];
        for (payload, resource_key, table) in cases {
            let mut ddl = FxHashMap::default();
            for (col, key) in [("service_name", "service.name"), ("host_name", "host.name")] {
                ddl.insert(
                    col.to_string(),
                    parse_directives(&format!(
                        "@source: {resource_key}.{key} - resource attribute"
                    )),
                );
            }
            let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
            col_meta.apply_ddl(table, ddl);

            let map = default_extractor()
                .extract(
                    payload,
                    table,
                    &make_schema(&["service_name", "host_name"]),
                    &col_meta,
                    None,
                )
                .fields;
            assert_eq!(
                map.get("service_name"),
                Some(&Value::String("checkout-api".into())),
                "{resource_key}.service.name"
            );
            assert_eq!(
                map.get("host_name"),
                Some(&Value::String("app-01".into())),
                "{resource_key}.host.name"
            );
        }
    }

    #[test]
    fn test_source_now_fallback_resolves_to_ingest_time() {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        let raw = br#"{"other": "data"}"#;
        let schema = make_schema(&["event_time"]);

        let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "event_time".to_string(),
            parse_directives("@source: timestamp | now()"),
        );
        col_meta.apply_ddl("dfe.events", ddl);

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        let Some(Value::String(ts)) = map.get("event_time") else {
            panic!("event_time must be a string timestamp");
        };
        assert_ne!(ts, "now()", "the now() marker must be resolved, not stored");
        assert!(ts.starts_with("202"), "expected a current timestamp: {ts}");
    }

    #[test]
    fn test_source_field_reference_fallback_leaves_the_column_absent() {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        // `host_name` names a field the extractor cannot see, so _source must
        // stay absent rather than be stamped with the string "host_name" -- it
        // is a LowCardinality dimension operators group by.
        let extractor = default_extractor();
        let raw = br#"{"message": "no source key here"}"#;
        let schema = make_schema(&["_source"]);

        let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "_source".to_string(),
            parse_directives(
                "@source: first(_source) | host_name - Data source label (falls back to the host)",
            ),
        );
        col_meta.apply_ddl("dfe.filebeat", ddl);

        let map = extractor
            .extract(raw, "dfe.filebeat", &schema, &col_meta, Some("filebeat"))
            .fields;
        assert!(
            !map.contains_key("_source"),
            "an unresolvable fallback must not become a literal: {:?}",
            map.get("_source")
        );
    }

    // ---- the topic_name fallback (#187) ----

    /// The directive dfe-schemas ships in `common-header/timeseries.yaml`, so
    /// every table on that profile is covered by these tests.
    const TIMESERIES_SOURCE_DIRECTIVE: &str = "@source: first(_source) | topic_name - Data source label (e.g. beats, syslog, crowdstrike-edr)";

    fn timeseries_source_col_meta(table: &str) -> ColumnMetaCache {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "_source".to_string(),
            parse_directives(TIMESERIES_SOURCE_DIRECTIVE),
        );
        col_meta.apply_ddl(table, ddl);
        col_meta
    }

    #[test]
    fn the_topic_name_fallback_labels_a_record_that_carries_no_source() {
        // A transform's ECS output carries no _source field of its own.
        let extractor = default_extractor();
        let raw = br#"{"message": "ecs output, no source key"}"#;
        let schema = make_schema(&["_source"]);
        let col_meta = timeseries_source_col_meta("dfe.cisco-ios");

        let map = extractor
            .extract(raw, "dfe.cisco-ios", &schema, &col_meta, Some("cisco-ios"))
            .fields;
        assert_eq!(
            map.get("_source"),
            Some(&Value::String("cisco-ios".into())),
            "the topic's source must label the row rather than leaving it NULL"
        );
    }

    #[test]
    fn a_record_that_carries_its_own_source_keeps_it_over_the_topic() {
        // `first(_source)` resolves first, which is why this defect hid on the
        // landing table: most of its traffic already carries the field.
        let extractor = default_extractor();
        let raw = br#"{"_source": "crowdstrike-edr", "message": "named itself"}"#;
        let schema = make_schema(&["_source"]);
        let col_meta = timeseries_source_col_meta("dfe.main");

        let map = extractor
            .extract(raw, "dfe.main", &schema, &col_meta, Some("main"))
            .fields;
        assert_eq!(
            map.get("_source"),
            Some(&Value::String("crowdstrike-edr".into())),
            "the record's own _source outranks the topic's"
        );
    }

    #[test]
    fn the_topic_name_marker_never_reaches_the_column_as_text() {
        // With no topic to resolve against the column stays absent -- a NULL is
        // visibly missing, the marker's own text is a dimension nobody queries.
        let extractor = default_extractor();
        let raw = br#"{"message": "ecs output, no source key"}"#;
        let schema = make_schema(&["_source"]);
        let col_meta = timeseries_source_col_meta("dfe.cisco-ios");

        for topic_source in [None, Some("")] {
            let map = extractor
                .extract(raw, "dfe.cisco-ios", &schema, &col_meta, topic_source)
                .fields;
            assert!(
                !map.contains_key("_source"),
                "the marker must not become a literal: {:?}",
                map.get("_source")
            );
        }
    }

    #[test]
    fn test_source_uuid_fallback_resolves_to_a_uuid() {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        let raw = br#"{"other": "data"}"#;
        let schema = make_schema(&["trace_id"]);

        let col_meta = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "trace_id".to_string(),
            parse_directives("@source: trace.id | uuid()"),
        );
        col_meta.apply_ddl("dfe.events", ddl);

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        let Some(Value::String(id)) = map.get("trace_id") else {
            panic!("trace_id must be a string uuid");
        };
        assert_ne!(
            id, "uuid()",
            "the uuid() marker must be resolved, not stored"
        );
        assert!(
            uuid::Uuid::parse_str(id).is_ok(),
            "expected a uuid, got: {id}"
        );
    }

    #[test]
    fn test_timestamp_extracted_from_source_when_present() {
        // When "timestamp" exists in source data, it should be used instead of now().
        let extractor = default_extractor();
        let raw = br#"{"timestamp": "2026-03-15 10:30:00.123", "severity": "high"}"#;
        let schema = make_schema(&["_timestamp", "severity"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("_timestamp"),
            Some(&Value::String("2026-03-15T10:30:00.123Z".into()))
        );
    }

    /// `_timestamp` reads the fields its directive names and nothing else, so
    /// the common header's directive decides whether ECS's `@timestamp` is the
    /// event time (dfe-engine#498). No match is the ingest time.
    #[test]
    fn timestamp_reads_the_fields_its_directive_names() {
        use crate::column_meta::parse_directives;

        const ECS: &str =
            "@source: first(timestamp/@timestamp/_timestamp) | now() - Event timestamp";
        const PLAIN: &str = "@source: timestamp | now() - Event timestamp";
        let at = r#""@timestamp": "2024-03-05 01:02:03.456""#;
        let plain = r#""timestamp": "2026-03-15 10:30:00.123""#;
        let own = r#""_timestamp": "2025-01-02 03:04:05.678""#;
        // (directive, payload fields, event time or None for the ingest time)
        let cases: [(Option<&str>, String, Option<&str>); 7] = [
            (Some(ECS), at.to_string(), Some("2024-03-05T01:02:03.456Z")),
            (
                Some(ECS),
                format!("{plain}, {at}"),
                Some("2026-03-15T10:30:00.123Z"),
            ),
            (Some(ECS), own.to_string(), Some("2025-01-02T03:04:05.678Z")),
            (Some(PLAIN), at.to_string(), None),
            (
                Some(PLAIN),
                format!("{plain}, {at}"),
                Some("2026-03-15T10:30:00.123Z"),
            ),
            // An undirected column reads `timestamp`, then `_timestamp`.
            (None, at.to_string(), None),
            (None, own.to_string(), Some("2025-01-02T03:04:05.678Z")),
        ];
        let extractor = default_extractor();
        let schema = make_schema(&["_timestamp", "message"]);
        for (directive, fields, want) in cases {
            let col_meta = empty_col_meta();
            if let Some(comment) = directive {
                let mut ddl = FxHashMap::default();
                ddl.insert("_timestamp".to_string(), parse_directives(comment));
                col_meta.apply_ddl("dfe.events", ddl);
            }
            let raw = format!(r#"{{{fields}, "message": "x"}}"#);
            let map = extractor
                .extract(raw.as_bytes(), "dfe.events", &schema, &col_meta, None)
                .fields;
            let got = map.get("_timestamp");
            match want {
                Some(ts) => {
                    assert_eq!(
                        got,
                        Some(&Value::String(ts.into())),
                        "{directive:?} {fields}"
                    );
                }
                None => assert!(is_ingest_time(got), "{directive:?} {fields}: {got:?}"),
            }
        }
    }

    // ========================================================================
    // RFC3339 timestamps are normalised for the wire (#144)
    // ========================================================================

    /// A schema whose named columns carry a `DateTime64(3)` type.
    fn make_datetime_schema(columns: &[&str]) -> TableSchema {
        let mut schema = make_schema(columns);
        for col in &mut schema.columns {
            col.type_name = "DateTime64(3)".to_string();
            col.parsed_type = ParsedType::parse("DateTime64(3)");
        }
        schema
    }

    #[test]
    fn test_timestamp_rfc3339_z_keeps_its_zone() {
        // The form both transforms and the receiver emit.
        let extractor = default_extractor();
        let raw = br#"{"timestamp": "2026-09-07T05:53:53.385Z"}"#;
        let schema = make_datetime_schema(&["_timestamp"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("_timestamp"),
            Some(&Value::String("2026-09-07T05:53:53.385Z".into())),
            "the UTC zone reaches the insert"
        );
    }

    #[test]
    fn test_timestamp_rfc3339_offset_is_converted_to_utc() {
        let extractor = default_extractor();
        let raw = br#"{"timestamp": "2026-09-07T15:53:53.385+10:00"}"#;
        let schema = make_datetime_schema(&["_timestamp"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("_timestamp"),
            Some(&Value::String("2026-09-07T05:53:53.385Z".into())),
            "an offset must be applied, not truncated"
        );
    }

    #[test]
    fn test_offset_timestamp_keeps_every_fraction_digit() {
        // The insert stage cuts to the column's precision, so a DateTime64(6)
        // or (9) column only keeps its digits if this pass does not drop them.
        let extractor = default_extractor();
        let mut schema = make_datetime_schema(&["seen_at"]);
        schema.columns[0].type_name = "DateTime64(9)".to_string();
        schema.columns[0].parsed_type = ParsedType::parse("DateTime64(9)");
        let col_meta = empty_col_meta();

        for (raw, expected) in [
            (
                br#"{"seen_at": "2026-04-07T17:03:00.123456789+10:00"}"#.as_slice(),
                "2026-04-07T07:03:00.123456789Z",
            ),
            (
                br#"{"seen_at": "2026-04-07T01:33:00.123456-05:30"}"#.as_slice(),
                "2026-04-07T07:03:00.123456Z",
            ),
            (
                br#"{"seen_at": "2026-04-07T07:03:00Z"}"#.as_slice(),
                "2026-04-07T07:03:00.000Z",
            ),
        ] {
            let map = extractor
                .extract(raw, "dfe.events", &schema, &col_meta, None)
                .fields;
            assert_eq!(map.get("seen_at"), Some(&Value::String(expected.into())));
        }
    }

    #[test]
    fn test_datetime_column_rfc3339_is_normalised() {
        // Not only the common header: any DateTime column fed by @source hits
        // the same reader.
        let extractor = default_extractor();
        let raw = br#"{"seen_at": "2026-09-07T05:53:53.385Z"}"#;
        let schema = make_datetime_schema(&["seen_at"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("seen_at"),
            Some(&Value::String("2026-09-07T05:53:53.385Z".into()))
        );
    }

    #[test]
    fn test_epoch_millis_land_as_the_same_instant() {
        let extractor = default_extractor();
        let raw = br#"{"timestamp": 1788760433385}"#;
        let schema = make_datetime_schema(&["_timestamp"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("_timestamp"),
            Some(&Value::String("2026-09-07T05:53:53.385Z".into())),
            "epoch millis are read as the instant they name"
        );
    }

    #[test]
    fn test_string_column_holding_a_timestamp_is_untouched() {
        let extractor = default_extractor();
        let raw = br#"{"observed": "2026-09-07T05:53:53.385Z"}"#;
        let schema = make_schema(&["observed"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("observed"),
            Some(&Value::String("2026-09-07T05:53:53.385Z".into())),
            "a String column keeps the text it was given"
        );
    }

    // ========================================================================
    // A header pass that promotes nothing (#144)
    // ========================================================================

    #[test]
    fn test_non_object_payload_promotes_nothing() {
        let extractor = default_extractor();
        let schema = make_schema(&["message"]);
        let col_meta = empty_col_meta();

        let out = extractor.extract(b"[1,2,3]", "dfe.events", &schema, &col_meta, None);
        assert!(
            out.fields.is_empty(),
            "a non-object payload has no columns to promote"
        );
        assert_eq!(out.empty_reason, Some("payload is not a JSON object"));
    }

    #[test]
    fn test_unparseable_payload_promotes_nothing() {
        let extractor = default_extractor();
        let schema = make_schema(&["message"]);
        let col_meta = empty_col_meta();

        let out = extractor.extract(b"{not json", "dfe.events", &schema, &col_meta, None);
        assert!(
            out.fields.is_empty(),
            "an unparseable payload promotes nothing"
        );
        assert_eq!(out.empty_reason, Some("payload did not parse"));
    }

    #[test]
    fn test_valid_object_matching_no_column_reports_a_reason() {
        // This parses, it is an object, and not one field is a column, so the
        // pass names a reason rather than looking like any other empty pass.
        let extractor = default_extractor();
        let schema = make_schema(&["message"]);
        let col_meta = empty_col_meta();

        let out = extractor.extract(br#"{"other":1}"#, "dfe.events", &schema, &col_meta, None);
        assert!(out.fields.is_empty());
        assert_eq!(
            out.empty_reason,
            Some("no schema column matched the payload"),
            "a valid object promoting nothing must still say why"
        );
    }

    #[test]
    fn test_a_full_pass_reports_no_reason() {
        let extractor = default_extractor();
        let schema = make_schema(&["message"]);
        let col_meta = empty_col_meta();

        let out = extractor.extract(
            br#"{"message":"hi"}"#,
            "dfe.events",
            &schema,
            &col_meta,
            None,
        );
        assert_eq!(out.empty_reason, None);
    }

    // ========================================================================
    // The already-normal date-time value costs no parse and no alloc
    // ========================================================================

    #[test]
    fn test_clickhouse_space_form_is_not_reallocated() {
        let mut map = Map::new();
        map.insert(
            "_timestamp".to_string(),
            Value::String("2026-09-07 05:53:53.385".to_string()),
        );
        let before = map["_timestamp"].as_str().expect("string").as_ptr();

        normalise_datetime(&mut map, "_timestamp");

        let after = map["_timestamp"].as_str().expect("string");
        assert_eq!(after, "2026-09-07 05:53:53.385");
        assert_eq!(
            after.as_ptr(),
            before,
            "the guard path must leave the value where it was, not rebuild it"
        );
    }

    #[test]
    fn test_space_form_survives_a_datetime_column() {
        let extractor = default_extractor();
        let raw = br#"{"seen_at": "2026-09-07 05:53:53.385"}"#;
        let schema = make_datetime_schema(&["seen_at"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("seen_at"),
            Some(&Value::String("2026-09-07 05:53:53.385".into())),
            "ClickHouse's own text form must pass through untouched"
        );
    }

    // ========================================================================
    // Source fields more than one column reads (dfe-engine#456)
    // ========================================================================

    /// The `dfe.proofsyslog` directives, as the loader reads them from the DDL.
    fn syslog_col_meta() -> ColumnMetaCache {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let mut ddl = FxHashMap::default();
        ddl.insert(
            "timestamp".to_string(),
            parse_directives("@source: first(timestamp/@timestamp/time) - Event timestamp"),
        );
        ddl.insert(
            "_timestamp".to_string(),
            parse_directives("@source: first(timestamp/@timestamp/_timestamp) | now()"),
        );
        let cache = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        cache.apply_ddl("dfe.proofsyslog", ddl);
        cache
    }

    #[test]
    fn test_header_and_meta_column_both_fill_from_one_timestamp_field() {
        // One syslog record on dfe.proofsyslog landed _timestamp filled and
        // timestamp NULL: the header column moved "timestamp" out of the
        // payload before the meta column's first(timestamp/@timestamp/time)
        // reached it.
        let extractor = default_extractor();
        let raw = br#"{"timestamp": "2026-09-21T04:45:00Z", "hostname": "proof-host-01"}"#;
        let schema = make_datetime_schema(&["_timestamp", "timestamp"]);
        let col_meta = syslog_col_meta();

        let map = extractor
            .extract(raw, "dfe.proofsyslog", &schema, &col_meta, None)
            .fields;

        assert_eq!(
            map.get("_timestamp"),
            Some(&Value::String("2026-09-21T04:45:00.000Z".into())),
            "the header column still fills"
        );
        assert_eq!(
            map.get("timestamp"),
            Some(&Value::String("2026-09-21T04:45:00.000Z".into())),
            "the meta column reading the same field must fill too, not land NULL"
        );
    }

    #[test]
    fn test_underscore_header_column_leaves_the_plain_field_behind() {
        // The collision is not only `timestamp`: any header column `_foo` reads
        // "foo" before falling back to "_foo", so it can empty the field a
        // plain `foo` column reads.
        let extractor = default_extractor();
        let raw = br#"{"tenant": "acme"}"#;
        let schema = make_schema(&["_tenant", "tenant"]);
        let col_meta = empty_col_meta();

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;

        assert_eq!(map.get("_tenant"), Some(&Value::String("acme".into())));
        assert_eq!(
            map.get("tenant"),
            Some(&Value::String("acme".into())),
            "the stripped-name rule must not empty the field its own column reads"
        );
    }

    #[test]
    fn test_uncontended_path_moves_the_value_rather_than_copying_it() {
        // The move is what keeps the hot path free of a per-row allocation, so
        // the promoted value must be the same buffer the payload held.
        let mut parsed = Map::new();
        parsed.insert("message".to_string(), Value::String("m".repeat(64)));
        let before = parsed["message"].as_str().expect("string").as_ptr();

        let mut map = Map::new();
        let contended = FxHashSet::default();
        assert!(take_path(
            &mut parsed,
            "message",
            "message",
            &mut map,
            &contended
        ));

        assert_eq!(
            map["message"].as_str().expect("string").as_ptr(),
            before,
            "an uncontended field must move, not allocate a copy"
        );
        assert!(
            !parsed.contains_key("message"),
            "a moved field leaves the payload"
        );
    }

    #[test]
    fn test_contended_path_copies_and_leaves_the_field_for_the_next_column() {
        let mut parsed = Map::new();
        parsed.insert("timestamp".to_string(), Value::String("t".repeat(64)));
        let before = parsed["timestamp"].as_str().expect("string").as_ptr();

        let mut map = Map::new();
        let mut contended: FxHashSet<Box<str>> = FxHashSet::default();
        contended.insert(Box::from("timestamp"));
        assert!(take_path(
            &mut parsed,
            "timestamp",
            "_timestamp",
            &mut map,
            &contended
        ));

        assert_ne!(
            map["_timestamp"].as_str().expect("string").as_ptr(),
            before,
            "a shared field is copied"
        );
        assert!(
            parsed.contains_key("timestamp"),
            "the copy must leave the field for the columns that follow"
        );
    }

    #[test]
    fn test_ordinary_schema_shares_no_source_field() {
        // The copy is confined to the collision: with nothing shared the set is
        // empty, so every column takes the move branch.
        let extractor = default_extractor();
        let schema = make_schema(&[
            "_timestamp",
            "_timestamp_received",
            "_source",
            "_org_id",
            "hostname",
            "app_name",
            "message",
        ]);
        let col_meta = empty_col_meta();

        let plan = extractor.plan_for("dfe.events", &schema, &col_meta);
        assert!(
            plan.contended.is_empty(),
            "no column shares a source field here: {:?}",
            plan.contended
        );
    }

    #[test]
    fn test_plan_finds_only_the_shared_path() {
        let extractor = default_extractor();
        let schema = make_datetime_schema(&["_timestamp", "timestamp"]);
        let col_meta = syslog_col_meta();

        let plan = extractor.plan_for("dfe.proofsyslog", &schema, &col_meta);
        let mut shared: Vec<&str> = plan.contended.iter().map(AsRef::as_ref).collect();
        shared.sort_unstable();
        assert_eq!(
            shared,
            vec!["@timestamp", "timestamp"],
            "both spellings are now read by two columns; `time` is read by one and keeps the move"
        );
    }

    #[test]
    fn test_header_and_meta_column_both_fill_from_at_timestamp_498() {
        // The beats case of the shared-field rule: with `@timestamp` the only
        // event time in the payload, the header column must not empty it before
        // the meta column's first(timestamp/@timestamp/time) reaches it.
        let extractor = default_extractor();
        let raw = br#"{"@timestamp": "2024-03-05T01:02:03.456Z", "hostname": "probe498"}"#;
        let schema = make_datetime_schema(&["_timestamp", "timestamp"]);
        let col_meta = syslog_col_meta();

        let map = extractor
            .extract(raw, "dfe.proofsyslog", &schema, &col_meta, None)
            .fields;

        assert_eq!(
            map.get("_timestamp"),
            Some(&Value::String("2024-03-05T01:02:03.456Z".into())),
            "the header column carries the event's own time"
        );
        assert_eq!(
            map.get("timestamp"),
            Some(&Value::String("2024-03-05T01:02:03.456Z".into())),
            "the meta column reading the same field must fill too, not land NULL"
        );
    }

    #[test]
    fn test_plan_rebuilds_when_a_directive_starts_a_collision() {
        use crate::column_meta::parse_directives;
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        let schema = make_schema(&["_timestamp", "event_time"]);
        let col_meta = empty_col_meta();
        let raw = br#"{"timestamp": "2026-09-21 04:45:00.000"}"#;

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert!(
            !map.contains_key("event_time"),
            "event_time reads its own name, which this payload has no field for"
        );

        let mut ddl = FxHashMap::default();
        ddl.insert(
            "event_time".to_string(),
            parse_directives("@source: timestamp"),
        );
        col_meta.apply_ddl("dfe.events", ddl);

        let map = extractor
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("event_time"),
            Some(&Value::String("2026-09-21 04:45:00.000".into())),
            "the plan must rebuild on a directive change, or _timestamp takes the field alone"
        );
        assert_eq!(
            map.get("_timestamp"),
            Some(&Value::String("2026-09-21T04:45:00.000Z".into()))
        );
    }

    #[test]
    fn test_plan_rebuilds_when_a_column_is_added() {
        let extractor = default_extractor();
        let col_meta = empty_col_meta();
        let raw = br#"{"tenant": "acme"}"#;

        let before = make_schema(&["_tenant"]);
        let map = extractor
            .extract(raw, "dfe.events", &before, &col_meta, None)
            .fields;
        assert_eq!(map.get("_tenant"), Some(&Value::String("acme".into())));

        // An ALTER adds the plain column the header column was already reading.
        let after = make_schema(&["_tenant", "tenant"]);
        let map = extractor
            .extract(raw, "dfe.events", &after, &col_meta, None)
            .fields;
        assert_eq!(
            map.get("tenant"),
            Some(&Value::String("acme".into())),
            "a plan keyed on the old column list would miss the new collision"
        );
        assert_eq!(map.get("_tenant"), Some(&Value::String("acme".into())));
    }

    /// `MODIFY COLUMN ... AFTER` moves a column and changes no COMMENT, and a
    /// directive has to follow its column.
    #[test]
    fn a_directive_follows_its_column_when_the_order_changes() {
        let extractor = default_extractor();
        let col_meta = empty_col_meta();
        col_meta.apply_ddl(
            "dfe.events",
            [(
                "a".to_string(),
                crate::column_meta::parse_directives("@skip"),
            )]
            .into_iter()
            .collect(),
        );
        for columns in [["a", "b"], ["b", "a"]] {
            let map = extractor
                .extract(
                    br#"{"a": 1, "b": 2}"#,
                    "dfe.events",
                    &make_schema(&columns),
                    &col_meta,
                    None,
                )
                .fields;
            assert!(
                map.contains_key("b") && !map.contains_key("a"),
                "columns {columns:?} gave {map:?}"
            );
        }
    }

    /// `REMOVE MATERIALIZED` changes no name and no COMMENT, and the column then
    /// reads the field another column was taking alone.
    #[test]
    fn a_column_that_stops_being_generated_fills_once_its_schema_is_read() {
        let extractor = default_extractor();
        let col_meta = empty_col_meta();
        let plain = make_schema(&["_tenant", "tenant"]);
        let mut generated = plain.clone();
        generated.columns[1].default_kind = "MATERIALIZED".to_string();
        for (schema, fills) in [(&generated, false), (&plain, true)] {
            extractor.forget_regenerated("dfe.events", schema);
            let map = extractor
                .extract(
                    br#"{"tenant": "acme"}"#,
                    "dfe.events",
                    schema,
                    &col_meta,
                    None,
                )
                .fields;
            assert!(map.contains_key("_tenant"), "{map:?}");
            assert_eq!(map.contains_key("tenant"), fills, "{map:?}");
        }
    }

    /// A batch reads its plans from the snapshot, never the locked map.
    #[test]
    fn a_record_with_a_plan_in_the_snapshot_leaves_the_shared_map_alone() {
        let extractor = default_extractor();
        let col_meta = empty_col_meta();
        let schema = make_schema(&["host"]);
        let extract = |plans: &PlanSnapshot| {
            extractor.extract_value(
                serde_json::json!({"host": "a"}),
                "dfe.events",
                &schema,
                &col_meta,
                plans,
                None,
                std::iter::empty(),
            );
        };
        extract(&extractor.plans(&col_meta));
        let plans = extractor.plans(&col_meta);
        *extractor.plans.write() = Arc::default();
        extract(&plans);
        assert!(
            extractor.plans.read().is_empty(),
            "the record rebuilt a plan its snapshot holds"
        );
    }

    fn renamed_meta(column: &str, renamed: &str) -> ColumnMetaCache {
        use crate::column_meta::ColumnDirectivesEntry;
        use rustc_hash::FxHashMap;

        let mut config = ColumnDirectivesConfig::default();
        let mut table_cols = FxHashMap::default();
        table_cols.insert(
            column.to_string(),
            ColumnDirectivesEntry {
                renamed: Some(renamed.to_string()),
                ..Default::default()
            },
        );
        config.tables.insert("dfe.events".to_string(), table_cols);
        ColumnMetaCache::new(config)
    }

    /// `first(a/b)` takes the first non-null source, and a null alone takes the
    /// column's `@default`, as the directive reference says.
    #[test]
    fn a_null_source_is_absent_to_first_and_to_the_default() {
        use crate::column_meta::ColumnDirectives;
        use rustc_hash::FxHashMap;

        let extractor = default_extractor();
        let schema = make_schema(&["source.ip"]);
        let col_meta = renamed_meta("source.ip", "first(source_ip/src_ip)");
        let map = extractor
            .extract(
                br#"{"source_ip": null, "src_ip": "10.0.0.1"}"#,
                "dfe.events",
                &schema,
                &col_meta,
                None,
            )
            .fields;
        assert_eq!(
            map.get("source.ip"),
            Some(&Value::String("10.0.0.1".into()))
        );

        let schema = make_schema(&["severity"]);
        let col_meta = empty_col_meta();
        let mut ddl = FxHashMap::default();
        ddl.insert(
            "severity".to_string(),
            ColumnDirectives {
                default: Some(Value::String("unknown".into())),
                ..Default::default()
            },
        );
        col_meta.apply_ddl("dfe.events", ddl);
        let map = extractor
            .extract(
                br#"{"severity": null}"#,
                "dfe.events",
                &schema,
                &col_meta,
                None,
            )
            .fields;
        assert_eq!(map.get("severity"), Some(&Value::String("unknown".into())));
    }

    /// A MATERIALIZED or ALIAS column refuses a supplied value, so a payload
    /// field of the same name is left for `_json` rather than sent.
    #[test]
    fn a_generated_column_takes_nothing_from_the_payload() {
        let extractor = default_extractor();
        let mut schema = make_schema(&["host", "host_upper", "host_alias"]);
        schema.columns[1].default_kind = "MATERIALIZED".to_string();
        schema.columns[2].default_kind = "ALIAS".to_string();
        let map = extractor
            .extract(
                br#"{"host": "a", "host_upper": "A", "host_alias": "a"}"#,
                "dfe.events",
                &schema,
                &empty_col_meta(),
                None,
            )
            .fields;
        assert_eq!(map.get("host"), Some(&Value::String("a".into())));
        assert!(!map.contains_key("host_upper"), "{map:?}");
        assert!(!map.contains_key("host_alias"), "{map:?}");
    }

    fn extractor_with(metadata: &MetadataConfig, dq: &TimestampDqConfig) -> HeaderExtractor {
        HeaderExtractor::new(metadata, &RoutingConfig::default(), dq)
    }

    /// `timestamp_dq` bounds `_timestamp` on this path as on the transformer's:
    /// an event time past `max_future_seconds` lands as the ingest time.
    #[test]
    fn timestamp_dq_bounds_the_extracted_timestamp() {
        let schema = make_datetime_schema(&["_timestamp"]);
        let col_meta = empty_col_meta();
        let raw = br#"{"timestamp": "2099-01-01T00:00:00Z"}"#;
        let dq = TimestampDqConfig {
            max_future_seconds: 600,
            ..TimestampDqConfig::default()
        };

        let checked = extractor_with(&MetadataConfig::default(), &dq)
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        let landed = checked["_timestamp"].as_str().expect("text");
        assert!(
            !landed.starts_with("2099"),
            "a far-future time was kept: {landed}"
        );

        let off = TimestampDqConfig {
            enabled: false,
            ..dq.clone()
        };
        let unchecked = extractor_with(&MetadataConfig::default(), &off)
            .extract(raw, "dfe.events", &schema, &col_meta, None)
            .fields;
        assert!(
            unchecked["_timestamp"]
                .as_str()
                .is_some_and(|t| t.starts_with("2099")),
            "a disabled check keeps the source time: {unchecked:?}"
        );
    }

    /// An instant before year 0 is unparseable on every path, so each path takes its own fallback
    /// and no signed year is written.
    #[test]
    fn an_instant_before_year_zero_is_unparseable_on_every_path() {
        use crate::config::FieldSanitizationConfig;
        use crate::transform::transformer::Transformer;

        /// What a path leaves in `_timestamp`.
        #[derive(Clone, Copy, Debug)]
        enum Landed {
            /// The ingest time.
            Ingest,
            /// The value as it came.
            AsGiven,
            /// This UTC text.
            Utc(&'static str),
        }
        use Landed::{AsGiven, Ingest, Utc};

        // Each row: the input, then what the four paths leave, in the order extractor with
        // timestamp_dq on, extractor off, transformer on, transformer off.
        let cases = [
            (
                serde_json::json!("0000-01-01T00:30:00+01:00"),
                [Ingest, Ingest, Ingest, AsGiven],
            ),
            (
                serde_json::json!("0000-01-01T12:00:00-05:00"),
                [Utc("0000-01-01T17:00:00.000Z"); 4],
            ),
            (
                serde_json::json!("9999-12-31T23:30:00-01:00"),
                [Ingest, AsGiven, Ingest, AsGiven],
            ),
            (
                serde_json::json!("2026-04-07T17:03:00+10:00"),
                [Utc("2026-04-07T07:03:00.000Z"); 4],
            ),
            (
                serde_json::json!(-70_000_000_000_i64),
                [Ingest, AsGiven, Ingest, AsGiven],
            ),
        ];

        let schema = make_datetime_schema(&["_timestamp"]);
        let col_meta = empty_col_meta();
        let metadata = MetadataConfig::default();
        let sanitization = FieldSanitizationConfig::default();
        let off = TimestampDqConfig {
            enabled: false,
            ..TimestampDqConfig::default()
        };
        let extract_on = extractor_with(&metadata, &TimestampDqConfig::default());
        let extract_off = extractor_with(&metadata, &off);
        let transform_on =
            Transformer::new(&TimestampDqConfig::default(), &metadata, &sanitization);
        let transform_off = Transformer::new(&off, &metadata, &sanitization);

        for (input, [ext_on_want, ext_off_want, tx_on_want, tx_off_want]) in cases {
            let object = serde_json::json!({ "timestamp": input.clone() });
            let raw = object.to_string();
            let before = Timestamp::now();
            let ext_on = extract_on
                .extract(raw.as_bytes(), "dfe.events", &schema, &col_meta, None)
                .fields;
            let ext_off = extract_off
                .extract(raw.as_bytes(), "dfe.events", &schema, &col_meta, None)
                .fields;
            let tx_on = transform_on
                .transform_with_raw(object.clone(), None, None)
                .expect("the transform accepts the object");
            let tx_off = transform_off
                .transform_with_raw(object, None, None)
                .expect("the transform accepts the object");
            let after = Timestamp::now();

            let sites = [
                (
                    "extractor, timestamp_dq on",
                    ext_on_want,
                    ext_on.get("_timestamp"),
                ),
                (
                    "extractor, timestamp_dq off",
                    ext_off_want,
                    ext_off.get("_timestamp"),
                ),
                (
                    "transformer, timestamp_dq on",
                    tx_on_want,
                    tx_on.data.get("_timestamp"),
                ),
                (
                    "transformer, timestamp_dq off",
                    tx_off_want,
                    tx_off.data.get("_timestamp"),
                ),
            ];
            for (site, want, got) in sites {
                let holds = match (want, got) {
                    (Ingest, Some(Value::String(text))) => {
                        let at: Timestamp = text.parse().expect("the ingest time reads back");
                        before.as_millisecond() <= at.as_millisecond()
                            && at.as_millisecond() <= after.as_millisecond()
                    }
                    (Ingest, _) => false,
                    (AsGiven, got) => got == Some(&input),
                    (Utc(text), got) => got == Some(&Value::String(text.to_string())),
                };
                assert!(holds, "{site}: {input} landed {got:?}, want {want:?}");
            }

            let warned = !tx_on.warnings.is_empty();
            assert_eq!(
                warned,
                matches!(tx_on_want, Ingest),
                "{input}: transformer warnings {:?}",
                tx_on.warnings
            );
        }
    }

    /// A numeric epoch is read by magnitude, as the encoder reads it, so a
    /// nanosecond stamp inside the bounds keeps every digit.
    #[test]
    fn timestamp_dq_reads_a_numeric_epoch_by_magnitude() {
        let schema = make_datetime_schema(&["_timestamp"]);
        let extractor = extractor_with(&MetadataConfig::default(), &TimestampDqConfig::default());
        for raw in [
            &br#"{"timestamp": 1788760433}"#[..],
            br#"{"timestamp": 1788760433385}"#,
            br#"{"timestamp": 1788760433385000}"#,
            br#"{"timestamp": 1788760433385000000}"#,
        ] {
            let map = extractor
                .extract(raw, "dfe.events", &schema, &empty_col_meta(), None)
                .fields;
            let landed = map["_timestamp"].as_str().expect("text");
            assert!(
                landed.starts_with("2026-09-07T05:53:53"),
                "{raw:?} -> {landed}"
            );
        }
    }

    /// A `_timestamp` the insert cannot read lands as the ingest time, counted by
    /// reason, with `timestamp_dq` on or off. A readable time stays as it came,
    /// and an instant outside the bounds is the check's alone. Any other
    /// date-time column leaves an unreadable value out. A fractional epoch,
    /// which the encoder refuses, lands as the UTC text it names.
    #[test]
    fn an_unreadable_datetime_never_rejects_the_row() {
        use crate::metrics::counting::CountingRecorder;

        enum Want {
            Now(&'static str),
            Kept(&'static str),
        }
        let on = true;
        let off = false;
        let cases: [(bool, &[u8], Want); 21] = [
            (
                on,
                br#"{"timestamp": "0000-00-00 00:00:00.000000"}"#,
                Want::Now("unparseable"),
            ),
            (
                off,
                br#"{"timestamp": "0000-00-00 00:00:00.000000"}"#,
                Want::Now("unparseable"),
            ),
            (on, br#"{"timestamp": ""}"#, Want::Now("unparseable")),
            (off, br#"{"timestamp": ""}"#, Want::Now("unparseable")),
            (
                on,
                br#"{"timestamp": "not a date"}"#,
                Want::Now("unparseable"),
            ),
            (
                off,
                br#"{"timestamp": "not a date"}"#,
                Want::Now("unparseable"),
            ),
            (
                on,
                br#"{"timestamp": "2026-13-45 99:99:99"}"#,
                Want::Now("unparseable"),
            ),
            (
                off,
                br#"{"timestamp": "2026-13-45 99:99:99"}"#,
                Want::Now("unparseable"),
            ),
            (
                off,
                br#"{"timestamp": ["2026-03-15"]}"#,
                Want::Now("unparseable"),
            ),
            (
                on,
                br#"{"timestamp": "2099-01-01T00:00:00Z"}"#,
                Want::Now("out_of_bounds"),
            ),
            (
                off,
                br#"{"timestamp": "2099-01-01T00:00:00Z"}"#,
                Want::Kept("2099-01-01"),
            ),
            (
                on,
                br#"{"timestamp": "2026-03-15 10:30:00.123"}"#,
                Want::Kept("2026-03-15T10:30:00.123Z"),
            ),
            (
                off,
                br#"{"timestamp": "2026-03-15 10:30:00.123"}"#,
                Want::Kept("2026-03-15 10:30:00.123"),
            ),
            (
                off,
                br#"{"timestamp": "2026-03-15T10:30:00.123+10:00"}"#,
                Want::Kept("2026-03-15T00:30:00.123Z"),
            ),
            (
                off,
                br#"{"timestamp": "1788760433"}"#,
                Want::Kept("1788760433"),
            ),
            (
                off,
                br#"{"timestamp": 1788760433}"#,
                Want::Kept("1788760433"),
            ),
            // The encoder takes whole epochs only, so a fractional one lands as the UTC
            // text it names, and a whole float as it came, for the encoder to read by magnitude.
            (
                off,
                br#"{"timestamp": 1788760433.5}"#,
                Want::Kept("2026-09-07T05:53:53.500Z"),
            ),
            (
                on,
                br#"{"timestamp": 1788760433.5}"#,
                Want::Kept("2026-09-07T05:53:53.500Z"),
            ),
            (
                off,
                br#"{"timestamp": 1788760433123.0}"#,
                Want::Kept("1788760433123"),
            ),
            (
                on,
                br#"{"timestamp": 1788760433123.0}"#,
                Want::Kept("2026-09-07T05:53:53.123Z"),
            ),
            (off, br#"{"timestamp": 1e300}"#, Want::Now("unparseable")),
        ];
        let schema = make_datetime_schema(&["_timestamp"]);
        let col_meta = empty_col_meta();
        for (dq_on, raw, want) in cases {
            let dq = TimestampDqConfig {
                enabled: dq_on,
                ..TimestampDqConfig::default()
            };
            let extractor = extractor_with(&MetadataConfig::default(), &dq);
            let recorder = CountingRecorder::default();
            let map = metrics::with_local_recorder(&recorder, || {
                extractor
                    .extract(raw, "dfe.events", &schema, &col_meta, None)
                    .fields
            });
            let label = format!(
                "{} with timestamp_dq on={dq_on}",
                String::from_utf8_lossy(raw)
            );
            let landed = map["_timestamp"].to_string();
            let name = names::TIMESTAMP_REPLACED_TOTAL;
            match want {
                Want::Now(reason) => {
                    let text = map["_timestamp"].as_str().expect("text");
                    let secs = datetime::parse(text).expect("ingest time reads back").secs;
                    assert!(
                        (secs - Timestamp::now().as_second()).abs() < 60,
                        "{label}: not the ingest time: {landed}"
                    );
                    assert_eq!(recorder.labelled(name, "reason", reason), 1, "{label}");
                    assert_eq!(recorder.total(name), 1, "{label}");
                }
                Want::Kept(shown) => {
                    assert!(landed.contains(shown), "{label}: {landed}");
                    assert_eq!(recorder.total(name), 0, "{label}: counted a readable time");
                }
            }
        }

        // pmacct pmbmpd writes 0000-00-00 00:00:00.000000 in its time fields on BMP init and
        // in some route_monitor records. A date-time column other than `_timestamp` leaves
        // the value out, so its NULL or DEFAULT applies and the row encodes.
        use dfe_clickhouse::dynamic::{ColumnDef, DynamicRow};

        let typed = |name: &str, ty: &str, default_kind: &str| ColumnInfo {
            name: name.to_string(),
            type_name: ty.to_string(),
            parsed_type: ParsedType::parse(ty),
            position: 1,
            default_kind: default_kind.to_string(),
            default_expression: if default_kind.is_empty() {
                String::new()
            } else {
                "now64(6)".to_string()
            },
            comment: String::new(),
            is_in_primary_key: false,
            is_in_sorting_key: false,
        };
        let mut bmp = make_schema(&["event_type", "bmp_msg_type", "peer_ip_src"]);
        bmp.columns.extend([
            typed("_timestamp", "DateTime64(3)", ""),
            typed("_timestamp_received", "DateTime64(3)", ""),
            typed("timestamp_arrival", "Nullable(DateTime64(6))", ""),
            typed("timestamp_start", "DateTime64(6)", "DEFAULT"),
            typed("timestamp_last", "DateTime", ""),
        ]);
        let zero = "0000-00-00 00:00:00.000000";
        // (record, columns left out, columns kept, columns counted)
        let bmp_cases: [(String, &[&str], &[&str], u64); 4] = [
            (
                format!(
                    r#"{{"event_type":"log","bmp_msg_type":"init","peer_ip_src":"10.0.0.1","timestamp":"{zero}","timestamp_arrival":"{zero}","timestamp_start":"{zero}","timestamp_last":"{zero}","_timestamp_received":"{zero}"}}"#
                ),
                &["timestamp_arrival", "timestamp_start", "timestamp_last"],
                &["_timestamp", "_timestamp_received"],
                5,
            ),
            (
                format!(
                    r#"{{"event_type":"log","bmp_msg_type":"route_monitor","peer_ip_src":"10.0.0.1","timestamp":"2026-11-25 11:00:00.123456","timestamp_arrival":"2026-11-25 11:00:00.100000","timestamp_start":"{zero}"}}"#
                ),
                &["timestamp_start"],
                &["_timestamp", "timestamp_arrival"],
                1,
            ),
            (
                r#"{"event_type":"log","bmp_msg_type":"route_monitor","peer_ip_src":"10.0.0.1","timestamp":"2026-11-25 11:00:00.123456","timestamp_arrival":"2026-11-25 11:00:00.100000","timestamp_start":"2026-11-25 10:00:00","timestamp_last":1788760433}"#.to_string(),
                &[],
                &["_timestamp", "timestamp_arrival", "timestamp_start", "timestamp_last"],
                0,
            ),
            (
                r#"{"event_type":"log","bmp_msg_type":"route_monitor","peer_ip_src":"10.0.0.1","timestamp":"2026-11-25 11:00:00.123456","timestamp_arrival":1764068400.25,"timestamp_start":"2026-11-25 10:00:00","timestamp_last":1e300,"_timestamp_received":1764068400.5}"#.to_string(),
                &["timestamp_last"],
                &["_timestamp", "_timestamp_received", "timestamp_arrival", "timestamp_start"],
                1,
            ),
        ];
        let columns: Vec<ColumnDef> = bmp
            .columns
            .iter()
            .map(|c| ColumnDef::with_default_kind(&c.name, &c.type_name, &c.default_kind))
            .collect();
        let encodes = |row: &Map<String, Value>| {
            let insert: Vec<ColumnDef> = columns
                .iter()
                .filter(|c| row.contains_key(&c.name) || !c.has_default)
                .cloned()
                .collect();
            DynamicRow::new(row, &insert).encode().map(|_| insert.len())
        };
        let extractor = default_extractor();
        for (raw, left_out, kept, counted) in bmp_cases {
            let recorder = CountingRecorder::default();
            let map = metrics::with_local_recorder(&recorder, || {
                extractor
                    .extract(raw.as_bytes(), "dfe.bmp", &bmp, &col_meta, None)
                    .fields
            });
            for name in left_out {
                assert!(
                    !map.contains_key(*name),
                    "{name} was kept in {raw}: {map:?}"
                );
            }
            for name in kept {
                assert!(
                    map.contains_key(*name),
                    "{name} was dropped from {raw}: {map:?}"
                );
            }
            let recorded = recorder.total(names::TIMESTAMP_REPLACED_TOTAL);
            assert_eq!(recorded, counted, "replaced count for {raw}");
            for name in left_out {
                assert_eq!(
                    recorder.labelled(names::TIMESTAMP_REPLACED_TOTAL, "column", name),
                    1,
                    "{name} in {raw}"
                );
            }
            let landed = encodes(&map);
            assert!(landed.is_ok(), "{raw} was rejected: {landed:?}");
            if left_out.contains(&"timestamp_start") {
                let omitted = columns.len() - landed.expect("encodes");
                assert_eq!(
                    omitted, 1,
                    "the DEFAULT column leaves the INSERT's column list"
                );
            }
            if counted > 0 {
                let source: Map<String, Value> =
                    serde_json::from_str(&raw).expect("record is an object");
                assert!(encodes(&source).is_err(), "{raw} encoded without the fix");
            }
        }
    }

    /// A sender's `_tags` object wins over an ECS `tags` array in the same record,
    /// with a directive on the column and without one.
    #[test]
    fn a_tags_object_wins_over_an_ecs_tags_array() {
        let directed = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        directed.apply_ddl(
            "dfe.events",
            rustc_hash::FxHashMap::from_iter([(
                "_tags".to_string(),
                crate::column_meta::parse_directives(
                    "@source: first(_tags/tags/meta/metadata.tags) - Event metadata tags",
                ),
            )]),
        );
        let schema = make_schema(&["_tags"]);
        for (raw, want) in [
            (
                r#"{"tags": ["forwarded"], "_tags": {"env": "prod"}}"#,
                serde_json::json!({"env": "prod"}),
            ),
            (
                r#"{"tags": ["forwarded"]}"#,
                serde_json::json!(["forwarded"]),
            ),
        ] {
            for col_meta in [&empty_col_meta(), &directed] {
                let fields = default_extractor()
                    .extract(raw.as_bytes(), "dfe.events", &schema, col_meta, None)
                    .fields;
                assert_eq!(fields.get("_tags"), Some(&want), "{raw}");
            }
        }
    }

    /// `drop_tags` leaves the tags column empty, and `tags_fields` names where
    /// it reads from when it is kept.
    #[test]
    fn the_tags_column_follows_the_tags_policy() {
        let schema = make_schema(&["_tags", "host"]);
        let raw = br#"{"meta": {"env": "prod"}, "host": "a"}"#;
        let dq = TimestampDqConfig::default();

        let kept = extractor_with(&MetadataConfig::default(), &dq)
            .extract(raw, "dfe.events", &schema, &empty_col_meta(), None)
            .fields;
        assert_eq!(kept.get("_tags"), Some(&serde_json::json!({"env": "prod"})));

        let metadata = MetadataConfig {
            drop_tags: true,
            ..MetadataConfig::default()
        };
        let dropped = extractor_with(&metadata, &dq)
            .extract(
                br#"{"tags": ["a"], "host": "a"}"#,
                "dfe.events",
                &schema,
                &empty_col_meta(),
                None,
            )
            .fields;
        assert!(!dropped.contains_key("_tags"), "{dropped:?}");
    }

    /// The raw column takes the record's own raw field, then the fields
    /// `metadata.raw_source_fields` names, of which the default names none.
    #[test]
    fn the_raw_column_reads_the_configured_source_fields() {
        let schema = make_schema(&["_raw"]);
        let promoting = MetadataConfig {
            raw_source_fields: vec!["logoriginal".to_string()],
            ..MetadataConfig::default()
        };
        let dq = TimestampDqConfig::default();
        let cases: [(&MetadataConfig, &[u8], Option<&str>); 6] = [
            (
                &MetadataConfig::default(),
                br#"{"logoriginal": "<134>sshd: ok"}"#,
                None,
            ),
            (
                &MetadataConfig::default(),
                br#"{"_raw": "own", "logoriginal": "other"}"#,
                Some("own"),
            ),
            (&MetadataConfig::default(), br#"{"event": "login"}"#, None),
            (
                &promoting,
                br#"{"logoriginal": "<134>sshd: ok"}"#,
                Some("<134>sshd: ok"),
            ),
            (
                &promoting,
                br#"{"_raw": "own", "logoriginal": "other"}"#,
                Some("own"),
            ),
            (&promoting, br#"{"event": "login"}"#, None),
        ];
        for (metadata, raw, want) in cases {
            let map = extractor_with(metadata, &dq)
                .extract(raw, "dfe.events", &schema, &empty_col_meta(), None)
                .fields;
            assert_eq!(
                map.get("_raw").and_then(Value::as_str),
                want,
                "{} with raw_source_fields {:?}",
                String::from_utf8_lossy(raw),
                metadata.raw_source_fields
            );
        }
    }

    /// A zoned time keeps its zone through extraction, so the `JSONEachRow`
    /// shaping step sends the instant rather than text a non-UTC column would
    /// read in its own zone.
    #[test]
    fn a_zoned_time_reaches_the_shaping_step_as_the_same_instant() {
        let schema = make_datetime_schema(&["_timestamp"]);
        let map = default_extractor()
            .extract(
                br#"{"timestamp": "2026-09-07T15:53:53.385+10:00"}"#,
                "dfe.events",
                &schema,
                &empty_col_meta(),
                None,
            )
            .fields;
        let mut value = map["_timestamp"].clone();
        let sydney = ParsedType::parse("DateTime64(3, 'Australia/Sydney')");
        dfe_clickhouse::dynamic::shape_for_type(&mut value, &sydney);
        assert_eq!(value, Value::String("1788760433.385".into()));
    }

    /// A table with no `_json` column names the fields that land nowhere, so
    /// the caller can count them. DFE's own `_` fields and a table that keeps
    /// the whole payload report none.
    #[test]
    fn fields_no_column_holds_are_named_when_nothing_keeps_the_payload() {
        let raw =
            br#"{"MetricName": "m", "ScopeName": "s", "_otel_metric_type": "sum", "Resource": {}}"#;
        let extractor = default_extractor();
        let schema = make_schema(&["MetricName"]);
        let got = extractor.extract(raw, "dfe.events", &schema, &empty_col_meta(), None);
        assert_eq!(got.unstored, ["ScopeName"]);

        let schema = make_schema(&["MetricName", "_json"]);
        let got = extractor.extract(raw, "dfe.events", &schema, &empty_col_meta(), None);
        assert!(got.unstored.is_empty(), "{:?}", got.unstored);
    }
}
