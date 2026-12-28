// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-loader
// File:      src/buffer/manager.rs
// Purpose:   Per-table row buffer manager with flush thresholds
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Per-table row buffer manager.
//!
//! Each destination table (db.table) has its own row buffer for schema uniformity.
//! Rows are accumulated as `Map<String, Value>` and handed over to insert when
//! thresholds are reached.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use compact_str::CompactString;
use rustc_hash::{FxHashMap, FxHashSet};
use scalo::transport::KafkaToken;
use serde_json::{Map, Value};
use tracing::debug;

use crate::config::BufferConfig;

type BufferBuildResult = (
    Vec<Map<String, Value>>,
    Vec<KafkaOffset>,
    Vec<Bytes>,
    Vec<u64>,
);

/// Kafka offset metadata for at-least-once delivery.
///
/// Uses `Arc<str>` for topic to avoid cloning the topic string for every message.
/// Most messages from the same Kafka partition share the same topic name.
#[derive(Debug, Clone)]
pub struct KafkaOffset {
    pub topic: Arc<str>,
    pub partition: i32,
    pub offset: i64,
    /// The token the Kafka receive handed out with the record, which knows the
    /// partition assignment that read it. `None` for a record no Kafka receive
    /// read.
    pub token: Option<KafkaToken>,
}

impl KafkaOffset {
    /// Create a new `KafkaOffset`, sharing the topic where it is given an `Arc`
    #[inline]
    pub fn new(topic: impl Into<Arc<str>>, partition: i32, offset: i64) -> Self {
        Self {
            topic: topic.into(),
            partition,
            offset,
            token: None,
        }
    }

    /// The token to commit this offset with: the one its receive handed out,
    /// else one built from the offset, which scalo takes as read under the
    /// partition's current assignment.
    #[must_use]
    pub fn commit_token(&self) -> KafkaToken {
        self.token.clone().unwrap_or_else(|| {
            KafkaToken::new(Arc::clone(&self.topic), self.partition, self.offset)
        })
    }

    /// `offset` on this one's partition, read under the same lease.
    pub(crate) fn at(&self, offset: i64) -> Self {
        let topic = &self.topic;
        let token = self.token.as_ref().map(|token| {
            let read_under = token.assignment();
            KafkaToken::with_assignment(Arc::clone(topic), self.partition, offset, read_under)
        });
        Self {
            token,
            ..Self::new(Arc::clone(topic), self.partition, offset)
        }
    }

    pub(crate) fn place(&self) -> (&str, i32, i64) {
        (&self.topic, self.partition, self.offset)
    }

    /// Whether this offset was read from `topic`/`partition`.
    #[inline]
    pub fn is_from(&self, topic: &str, partition: i32) -> bool {
        self.partition == partition && &*self.topic == topic
    }
}

/// The item with the lowest offset on each topic partition, where `place` names
/// an item's topic, partition and offset.
pub(crate) fn lowest_per_partition<'a, T>(
    items: impl IntoIterator<Item = &'a T>,
    place: impl Fn(&'a T) -> (&'a str, i32, i64),
) -> FxHashMap<(&'a str, i32), &'a T> {
    let mut lowest: FxHashMap<(&str, i32), &T> = FxHashMap::default();
    for item in items {
        let (topic, partition, offset) = place(item);
        lowest
            .entry((topic, partition))
            .and_modify(|low| {
                if offset < place(*low).2 {
                    *low = item;
                }
            })
            .or_insert(item);
    }
    lowest
}

/// The lowest of `offsets` on each topic partition.
pub(crate) fn lowest_offsets<'a>(
    offsets: impl IntoIterator<Item = &'a KafkaOffset>,
) -> Vec<KafkaOffset> {
    lowest_per_partition(offsets, KafkaOffset::place)
        .into_values()
        .cloned()
        .collect()
}

/// What purging one partition took out of the places that hold its rows.
#[derive(Debug, Default)]
pub struct Purged {
    /// Offsets of the records the rows came from: a record split into several
    /// rows counts once.
    offsets: FxHashSet<i64>,
    /// Payload bytes the memory guard tracked for the removed rows.
    pub bytes: u64,
}

impl Purged {
    /// Count one removed row of the record at `offset`, holding `bytes` of
    /// tracked payload.
    pub fn record(&mut self, offset: i64, bytes: u64) {
        self.offsets.insert(offset);
        self.bytes += bytes;
    }

    /// Records the removed rows came from.
    pub fn records(&self) -> u64 {
        self.offsets.len() as u64
    }
}

/// The per-row columns a buffer and a flush batch keep aligned by index.
struct RowColumns<'a> {
    rows: &'a mut Vec<Map<String, Value>>,
    offsets: &'a mut Vec<KafkaOffset>,
    raw: &'a mut Vec<Bytes>,
    reserved: &'a mut Vec<u64>,
}

/// Remove every row read from `topic`/`partition`, keeping the columns
/// aligned by index and adding each row's reservation to `purged`.
fn purge_rows(columns: RowColumns<'_>, topic: &str, partition: i32, purged: &mut Purged) {
    let RowColumns {
        rows,
        offsets,
        raw,
        reserved,
    } = columns;
    // A row pushed without an offset names no partition, and leaves `offsets`
    // shorter than `rows`, so no index lines them up.
    let len = rows.len();
    if offsets.len() != len || raw.len() != len || reserved.len() != len {
        return;
    }
    if !offsets.iter().any(|off| off.is_from(topic, partition)) {
        return;
    }
    let mut kept = 0;
    for i in 0..len {
        if offsets[i].is_from(topic, partition) {
            purged.record(offsets[i].offset, reserved[i]);
            continue;
        }
        rows.swap(kept, i);
        offsets.swap(kept, i);
        raw.swap(kept, i);
        reserved.swap(kept, i);
        kept += 1;
    }
    rows.truncate(kept);
    offsets.truncate(kept);
    raw.truncate(kept);
    reserved.truncate(kept);
}

/// Data ready to be flushed to `ClickHouse` (`JSONEachRow`).
///
/// Uses `CompactString` for table names (stack-allocated for ≤24 bytes).
/// Typical "db.table" names fit in ~20 bytes, avoiding heap allocation.
///
/// `raw_payloads` is parallel to `rows`: each entry is the original Kafka message
/// bytes (always JSON after format normalisation). Spliced as `_json` at serialisation
/// time — zero-copy for the fast path (no `_json` key collision in source).
#[derive(Debug)]
pub struct FlushBatch {
    /// Destination table name (db.table) - stack-allocated for short names
    pub table: CompactString,
    /// Promoted schema columns + common header fields (NOT the full payload)
    pub rows: Vec<Map<String, Value>>,
    /// Kafka offsets for acknowledgment after successful insert
    pub offsets: Vec<KafkaOffset>,
    /// Raw payload bytes (JSON) parallel to rows — spliced as `_json` at flush time
    pub raw_payloads: Vec<Bytes>,
    /// Bytes the memory guard holds for each row, parallel to rows, released
    /// once the row leaves the loader whatever its capture mode kept.
    pub reserved: Vec<u64>,
}

impl FlushBatch {
    /// Bytes the memory guard holds for the batch's rows.
    pub fn reserved_bytes(&self) -> u64 {
        self.reserved.iter().sum()
    }

    /// Move the rows at `picked` into a batch of their own, leaving an empty row
    /// in the place of each.
    #[must_use]
    pub fn take_rows(&mut self, picked: &[usize]) -> Self {
        // `offsets`, `raw_payloads` and `reserved` can each be empty.
        fn at<T: Clone>(column: &[T], picked: &[usize]) -> Vec<T> {
            picked
                .iter()
                .filter_map(|&row| column.get(row).cloned())
                .collect()
        }
        Self {
            table: self.table.clone(),
            rows: picked
                .iter()
                .filter_map(|&row| self.rows.get_mut(row).map(std::mem::take))
                .collect(),
            offsets: at(&self.offsets, picked),
            raw_payloads: at(&self.raw_payloads, picked),
            reserved: at(&self.reserved, picked),
        }
    }

    /// Remove every row read from `topic`/`partition`, adding each to `purged`.
    pub fn purge_partition(&mut self, topic: &str, partition: i32, purged: &mut Purged) {
        purge_rows(
            RowColumns {
                rows: &mut self.rows,
                offsets: &mut self.offsets,
                raw: &mut self.raw_payloads,
                reserved: &mut self.reserved,
            },
            topic,
            partition,
            purged,
        );
    }
}

/// Per-table buffer tracking pending rows, raw payloads, and Kafka offsets
struct TableBuffer {
    /// Promoted schema columns + common header fields
    rows: Vec<Map<String, Value>>,
    /// Kafka offsets for messages in this buffer
    offsets: Vec<KafkaOffset>,
    /// Raw JSON bytes parallel to rows — zero-copy Arc for _json splice
    raw_payloads: Vec<Bytes>,
    /// Memory-guard bytes held for each row, parallel to rows
    reserved: Vec<u64>,
    /// Input bytes of the buffered rows, the `flush_bytes` trigger's count
    bytes: u64,
    /// Memory the rows' values take
    cost: u64,
    /// Created timestamp
    created_at: Instant,
}

impl TableBuffer {
    fn new(batch_size: usize) -> Self {
        Self {
            rows: Vec::with_capacity(batch_size),
            offsets: Vec::new(),
            raw_payloads: Vec::with_capacity(batch_size),
            reserved: Vec::with_capacity(batch_size),
            bytes: 0,
            cost: 0,
            created_at: Instant::now(),
        }
    }

    /// Input bytes a row counts for: what its message reserved on receipt, else
    /// its raw payload.
    fn row_bytes(reserved: u64, raw: &[u8]) -> u64 {
        reserved.max(raw.len() as u64)
    }

    fn push(
        &mut self,
        data: Map<String, Value>,
        offset: Option<KafkaOffset>,
        raw: Option<Bytes>,
        reserved: u64,
        cost: u64,
    ) {
        self.cost += cost;
        self.rows.push(data);
        if let Some(off) = offset {
            self.offsets.push(off);
        }
        // Always push to keep raw_payloads parallel with rows.
        // Empty slice for transformer-path rows (they already have _json in the map).
        let raw = raw.unwrap_or_default();
        self.bytes += Self::row_bytes(reserved, &raw);
        self.raw_payloads.push(raw);
        self.reserved.push(reserved);
    }

    /// What the buffer has reached, if any trigger: rows, bytes or age.
    fn trigger(&self, thresholds: &Thresholds) -> Option<&'static str> {
        if self.rows.len() >= thresholds.rows {
            Some("records")
        } else if self.bytes >= thresholds.bytes {
            Some("bytes")
        } else if self.created_at.elapsed().as_secs() >= thresholds.age_secs {
            Some("age")
        } else {
            None
        }
    }

    fn build(&mut self) -> Option<BufferBuildResult> {
        if self.rows.is_empty() {
            return None;
        }

        let rows = std::mem::take(&mut self.rows);
        let offsets = std::mem::take(&mut self.offsets);
        let raw_payloads = std::mem::take(&mut self.raw_payloads);
        let reserved = std::mem::take(&mut self.reserved);
        self.bytes = 0;
        self.cost = 0;
        self.created_at = Instant::now();
        Some((rows, offsets, raw_payloads, reserved))
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    /// The buffered input bytes, for stats.
    fn bytes_usize(&self) -> usize {
        usize::try_from(self.bytes).unwrap_or(usize::MAX)
    }

    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn purge_partition(&mut self, topic: &str, partition: i32, purged: &mut Purged) {
        purge_rows(
            RowColumns {
                rows: &mut self.rows,
                offsets: &mut self.offsets,
                raw: &mut self.raw_payloads,
                reserved: &mut self.reserved,
            },
            topic,
            partition,
            purged,
        );
        self.bytes = self
            .reserved
            .iter()
            .zip(&self.raw_payloads)
            .map(|(reserved, raw)| Self::row_bytes(*reserved, raw))
            .sum();
        self.cost = crate::payload::cost::rows_cost(&self.rows);
    }
}

/// The flush triggers a buffer is checked against.
#[derive(Debug, Clone, Copy)]
struct Thresholds {
    rows: usize,
    bytes: u64,
    age_secs: u64,
}

impl From<&BufferConfig> for Thresholds {
    fn from(config: &BufferConfig) -> Self {
        Self {
            rows: config.flush_rows,
            bytes: config.flush_bytes as u64,
            age_secs: config.flush_age_secs,
        }
    }
}

/// Buffer statistics
#[derive(Debug, Clone, Default)]
pub struct BufferStats {
    pub pending_rows: usize,
    pub pending_bytes: usize,
    pub pending_chunks: usize,
    pub table_count: usize,
}

/// Per-table row buffer manager.
///
/// Each destination table (db.table) has its own row buffer.
/// Rows are accumulated as `Map<String, Value>` and flushed when the row
/// count, input bytes or age threshold is reached.
pub struct BufferManager {
    /// Per-table buffers: key is "db.table"
    buffers: FxHashMap<String, TableBuffer>,
    /// Batch size per table buffer
    batch_size: usize,
    /// Flush triggers
    thresholds: Thresholds,
}

impl BufferManager {
    /// Create a new buffer manager with config
    pub fn new(config: &BufferConfig) -> Self {
        Self {
            buffers: FxHashMap::default(),
            batch_size: config.flush_rows.max(100),
            thresholds: Thresholds::from(config),
        }
    }

    /// Update buffer thresholds from new config (hot-reload safe).
    ///
    /// Updates flush thresholds without clearing existing buffers.
    pub fn update_config(&mut self, config: &BufferConfig) {
        self.batch_size = config.flush_rows.max(100);
        self.thresholds = Thresholds::from(config);
    }

    /// Push a promoted row the memory guard holds no bytes for.
    ///
    /// `data` contains only schema-promoted columns and common header fields.
    /// `raw` is the original JSON bytes (Arc shared from message receipt) —
    /// carried alongside the promoted row and spliced as `_json` at flush time.
    #[inline]
    pub fn push(
        &mut self,
        table: &str,
        data: Map<String, Value>,
        offset: Option<KafkaOffset>,
        raw: Option<Bytes>,
    ) {
        self.push_reserved(table, data, offset, raw, 0, 0);
    }

    /// Push a promoted row the memory guard holds `reserved` bytes for, which
    /// the flush or purge that takes the row out releases, and whose values
    /// take `cost` bytes of memory.
    #[inline]
    pub fn push_reserved(
        &mut self,
        table: &str,
        data: Map<String, Value>,
        offset: Option<KafkaOffset>,
        raw: Option<Bytes>,
        reserved: u64,
        cost: u64,
    ) {
        // Fast path: table already exists (common case after first message)
        if let Some(buffer) = self.buffers.get_mut(table) {
            buffer.push(data, offset, raw, reserved, cost);
            return;
        }

        // Slow path: new table — allocate key and create buffer
        let mut buffer = TableBuffer::new(self.batch_size);
        buffer.push(data, offset, raw, reserved, cost);
        self.buffers.insert(table.to_string(), buffer);
    }

    /// Get batches ready for flush.
    ///
    /// Single-pass over buffers — no count pre-pass.
    /// Returns an empty Vec when nothing is ready (caller should check `!batches.is_empty()`).
    pub fn get_ready_for_flush(&mut self) -> Vec<FlushBatch> {
        let thresholds = self.thresholds;
        let mut flush_batches = Vec::new();

        for (table, buffer) in &mut self.buffers {
            if let Some(trigger) = buffer.trigger(&thresholds) {
                let bytes = buffer.bytes;
                if let Some((rows, offsets, raw_payloads, reserved)) = buffer.build() {
                    debug!(
                        table = %table,
                        rows = rows.len(),
                        bytes = bytes,
                        trigger = trigger,
                        "Buffer flush triggered"
                    );
                    flush_batches.push(FlushBatch {
                        table: CompactString::from(table.as_str()),
                        rows,
                        offsets,
                        raw_payloads,
                        reserved,
                    });
                }
            }
        }
        self.drop_empty();
        flush_batches
    }

    /// Drop the buffers a flush emptied. A table that sends again gets a new
    /// one, so an idle table holds no row-sized allocation.
    fn drop_empty(&mut self) {
        self.buffers.retain(|_, buffer| !buffer.is_empty());
    }

    /// Flush all buffers (for shutdown)
    pub fn flush_all(&mut self) -> Vec<FlushBatch> {
        self.take_matching(|_| true)
    }

    /// Take every buffer not flushed for at least `age`, whatever its size.
    ///
    /// Rows whose sender is waiting on them go at this shorter age rather than
    /// `flush_age_secs`, so the sender is not held for a batch to fill.
    pub fn take_older_than(&mut self, age: Duration) -> Vec<FlushBatch> {
        self.take_matching(|buffer| buffer.created_at.elapsed() >= age)
    }

    /// Take every non-empty buffer `take` selects.
    fn take_matching(&mut self, take: impl Fn(&TableBuffer) -> bool) -> Vec<FlushBatch> {
        let mut flush_batches = Vec::new();
        for (table, buffer) in &mut self.buffers {
            if !take(buffer) {
                continue;
            }
            if let Some((rows, offsets, raw_payloads, reserved)) = buffer.build() {
                flush_batches.push(FlushBatch {
                    table: CompactString::from(table.as_str()),
                    rows,
                    offsets,
                    raw_payloads,
                    reserved,
                });
            }
        }
        self.drop_empty();
        flush_batches
    }

    /// Get buffer statistics
    pub fn stats(&self) -> BufferStats {
        let mut stats = BufferStats {
            table_count: self.buffers.len(),
            ..Default::default()
        };

        for buffer in self.buffers.values() {
            stats.pending_rows += buffer.len();
            stats.pending_chunks += usize::from(!buffer.is_empty());
        }
        stats.pending_bytes = self.pending_bytes();

        stats
    }

    /// Per-table buffer stats for metrics emission.
    ///
    /// Returns `(table_name, rows, input_bytes)` for each active buffer.
    pub fn per_table_stats(&self) -> Vec<(&str, usize, usize)> {
        self.buffers
            .iter()
            .map(|(table, buf)| (table.as_str(), buf.len(), buf.bytes_usize()))
            .collect()
    }

    /// Lowest still-buffered offset on each `(topic, partition)`.
    ///
    /// A Kafka commit is a per-partition watermark while a buffer is per table,
    /// so one partition's offsets sit across buffers that age independently and
    /// a watermark committed past a row still only in memory loses it to a
    /// crash.
    ///
    /// Scans the residual buffers once per flush cycle rather than tracking a
    /// minimum on `push`, keeping the per-message path free of the bookkeeping.
    pub fn lowest_pending_offsets(&self) -> Vec<KafkaOffset> {
        lowest_offsets(self.buffers.values().flat_map(|buffer| &buffer.offsets))
    }

    /// Remove every buffered row read from `topic`/`partition`, from whichever
    /// table buffers it, adding each to `purged`.
    pub fn purge_partition(&mut self, topic: &str, partition: i32, purged: &mut Purged) {
        for buffer in self.buffers.values_mut() {
            buffer.purge_partition(topic, partition, purged);
        }
    }

    /// Memory the values of every buffered row take.
    pub fn pending_cost(&self) -> u64 {
        self.buffers.values().map(|buffer| buffer.cost).sum()
    }

    /// Get total pending row count
    pub fn pending_rows(&self) -> usize {
        self.buffers.values().map(TableBuffer::len).sum()
    }

    /// Input bytes of every buffered row, the count `flush_bytes` is checked against.
    pub fn pending_bytes(&self) -> usize {
        self.buffers.values().map(TableBuffer::bytes_usize).sum()
    }

    /// Clear all buffers
    pub fn clear(&mut self) {
        self.buffers.clear();
    }
}

impl Default for BufferManager {
    fn default() -> Self {
        Self {
            buffers: FxHashMap::default(),
            batch_size: 1000,
            thresholds: Thresholds::from(&BufferConfig::default()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BufferConfig;
    use serde_json::json;
    use std::sync::Arc;

    impl BufferManager {
        /// Whether any buffer is due, without taking it.
        fn should_flush(&self) -> bool {
            self.buffers
                .values()
                .any(|buf| buf.trigger(&self.thresholds).is_some())
        }
    }

    fn test_config() -> BufferConfig {
        BufferConfig {
            flush_bytes: 1024 * 1024,
            flush_rows: 5,
            flush_age_secs: 10,
        }
    }

    #[test]
    fn test_buffer_manager_push() {
        let mut manager = BufferManager::new(&test_config());

        let data1 = json!({"id": 1, "name": "foo"}).as_object().unwrap().clone();
        let data2 = json!({"id": 2, "name": "bar"}).as_object().unwrap().clone();

        manager.push("db.table_a", data1, None, None);
        manager.push("db.table_b", data2, None, None);

        assert_eq!(manager.pending_rows(), 2);
        assert_eq!(manager.stats().table_count, 2);
    }

    /// A table flushed and then idle keeps no buffer, so tables seen once
    /// hold no row-sized allocation and drop out of every buffer scan.
    #[test]
    fn a_flushed_table_keeps_no_buffer() {
        let mut manager = BufferManager::new(&test_config());
        for t in 0..100 {
            for i in 0..5 {
                let data = json!({"id": i}).as_object().unwrap().clone();
                manager.push(&format!("db.t{t}"), data, None, None);
            }
        }
        assert_eq!(manager.get_ready_for_flush().len(), 100);
        assert_eq!(
            manager.stats().table_count,
            0,
            "flushed tables keep their buffers"
        );

        let data = json!({"id": 1}).as_object().unwrap().clone();
        manager.push("db.t0", data, None, None);
        assert_eq!(manager.flush_all().len(), 1);
        assert_eq!(manager.stats().table_count, 0);
    }

    #[test]
    fn test_buffer_manager_flush_threshold() {
        let mut manager = BufferManager::new(&test_config());

        for i in 0..6 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            manager.push("db.events", data, None, None);
        }

        let batches = manager.get_ready_for_flush();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].table, "db.events");
        assert_eq!(batches[0].rows.len(), 6);
    }

    #[test]
    fn test_buffer_manager_per_table_isolation() {
        let mut manager = BufferManager::new(&test_config());

        for i in 0..3 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            manager.push("db.table_a", data, None, None);
        }
        for i in 0..2 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            manager.push("db.table_b", data, None, None);
        }

        assert_eq!(manager.pending_rows(), 5);

        for i in 3..6 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            manager.push("db.table_a", data, None, None);
        }

        let batches = manager.get_ready_for_flush();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].table, "db.table_a");
        assert_eq!(batches[0].rows.len(), 6);

        // table_b still has 2 pending
        assert_eq!(manager.pending_rows(), 2);
    }

    #[test]
    fn test_buffer_manager_flush_all() {
        let mut manager = BufferManager::new(&test_config());

        for i in 0..3 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            manager.push("db.table_a", data, None, None);
        }
        for i in 0..2 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            manager.push("db.table_b", data, None, None);
        }

        let batches = manager.flush_all();
        assert_eq!(batches.len(), 2);

        assert_eq!(manager.pending_rows(), 0);
    }

    #[test]
    fn an_early_take_leaves_buffers_younger_than_its_age() {
        let mut manager = BufferManager::new(&test_config());
        let row = || json!({"id": 1}).as_object().unwrap().clone();
        manager.push("db.old", row(), None, None);
        std::thread::sleep(Duration::from_millis(60));
        manager.push("db.young", row(), None, None);

        let batches = manager.take_older_than(Duration::from_millis(50));
        let tables: Vec<&str> = batches.iter().map(|b| b.table.as_str()).collect();
        assert_eq!(
            tables,
            ["db.old"],
            "one row, far under flush_rows, still goes"
        );
        assert!(
            manager.get_ready_for_flush().is_empty(),
            "neither buffer is due by the configured thresholds"
        );
        assert_eq!(manager.pending_rows(), 1, "the young buffer keeps its row");
        assert_eq!(manager.take_older_than(Duration::ZERO).len(), 1);
        assert!(
            manager.take_older_than(Duration::ZERO).is_empty(),
            "an empty buffer yields no batch"
        );
    }

    #[test]
    fn test_kafka_offset_tracking() {
        let mut manager = BufferManager::new(&test_config());

        let topic: Arc<str> = Arc::from("test");
        let offset1 = KafkaOffset::new(topic.clone(), 0, 100);
        let offset2 = KafkaOffset::new(topic, 0, 101);

        let data1 = json!({"id": 1}).as_object().unwrap().clone();
        let data2 = json!({"id": 2}).as_object().unwrap().clone();

        manager.push("db.events", data1, Some(offset1), None);
        manager.push("db.events", data2, Some(offset2), None);

        for i in 3..7 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            manager.push("db.events", data, None, None);
        }

        let batches = manager.get_ready_for_flush();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].offsets.len(), 2);
        assert_eq!(batches[0].offsets[0].offset, 100);
        assert_eq!(batches[0].offsets[1].offset, 101);
    }

    #[test]
    fn test_buffer_manager_update_config() {
        let config = test_config();
        let mut manager = BufferManager::new(&config);

        assert_eq!(manager.thresholds.rows, 5);

        let data = json!({"id": 1}).as_object().unwrap().clone();
        manager.push("db.events", data, None, None);
        assert_eq!(manager.pending_rows(), 1);

        let new_config = BufferConfig {
            flush_rows: 100,
            flush_bytes: 2 * 1024 * 1024,
            flush_age_secs: 30,
        };
        manager.update_config(&new_config);

        assert_eq!(manager.thresholds.rows, 100);
        assert_eq!(manager.thresholds.bytes, 2 * 1024 * 1024);
        assert_eq!(manager.thresholds.age_secs, 30);
        assert_eq!(manager.pending_rows(), 1);
    }

    #[test]
    fn test_raw_payloads_parallel_with_rows() {
        // raw_payloads must always be the same length as rows — even when some
        // rows come via the transformer path (no raw payload). Empty Bytes
        // entries mark transformer-path rows.
        let mut manager = BufferManager::new(&test_config());

        // Extractor-path row: has raw payload
        let extractor_row = json!({"severity": "high"}).as_object().unwrap().clone();
        let raw: Bytes = Bytes::from_static(br#"{"severity":"high","extra":"data"}"#);
        manager.push("db.events", extractor_row, None, Some(raw));

        // Transformer-path row: no raw payload
        let transformer_row = json!({"severity": "low", "_json": "{}"})
            .as_object()
            .unwrap()
            .clone();
        manager.push("db.events", transformer_row, None, None);

        // Another extractor-path row
        let extractor_row2 = json!({"severity": "medium"}).as_object().unwrap().clone();
        let raw2: Bytes = Bytes::from_static(br#"{"severity":"medium"}"#);
        manager.push("db.events", extractor_row2, None, Some(raw2));

        // Push enough to trigger flush
        for i in 0..4 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            manager.push("db.events", data, None, None);
        }

        let batches = manager.get_ready_for_flush();
        assert_eq!(batches.len(), 1);

        let batch = &batches[0];
        assert_eq!(
            batch.rows.len(),
            batch.raw_payloads.len(),
            "raw_payloads must be parallel with rows"
        );

        // Extractor rows have non-empty raw payloads
        assert!(
            !batch.raw_payloads[0].is_empty(),
            "extractor row 0 should have raw payload"
        );
        // Transformer row has empty raw payload
        assert!(
            batch.raw_payloads[1].is_empty(),
            "transformer row 1 should have empty raw payload"
        );
        // Second extractor row
        assert!(
            !batch.raw_payloads[2].is_empty(),
            "extractor row 2 should have raw payload"
        );
        // Remaining transformer rows
        for (i, payload) in batch.raw_payloads.iter().enumerate().skip(3) {
            assert!(
                payload.is_empty(),
                "transformer row {i} should have empty raw payload"
            );
        }
    }

    // ========================================================================
    // BufferManager accessors / edge cases
    // ========================================================================

    #[test]
    fn test_buffer_manager_default_instance() {
        let m = BufferManager::default();
        assert_eq!(m.pending_rows(), 0);
        assert!(!m.should_flush());
    }

    #[test]
    fn test_buffer_manager_empty_stats() {
        let m = BufferManager::new(&test_config());
        let s = m.stats();
        assert_eq!(s.pending_rows, 0);
        assert_eq!(s.pending_bytes, 0);
        assert_eq!(s.pending_chunks, 0);
        assert_eq!(s.table_count, 0);
    }

    /// A buffer flushes once its rows' input bytes reach `flush_bytes`, below
    /// the row count and the age. A row counts the bytes its message took on
    /// receipt, else its raw payload.
    #[test_case::test_case(&[400, 400], 0, false ; "below_the_bound")]
    #[test_case::test_case(&[400, 400, 200], 0, true ; "at_the_bound")]
    #[test_case::test_case(&[400, 400, 400], 0, true ; "past_the_bound")]
    #[test_case::test_case(&[], 999, false ; "one_raw_payload_below_the_bound")]
    #[test_case::test_case(&[], 1000, true ; "one_raw_payload_at_the_bound")]
    #[test_case::test_case(&[0, 0, 0], 0, false ; "rows_that_carry_no_bytes")]
    fn a_buffer_flushes_once_its_bytes_reach_flush_bytes(
        reserved: &[u64],
        raw_len: usize,
        flushes: bool,
    ) {
        let mut m = BufferManager::new(&BufferConfig {
            flush_bytes: 1000,
            flush_rows: 1000,
            flush_age_secs: 3600,
        });
        for (i, bytes) in reserved.iter().enumerate() {
            let data = json!({"id": i}).as_object().unwrap().clone();
            m.push_reserved("db.t", data, None, None, *bytes, 0);
        }
        if raw_len > 0 {
            let data = json!({"id": "raw"}).as_object().unwrap().clone();
            let raw: Bytes = Bytes::from(vec![b'x'; raw_len]);
            m.push("db.t", data, None, Some(raw));
        }
        let rows = m.pending_rows();
        assert_eq!(m.should_flush(), flushes, "should_flush");
        let batches = m.get_ready_for_flush();
        if flushes {
            assert_eq!(batches.len(), 1, "one batch for the one table");
            assert_eq!(batches[0].rows.len(), rows, "the whole buffer goes");
            assert!(
                !m.should_flush(),
                "an emptied buffer starts its count again"
            );
        } else {
            assert!(batches.is_empty(), "nothing flushes below flush_bytes");
        }
    }

    /// A hot reload that lowers `flush_bytes` takes effect on rows already
    /// buffered, and a purge takes its rows' bytes off the count.
    #[test]
    fn flush_bytes_follows_a_reload_and_a_purge() {
        let config = BufferConfig {
            flush_bytes: 1000,
            flush_rows: 1000,
            flush_age_secs: 3600,
        };
        let mut m = BufferManager::new(&config);
        for (partition, offset) in [(0, 1), (1, 2)] {
            let data = json!({"id": offset}).as_object().unwrap().clone();
            m.push_reserved(
                "db.t",
                data,
                Some(KafkaOffset::new("t", partition, offset)),
                None,
                400,
                0,
            );
        }
        assert!(!m.should_flush(), "800 bytes is below 1000");
        let mut purged = Purged::default();
        m.purge_partition("t", 1, &mut purged);
        m.update_config(&BufferConfig {
            flush_bytes: 600,
            ..config
        });
        assert!(
            !m.should_flush(),
            "400 bytes left after the purge, below 600"
        );
        m.update_config(&BufferConfig {
            flush_bytes: 400,
            ..config
        });
        assert!(m.should_flush(), "400 bytes reaches a bound of 400");
    }

    #[test]
    fn test_buffer_manager_stats_with_data() {
        let mut m = BufferManager::new(&test_config());
        for i in 0..3 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            m.push_reserved("db.a", data, None, None, 100, 7);
        }
        for i in 0..2 {
            let data = json!({"id": i}).as_object().unwrap().clone();
            m.push_reserved("db.b", data, None, None, 30, 5);
        }

        let s = m.stats();
        assert_eq!(s.table_count, 2);
        assert_eq!(s.pending_rows, 5);
        assert_eq!(s.pending_chunks, 2, "Two non-empty buffers");
        assert_eq!(
            s.pending_bytes, 360,
            "the rows' input bytes, 3 x 100 + 2 x 30"
        );
        assert_eq!(m.pending_cost(), 31, "3 x 7 + 2 x 5");
        m.flush_all();
        assert_eq!(m.pending_cost(), 0);
    }

    #[test]
    fn test_buffer_manager_clear_removes_all_buffers() {
        let mut m = BufferManager::new(&test_config());
        m.push(
            "db.a",
            json!({"id": 1}).as_object().unwrap().clone(),
            None,
            None,
        );
        assert_eq!(m.pending_rows(), 1);
        m.clear();
        assert_eq!(m.pending_rows(), 0);
        assert_eq!(m.stats().table_count, 0);
    }

    #[test]
    fn test_buffer_manager_per_table_stats() {
        let mut m = BufferManager::new(&test_config());
        m.push(
            "db.a",
            json!({"id": 1}).as_object().unwrap().clone(),
            None,
            Some(Bytes::from(vec![b'x'; 70])),
        );
        m.push_reserved(
            "db.b",
            json!({"id": 2}).as_object().unwrap().clone(),
            None,
            None,
            500,
            0,
        );
        m.push(
            "db.b",
            json!({"id": 3}).as_object().unwrap().clone(),
            None,
            None,
        );

        let stats: std::collections::HashMap<&str, (usize, usize)> = m
            .per_table_stats()
            .into_iter()
            .map(|(t, r, b)| (t, (r, b)))
            .collect();
        // A raw payload counts its length, a reservation its bytes, a bare row nothing.
        assert_eq!(stats["db.a"], (1, 70));
        assert_eq!(stats["db.b"], (2, 500));
    }

    #[test]
    fn test_buffer_manager_should_flush_flag() {
        let mut m = BufferManager::new(&test_config());
        // Empty → false
        assert!(!m.should_flush());
        // One row, threshold 5 → false
        m.push(
            "db.a",
            json!({"id": 1}).as_object().unwrap().clone(),
            None,
            None,
        );
        assert!(!m.should_flush());
        // Push enough to exceed threshold
        for i in 0..10 {
            m.push(
                "db.a",
                json!({"id": i}).as_object().unwrap().clone(),
                None,
                None,
            );
        }
        assert!(m.should_flush());
    }

    #[test]
    fn test_buffer_manager_get_ready_for_flush_empty() {
        let mut m = BufferManager::new(&test_config());
        let batches = m.get_ready_for_flush();
        assert!(batches.is_empty());
    }

    #[test]
    fn test_buffer_manager_flush_all_empty() {
        let mut m = BufferManager::new(&test_config());
        let batches = m.flush_all();
        assert!(batches.is_empty());
    }

    #[test]
    fn test_buffer_manager_batch_size_min_100() {
        // BufferManager::new clamps batch_size to at least 100
        let tiny_config = BufferConfig {
            flush_bytes: 1024,
            flush_rows: 5, // < 100
            flush_age_secs: 10,
        };
        let m = BufferManager::new(&tiny_config);
        assert_eq!(m.batch_size, 100, "batch_size should be clamped to 100");
    }

    // ========================================================================
    // lowest_pending_offsets — the floor a Kafka commit must not pass
    // ========================================================================

    #[test]
    fn lowest_pending_offsets_is_empty_with_nothing_buffered() {
        let m = BufferManager::new(&test_config());
        assert!(m.lowest_pending_offsets().is_empty());
    }

    #[test]
    fn lowest_pending_offsets_reports_the_minimum_per_partition() {
        let mut m = BufferManager::new(&test_config());
        let topic: Arc<str> = Arc::from("t");
        for off in [40i64, 12, 77] {
            m.push(
                "db.a",
                json!({"id": off}).as_object().unwrap().clone(),
                Some(KafkaOffset::new(topic.clone(), 3, off)),
                None,
            );
        }

        let floor = m.lowest_pending_offsets();
        assert_eq!(floor.len(), 1);
        assert_eq!(floor[0].partition, 3);
        assert_eq!(floor[0].offset, 12);
    }

    #[test]
    fn lowest_pending_offsets_spans_tables_that_buffer_independently() {
        // Two tables fed by the same partition: the floor is the lower of the
        // two, whichever buffer happens to hold it.
        let mut m = BufferManager::new(&test_config());
        let topic: Arc<str> = Arc::from("t");
        m.push(
            "db.foo",
            json!({"id": 1}).as_object().unwrap().clone(),
            Some(KafkaOffset::new(topic.clone(), 0, 102)),
            None,
        );
        m.push(
            "db.bar",
            json!({"id": 2}).as_object().unwrap().clone(),
            Some(KafkaOffset::new(topic.clone(), 0, 101)),
            None,
        );
        m.push(
            "db.bar",
            json!({"id": 3}).as_object().unwrap().clone(),
            Some(KafkaOffset::new(topic, 1, 7)),
            None,
        );

        let mut floor: Vec<(i32, i64)> = m
            .lowest_pending_offsets()
            .into_iter()
            .map(|o| (o.partition, o.offset))
            .collect();
        floor.sort_unstable();
        assert_eq!(floor, vec![(0, 101), (1, 7)]);
    }

    #[test]
    fn lowest_pending_offsets_keeps_topics_apart() {
        let mut m = BufferManager::new(&test_config());
        m.push(
            "db.a",
            json!({"id": 1}).as_object().unwrap().clone(),
            Some(KafkaOffset::new("alpha", 0, 500)),
            None,
        );
        m.push(
            "db.a",
            json!({"id": 2}).as_object().unwrap().clone(),
            Some(KafkaOffset::new("beta", 0, 9)),
            None,
        );

        let mut floor: Vec<(String, i64)> = m
            .lowest_pending_offsets()
            .into_iter()
            .map(|o| (o.topic.to_string(), o.offset))
            .collect();
        floor.sort_unstable();
        assert_eq!(
            floor,
            vec![("alpha".to_string(), 500), ("beta".to_string(), 9)]
        );
    }

    #[test]
    fn lowest_pending_offsets_ignores_what_a_flush_already_took() {
        // The caller reads the floor after the take, so a flushed buffer must
        // no longer hold the watermark down.
        let mut m = BufferManager::new(&test_config());
        let topic: Arc<str> = Arc::from("t");
        for off in 0..6i64 {
            m.push(
                "db.ready",
                json!({"id": off}).as_object().unwrap().clone(),
                Some(KafkaOffset::new(topic.clone(), 0, off)),
                None,
            );
        }
        m.push(
            "db.waiting",
            json!({"id": 99}).as_object().unwrap().clone(),
            Some(KafkaOffset::new(topic, 0, 99)),
            None,
        );

        let batches = m.get_ready_for_flush();
        assert_eq!(batches.len(), 1, "only db.ready crossed the row threshold");

        let floor = m.lowest_pending_offsets();
        assert_eq!(floor.len(), 1);
        assert_eq!(
            floor[0].offset, 99,
            "the taken batch's offsets are no longer buffered"
        );
    }

    #[test]
    fn lowest_pending_offsets_ignores_rows_pushed_without_an_offset() {
        // `push` accepts a row with no offset, and such a row names nothing a
        // watermark could be held below.
        let mut m = BufferManager::new(&test_config());
        m.push(
            "db.a",
            json!({"id": 1}).as_object().unwrap().clone(),
            None,
            None,
        );
        assert!(m.lowest_pending_offsets().is_empty());
    }

    // ========================================================================
    // purge_partition -- a revoked partition's rows leave every buffer
    // ========================================================================

    /// Push one row of `payload` read from `topic`/`partition` at `offset`, reserving its length.
    fn push_read(m: &mut BufferManager, table: &str, at: (&str, i32, i64), payload: &[u8]) {
        let (topic, partition, offset) = at;
        m.push_reserved(
            table,
            json!({"offset": offset}).as_object().unwrap().clone(),
            Some(KafkaOffset::new(topic, partition, offset)),
            Some(Bytes::copy_from_slice(payload)),
            payload.len() as u64,
            1,
        );
    }

    #[test]
    fn purge_partition_takes_the_partitions_rows_from_every_table() {
        let mut m = BufferManager::new(&test_config());
        push_read(&mut m, "db.a", ("t", 0, 10), b"a10");
        push_read(&mut m, "db.a", ("t", 1, 20), b"a20");
        push_read(&mut m, "db.b", ("t", 0, 11), b"b11xx");
        push_read(&mut m, "db.b", ("u", 0, 30), b"b30");

        let mut purged = Purged::default();
        m.purge_partition("t", 0, &mut purged);

        assert_eq!(purged.records(), 2);
        assert_eq!(purged.bytes, 3 + 5, "the reserved bytes of both rows");
        assert_eq!(m.pending_rows(), 2);
        let mut kept: Vec<(String, i32, i64)> = m
            .flush_all()
            .into_iter()
            .flat_map(|batch| batch.offsets)
            .map(|o| (o.topic.to_string(), o.partition, o.offset))
            .collect();
        kept.sort_unstable();
        assert_eq!(
            kept,
            vec![("t".to_string(), 1, 20), ("u".to_string(), 0, 30)],
            "another partition of the topic, and the same partition of another topic, stay"
        );
    }

    #[test]
    fn a_partial_purge_gives_back_the_cost_of_the_rows_it_took() {
        let mut m = BufferManager::new(&test_config());
        let row = |text: &str| json!({ "a": text }).as_object().unwrap().clone();
        for (partition, text) in [(0, "x".repeat(500)), (1, "kept".to_string())] {
            let data = row(&text);
            let cost = crate::payload::cost::row_cost(&data);
            let offset = Some(KafkaOffset::new("t", partition, 1));
            m.push_reserved("db.a", data, offset, None, 1, cost);
        }

        m.purge_partition("t", 0, &mut Purged::default());

        assert_eq!(m.pending_rows(), 1);
        assert_eq!(
            m.pending_cost(),
            crate::payload::cost::row_cost(&row("kept"))
        );
    }

    #[test]
    fn purge_partition_keeps_rows_offsets_and_payloads_in_line() {
        let mut m = BufferManager::new(&test_config());
        for (partition, offset) in [(0, 1), (1, 2), (0, 3), (1, 4), (1, 5), (0, 6)] {
            push_read(&mut m, "db.a", ("t", partition, offset), &[offset as u8]);
        }

        let mut purged = Purged::default();
        m.purge_partition("t", 0, &mut purged);
        assert_eq!(purged.records(), 3);

        let batch = m.flush_all().pop().expect("the kept rows");
        let offsets: Vec<i64> = batch.offsets.iter().map(|o| o.offset).collect();
        assert_eq!(offsets, [2, 4, 5], "the kept rows keep their order");
        for ((row, offset), raw) in batch
            .rows
            .iter()
            .zip(&batch.offsets)
            .zip(&batch.raw_payloads)
        {
            assert_eq!(
                row["offset"], offset.offset,
                "a row moved away from its offset"
            );
            assert_eq!(
                **raw,
                [offset.offset as u8],
                "a payload moved away from its row"
            );
        }
    }

    #[test]
    fn purge_partition_counts_a_split_record_once() {
        // One record fanned out into rows shares its offset.
        let mut m = BufferManager::new(&test_config());
        push_read(&mut m, "db.a", ("t", 0, 7), b"first");
        push_read(&mut m, "db.b", ("t", 0, 7), b"second");

        let mut purged = Purged::default();
        m.purge_partition("t", 0, &mut purged);
        assert_eq!(purged.records(), 1);
        assert_eq!(purged.bytes, 11);
        assert_eq!(m.pending_rows(), 0);
    }

    #[test]
    fn purge_partition_of_a_partition_with_nothing_buffered_changes_nothing() {
        let mut m = BufferManager::new(&test_config());
        push_read(&mut m, "db.a", ("t", 1, 20), b"a20");

        let mut purged = Purged::default();
        m.purge_partition("t", 0, &mut purged);
        assert_eq!(purged.records(), 0);
        assert_eq!(purged.bytes, 0);
        assert_eq!(m.pending_rows(), 1);
    }

    #[test]
    fn purge_partition_leaves_rows_pushed_without_an_offset() {
        let mut m = BufferManager::new(&test_config());
        m.push(
            "db.a",
            json!({"id": 1}).as_object().unwrap().clone(),
            None,
            None,
        );

        let mut purged = Purged::default();
        m.purge_partition("t", 0, &mut purged);
        assert_eq!(purged.records(), 0);
        assert_eq!(m.pending_rows(), 1);
    }

    #[test]
    fn a_flush_batch_purge_drops_only_the_partitions_rows() {
        let mut batch = FlushBatch {
            table: CompactString::from("db.a"),
            rows: vec![Map::new(), Map::new(), Map::new()],
            offsets: vec![
                KafkaOffset::new("t", 0, 1),
                KafkaOffset::new("t", 2, 2),
                KafkaOffset::new("t", 0, 3),
            ],
            raw_payloads: vec![
                Bytes::from_static(b"aa"),
                Bytes::from_static(b"b"),
                Bytes::from_static(b"ccc"),
            ],
            reserved: vec![20, 10, 30],
        };

        let mut purged = Purged::default();
        batch.purge_partition("t", 0, &mut purged);
        assert_eq!(purged.records(), 2);
        assert_eq!(purged.bytes, 50, "the reservation, not the kept payload");
        assert_eq!(batch.rows.len(), 1);
        assert_eq!(batch.offsets[0].offset, 2);
        assert_eq!(&*batch.raw_payloads[0], b"b");
        assert_eq!(batch.reserved, [10]);
        assert_eq!(batch.reserved_bytes(), 10);
    }

    #[test]
    fn test_table_buffer_push_and_build_preserves_offsets() {
        // Directly test TableBuffer via BufferManager.push with offsets
        let mut m = BufferManager::new(&test_config());
        let topic: Arc<str> = Arc::from("t");
        for i in 0..5 {
            let off = KafkaOffset::new(topic.clone(), 0, i * 10);
            m.push(
                "db.a",
                json!({"id": i}).as_object().unwrap().clone(),
                Some(off),
                None,
            );
        }
        // threshold is 5
        let batches = m.get_ready_for_flush();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].offsets.len(), 5);
        // Offsets preserved in insertion order
        for (i, o) in batches[0].offsets.iter().enumerate() {
            assert_eq!(o.offset, (i as i64) * 10);
        }
    }
}
