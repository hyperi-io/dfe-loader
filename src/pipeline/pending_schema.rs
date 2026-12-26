// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Pending-schema buffer.
//!
//! Holds messages whose destination table's schema is not yet cached.
//! Drained when the background resolver populates the schema. Age limits route
//! stale messages to the DLQ with security events. A full buffer either routes
//! its overflow to the DLQ or admits it and reports itself full, so the caller
//! stops intake -- see [`OnFull`].
//!
//! A read `ClickHouse` never answered says nothing about the table, so a
//! message ages only while reads get answers -- see
//! [`PendingSchemaBuffer::hold_unread`].
//!
//! `requests` holds each table's request to the resolver. A table is asked for
//! at once, and again while its messages wait. One the resolver's full queue
//! refuses stays due, ahead of any repeat. The per-table cap overflows to the
//! DLQ only once a resolution has answered, so a new table's first poll batch
//! waits for its schema.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;
use tokio::sync::mpsc;

use crate::buffer::{KafkaOffset, Purged};
use crate::clickhouse::SchemaCache;
use crate::config::DlqLoadConfig;
use crate::kafka::KafkaMessage;

/// Per-buffer configuration.
///
/// The `max_` prefix on every field is intentional and reads clearly at the
/// call sites (`config.max_per_table`); the shared prefix is not noise here.
#[derive(Debug, Clone)]
#[allow(clippy::struct_field_names)]
pub(crate) struct PendingSchemaConfig {
    pub max_per_table: usize,
    pub max_total: usize,
    pub max_age: Duration,
    pub on_full: OnFull,
}

impl PendingSchemaConfig {
    pub fn from_schema_config(c: &crate::config::SchemaConfig, on_full: OnFull) -> Self {
        Self {
            max_per_table: c.pending_max_per_table,
            max_total: c.pending_max_total,
            max_age: Duration::from_secs(c.pending_max_age_secs),
            on_full,
        }
    }
}

/// What a message does when the buffer has hit a cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnFull {
    /// Route the overflow to the DLQ and keep taking messages.
    DeadLetter,
    /// Take the message anyway; the caller stops intake while
    /// [`PendingSchemaBuffer::is_full`] holds, which is the only answer where
    /// the buffer is a message's last copy.
    Backpressure,
}

/// Outcome of a successful `enqueue` call.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum EnqueueOutcome {
    /// Enqueued beside messages already held for this table.
    Enqueued,
    /// Enqueued, the first message held for this table.
    FirstForTable,
}

/// Error returned by `enqueue` when caps are hit.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PendingOverflow {
    /// Per-table cap exceeded for this table.
    PerTable(String),
}

/// Reason a message was returned by `expire` / `drain_all`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExpireReason {
    AgeExceeded { age_ms: u128, table: String },
    GlobalCapEviction { table: String },
    Shutdown { table: String },
}

struct PendingMsg {
    msg: KafkaMessage,
    table: String,
    enqueued_at: Instant,
}

/// A table's resolution request, and what has come back for it.
struct Request {
    /// When the resolver is next asked. A request its queue refuses stays due.
    due: Instant,
    /// Whether any resolution has finished, a failed one included.
    answered: bool,
    /// Since when every read has got an answer from `ClickHouse`, `None` while
    /// the last one failed or none has finished.
    told_since: Option<Instant>,
}

pub(crate) struct PendingSchemaBuffer {
    per_table: FxHashMap<String, VecDeque<PendingMsg>>,
    /// Each held table's resolution request, removed with its last message.
    requests: FxHashMap<String, Request>,
    total_count: usize,
    /// Messages evicted by global-cap overflow, drained on the next
    /// `expire()` call.
    evicted: VecDeque<(KafkaMessage, ExpireReason)>,
    config: PendingSchemaConfig,
    /// The table dead letters load into, whose messages wait for it even once
    /// it is absent.
    dlq_load: Option<DlqLoadConfig>,
    /// Whether a message keeps its age while its table can't be read.
    hold_unread: bool,
}

impl PendingSchemaBuffer {
    pub fn new(config: PendingSchemaConfig) -> Self {
        Self {
            per_table: FxHashMap::default(),
            requests: FxHashMap::default(),
            total_count: 0,
            evicted: VecDeque::new(),
            config,
            dlq_load: None,
            hold_unread: false,
        }
    }

    /// Count a message's age only from when reads of its table get answers, so
    /// no outage ages one out. Off, the age counts from when it was enqueued.
    #[must_use]
    pub fn hold_unread(mut self, hold: bool) -> Self {
        self.hold_unread = hold;
        self
    }

    /// Keep messages for the table `dlq_load` loads into waiting when that
    /// table is absent. Only dead letters route there, and none falls back.
    #[must_use]
    pub fn with_dlq_load(mut self, dlq_load: &DlqLoadConfig) -> Self {
        self.dlq_load = Some(dlq_load.clone());
        self
    }

    pub fn len(&self) -> usize {
        self.total_count
    }

    pub fn len_per_table(&self, table: &str) -> usize {
        self.per_table.get(table).map_or(0, VecDeque::len)
    }

    /// Whether `table` holds dead letters, which wait for it even once it is
    /// absent.
    fn holds_dead_letters(&self, table: &str) -> bool {
        self.dlq_load.as_ref().is_some_and(|d| d.loads_into(table))
    }

    /// Whether `table` holds dead letters and `ClickHouse` answers that it has
    /// no such table. Only then is one over the cap dropped, since an outage
    /// passes.
    fn sheds_dead_letters(&self, table: &str) -> bool {
        self.holds_dead_letters(table)
            && self
                .requests
                .get(table)
                .is_some_and(|request| request.told_since.is_some())
    }

    /// Whether any cap is reached: the global one, or any single table's. Dead
    /// letters don't count while their table is missing, or it would stop every
    /// other table.
    pub fn is_full(&self) -> bool {
        let mut waiting = 0;
        self.per_table.iter().any(|(table, queue)| {
            if self.sheds_dead_letters(table) {
                return false;
            }
            waiting += queue.len();
            queue.len() >= self.config.max_per_table || waiting >= self.config.max_total
        })
    }

    /// The lowest offset held on each partition, evictions not yet collected
    /// included: a Kafka commit must not pass a message whose only copy is here.
    pub fn lowest_offsets(&self) -> Vec<KafkaOffset> {
        let held = self
            .per_table
            .values()
            .flatten()
            .map(|p| &p.msg)
            .chain(self.evicted.iter().map(|(msg, _)| msg));
        let mut lowest: FxHashMap<(&str, i32), &KafkaMessage> = FxHashMap::default();
        for msg in held {
            lowest
                .entry((&*msg.topic, msg.partition))
                .and_modify(|low| {
                    if msg.offset < low.offset {
                        *low = msg;
                    }
                })
                .or_insert(msg);
        }
        lowest
            .into_values()
            .map(KafkaMessage::kafka_offset)
            .collect()
    }

    /// The `limit` tables holding the most messages, deepest first, but no
    /// table [`Self::is_full`] leaves out.
    pub fn deepest_tables(&self, limit: usize) -> Vec<(&str, usize)> {
        let mut depths: Vec<(&str, usize)> = self
            .per_table
            .iter()
            .filter(|(table, _)| !self.sheds_dead_letters(table))
            .map(|(table, queue)| (table.as_str(), queue.len()))
            .collect();
        depths.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        depths.truncate(limit);
        depths
    }

    /// Enqueue a message awaiting schema resolution.
    ///
    /// Returns `FirstForTable` when nothing else is held for the table, and
    /// `Enqueued` otherwise. [`Self::request_due`] asks the resolver for it.
    ///
    /// Under [`OnFull::DeadLetter`], once [`Self::record_answer`] has run for
    /// the table, the per-table cap returns `Err(PerTable)` and does NOT
    /// enqueue -- the caller routes the current message to DLQ. Before that,
    /// a poll batch larger than the cap waits for its first fetch in the
    /// buffer's free space, but never evicts another table's message. The
    /// global cap evicts the oldest message across all tables (queued in
    /// `evicted`) before inserting. Under [`OnFull::Backpressure`] every
    /// message is enqueued and neither cap drops anything. Under both, a dead
    /// letter meets the per-table cap only once `ClickHouse` answers that its
    /// table is missing.
    pub fn enqueue(
        &mut self,
        table: String,
        msg: KafkaMessage,
    ) -> Result<EnqueueOutcome, PendingOverflow> {
        let sheds = self.config.on_full == OnFull::DeadLetter;
        let over = if self.holds_dead_letters(&table) {
            self.sheds_dead_letters(&table)
        } else {
            sheds
                && (self.total_count >= self.config.max_total
                    || self.requests.get(&table).is_some_and(|r| r.answered))
        };
        if over && self.len_per_table(&table) >= self.config.max_per_table {
            return Err(PendingOverflow::PerTable(table));
        }
        if sheds && self.total_count >= self.config.max_total {
            self.evict_oldest();
        }

        let queue = self.per_table.entry(table.clone()).or_default();
        queue.push_back(PendingMsg {
            msg,
            table: table.clone(),
            enqueued_at: Instant::now(),
        });
        self.total_count += 1;

        match self.requests.entry(table) {
            std::collections::hash_map::Entry::Occupied(_) => Ok(EnqueueOutcome::Enqueued),
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(Request {
                    due: Instant::now(),
                    answered: false,
                    told_since: None,
                });
                Ok(EnqueueOutcome::FirstForTable)
            }
        }
    }

    /// Record that a resolution for `table` finished at `now`, whatever it
    /// found, so the per-table cap applies to it from here on. `told` is
    /// whether `ClickHouse` answered the read.
    pub fn record_answer(&mut self, table: &str, told: bool, now: Instant) {
        if let Some(request) = self.requests.get_mut(table) {
            request.answered = true;
            request.told_since = told.then(|| request.told_since.unwrap_or(now));
        }
    }

    /// Drain messages whose table now has a cached schema, or whose table
    /// ClickHouse has confirmed absent.
    ///
    /// An absent table's messages are released so the processor can re-route
    /// them to the default table; holding them would only age them out to DLQ.
    /// The dead letters' table is the exception: nothing there re-routes, so
    /// they stay for it or the age cap. Clears the per-table request timestamp
    /// so a later miss for the same table triggers a fresh resolution request.
    pub fn take_ready(
        &mut self,
        schema_cache: &SchemaCache,
        absent: &super::types::AbsentTables,
    ) -> Vec<KafkaMessage> {
        let mut out = Vec::new();
        let ready_tables: Vec<String> = self
            .per_table
            .keys()
            .filter(|t| {
                schema_cache.get(t).is_some() || (absent.contains(t) && !self.holds_dead_letters(t))
            })
            .cloned()
            .collect();
        for table in ready_tables {
            if let Some(queue) = self.per_table.remove(&table) {
                self.total_count -= queue.len();
                self.requests.remove(&table);
                out.extend(queue.into_iter().map(|p| p.msg));
            }
        }
        out
    }

    /// Return messages older than `config.max_age`, plus any global-cap
    /// evictions queued since the last call. Caller routes them to DLQ. Under
    /// [`Self::hold_unread`] a table whose reads fail gives up none.
    pub fn expire(&mut self, now: Instant) -> Vec<(KafkaMessage, ExpireReason)> {
        let mut out: Vec<(KafkaMessage, ExpireReason)> = self.evicted.drain(..).collect();

        let max_age = self.config.max_age;
        let mut empty_tables = Vec::new();
        for (table, queue) in &mut self.per_table {
            let told_since = self
                .requests
                .get(table)
                .and_then(|request| request.told_since);
            if self.hold_unread && told_since.is_none() {
                continue;
            }
            while let Some(front) = queue.front() {
                let from = match told_since {
                    Some(since) if self.hold_unread => since.max(front.enqueued_at),
                    _ => front.enqueued_at,
                };
                if now.saturating_duration_since(from) < max_age {
                    break;
                }
                let Some(p) = queue.pop_front() else { break };
                self.total_count -= 1;
                let waited = now.saturating_duration_since(p.enqueued_at);
                out.push((
                    p.msg,
                    ExpireReason::AgeExceeded {
                        age_ms: waited.as_millis(),
                        table: p.table,
                    },
                ));
            }
            if queue.is_empty() {
                empty_tables.push(table.clone());
            }
        }
        for t in empty_tables {
            self.per_table.remove(&t);
            self.requests.remove(&t);
        }
        out
    }

    /// Drain all pending messages with `Shutdown` reason. Caller routes to DLQ.
    pub fn drain_all(&mut self) -> Vec<(KafkaMessage, ExpireReason)> {
        let mut out: Vec<(KafkaMessage, ExpireReason)> = self.evicted.drain(..).collect();
        for (table, queue) in self.per_table.drain() {
            for p in queue {
                out.push((
                    p.msg,
                    ExpireReason::Shutdown {
                        table: table.clone(),
                    },
                ));
            }
        }
        self.total_count = 0;
        self.requests.clear();
        out
    }

    /// Remove every message read from `topic`/`partition`, evictions not yet
    /// collected included, adding each to `purged`.
    pub fn purge_partition(&mut self, topic: &str, partition: i32, purged: &mut Purged) {
        let from = |msg: &KafkaMessage| msg.partition == partition && &*msg.topic == topic;
        let mut emptied = Vec::new();
        for (table, queue) in &mut self.per_table {
            let before = queue.len();
            queue.retain(|p| {
                if from(&p.msg) {
                    purged.record(p.msg.offset, p.msg.admitted_bytes());
                    return false;
                }
                true
            });
            self.total_count -= before - queue.len();
            if queue.is_empty() {
                emptied.push(table.clone());
            }
        }
        for table in emptied {
            self.per_table.remove(&table);
            self.requests.remove(&table);
        }
        self.evicted.retain(|(msg, _)| {
            if from(msg) {
                purged.record(msg.offset, msg.admitted_bytes());
                return false;
            }
            true
        });
    }

    /// Ask the resolver for each held table that is due, the longest due
    /// first, and again `interval` after it takes one.
    ///
    /// A full queue leaves the rest due, ahead of any repeat.
    pub fn request_due(
        &mut self,
        resolve_tx: &mpsc::Sender<String>,
        now: Instant,
        interval: Duration,
    ) {
        let mut due: Vec<(&String, &mut Request)> = self
            .requests
            .iter_mut()
            .filter(|(_, request)| request.due <= now)
            .collect();
        due.sort_unstable_by_key(|(_, request)| request.due);
        for (table, request) in due {
            if resolve_tx.try_send(table.clone()).is_err() {
                break;
            }
            request.due = now + interval;
        }
    }

    /// Evict the oldest message across all tables into the eviction queue.
    /// Drained by `expire()`.
    fn evict_oldest(&mut self) {
        let oldest_table = self
            .per_table
            .iter()
            .filter_map(|(t, q)| q.front().map(|m| (t.clone(), m.enqueued_at)))
            .min_by_key(|(_, ts)| *ts)
            .map(|(t, _)| t);

        if let Some(table) = oldest_table
            && let Some(queue) = self.per_table.get_mut(&table)
            && let Some(p) = queue.pop_front()
        {
            self.total_count -= 1;
            self.evicted
                .push_back((p.msg, ExpireReason::GlobalCapEviction { table: p.table }));
            if queue.is_empty() {
                self.per_table.remove(&table);
                self.requests.remove(&table);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;

    use super::*;
    use crate::clickhouse::schema::SchemaCache;
    use crate::clickhouse::{ColumnInfo, ParsedType, TableSchema};

    fn make_msg(payload: &[u8]) -> KafkaMessage {
        KafkaMessage {
            payload: Bytes::copy_from_slice(payload),
            topic: Arc::from("t"),
            partition: 0,
            offset: 0,
            key: None,
            timestamp_ms: None,
            token: None,
        }
    }

    fn no_absent_tables() -> crate::pipeline::types::AbsentTables {
        crate::pipeline::types::AbsentTables::new(Duration::from_secs(60), 16)
    }

    fn small_cfg() -> PendingSchemaConfig {
        PendingSchemaConfig {
            max_per_table: 3,
            max_total: 10,
            max_age: Duration::from_secs(30),
            on_full: OnFull::DeadLetter,
        }
    }

    fn backpressure_cfg() -> PendingSchemaConfig {
        PendingSchemaConfig {
            on_full: OnFull::Backpressure,
            ..small_cfg()
        }
    }

    fn dummy_schema(table: &str) -> TableSchema {
        let (db, t) = table.split_once('.').unwrap_or(("default", table));
        TableSchema {
            database: db.into(),
            table: t.into(),
            columns: vec![ColumnInfo {
                name: "c".into(),
                type_name: "String".into(),
                parsed_type: ParsedType::parse("String"),
                position: 0,
                default_kind: String::new(),
                default_expression: String::new(),
                comment: String::new(),
                is_in_primary_key: false,
                is_in_sorting_key: false,
            }],
            comment: String::new(),
        }
    }

    #[test]
    fn only_a_tables_first_message_is_reported_as_first() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        let out = buf.enqueue("dfe.t1".into(), make_msg(b"a")).unwrap();
        assert_eq!(out, EnqueueOutcome::FirstForTable);
        assert_eq!(buf.len(), 1);
        assert_eq!(buf.len_per_table("dfe.t1"), 1);
    }

    #[test]
    fn enqueue_second_time_returns_enqueued() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("dfe.t1".into(), make_msg(b"a")).unwrap();
        let out = buf.enqueue("dfe.t1".into(), make_msg(b"b")).unwrap();
        assert_eq!(out, EnqueueOutcome::Enqueued);
        assert_eq!(buf.len(), 2);
    }

    #[test]
    fn take_ready_drains_when_schema_present() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("dfe.t1".into(), make_msg(b"a")).unwrap();
        buf.enqueue("dfe.t1".into(), make_msg(b"b")).unwrap();
        buf.enqueue("dfe.t2".into(), make_msg(b"c")).unwrap();

        let cache = SchemaCache::new(300);
        cache.insert("dfe.t1".into(), dummy_schema("dfe.t1"));

        let ready = buf.take_ready(&cache, &no_absent_tables());
        assert_eq!(ready.len(), 2);
        assert_eq!(buf.len(), 1); // t2 still pending
        assert_eq!(buf.len_per_table("dfe.t1"), 0);

        // Re-enqueue t1 -> resolution must be requested again.
        let out = buf.enqueue("dfe.t1".into(), make_msg(b"d")).unwrap();
        assert_eq!(out, EnqueueOutcome::FirstForTable);
    }

    #[test]
    fn take_ready_releases_tables_confirmed_absent() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("dfe.acme_widgets".into(), make_msg(b"a"))
            .unwrap();
        buf.enqueue("dfe.acme_widgets".into(), make_msg(b"b"))
            .unwrap();
        buf.enqueue("dfe.unreachable".into(), make_msg(b"c"))
            .unwrap();

        let cache = SchemaCache::new(300);
        let mut absent = no_absent_tables();
        absent.insert("dfe.acme_widgets", std::time::Instant::now());

        let ready = buf.take_ready(&cache, &absent);
        assert_eq!(ready.len(), 2, "the absent table's messages are released");
        assert_eq!(
            buf.len(),
            1,
            "a table ClickHouse never answered for stays buffered"
        );
        assert_eq!(buf.len_per_table("dfe.unreachable"), 1);
    }

    #[test]
    fn a_dead_letter_waits_for_its_absent_table() {
        let mut buf =
            PendingSchemaBuffer::new(small_cfg()).with_dlq_load(&DlqLoadConfig::default());
        buf.enqueue("dfe.dlq".into(), make_msg(b"pinned")).unwrap();
        buf.enqueue("dfe.gone".into(), make_msg(b"routed")).unwrap();

        let cache = SchemaCache::new(300);
        let mut absent = no_absent_tables();
        absent.insert("dfe.dlq", Instant::now());
        absent.insert("dfe.gone", Instant::now());

        // An absent table releases its records to fall back, the dead letters' table never.
        let released = buf.take_ready(&cache, &absent);
        assert_eq!(released.len(), 1);
        assert_eq!(&released[0].payload[..], b"routed");
        assert_eq!(buf.len_per_table("dfe.dlq"), 1);
        assert_eq!(
            requested(&mut buf, 4, Instant::now()),
            ["dfe.dlq"],
            "the table the dead letter waits for is still asked about"
        );

        // Once the table exists the dead letter goes to it.
        cache.insert("dfe.dlq".into(), dummy_schema("dfe.dlq"));
        let released = buf.take_ready(&cache, &absent);
        assert_eq!(released.len(), 1);
        assert_eq!(&released[0].payload[..], b"pinned");
        assert_eq!(buf.len(), 0);
    }

    #[test]
    fn unreachable_table_stays_pending_then_expires_to_dlq() {
        // A ClickHouse outage must keep buffering and retrying, and only the age
        // cap may give up — never a fallback that would dump the source into
        // the default table.
        let cfg = PendingSchemaConfig {
            max_per_table: 100,
            max_total: 100,
            max_age: Duration::from_millis(20),
            on_full: OnFull::DeadLetter,
        };
        let mut buf = PendingSchemaBuffer::new(cfg);
        buf.enqueue("dfe.unreachable".into(), make_msg(b"x"))
            .unwrap();

        let cache = SchemaCache::new(300);
        let absent = no_absent_tables();
        assert!(
            buf.take_ready(&cache, &absent).is_empty(),
            "nothing is released while resolution is merely failing"
        );
        assert_eq!(buf.len(), 1);

        // The re-request loop keeps asking while the buffer holds the message.
        for later in [0, 3] {
            let now = Instant::now() + Duration::from_secs(later);
            assert_eq!(requested(&mut buf, 4, now), ["dfe.unreachable"]);
        }

        std::thread::sleep(Duration::from_millis(40));
        let expired = buf.expire(Instant::now());
        assert_eq!(expired.len(), 1);
        assert!(matches!(expired[0].1, ExpireReason::AgeExceeded { .. }));
        assert_eq!(buf.len(), 0);
    }

    #[test]
    fn the_per_table_cap_applies_once_a_resolution_has_answered() {
        // (case, answer after the first message, messages, held, refused)
        let cases = [
            ("first fetch still running", false, 5, 5, 0),
            ("fetch answered, table still missing", true, 5, 3, 2),
        ];
        for (case, answered, sent, held, refused) in cases {
            let mut buf = PendingSchemaBuffer::new(small_cfg()); // max_per_table = 3
            buf.enqueue("dfe.t1".into(), make_msg(b"0")).unwrap();
            if answered {
                buf.record_answer("dfe.t1", true, Instant::now());
            }
            let mut errs = Vec::new();
            for n in 1..sent {
                if let Err(e) = buf.enqueue("dfe.t1".into(), make_msg(&[n])) {
                    errs.push(e);
                }
            }
            assert_eq!(buf.len_per_table("dfe.t1"), held, "{case}");
            assert_eq!(errs.len(), refused, "{case}");
            assert!(
                errs.iter()
                    .all(|e| *e == PendingOverflow::PerTable("dfe.t1".into())),
                "{case}"
            );
        }
    }

    #[test]
    fn a_table_over_its_cap_before_its_answer_never_evicts_another_table() {
        let mut buf = PendingSchemaBuffer::new(small_cfg()); // max_per_table = 3, max_total = 10
        for n in 0..3u8 {
            buf.enqueue("dfe.other".into(), make_msg(&[n])).unwrap();
        }
        let mut refused = 0;
        for n in 0..9u8 {
            if buf.enqueue("dfe.t1".into(), make_msg(&[n])).is_err() {
                refused += 1;
            }
        }
        assert_eq!(buf.len_per_table("dfe.t1"), 7, "the free space is used");
        assert_eq!(refused, 2, "past the free space the overflow is refused");
        assert_eq!(buf.len_per_table("dfe.other"), 3);
        assert!(buf.expire(Instant::now()).is_empty(), "nothing was evicted");
    }

    #[test]
    fn an_answer_for_a_table_not_held_is_forgotten() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.record_answer("dfe.t1", true, Instant::now());
        for n in 0..5u8 {
            buf.enqueue("dfe.t1".into(), make_msg(&[n]))
                .expect("an answer before the table was held does not cap it");
        }
        assert_eq!(buf.len_per_table("dfe.t1"), 5);
    }

    #[test]
    fn a_message_ages_only_while_clickhouse_answers_for_its_table() {
        let sec = Duration::from_secs;
        // (case, when each read finished and whether ClickHouse answered it,
        // when the age is checked, expired)
        let cases: [(&str, &[(u64, bool)], u64, usize); 6] = [
            ("no read has finished", &[], 600, 0),
            ("every read failed", &[(1, false), (300, false)], 600, 0),
            ("missing, inside its age", &[(1, true)], 60, 0),
            ("missing, past its age", &[(1, true), (40, true)], 61, 1),
            (
                "an outage before the answer",
                &[(1, false), (300, true)],
                359,
                0,
            ),
            (
                "an outage after the answer",
                &[(1, true), (50, false)],
                600,
                0,
            ),
        ];
        for (case, answers, at, expired) in cases {
            for (holds, want) in [(true, expired), (false, 1)] {
                let mut buf = PendingSchemaBuffer::new(PendingSchemaConfig {
                    max_age: sec(60),
                    ..small_cfg()
                })
                .hold_unread(holds);
                buf.enqueue("dfe.t1".into(), make_msg(b"a")).unwrap();
                let start = Instant::now();
                for &(when, told) in answers {
                    buf.record_answer("dfe.t1", told, start + sec(when));
                }
                let got = buf.expire(start + sec(at)).len();
                assert_eq!(got, want, "{case}, holds={holds}");
            }
        }
    }

    #[test]
    fn enqueue_global_overflow_evicts_oldest_across_tables() {
        let cfg = PendingSchemaConfig {
            max_per_table: 100,
            max_total: 3,
            max_age: Duration::from_secs(30),
            on_full: OnFull::DeadLetter,
        };
        let mut buf = PendingSchemaBuffer::new(cfg);
        buf.enqueue("a".into(), make_msg(b"1")).unwrap();
        std::thread::sleep(Duration::from_millis(2));
        buf.enqueue("b".into(), make_msg(b"2")).unwrap();
        std::thread::sleep(Duration::from_millis(2));
        buf.enqueue("a".into(), make_msg(b"3")).unwrap();
        // Full. Next enqueue evicts the oldest (table "a", payload b"1").
        buf.enqueue("c".into(), make_msg(b"4")).unwrap();
        assert_eq!(buf.len(), 3);

        // The eviction is drained via expire().
        let expired = buf.expire(Instant::now());
        assert_eq!(expired.len(), 1);
        let (msg, reason) = &expired[0];
        assert_eq!(&msg.payload[..], b"1");
        assert!(matches!(reason, ExpireReason::GlobalCapEviction { table } if table == "a"));
    }

    #[test]
    fn expire_returns_messages_older_than_max_age() {
        let cfg = PendingSchemaConfig {
            max_per_table: 100,
            max_total: 100,
            max_age: Duration::from_millis(20),
            on_full: OnFull::DeadLetter,
        };
        let mut buf = PendingSchemaBuffer::new(cfg);
        buf.enqueue("a".into(), make_msg(b"old")).unwrap();
        std::thread::sleep(Duration::from_millis(40));
        buf.enqueue("a".into(), make_msg(b"new")).unwrap();

        let expired = buf.expire(Instant::now());
        assert_eq!(expired.len(), 1);
        assert_eq!(&expired[0].0.payload[..], b"old".as_slice());
        assert!(matches!(expired[0].1, ExpireReason::AgeExceeded { .. }));
        assert_eq!(buf.len(), 1); // "new" still pending
    }

    #[test]
    fn drain_all_returns_everything_with_shutdown_reason() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("a".into(), make_msg(b"1")).unwrap();
        buf.enqueue("b".into(), make_msg(b"2")).unwrap();
        let drained = buf.drain_all();
        assert_eq!(drained.len(), 2);
        assert!(
            drained
                .iter()
                .all(|(_, r)| matches!(r, ExpireReason::Shutdown { .. }))
        );
        assert_eq!(buf.len(), 0);
    }

    #[test]
    fn under_backpressure_a_full_table_takes_every_message_and_reports_full() {
        let mut buf = PendingSchemaBuffer::new(backpressure_cfg()); // max_per_table = 3
        for n in 0..5u8 {
            buf.enqueue("dfe.t1".into(), make_msg(&[n]))
                .expect("backpressure never refuses a message");
        }
        assert_eq!(buf.len_per_table("dfe.t1"), 5, "nothing was turned away");
        assert!(buf.is_full(), "a table past its cap must stop intake");
        assert!(
            buf.expire(Instant::now()).is_empty(),
            "nothing was evicted to the DLQ"
        );
    }

    #[test]
    fn under_backpressure_the_global_cap_evicts_nothing() {
        let cfg = PendingSchemaConfig {
            max_per_table: 100,
            max_total: 3,
            ..backpressure_cfg()
        };
        let mut buf = PendingSchemaBuffer::new(cfg);
        for table in ["a", "b", "c", "d"] {
            buf.enqueue(table.into(), make_msg(table.as_bytes()))
                .expect("backpressure never refuses a message");
        }
        assert_eq!(buf.len(), 4);
        assert!(buf.is_full());
        assert!(buf.expire(Instant::now()).is_empty(), "no eviction queued");
    }

    #[test]
    fn a_buffer_drained_below_its_caps_is_no_longer_full() {
        let mut buf = PendingSchemaBuffer::new(backpressure_cfg());
        for n in 0..3u8 {
            buf.enqueue("dfe.t1".into(), make_msg(&[n])).unwrap();
        }
        assert!(buf.is_full());

        let cache = SchemaCache::new(300);
        cache.insert("dfe.t1".into(), dummy_schema("dfe.t1"));
        assert_eq!(buf.take_ready(&cache, &no_absent_tables()).len(), 3);
        assert!(!buf.is_full(), "a drained buffer must let intake run again");
    }

    #[test]
    fn a_dead_letter_buffer_below_its_caps_is_not_full() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("dfe.t1".into(), make_msg(b"a")).unwrap();
        assert!(!buf.is_full());
    }

    /// Dead letters over the cap for a table that doesn't exist are dropped, and
    /// every other table still fills the buffer as before.
    #[test]
    fn dead_letters_waiting_for_a_missing_table_never_stop_intake() {
        for max_total in [3, 1000] {
            let mut buf = PendingSchemaBuffer::new(PendingSchemaConfig {
                max_per_table: 3,
                max_total,
                ..backpressure_cfg()
            })
            .with_dlq_load(&DlqLoadConfig::default());
            buf.enqueue("dfe.dlq".into(), make_msg(b"0")).unwrap();
            buf.record_answer("dfe.dlq", true, Instant::now());
            let refused = (1..1000)
                .filter(|_| buf.enqueue("dfe.dlq".into(), make_msg(b"x")).is_err())
                .count();
            assert_eq!(buf.len_per_table("dfe.dlq"), 3);
            assert_eq!(refused, 997);
            assert_eq!(buf.deepest_tables(3), [] as [(&str, usize); 0]);

            for _ in 0..3 {
                assert!(!buf.is_full(), "dead letters stopped intake");
                buf.enqueue("dfe.t1".into(), make_msg(b"y")).unwrap();
            }
            assert!(buf.is_full(), "another table at its cap stops intake");
            assert_eq!(buf.deepest_tables(3), [("dfe.t1", 3)]);
        }
    }

    /// A dead letter is dropped over the cap for a missing table, never because
    /// `ClickHouse` can't be read: until it answers, a full buffer stops intake.
    #[test]
    fn dead_letters_over_the_cap_are_kept_while_no_read_gets_an_answer() {
        let start = Instant::now();
        let mut buf = PendingSchemaBuffer::new(PendingSchemaConfig {
            max_per_table: 3,
            max_total: 5,
            ..backpressure_cfg()
        })
        .with_dlq_load(&DlqLoadConfig::default())
        .hold_unread(true);
        for held in 1..=10 {
            buf.enqueue("dfe.dlq".into(), make_msg(b"x"))
                .expect("no answer has come, so it is kept");
            assert_eq!(buf.is_full(), held >= 3, "{held} held");
            buf.record_answer("dfe.dlq", false, start);
        }
        assert_eq!(buf.deepest_tables(1), [("dfe.dlq", 10)]);
        assert!(buf.expire(start + Duration::from_secs(3600)).is_empty());

        buf.record_answer("dfe.dlq", true, start);
        assert!(!buf.is_full(), "a missing table stops no other");
        assert!(buf.enqueue("dfe.dlq".into(), make_msg(b"x")).is_err());
    }

    fn msg_at(topic: &str, partition: i32, offset: i64) -> KafkaMessage {
        KafkaMessage {
            topic: Arc::from(topic),
            partition,
            offset,
            ..make_msg(b"x")
        }
    }

    /// `(topic, partition, offset)` of each floor, sorted.
    fn floors(buf: &PendingSchemaBuffer) -> Vec<(String, i32, i64)> {
        let mut out: Vec<_> = buf
            .lowest_offsets()
            .into_iter()
            .map(|o| (o.topic.to_string(), o.partition, o.offset))
            .collect();
        out.sort_unstable();
        out
    }

    #[test]
    fn nothing_held_holds_no_offset_down() {
        assert!(
            PendingSchemaBuffer::new(small_cfg())
                .lowest_offsets()
                .is_empty()
        );
    }

    #[test]
    fn the_floor_is_the_lowest_held_offset_per_partition_across_tables() {
        let mut buf = PendingSchemaBuffer::new(PendingSchemaConfig {
            max_per_table: 100,
            max_total: 100,
            ..small_cfg()
        });
        buf.enqueue("dfe.a".into(), msg_at("t", 0, 40)).unwrap();
        buf.enqueue("dfe.b".into(), msg_at("t", 0, 12)).unwrap();
        buf.enqueue("dfe.a".into(), msg_at("t", 1, 7)).unwrap();
        buf.enqueue("dfe.b".into(), msg_at("u", 0, 3)).unwrap();
        assert_eq!(
            floors(&buf),
            vec![
                ("t".to_string(), 0, 12),
                ("t".to_string(), 1, 7),
                ("u".to_string(), 0, 3)
            ]
        );
    }

    #[test]
    fn an_eviction_not_yet_collected_still_holds_its_offset_down() {
        let mut buf = PendingSchemaBuffer::new(PendingSchemaConfig {
            max_per_table: 100,
            max_total: 1,
            ..small_cfg()
        });
        buf.enqueue("dfe.a".into(), msg_at("t", 0, 5)).unwrap();
        // The global cap evicts offset 5 into the queue `expire` drains.
        buf.enqueue("dfe.b".into(), msg_at("t", 0, 9)).unwrap();
        assert_eq!(buf.len(), 1);
        assert_eq!(floors(&buf), vec![("t".to_string(), 0, 5)]);

        let handed_on = buf.expire(Instant::now());
        assert_eq!(handed_on.len(), 1);
        assert_eq!(floors(&buf), vec![("t".to_string(), 0, 9)]);
    }

    #[test]
    fn a_message_released_by_its_schema_no_longer_holds_the_floor() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("dfe.t1".into(), msg_at("t", 0, 4)).unwrap();
        let cache = SchemaCache::new(300);
        cache.insert("dfe.t1".into(), dummy_schema("dfe.t1"));
        assert_eq!(buf.take_ready(&cache, &no_absent_tables()).len(), 1);
        assert!(buf.lowest_offsets().is_empty());
    }

    #[test]
    fn purge_partition_takes_the_partitions_messages_from_every_table() {
        let mut buf = PendingSchemaBuffer::new(PendingSchemaConfig {
            max_per_table: 100,
            max_total: 100,
            ..small_cfg()
        });
        buf.enqueue("dfe.a".into(), msg_at("t", 0, 40)).unwrap();
        buf.enqueue("dfe.a".into(), msg_at("t", 1, 41)).unwrap();
        buf.enqueue("dfe.b".into(), msg_at("t", 0, 42)).unwrap();
        buf.enqueue("dfe.c".into(), msg_at("u", 0, 43)).unwrap();

        let mut purged = Purged::default();
        buf.purge_partition("t", 0, &mut purged);

        assert_eq!(purged.records(), 2);
        assert_eq!(purged.bytes, 2 * msg_at("t", 0, 40).admitted_bytes());
        assert_eq!(buf.len(), 2);
        assert_eq!(buf.len_per_table("dfe.a"), 1);
        assert_eq!(buf.len_per_table("dfe.b"), 0);
        assert_eq!(
            floors(&buf),
            vec![("t".to_string(), 1, 41), ("u".to_string(), 0, 43)]
        );
    }

    #[test]
    fn purge_partition_takes_an_eviction_not_yet_collected() {
        let mut buf = PendingSchemaBuffer::new(PendingSchemaConfig {
            max_per_table: 100,
            max_total: 1,
            ..small_cfg()
        });
        buf.enqueue("dfe.a".into(), msg_at("t", 0, 5)).unwrap();
        // The global cap evicts offset 5 into the queue `expire` drains.
        buf.enqueue("dfe.b".into(), msg_at("t", 1, 9)).unwrap();

        let mut purged = Purged::default();
        buf.purge_partition("t", 0, &mut purged);

        assert_eq!(purged.records(), 1);
        assert!(
            buf.expire(Instant::now()).is_empty(),
            "a purged eviction still went to the DLQ"
        );
        assert_eq!(floors(&buf), vec![("t".to_string(), 1, 9)]);
    }

    #[test]
    fn a_table_purged_empty_asks_for_its_schema_again() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("dfe.a".into(), msg_at("t", 0, 5)).unwrap();

        let mut purged = Purged::default();
        buf.purge_partition("t", 0, &mut purged);
        assert_eq!(buf.len(), 0);
        assert!(!buf.is_full());
        assert_eq!(
            buf.enqueue("dfe.a".into(), msg_at("t", 1, 6)).unwrap(),
            EnqueueOutcome::FirstForTable
        );
    }

    #[test]
    fn the_deepest_tables_come_first_and_stop_at_the_limit() {
        let mut buf = PendingSchemaBuffer::new(PendingSchemaConfig {
            max_per_table: 100,
            max_total: 100,
            ..small_cfg()
        });
        for (table, n) in [("dfe.one", 1), ("dfe.three", 3), ("dfe.two", 2)] {
            for _ in 0..n {
                buf.enqueue(table.into(), make_msg(b"x")).unwrap();
            }
        }
        assert_eq!(
            buf.deepest_tables(2),
            vec![("dfe.three", 3), ("dfe.two", 2)]
        );
        assert_eq!(buf.deepest_tables(0), [] as [(&str, usize); 0]);
    }

    /// The tables a resolver queue with `room` takes at `now`, each asked for
    /// again after 2 s.
    fn requested(buf: &mut PendingSchemaBuffer, room: usize, now: Instant) -> Vec<String> {
        let (tx, mut rx) = mpsc::channel(room);
        buf.request_due(&tx, now, Duration::from_secs(2));
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    #[test]
    fn a_table_is_asked_for_at_once_and_again_after_the_interval() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("dfe.t1".into(), make_msg(b"a")).unwrap();
        let start = Instant::now();
        // (seconds after the first request, tables asked for)
        for (after, want) in [(0, 1), (0, 0), (1, 0), (2, 1), (3, 0), (4, 1)] {
            let now = start + Duration::from_secs(after);
            assert_eq!(requested(&mut buf, 4, now).len(), want, "after {after} s");
        }
    }

    #[test]
    fn a_request_the_full_queue_refuses_goes_before_any_repeat() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        let tables: Vec<String> = (0..10).map(|n| format!("dfe.t{n}")).collect();
        for table in &tables {
            buf.enqueue(table.clone(), make_msg(b"a")).unwrap();
        }
        let start = Instant::now();
        let mut asked = Vec::new();
        for (tick, want) in [(0, 4), (1, 4), (2, 2), (3, 0)] {
            let took = requested(&mut buf, 4, start + Duration::from_millis(tick));
            assert_eq!(took.len(), want, "tick {tick}");
            asked.extend(took);
        }
        asked.sort_unstable();
        assert_eq!(asked, tables, "each asked for once before any repeat");

        // Every table falls due again, and a slow queue still reaches each.
        let mut again = Vec::new();
        for after in [3, 4, 5] {
            again.extend(requested(&mut buf, 4, start + Duration::from_secs(after)));
        }
        again.sort_unstable();
        again.dedup();
        assert_eq!(again, tables, "a table was passed over");
    }

    #[test]
    fn a_full_or_closed_queue_leaves_a_table_due() {
        let mut buf = PendingSchemaBuffer::new(small_cfg());
        buf.enqueue("dfe.t1".into(), make_msg(b"a")).unwrap();
        let now = Instant::now();
        let (full, _rx) = mpsc::channel(1);
        full.try_send("other".to_string()).expect("room for one");
        buf.request_due(&full, now, Duration::from_secs(2));
        let (closed, rx) = mpsc::channel(1);
        drop(rx);
        buf.request_due(&closed, now, Duration::from_secs(2));
        assert_eq!(requested(&mut buf, 4, now), ["dfe.t1"]);
    }
}
