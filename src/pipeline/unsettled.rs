// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Rows the loader could not place yet, held until something takes them.
//!
//! Two kinds wait here: batches whose insert failed, which go back to
//! `ClickHouse`, and dead letters `ClickHouse` will never take, which go back to
//! the DLQ. Both are retried on scalo's jittered exponential schedule until they
//! land. A Kafka consumer has already read past a held row and never reads it
//! again, so its offset keeps the commit below it until it lands.
//!
//! A gRPC Push with `grpc.acknowledgements.enabled` (the default) is answered
//! only once its rows land, so a row that fails is released for its sender to
//! retry and never held here. With acknowledgements off a Push is answered once
//! its record is queued, so a held row exists nowhere else and intake pauses
//! while anything is held.

use std::sync::Arc;
use std::time::Duration;

use rustc_hash::{FxHashMap, FxHashSet};
use scalo::backoff::{Backoff, Delays};
use scalo::dlq::DlqEntry;
use scalo::transport::KafkaToken;
use tokio::time::Instant;

use crate::buffer::{FlushBatch, KafkaOffset, Purged, lowest_offsets};
use crate::payload::cost::rows_cost;

/// First wait before a held row's insert is attempted again.
const HOLD_RETRY_BASE: Duration = Duration::from_millis(100);

/// A DLQ entry, with the token `recv` handed out with the Kafka record it
/// came from, which its offset commits with once the DLQ holds it.
#[derive(Debug, Clone)]
pub(crate) struct DeadLetter {
    pub(crate) entry: DlqEntry,
    /// `None` for an entry no Kafka receive read.
    pub(crate) token: Option<KafkaToken>,
    /// Records the entry holds, counted lost with it.
    pub(crate) records: usize,
}

impl DeadLetter {
    /// `entry`, with the token its record was received with.
    pub(crate) fn new(entry: DlqEntry, token: Option<KafkaToken>) -> Self {
        Self {
            entry,
            token,
            records: 1,
        }
    }

    /// The Kafka offset the entry came from, with its token. An
    /// inbound-filter reject names none.
    pub(crate) fn kafka_offset(&self) -> Option<KafkaOffset> {
        let source = self.entry.source.as_ref()?;
        let mut offset =
            KafkaOffset::new(source.topic.as_deref()?, source.partition?, source.offset?);
        offset.token.clone_from(&self.token);
        Some(offset)
    }
}

impl From<DlqEntry> for DeadLetter {
    fn from(entry: DlqEntry) -> Self {
        Self::new(entry, None)
    }
}

impl std::ops::Deref for DeadLetter {
    type Target = DlqEntry;

    fn deref(&self) -> &DlqEntry {
        &self.entry
    }
}

/// Topic, partition and offset of a batch's first row.
type FirstRow = (Arc<str>, i32, i64);

/// The first row of `batch`, where it came from Kafka.
fn first_row(batch: &FlushBatch) -> Option<FirstRow> {
    let first = batch.offsets.first()?;
    Some((Arc::clone(&first.topic), first.partition, first.offset))
}

/// Held rows and the schedule their next attempt runs on.
pub(crate) struct Unsettled {
    batches: Vec<FlushBatch>,
    /// Memory the held batches' values take.
    cost: u64,
    /// Since when each held batch has failed for a missing table, by the offset
    /// of its first row. A failure for any other reason starts it over.
    missing_since: FxHashMap<FirstRow, Instant>,
    dead_letters: Vec<DeadLetter>,
    /// The lowest offset per partition of rows this process no longer holds,
    /// which only a re-read from Kafka after a restart can place.
    awaiting_reread: Vec<KafkaOffset>,
    backoff: Backoff,
    schedule: Delays,
    retry_at: Option<Instant>,
}

/// Everything taken off the hold for one more attempt.
pub(crate) struct Held {
    /// Batches to insert into `ClickHouse` again.
    pub(crate) batches: Vec<FlushBatch>,
    /// Rows `ClickHouse` rejected for good, to hand to the DLQ again.
    pub(crate) dead_letters: Vec<DeadLetter>,
}

impl Held {
    /// Payload bytes across the held dead letters.
    pub(crate) fn dead_letter_bytes(&self) -> u64 {
        payload_bytes(&self.dead_letters)
    }
}

/// Payload bytes across `dead_letters`.
pub(crate) fn payload_bytes(dead_letters: &[DeadLetter]) -> u64 {
    dead_letters.iter().map(|e| e.payload.len() as u64).sum()
}

/// Remove every dead letter read from `topic`/`partition`, adding each to
/// `purged`. An entry that names no Kafka source stays.
pub(crate) fn purge_dead_letters(
    dead_letters: &mut Vec<DeadLetter>,
    topic: &str,
    partition: i32,
    purged: &mut Purged,
) {
    dead_letters.retain(|entry| {
        let Some(source) = entry.source.as_ref() else {
            return true;
        };
        match source.offset {
            Some(offset)
                if source.partition == Some(partition)
                    && source.topic.as_deref() == Some(topic) =>
            {
                purged.record(offset, entry.payload.len() as u64);
                false
            }
            _ => true,
        }
    });
}

impl Unsettled {
    /// An empty hold whose attempts are never further apart than `max_delay`.
    pub(crate) fn new(max_delay: Duration) -> Self {
        // A held row has no other copy, so the schedule never runs out.
        let backoff = Backoff::new(HOLD_RETRY_BASE, max_delay);
        Self {
            batches: Vec::new(),
            cost: 0,
            missing_since: FxHashMap::default(),
            dead_letters: Vec::new(),
            awaiting_reread: Vec::new(),
            backoff,
            schedule: backoff.delays(),
            retry_at: None,
        }
    }

    /// Hold a batch whose insert failed, `table_missing` where `ClickHouse`
    /// answered that its table does not exist.
    pub(crate) fn hold(&mut self, batch: FlushBatch, table_missing: bool) {
        if let Some(first) = first_row(&batch) {
            if table_missing {
                self.missing_since.entry(first).or_insert_with(Instant::now);
            } else {
                self.missing_since.remove(&first);
            }
        }
        self.hold_unreached(batch);
    }

    /// Hold a batch no insert was tried for. `ClickHouse` said nothing of its
    /// table, so one already missing keeps its age.
    pub(crate) fn hold_unreached(&mut self, batch: FlushBatch) {
        self.cost += rows_cost(&batch.rows);
        self.batches.push(batch);
    }

    /// Memory the values of the held batches' rows take.
    pub(crate) fn cost(&self) -> u64 {
        self.cost
    }

    /// Take every held batch for a table `retires` names that `ClickHouse` has
    /// answered is missing for at least `max_age`. A batch with no Kafka offset
    /// is never taken.
    pub(crate) fn take_missing_past(
        &mut self,
        max_age: Duration,
        retires: impl Fn(&str) -> bool,
    ) -> Vec<FlushBatch> {
        let now = Instant::now();
        let missing_since = &self.missing_since;
        let (expired, kept): (Vec<FlushBatch>, Vec<FlushBatch>) = std::mem::take(&mut self.batches)
            .into_iter()
            .partition(|batch| {
                retires(&batch.table)
                    && first_row(batch)
                        .and_then(|first| missing_since.get(&first))
                        .is_some_and(|at| now.duration_since(*at) >= max_age)
            });
        self.batches = kept;
        for batch in &expired {
            self.cost -= rows_cost(&batch.rows);
            if let Some(first) = first_row(batch) {
                self.missing_since.remove(&first);
            }
        }
        expired
    }

    /// Hold dead letters the DLQ did not prove written.
    pub(crate) fn hold_dead_letters(&mut self, dead_letters: Vec<DeadLetter>) {
        self.dead_letters.extend(dead_letters);
    }

    /// Keep the commit below `offsets` for as long as this process runs: their
    /// rows are gone from memory, so only Kafka still has them.
    pub(crate) fn await_reread(&mut self, offsets: &[KafkaOffset]) {
        self.awaiting_reread = lowest_offsets(self.awaiting_reread.iter().chain(offsets));
    }

    /// Whether nothing is held for another attempt, which is when intake may
    /// run. Rows awaiting a re-read have nothing to attempt.
    pub(crate) fn is_empty(&self) -> bool {
        self.batches.is_empty() && self.dead_letters.is_empty()
    }

    /// Whether dead letters are held, so the DLQ refused the last attempt.
    pub(crate) fn holds_dead_letters(&self) -> bool {
        !self.dead_letters.is_empty()
    }

    /// The lowest Kafka offset held on each partition, across held batches,
    /// held dead letters and rows awaiting a re-read: a commit must stop below
    /// each until its row lands.
    pub(crate) fn offsets(&self) -> Vec<KafkaOffset> {
        let dead_letters: Vec<KafkaOffset> = self
            .dead_letters
            .iter()
            .filter_map(DeadLetter::kafka_offset)
            .collect();
        lowest_offsets(
            self.batches
                .iter()
                .flat_map(|batch| &batch.offsets)
                .chain(&dead_letters)
                .chain(&self.awaiting_reread),
        )
    }

    /// Remove every held row read from `topic`/`partition` -- in a held batch,
    /// a held dead letter, or awaiting a re-read -- adding each held one to
    /// `purged`.
    ///
    /// A row awaiting a re-read is no longer in memory, so it adds nothing.
    pub(crate) fn purge_partition(&mut self, topic: &str, partition: i32, purged: &mut Purged) {
        for batch in &mut self.batches {
            batch.purge_partition(topic, partition, purged);
        }
        self.batches.retain(|batch| !batch.rows.is_empty());
        self.cost = self
            .batches
            .iter()
            .map(|batch| rows_cost(&batch.rows))
            .sum();
        purge_dead_letters(&mut self.dead_letters, topic, partition, purged);
        self.awaiting_reread
            .retain(|off| !off.is_from(topic, partition));
    }

    /// The table of each held batch, once per batch.
    pub(crate) fn batch_tables(&self) -> impl Iterator<Item = &str> {
        self.batches.iter().map(|batch| batch.table.as_str())
    }

    /// Rows across every held batch and dead letter.
    pub(crate) fn rows(&self) -> usize {
        let dead = self.dead_letters.iter().map(|letter| letter.records);
        self.batches.iter().map(|b| b.rows.len()).sum::<usize>() + dead.sum::<usize>()
    }

    /// Take everything held for another attempt.
    pub(crate) fn take(&mut self) -> Held {
        self.retry_at = None;
        self.cost = 0;
        Held {
            batches: std::mem::take(&mut self.batches),
            dead_letters: std::mem::take(&mut self.dead_letters),
        }
    }

    /// Schedule the next attempt while anything is held; start the schedule
    /// over once nothing is. A batch no longer held loses its missing time.
    pub(crate) fn rearm(&mut self) {
        let held: FxHashSet<FirstRow> = self.batches.iter().filter_map(first_row).collect();
        self.missing_since.retain(|first, _| held.contains(first));
        if self.is_empty() {
            self.retry_at = None;
            self.schedule = self.backoff.delays();
        } else if self.retry_at.is_none() {
            // `delays()` is endless, so the fallback is unreachable and only
            // keeps the hold from spinning if it were not.
            let delay = self.schedule.next().unwrap_or(Duration::from_secs(1));
            self.retry_at = Some(Instant::now() + delay);
        }
    }

    /// Start the schedule over, for held rows `ClickHouse` is taking and only
    /// time kept back.
    pub(crate) fn start_over(&mut self) {
        self.schedule = self.backoff.delays();
        self.retry_at = None;
    }

    /// Resolves when the next attempt is due, and never while nothing is held.
    pub(crate) async fn due(&self) {
        match self.retry_at {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use compact_str::CompactString;

    use super::*;

    fn batch(rows: usize) -> FlushBatch {
        FlushBatch {
            table: CompactString::from("default.t"),
            rows: vec![serde_json::Map::new(); rows],
            offsets: Vec::new(),
            raw_payloads: vec![Bytes::from_static(b"{}"); rows],
            reserved: vec![4; rows],
        }
    }

    fn dead_letter(payload: &[u8]) -> DlqEntry {
        DlqEntry::new("loader", "clickhouse_permanent_reject", payload.to_vec())
    }

    /// `entries` as dead letters no Kafka receive read.
    fn letters<const N: usize>(entries: [DlqEntry; N]) -> Vec<DeadLetter> {
        entries.into_iter().map(DeadLetter::from).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_held_is_never_due() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        held.rearm();
        let due = tokio::time::timeout(Duration::from_secs(3600), held.due()).await;
        assert!(due.is_err(), "an empty hold asked for an insert attempt");
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_batch_comes_due_within_the_jittered_cap() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        held.hold(batch(3), false);
        held.rearm();
        // Jitter is +/-20%, so the first attempt lands inside 120 ms.
        tokio::time::timeout(Duration::from_millis(120), held.due())
            .await
            .expect("the first attempt was not due within the jittered first step");
        assert_eq!(held.rows(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn attempts_back_off_but_never_past_the_cap() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        let mut previous = Duration::ZERO;
        let mut grew = false;
        for _ in 0..20 {
            held.hold(batch(1), false);
            held.rearm();
            let start = Instant::now();
            held.due().await;
            let waited = start.elapsed();
            assert!(waited <= Duration::from_secs(5), "waited {waited:?}");
            grew |= waited > previous;
            previous = waited;
            let _ = held.take();
        }
        assert!(grew, "the delay never grew");
    }

    #[test]
    fn taking_empties_the_hold_and_an_empty_rearm_restarts_the_schedule() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        held.hold(batch(2), false);
        held.hold(batch(4), false);
        assert_eq!(held.rows(), 6);
        assert_eq!(held.take().batches.len(), 2);
        assert!(held.is_empty());
        held.rearm();
        assert!(held.retry_at.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_dead_letter_pauses_intake_and_comes_due() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        held.hold_dead_letters(letters([
            dead_letter(b"{\"id\":1}"),
            dead_letter(b"{\"id\":2}"),
        ]));
        assert!(
            !held.is_empty(),
            "a dead letter the DLQ refused left intake open"
        );
        assert_eq!(held.rows(), 2);
        held.rearm();
        tokio::time::timeout(Duration::from_millis(200), held.due())
            .await
            .expect("a held dead letter was never retried");
    }

    /// `(topic, partition, offset)` of each floor the hold names, sorted.
    fn floors(held: &Unsettled) -> Vec<(String, i32, i64)> {
        let mut out: Vec<_> = held
            .offsets()
            .into_iter()
            .map(|o| (o.topic.to_string(), o.partition, o.offset))
            .collect();
        out.sort_unstable();
        out
    }

    fn batch_at(topic: &str, partition: i32, offsets: std::ops::Range<i64>) -> FlushBatch {
        let rows = offsets.clone().count();
        FlushBatch {
            offsets: offsets
                .map(|off| KafkaOffset::new(topic, partition, off))
                .collect(),
            ..batch(rows)
        }
    }

    #[test]
    fn a_held_dead_letter_from_kafka_names_the_offset_a_commit_stops_below() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        assert!(!held.holds_dead_letters());
        held.hold_dead_letters(letters([
            dead_letter(b"{}").with_source(scalo::dlq::DlqSource::kafka("t", 2, 41)),
            // An inbound-filter reject carries no source and names no offset.
            dead_letter(b"{}"),
        ]));
        assert!(held.holds_dead_letters());
        assert_eq!(floors(&held), vec![("t".to_string(), 2, 41)]);

        let _ = held.take();
        assert!(held.offsets().is_empty());
        assert!(!held.holds_dead_letters());
    }

    #[test]
    fn a_held_batch_names_its_lowest_offset_on_each_partition() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        held.hold(batch_at("t", 0, 107..112), false);
        held.hold(batch_at("t", 0, 100..105), false);
        held.hold(batch_at("t", 1, 9..12), false);
        held.hold_dead_letters(letters([
            dead_letter(b"{}").with_source(scalo::dlq::DlqSource::kafka("t", 1, 4))
        ]));
        assert_eq!(
            floors(&held),
            vec![("t".to_string(), 0, 100), ("t".to_string(), 1, 4)]
        );

        // Taken for another attempt, a batch no longer bounds the commit: the
        // attempt either lands it or holds it again.
        let taken = held.take();
        assert_eq!(taken.batches.len(), 3);
        assert!(held.offsets().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn rows_awaiting_a_reread_hold_the_floor_and_are_never_due() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        let lost = [
            KafkaOffset::new("t", 0, 30),
            KafkaOffset::new("t", 0, 20),
            KafkaOffset::new("t", 3, 8),
        ];
        held.await_reread(&lost);
        held.await_reread(&[KafkaOffset::new("t", 0, 25)]);
        assert_eq!(
            floors(&held),
            vec![("t".to_string(), 0, 20), ("t".to_string(), 3, 8)]
        );

        // Nothing is left to attempt, so intake stays open and no retry fires.
        assert!(held.is_empty());
        held.rearm();
        let due = tokio::time::timeout(Duration::from_secs(3600), held.due()).await;
        assert!(
            due.is_err(),
            "rows with nothing to retry asked for an attempt"
        );

        // Only a restart re-reads them, so taking the hold leaves them in place.
        let _ = held.take();
        assert_eq!(floors(&held).len(), 2);
    }

    /// A batch leaves the hold whole, or loses one partition's rows, and either
    /// way only what is still held counts.
    #[tokio::test(start_paused = true)]
    async fn the_cost_is_that_of_the_rows_still_held() {
        let row = crate::payload::cost::row_cost(&serde_json::Map::new());
        let mut held = Unsettled::new(Duration::from_secs(5));
        let mut mixed = batch_at("t", 0, 0..3);
        mixed.offsets[1].partition = 1;
        held.hold(mixed, false);
        held.hold(batch_at("t", 1, 7..9), true);
        assert_eq!(held.cost(), 5 * row);

        held.purge_partition("t", 0, &mut Purged::default());
        assert_eq!(held.cost(), 3 * row, "after a purge");

        let expired = held.take_missing_past(Duration::ZERO, |_| true);
        assert_eq!(expired.len(), 1);
        assert_eq!(held.cost(), row, "after a batch was given up");
    }

    #[test]
    fn purge_partition_takes_the_partitions_rows_from_every_hold() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        held.hold(batch_at("t", 0, 100..103), false);
        held.hold(batch_at("t", 1, 7..9), false);
        held.hold_dead_letters(letters([
            dead_letter(b"12345").with_source(scalo::dlq::DlqSource::kafka("t", 0, 41)),
            dead_letter(b"678").with_source(scalo::dlq::DlqSource::kafka("t", 1, 42)),
            // An inbound-filter reject carries no source, so no partition claims it.
            dead_letter(b"9"),
        ]));
        held.await_reread(&[KafkaOffset::new("t", 0, 20), KafkaOffset::new("t", 3, 8)]);

        let mut purged = Purged::default();
        held.purge_partition("t", 0, &mut purged);

        assert_eq!(purged.records(), 4, "three batch rows and one dead letter");
        assert_eq!(
            purged.bytes,
            3 * 4 + 5,
            "each batch row reserved four bytes, and the dead letter five"
        );
        assert_eq!(
            held.rows(),
            2 + 2,
            "the other partition's batch and its dead letters"
        );
        assert_eq!(
            floors(&held),
            vec![("t".to_string(), 1, 7), ("t".to_string(), 3, 8)],
            "no floor is left for the purged partition, a re-read one included"
        );
        let taken = held.take();
        assert_eq!(taken.batches.len(), 1, "the emptied batch is gone");
        assert_eq!(taken.dead_letters.len(), 2);
    }

    #[test]
    fn purge_dead_letters_matches_topic_and_partition_both() {
        let mut dead_letters = letters([
            dead_letter(b"a").with_source(scalo::dlq::DlqSource::kafka("t", 0, 1)),
            dead_letter(b"b").with_source(scalo::dlq::DlqSource::kafka("u", 0, 2)),
            dead_letter(b"c").with_source(scalo::dlq::DlqSource::kafka("t", 1, 3)),
            dead_letter(b"d").with_source(scalo::dlq::DlqSource::kafka("t", 0, 1)),
        ]);

        let mut purged = Purged::default();
        purge_dead_letters(&mut dead_letters, "t", 0, &mut purged);

        assert_eq!(purged.records(), 1, "two rows of one record");
        assert_eq!(purged.bytes, 2);
        let kept: Vec<&[u8]> = dead_letters.iter().map(|e| e.payload.as_ref()).collect();
        assert_eq!(kept, [b"b".as_slice(), b"c".as_slice()]);
    }

    #[test]
    fn taking_hands_back_batches_and_dead_letters_together() {
        let mut held = Unsettled::new(Duration::from_secs(5));
        held.hold(batch(3), false);
        held.hold_dead_letters(letters([dead_letter(b"12345"), dead_letter(b"678")]));
        assert_eq!(held.rows(), 5);

        let taken = held.take();
        assert_eq!(taken.batches.len(), 1);
        assert_eq!(taken.dead_letters.len(), 2);
        assert_eq!(taken.dead_letter_bytes(), 8);
        assert!(held.is_empty());
        assert_eq!(held.rows(), 0);
    }
}
