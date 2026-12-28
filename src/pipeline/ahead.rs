// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Written offsets the broker has not been told of yet.
//!
//! A table that flushes early writes offsets above the ones another table still
//! buffers, and the commit stops below the buffered row. A broker also refuses a
//! commit while its group changes or its offsets topic cannot take a write.
//! Either way the offsets are remembered and sent with a later commit.

use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::buffer::{KafkaOffset, lowest_per_partition};

/// One partition's offsets still to be committed.
struct Ahead {
    /// The highest offset written, with the token its record was read with.
    highest: KafkaOffset,
    /// The lowest offset written. Nothing below it is owed a commit.
    lowest: i64,
    /// The offset last handed out for this partition while a row held it back.
    sent: i64,
}

/// The offsets still to be committed, one entry per partition.
#[derive(Default)]
pub(crate) struct WrittenAhead {
    partitions: FxHashMap<(Arc<str>, i32), Ahead>,
}

impl WrittenAhead {
    /// Take in the offsets just `written` and return what to commit while the rows
    /// at `withheld` are placed nowhere durable yet.
    ///
    /// A Kafka commit is a per-PARTITION watermark: scalo sets the highest offset
    /// handed to it, plus one. A flush batch is per TABLE, and one partition feeds
    /// many tables, so a commit per batch buries what a sibling table withheld:
    ///
    /// ```text
    /// partition 0: offset 100 -> dfe.foo, 101 -> dfe.bar, 102 -> dfe.foo
    /// batch dfe.foo [100, 102] succeeds -> commits partition 0 at 103
    /// batch dfe.bar [101]      withheld -> unreachable, in neither CH nor the DLQ
    /// ```
    ///
    /// So the caller asks once a flush cycle, and each partition's commit stays
    /// below its lowest withheld offset. That covers a row in a buffer not ready to
    /// flush, one waiting on a schema, and one held for another attempt: the
    /// consumer reads none of them again, so only an uncommitted offset brings one
    /// back after a crash. Rows above it re-deliver as duplicates.
    ///
    /// Everything below a partition's lowest withheld offset is done with, so the
    /// commit also takes in what an earlier cycle wrote ahead of a row that has
    /// since landed. One commit a cycle can't rewind either, whatever order the
    /// batches finished in.
    pub(crate) fn release(
        &mut self,
        written: Vec<KafkaOffset>,
        withheld: &[KafkaOffset],
    ) -> Vec<KafkaOffset> {
        if withheld.is_empty() && self.partitions.is_empty() {
            return written;
        }
        let floor = lowest_per_partition(withheld, KafkaOffset::place);
        let floor_of = |topic: &str, partition: i32| {
            floor.get(&(topic, partition)).map(|lowest| lowest.offset)
        };
        let (below, above): (Vec<KafkaOffset>, Vec<KafkaOffset>) =
            written.into_iter().partition(|off| {
                floor_of(&off.topic, off.partition).is_none_or(|lowest| off.offset < lowest)
            });
        for off in &above {
            self.hold(off);
        }
        let mut to_commit = Vec::with_capacity(self.partitions.len() + below.len());
        self.partitions.retain(
            |(topic, partition), ahead| match floor_of(topic, *partition) {
                Some(floor) if ahead.highest.offset >= floor => {
                    if floor > ahead.lowest && floor - 1 > ahead.sent {
                        ahead.sent = floor - 1;
                        to_commit.push(ahead.highest.at(ahead.sent));
                    }
                    true
                }
                _ => {
                    to_commit.push(ahead.highest.clone());
                    false
                }
            },
        );
        to_commit.extend(below);
        to_commit
    }

    /// Take in the offset of a record done with outside a flush, for the next
    /// [`Self::release`].
    pub(crate) fn place(&mut self, done: &KafkaOffset) {
        self.hold(done);
    }

    /// Take back a commit that failed, so the next [`Self::release`] sends it
    /// again.
    pub(crate) fn owe(&mut self, failed: &[KafkaOffset]) {
        for off in failed {
            self.hold(off).sent = -1;
        }
    }

    /// Remember `off` as written and not committed.
    fn hold(&mut self, off: &KafkaOffset) -> &mut Ahead {
        let ahead = self
            .partitions
            .entry((Arc::clone(&off.topic), off.partition))
            .or_insert(Ahead {
                highest: off.clone(),
                lowest: off.offset,
                sent: -1,
            });
        if off.offset > ahead.highest.offset {
            ahead.highest = off.clone();
        }
        ahead.lowest = ahead.lowest.min(off.offset);
        ahead
    }

    /// Forget every partition `holds` no longer accepts, since its next owner
    /// reads from the committed offset.
    pub(crate) fn retain_held(&mut self, holds: impl Fn(&Arc<str>, i32) -> bool) {
        self.partitions
            .retain(|(topic, partition), _| holds(topic, *partition));
    }

    /// Forget `topic`/`partition`, whose lease has ended.
    pub(crate) fn forget(&mut self, topic: &str, partition: i32) {
        self.partitions
            .retain(|(t, p), _| !(&**t == topic && *p == partition));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offsets(list: &[i64]) -> Vec<KafkaOffset> {
        list.iter()
            .map(|&offset| KafkaOffset::new("events_land", 0, offset))
            .collect()
    }

    /// The offsets one cycle's `release` adds to those it wrote below every
    /// withheld one.
    fn release(ahead: &mut WrittenAhead, written: &[i64], withheld: &[i64]) -> Vec<i64> {
        let below = written
            .iter()
            .filter(|&&off| withheld.iter().all(|&held| off < held))
            .count();
        let mut to_commit: Vec<i64> = ahead
            .release(offsets(written), &offsets(withheld))
            .iter()
            .map(|off| off.offset)
            .collect();
        to_commit.truncate(to_commit.len() - below);
        to_commit
    }

    /// What a cycle writes, what it withholds and what it then commits.
    type Cycle = (&'static [i64], &'static [i64], &'static [i64]);

    #[test]
    fn the_commit_catches_up_as_the_held_rows_land() {
        let cases: &[(&str, &[Cycle])] = &[
            (
                "one held row, then written",
                &[(&[1, 2, 3], &[0], &[]), (&[0], &[], &[3])],
            ),
            (
                "the floor rises part way",
                &[
                    (&[1, 2, 6, 7], &[0, 5], &[]),
                    (&[0], &[5], &[4]),
                    (&[], &[5], &[]),
                    (&[5], &[], &[7]),
                ],
            ),
            (
                "a new held row above everything written",
                &[(&[1, 2], &[0], &[]), (&[0], &[9], &[2])],
            ),
            ("nothing written ahead", &[(&[0, 1], &[2], &[])]),
        ];
        for (case, cycles) in cases {
            let mut ahead = WrittenAhead::default();
            for (step, (written, withheld, want)) in cycles.iter().enumerate() {
                assert_eq!(
                    release(&mut ahead, written, withheld),
                    *want,
                    "{case}, cycle {step}"
                );
            }
        }
    }

    #[test]
    fn a_failed_commit_is_handed_out_again_until_its_lease_ends() {
        // With nothing held, and below a held row already handed out once.
        for (written, withheld, want) in [(&[4][..], &[][..], 4), (&[6], &[3], 2)] {
            let mut ahead = WrittenAhead::default();
            let first = release(&mut ahead, written, withheld);
            ahead.owe(&offsets(&[want]));
            assert_eq!(release(&mut ahead, &[], withheld), [want], "{first:?}");

            ahead.owe(&offsets(&[want]));
            ahead.retain_held(|_, _| false);
            assert_eq!(release(&mut ahead, &[], &[]), [] as [i64; 0]);
        }
    }

    /// The row held back was the first one read, so nothing below it is owed.
    #[test]
    fn a_held_first_row_commits_nothing_below_it() {
        let mut ahead = WrittenAhead::default();
        assert_eq!(release(&mut ahead, &[1001], &[1000]), [] as [i64; 0]);
        assert_eq!(release(&mut ahead, &[1000], &[1003]), [1001]);
    }

    /// A commit put together from remembered offsets names the lease they were
    /// read under, as the one `recv` handed out does.
    #[test]
    fn every_commit_names_the_lease_its_offsets_were_read_under() {
        let read = |list: &[i64]| -> Vec<KafkaOffset> {
            let mut read = offsets(list);
            for off in &mut read {
                off.token = Some(off.commit_token());
            }
            read
        };
        let mut ahead = WrittenAhead::default();
        for (written, withheld, want) in [
            (&[1, 2, 6, 7][..], &[0, 5][..], None),
            (&[0], &[5], Some(4)),
            (&[5], &[], Some(7)),
        ] {
            let commit = ahead.release(read(written), &read(withheld));
            assert_eq!(commit.iter().map(|off| off.offset).max(), want);
            for off in &commit {
                assert_eq!(off.token.as_ref().map(|t| t.offset), Some(off.offset));
            }
        }
    }

    /// A commit at receipt takes an owed offset along with the higher one, and
    /// the transport commits the highest a partition is listed with.
    #[test]
    fn an_owed_offset_leaves_with_a_higher_one() {
        let mut ahead = WrittenAhead::default();
        ahead.owe(&offsets(&[10]));
        assert_eq!(release(&mut ahead, &[20], &[]), [10]);
        assert_eq!(
            release(&mut ahead, &[], &[]),
            [] as [i64; 0],
            "nothing left owed"
        );
    }

    #[test]
    fn a_partition_that_leaves_and_returns_commits_nothing_remembered() {
        // Both ways a lease ends: seen at the commit, and seen by the purge.
        for seen_at_commit in [true, false] {
            let mut ahead = WrittenAhead::default();
            assert_eq!(release(&mut ahead, &[40], &[0]), [] as [i64; 0]);
            if seen_at_commit {
                ahead.retain_held(|_, _| false);
            } else {
                ahead.forget("events_land", 0);
            }
            assert_eq!(
                release(&mut ahead, &[], &[]),
                [] as [i64; 0],
                "the old high offset would land over the new read position"
            );
        }
    }
}
