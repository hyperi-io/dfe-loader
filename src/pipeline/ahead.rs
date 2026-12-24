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

use crate::buffer::KafkaOffset;

/// One partition's offsets still to be committed.
struct Ahead {
    /// The highest offset written.
    highest: i64,
    /// The offset last handed out for this partition while a row held it back.
    sent: i64,
}

/// The offsets still to be committed, one entry per partition.
#[derive(Default)]
pub(crate) struct WrittenAhead {
    partitions: FxHashMap<(Arc<str>, i32), Ahead>,
}

impl WrittenAhead {
    /// Take in the offsets just written and add to `to_commit` what the rows
    /// still `withheld` now allow.
    ///
    /// Every offset below a partition's lowest withheld one is done with, so
    /// the commit reaches the highest written offset or the one below the
    /// lowest withheld, whichever is lower.
    pub(crate) fn release(
        &mut self,
        written: &[KafkaOffset],
        withheld: &[KafkaOffset],
        to_commit: &mut Vec<KafkaOffset>,
    ) {
        if withheld.is_empty() && self.partitions.is_empty() {
            return;
        }
        let mut floor: FxHashMap<(&str, i32), i64> = FxHashMap::default();
        for off in withheld {
            floor
                .entry((&*off.topic, off.partition))
                .and_modify(|lowest| *lowest = off.offset.min(*lowest))
                .or_insert(off.offset);
        }
        for off in written {
            if floor
                .get(&(&*off.topic, off.partition))
                .is_some_and(|lowest| off.offset >= *lowest)
            {
                let ahead = self
                    .partitions
                    .entry((Arc::clone(&off.topic), off.partition))
                    .or_insert(Ahead {
                        highest: off.offset,
                        sent: -1,
                    });
                ahead.highest = ahead.highest.max(off.offset);
            }
        }
        self.partitions.retain(|(topic, partition), ahead| {
            let offset_of = |offset| KafkaOffset::new(Arc::clone(topic), *partition, offset);
            match floor.get(&(&**topic, *partition)) {
                Some(&lowest) if ahead.highest >= lowest => {
                    if lowest - 1 > ahead.sent {
                        ahead.sent = lowest - 1;
                        to_commit.push(offset_of(ahead.sent));
                    }
                    true
                }
                _ => {
                    to_commit.push(offset_of(ahead.highest));
                    false
                }
            }
        });
    }

    /// Take back a commit that failed, so the next [`Self::release`] sends it
    /// again.
    pub(crate) fn owe(&mut self, failed: &[KafkaOffset]) {
        for off in failed {
            let ahead = self
                .partitions
                .entry((Arc::clone(&off.topic), off.partition))
                .or_insert(Ahead {
                    highest: off.offset,
                    sent: -1,
                });
            ahead.highest = ahead.highest.max(off.offset);
            ahead.sent = -1;
        }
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

    /// The offsets one cycle's `release` adds.
    fn release(ahead: &mut WrittenAhead, written: &[i64], withheld: &[i64]) -> Vec<i64> {
        let mut to_commit = Vec::new();
        ahead.release(&offsets(written), &offsets(withheld), &mut to_commit);
        to_commit.iter().map(|off| off.offset).collect()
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
