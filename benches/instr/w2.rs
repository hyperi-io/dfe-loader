// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! W2, batched Kafka messages: each carries a JSON array or newline-separated
//! records, which the intake splits into one message a record. Four messages
//! of five records, two of each shape, repeat to B records. Each arm adds, and
//! drains to:
//!
//! - `control_copy_batch_b100`: a copy of each record, which no loader change touches. A copied record.
//! - `split_batch_b100`: the owned batch the transport hands over, then the split of each array and newline-separated message into records. A split record.
//! - `fan_out_batch_b100`: the depth guard, the memory bound and the header-key check on each record, and the slice to parse. An intake record.

use bench_harness::{Arm, BatchIteration, fixture, select_all};
use dfe_loader::bench_internals;
use dfe_loader::kafka::KafkaMessage;

use crate::sinks::{self, Expected};

/// N: the batches each arm counts.
const N: usize = 10_000;

/// B: the records the messages of one batch split into.
const B: usize = 100;

/// The messages one batch carries: the four fixture messages, repeated.
const MESSAGES: usize = 20;

/// The fixture messages, in the order a batch carries them.
const BODIES: [&str; 4] = [
    "w2/m0_array.json",
    "w2/m1_ndjson.ndjson",
    "w2/m2_array.json",
    "w2/m3_ndjson.ndjson",
];

/// Each arm's expected bytes and digest, under the corpus root.
const EXPECTED: &str = "w2/expected.json";

/// One step through an arm's work, returning the bytes and the records it made.
type Step = fn(&mut Batch) -> (u64, u64);

/// Each arm's name, path, step and digest, the control first. The digest is the bytes one step
/// makes, from `expected.json`, and a unit test holds it to the fixtures.
const ARMS: [(&str, &str, Step, u64); 3] = [
    ("control_copy_batch_b100", "control", control_step, 35_315),
    (
        "split_batch_b100",
        "intake, array and ndjson",
        split_step,
        35_315,
    ),
    (
        "fan_out_batch_b100",
        "intake, array and ndjson",
        fan_out_step,
        35_315,
    ),
];

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    ARMS.iter()
        .enumerate()
        .map(|(at, &(name, path, step, digest))| {
            let arm = Arm::batch(name, N, B, move || build(name, step))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// What the last step kept, for setup to check.
enum Kept {
    /// Copies of the records.
    Records(Vec<Vec<u8>>),
    /// The messages the intake returned.
    Messages(Vec<KafkaMessage>),
}

/// One arm's state, built outside the count.
struct Batch {
    step: Step,
    records: Vec<Vec<u8>>,
    template: Vec<KafkaMessage>,
    kept: Kept,
}

impl Batch {
    /// The records the last step kept.
    fn last(&self) -> Vec<Vec<u8>> {
        match &self.kept {
            Kept::Records(records) => records.clone(),
            Kept::Messages(messages) => messages.iter().map(|m| m.payload.to_vec()).collect(),
        }
    }
}

/// Read the fixtures and build the arm's state, then warm one step and check
/// it against the fixtures. The records a batch splits into come from their
/// own fixture, so the control never runs the intake.
fn build(name: &str, step: Step) -> BatchIteration {
    let bodies: Vec<Vec<u8>> = BODIES.iter().map(fixture).collect();
    let bodies = sinks::cycle(&bodies, MESSAGES);
    select_all(&bodies);
    let mut batch = Batch {
        step,
        template: sinks::messages(&bodies),
        kept: Kept::Records(Vec::new()),
        records: sinks::records("w2/records.ndjson", B),
    };
    // perf direct mode counts one cold call, so lazy statics and first-call work warm here.
    let (bytes, _) = (batch.step)(&mut batch);
    Expected::read(EXPECTED, name, B).check(name, bytes, &batch.last());
    Box::new(move |_| (batch.step)(&mut batch))
}

fn control_step(batch: &mut Batch) -> (u64, u64) {
    let copies = batch.records.clone();
    let made = sinks::made(&copies);
    batch.kept = Kept::Records(copies);
    made
}

fn split_step(batch: &mut Batch) -> (u64, u64) {
    let intake = bench_internals::split(sinks::rebuild(&batch.template));
    keep(batch, intake)
}

fn fan_out_step(batch: &mut Batch) -> (u64, u64) {
    let intake = bench_internals::fan_out(sinks::rebuild(&batch.template));
    keep(batch, intake)
}

/// Keep the intake's records and return what it made.
fn keep(batch: &mut Batch, intake: bench_internals::Intake) -> (u64, u64) {
    let bytes = intake
        .messages
        .iter()
        .map(|message| message.payload.len() as u64)
        .sum();
    let made = (bytes, intake.messages.len() as u64);
    batch.kept = Kept::Messages(intake.messages);
    made
}

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    #[allow(
        unsafe_code,
        reason = "nextest runs each test in a process of its own, so nothing reads the environment as it is set"
    )]
    fn each_arms_digest_is_one_steps_bytes_from_expected_json() {
        use super::{ARMS, B, EXPECTED, Expected};

        // A unit test has no config() to hand the counted process its fixtures.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        unsafe { std::env::set_var("BENCH_FIXTURES", corpus) };
        for (name, _, _, digest) in ARMS {
            let bytes = Expected::read(EXPECTED, name, B).total(1);
            assert_eq!(
                bytes, digest,
                "{name}: expected.json makes {bytes} bytes a step, so commit {bytes} in ARMS"
            );
        }
    }
}
