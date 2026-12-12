// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! W2, batched Kafka messages: each carries a JSON array or newline-separated
//! records, which the intake splits into one message a record. Four messages
//! of five records, two of each shape, repeat to B records. Each arm adds, and
//! drains to:
//!
//! - `control_copy_batch_b100`: a copy of each record, which no loader change touches. A copied record.
//! - `split_batch_b100`: the owned batch the transport hands over, then the split of each array and newline-separated message into records. A split record.
//! - `fan_out_batch_b100`: the depth guard and the header-key check on each record. An intake record.

use dfe_loader::bench_internals;
use dfe_loader::kafka::KafkaMessage;
use grippo_bench_harness::{Arm, BatchIteration, fixture, select_all};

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

/// Each arm's name, path and step, the control first.
const ARMS: [(&str, &str, Step); 3] = [
    ("control_copy_batch_b100", "control", control_step),
    ("split_batch_b100", "intake, array and ndjson", split_step),
    (
        "fan_out_batch_b100",
        "intake, array and ndjson",
        fan_out_step,
    ),
];

/// The workload's arms. `checked` reads each arm's expected sum from the
/// fixtures, which only the counted process has.
pub fn arms(checked: bool) -> Vec<Arm> {
    let mut arms = Vec::with_capacity(ARMS.len());
    for &(name, path, step) in &ARMS {
        let mut arm = Arm::batch(name, N, B, move || build(name, step)).path(path);
        if arms.is_empty() {
            arm = arm.control();
        }
        if checked {
            arm = arm.expect(Expected::read(EXPECTED, name, B).total(N));
        }
        arms.push(arm);
    }
    arms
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
            Kept::Messages(messages) => messages.iter().map(|m| m.payload.clone()).collect(),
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
