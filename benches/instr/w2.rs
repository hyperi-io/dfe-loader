// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! W2, batched Kafka messages: each carries a JSON array or newline-separated
//! records, which the intake splits into one message a record. Four messages
//! of five records, two of each shape, repeat to B records, so each arm runs
//! the split and then the guards the intake runs on every record it made.

use dfe_loader::bench_internals;
use dfe_loader::kafka::KafkaMessage;

use crate::harness::{self, Arm, Built, Done, Iteration, Unit, Workload};
use crate::sinks;

/// B: the records the messages of one batch split into.
const B: u64 = 100;

/// The messages one batch carries: the four fixture messages, repeated.
const MESSAGES: u64 = 20;

/// The fixture messages, in the order a batch carries them.
const BODIES: [&str; 4] = [
    "w2/m0_array.json",
    "w2/m1_ndjson.ndjson",
    "w2/m2_array.json",
    "w2/m3_ndjson.ndjson",
];

/// Each arm's expected bytes and digest, under the corpus root.
const EXPECTED: &str = "w2/expected.json";

/// The batched-message workload.
pub static WORKLOAD: Workload = Workload {
    name: "w2_batched_messages",
    n: 10_000,
    arms: &[
        Arm {
            name: "control_copy_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: true,
            adds: "a copy of each record, which no loader change touches",
            path: "control",
            boundary: "copied record",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: control,
        },
        Arm {
            name: "split_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the owned batch the transport hands over, then the split of each array and newline-separated message into records",
            path: "intake, array and ndjson",
            boundary: "split record",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: split,
        },
        Arm {
            name: "fan_out_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the depth guard and the header-key check on each record",
            path: "intake, array and ndjson",
            boundary: "intake record",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: fan_out,
        },
    ],
};

/// What the last step left for teardown to digest.
enum Kept {
    /// Copies of the records.
    Records(Vec<Vec<u8>>),
    /// The messages the intake returned.
    Messages(Vec<KafkaMessage>),
}

/// One arm's state, built outside the count.
struct Batch {
    step: fn(&mut Batch) -> Done,
    records: Vec<Vec<u8>>,
    template: Vec<KafkaMessage>,
    kept: Kept,
}

impl Iteration for Batch {
    fn step(&mut self) -> Done {
        (self.step)(self)
    }

    fn last(&self) -> Vec<Vec<u8>> {
        match &self.kept {
            Kept::Records(records) => records.clone(),
            Kept::Messages(messages) => messages.iter().map(|m| m.payload.clone()).collect(),
        }
    }
}

fn control(arm: &Arm) -> Built {
    build(arm, control_step)
}

fn split(arm: &Arm) -> Built {
    build(arm, split_step)
}

fn fan_out(arm: &Arm) -> Built {
    build(arm, fan_out_step)
}

/// Read the fixtures and build the arm's state. The records a batch splits
/// into come from their own fixture, so the control never runs the intake.
fn build(arm: &Arm, step: fn(&mut Batch) -> Done) -> Built {
    let bodies: Vec<Vec<u8>> = BODIES.iter().map(|name| harness::read(name)).collect();
    let bodies = harness::cycle(&bodies, MESSAGES);
    let records = harness::cycle(&harness::lines(&harness::read("w2/records.ndjson")), B);
    let fingerprint = harness::fingerprint(&bodies);
    Built {
        iteration: Box::new(Batch {
            step,
            template: sinks::messages(&bodies),
            kept: Kept::Records(Vec::new()),
            records,
        }),
        fingerprint,
        expected: harness::expected_entry(EXPECTED, arm),
    }
}

fn control_step(batch: &mut Batch) -> Done {
    let copies = batch.records.clone();
    let done = harness::made(&copies);
    batch.kept = Kept::Records(copies);
    done
}

fn split_step(batch: &mut Batch) -> Done {
    let intake = bench_internals::split(sinks::rebuild(&batch.template));
    keep(batch, intake)
}

fn fan_out_step(batch: &mut Batch) -> Done {
    let intake = bench_internals::fan_out(sinks::rebuild(&batch.template));
    keep(batch, intake)
}

/// Keep the intake's records and report what it made.
fn keep(batch: &mut Batch, intake: bench_internals::Intake) -> Done {
    let done = Done {
        records: intake.messages.len() as u64,
        bytes: intake
            .messages
            .iter()
            .map(|message| message.payload.len() as u64)
            .sum(),
    };
    batch.kept = Kept::Messages(intake.messages);
    done
}
