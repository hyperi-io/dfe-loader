// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! W1, a Kafka batch of B records, one per message, taken a stage further by
//! each arm in the order the event loop runs them, from the transport to where
//! the ClickHouse client takes the row. Each arm adds, and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each payload, which no loader change touches. A copied payload.
//! - `fan_out_batch_b100`: the owned batch the transport hands over, then the intake's split, depth guard, memory bound and header-key check, and the slice to parse. An intake record.
//! - `process_batch_b100`: parse, the external-tenant check, routing and the header extraction, with the payload kept for `_json`. A processed message.
//! - `encode_batch_b100`: each processed message encoded as a RowBinary row. An encoded row.
//! - `sink_batch_b100`: each encoded row folded into the sink's digest, then dropped. The sink. Its net row subtracts the next arm.
//! - `sink_only_batch_b100`: the sink arm's rows, captured at setup, replayed into the sink alone. The sink.

use bench_harness::{Arm, BatchIteration, select_all};
use dfe_loader::bench_internals::{self, Processor};
use dfe_loader::kafka::KafkaMessage;
use dfe_loader::pipeline::types::ProcessedMessage;

use crate::sinks::{self, Encoder, Expected, Out, Recorder, Replay, Sink};

/// N: the batches each arm counts.
const N: usize = 10_000;

/// B: the records, and so the messages, one batch carries.
const B: usize = 100;

/// Each arm's expected bytes and digest, under the corpus root.
const EXPECTED: &str = "w1/expected.json";

/// One step through an arm's work, returning the bytes and the records it made.
type Step = fn(&mut Batch) -> (u64, u64);

/// Where an arm's output ends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    /// Kept for setup to check on the warm-up step.
    Kept,
    /// In the sink, from the arm's own code.
    Sink,
    /// In the sink, replayed from the sink arm's calls captured at setup.
    Replay,
}

/// Each arm's name, path, step, end and digest, the control first. The digest is the bytes one step
/// makes, from `expected.json`, and a unit test holds it to the fixtures.
const ARMS: [(&str, &str, Step, End, u64); 6] = [
    (
        "control_copy_batch_b100",
        "control",
        control_step,
        End::Kept,
        34_493,
    ),
    (
        "fan_out_batch_b100",
        "intake, plain records",
        fan_out_step,
        End::Kept,
        34_493,
    ),
    (
        "process_batch_b100",
        "json_primary, full capture",
        process_step,
        End::Kept,
        34_493,
    ),
    (
        "encode_batch_b100",
        "json_primary, full capture, rowbinary",
        encode_step,
        End::Kept,
        48_381,
    ),
    (
        "sink_batch_b100",
        "json_primary, full capture, rowbinary, sink",
        sink_step,
        End::Sink,
        48_381,
    ),
    (
        "sink_only_batch_b100",
        "sink",
        sink_only_step,
        End::Replay,
        48_381,
    ),
];

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    ARMS.iter()
        .enumerate()
        .map(|(at, &(name, path, step, end, digest))| {
            let arm = Arm::batch(name, N, B, move || build(name, step, end))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// What the last step kept, for setup to check.
enum Kept {
    /// A sink took the output.
    Nothing,
    /// Copies of the payloads.
    Payloads(Vec<Vec<u8>>),
    /// The messages the intake returned.
    Messages(Vec<KafkaMessage>),
    /// The messages the processor returned.
    Processed(Vec<ProcessedMessage>),
    /// The rows in the encoder.
    Rows,
}

/// One arm's state, built outside the count.
struct Batch {
    step: Step,
    payloads: Vec<Vec<u8>>,
    template: Vec<KafkaMessage>,
    processor: Processor,
    encoder: Encoder,
    sink: Option<Sink>,
    replay: Replay,
    kept: Kept,
}

impl Batch {
    /// The batch through the intake and the per-message stages, as the event
    /// loop's parallel phase runs it on one thread.
    fn processed(&self) -> Vec<ProcessedMessage> {
        let intake = bench_internals::fan_out(sinks::rebuild(&self.template));
        let mut out = Vec::with_capacity(intake.messages.len());
        out.extend(
            intake
                .messages
                .iter()
                .filter_map(|message| self.processor.process(message).ok()),
        );
        out
    }

    /// The batch processed and encoded into the encoder.
    fn encode(&mut self) {
        let processed = self.processed();
        self.encoder.begin();
        for message in &processed {
            self.encoder.push(message);
        }
    }

    /// The records the last step kept.
    fn last(&self) -> Vec<Vec<u8>> {
        match &self.kept {
            Kept::Nothing => Vec::new(),
            Kept::Payloads(payloads) => payloads.clone(),
            Kept::Messages(messages) => messages.iter().map(|m| m.payload.to_vec()).collect(),
            Kept::Processed(processed) => processed.iter().map(sinks::canonical).collect(),
            Kept::Rows => self.encoder.rows().map(<[u8]>::to_vec).collect(),
        }
    }
}

/// Read the fixtures and build the loader's stages and the arm's state. An arm
/// ending in the sink runs the sink arm's code once first and captures the
/// calls it made, which the sink checks every step against and a replaying arm
/// replays. Then one warm-up step, checked against the fixtures.
fn build(name: &str, step: Step, end: End) -> BatchIteration {
    let payloads = sinks::records("w1/events.ndjson", B);
    select_all(&payloads);
    let expected = Expected::read(EXPECTED, name, B);
    let schemas = sinks::schemas();
    let mut batch = Batch {
        step,
        template: sinks::messages(&payloads),
        payloads,
        processor: Processor::new(sinks::config(), schemas.clone()),
        encoder: Encoder::new(&schemas),
        sink: None,
        replay: Replay::new(&Recorder::default()),
        kept: Kept::Nothing,
    };
    if end != End::Kept {
        let mut recorder = Recorder::default();
        batch.encode();
        drain(&batch.encoder, &mut recorder);
        batch.sink = Some(Sink::new(name, &recorder, expected));
        if end == End::Replay {
            batch.replay = Replay::new(&recorder);
        }
    }
    // perf direct mode counts one cold call, so lazy statics and first-call work warm here.
    let (bytes, _) = (batch.step)(&mut batch);
    if end == End::Kept {
        expected.check(name, bytes, &batch.last());
    }
    Box::new(move |_| (batch.step)(&mut batch))
}

fn control_step(batch: &mut Batch) -> (u64, u64) {
    let copies = batch.payloads.clone();
    let made = sinks::made(&copies);
    batch.kept = Kept::Payloads(copies);
    made
}

fn fan_out_step(batch: &mut Batch) -> (u64, u64) {
    let intake = bench_internals::fan_out(sinks::rebuild(&batch.template));
    let bytes = intake
        .messages
        .iter()
        .map(|message| message.payload.len() as u64)
        .sum();
    let made = (bytes, intake.messages.len() as u64);
    batch.kept = Kept::Messages(intake.messages);
    made
}

fn process_step(batch: &mut Batch) -> (u64, u64) {
    let processed = batch.processed();
    let bytes = processed
        .iter()
        .map(|message| message.raw_payload.as_ref().map_or(0, bytes::Bytes::len) as u64)
        .sum();
    let made = (bytes, processed.len() as u64);
    batch.kept = Kept::Processed(processed);
    made
}

fn encode_step(batch: &mut Batch) -> (u64, u64) {
    batch.encode();
    batch.kept = Kept::Rows;
    batch.encoder.made()
}

fn sink_step(batch: &mut Batch) -> (u64, u64) {
    batch.encode();
    let Some(sink) = batch.sink.as_mut() else {
        return (0, 0);
    };
    sink.begin();
    drain(&batch.encoder, sink);
    sink.end()
}

fn sink_only_step(batch: &mut Batch) -> (u64, u64) {
    let Some(sink) = batch.sink.as_mut() else {
        return (0, 0);
    };
    sink.begin();
    for call in batch.replay.calls() {
        sink.take(call);
    }
    sink.end()
}

/// The encoder's rows into `out`, one call a row, as the sink arm hands them on.
fn drain<O: Out>(encoder: &Encoder, out: &mut O) {
    for row in encoder.rows() {
        out.take(row);
    }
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
        for (name, _, _, _, digest) in ARMS {
            let bytes = Expected::read(EXPECTED, name, B).total(1);
            assert_eq!(
                bytes, digest,
                "{name}: expected.json makes {bytes} bytes a step, so commit {bytes} in ARMS"
            );
        }
    }
}
