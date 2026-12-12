// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! W1, a Kafka batch of B records, one per message, taken a stage further by
//! each arm: the intake, parse and route and extract, the RowBinary row, then
//! the sink that drops it. These are the stages between the transport and the
//! ClickHouse client, in the order the event loop runs them.

use dfe_loader::bench_internals::{self, Processor};
use dfe_loader::kafka::KafkaMessage;
use dfe_loader::pipeline::types::ProcessedMessage;

use crate::harness::{
    self, Arm, Built, Done, Framing, Iteration, Out, Recorder, Replay, Sink, Unit, Workload,
};
use crate::sinks::{self, Encoder};

/// B: the records, and so the messages, one batch carries.
const B: u64 = 100;

/// Each arm's expected bytes and digest, under the corpus root.
const EXPECTED: &str = "w1/expected.json";

/// The Kafka batch workload.
pub static WORKLOAD: Workload = Workload {
    name: "w1_kafka_batch",
    n: 10_000,
    arms: &[
        Arm {
            name: "control_copy_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: true,
            adds: "a copy of each payload, which no loader change touches",
            path: "control",
            boundary: "copied payload",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: control,
        },
        Arm {
            name: "fan_out_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the owned batch the transport hands over, then the intake's split, depth guard and header-key check",
            path: "intake, plain records",
            boundary: "intake record",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: fan_out,
        },
        Arm {
            name: "process_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "parse, the external-tenant check, routing and the header extraction, with the payload kept for _json",
            path: "json_primary, full capture",
            boundary: "processed message",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: process,
        },
        Arm {
            name: "encode_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "each processed message encoded as a RowBinary row",
            path: "json_primary, full capture, rowbinary",
            boundary: "encoded row",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: encode,
        },
        Arm {
            name: "sink_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "each encoded row folded into the sink's digest, then dropped",
            path: "json_primary, full capture, rowbinary, sink",
            boundary: "sink, row dropped",
            threads: &[],
            interference_sensitive: false,
            sink_only: Some("sink_only_batch_b100"),
            setup: sink,
        },
        Arm {
            name: "sink_only_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the sink arm's rows, captured at setup, replayed into the sink alone for its net row to subtract",
            path: "sink",
            boundary: "sink, row dropped",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: sink_only,
        },
    ],
};

/// Where an arm's output ends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    /// Kept for teardown to digest.
    Kept,
    /// In the sink, from the arm's own code.
    Sink,
    /// In the sink, replayed from the sink arm's calls captured at setup.
    Replay,
}

/// What the last step left for teardown to digest.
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
    step: fn(&mut Batch) -> Done,
    payloads: Vec<Vec<u8>>,
    template: Vec<KafkaMessage>,
    processor: Processor,
    encoder: Encoder,
    sink: Sink,
    replay: Replay,
    kept: Kept,
    end: End,
}

impl Iteration for Batch {
    fn step(&mut self) -> Done {
        (self.step)(self)
    }

    fn last(&self) -> Vec<Vec<u8>> {
        match &self.kept {
            Kept::Nothing => Vec::new(),
            Kept::Payloads(payloads) => payloads.clone(),
            Kept::Messages(messages) => messages.iter().map(|m| m.payload.clone()).collect(),
            Kept::Processed(processed) => processed.iter().map(sinks::canonical).collect(),
            Kept::Rows => self.encoder.rows().map(<[u8]>::to_vec).collect(),
        }
    }

    fn sink(&mut self) -> Option<&mut Sink> {
        (self.end != End::Kept).then_some(&mut self.sink)
    }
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
}

fn control(arm: &Arm) -> Built {
    build(arm, control_step, End::Kept)
}

fn fan_out(arm: &Arm) -> Built {
    build(arm, fan_out_step, End::Kept)
}

fn process(arm: &Arm) -> Built {
    build(arm, process_step, End::Kept)
}

fn encode(arm: &Arm) -> Built {
    build(arm, encode_step, End::Kept)
}

fn sink(arm: &Arm) -> Built {
    build(arm, sink_step, End::Sink)
}

fn sink_only(arm: &Arm) -> Built {
    build(arm, sink_only_step, End::Replay)
}

/// Read the fixtures, build the loader's stages and the arm's state. A
/// replaying arm runs the sink arm's code once here, outside the count, and
/// keeps the calls it made into its sink.
fn build(arm: &Arm, step: fn(&mut Batch) -> Done, end: End) -> Built {
    let payloads = harness::cycle(&harness::lines(&harness::read("w1/events.ndjson")), B);
    let fingerprint = harness::fingerprint(&payloads);
    let schemas = sinks::schemas();
    let mut batch = Batch {
        step,
        template: sinks::messages(&payloads),
        payloads,
        processor: Processor::new(sinks::config(), schemas.clone()),
        encoder: Encoder::new(&schemas),
        sink: Sink::new(Framing::Records),
        replay: Replay::new(&Recorder::default()),
        kept: Kept::Nothing,
        end,
    };
    if end == End::Replay {
        let mut recorder = Recorder::default();
        batch.encode();
        drain(&batch.encoder, &mut recorder);
        batch.replay = Replay::new(&recorder);
    }
    Built {
        iteration: Box::new(batch),
        fingerprint,
        expected: harness::expected_entry(EXPECTED, arm),
    }
}

fn control_step(batch: &mut Batch) -> Done {
    let copies = batch.payloads.clone();
    let done = harness::made(&copies);
    batch.kept = Kept::Payloads(copies);
    done
}

fn fan_out_step(batch: &mut Batch) -> Done {
    let intake = bench_internals::fan_out(sinks::rebuild(&batch.template));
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

fn process_step(batch: &mut Batch) -> Done {
    let processed = batch.processed();
    let done = Done {
        records: processed.len() as u64,
        bytes: processed
            .iter()
            .map(|message| message.raw_payload.as_ref().map_or(0, |raw| raw.len()) as u64)
            .sum(),
    };
    batch.kept = Kept::Processed(processed);
    done
}

fn encode_step(batch: &mut Batch) -> Done {
    batch.encode();
    batch.kept = Kept::Rows;
    batch.encoder.done()
}

fn sink_step(batch: &mut Batch) -> Done {
    batch.encode();
    batch.sink.begin();
    drain(&batch.encoder, &mut batch.sink);
    batch.sink.end()
}

fn sink_only_step(batch: &mut Batch) -> Done {
    batch.sink.begin();
    for call in batch.replay.calls() {
        batch.sink.take(call);
    }
    batch.sink.end()
}

/// The encoder's rows into `out`, one call a row, as the sink arm hands them on.
fn drain<O: Out>(encoder: &Encoder, out: &mut O) {
    for row in encoder.rows() {
        out.take(row);
    }
}
