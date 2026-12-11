// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! W1, a Kafka batch of B records, one per message, taken a stage further by
//! each arm: the intake, parse and route and extract, the RowBinary row, then
//! the sink that drops it. These are the stages between the transport and the
//! ClickHouse client, in the order the event loop runs them.

use dfe_loader::bench_internals::{self, Processor};
use dfe_loader::kafka::KafkaMessage;
use dfe_loader::pipeline::types::ProcessedMessage;

use crate::harness::{self, Arm, Built, Done, Iteration, Unit, Workload};
use crate::sinks::{self, Encoder, Sink};

/// B: the records, and so the messages, one batch carries.
const B: u64 = 100;

/// The Kafka batch workload.
pub static WORKLOAD: Workload = Workload {
    name: "w1_kafka_batch",
    n: 10_000,
    expected: "w1/expected.json",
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
            setup: sink,
        },
        Arm {
            name: "sink_only_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the same encoded rows into the sink alone, which the sink arm's net row subtracts",
            path: "sink",
            boundary: "sink, row dropped",
            threads: &[],
            setup: sink_only,
        },
    ],
};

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
    kept: Kept,
    sunk: bool,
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

    fn sink_digest(&self) -> Option<u64> {
        self.sunk.then(|| self.sink.digest())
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

fn control() -> Built {
    build(control_step, false, false)
}

fn fan_out() -> Built {
    build(fan_out_step, false, false)
}

fn process() -> Built {
    build(process_step, false, false)
}

fn encode() -> Built {
    build(encode_step, false, false)
}

fn sink() -> Built {
    build(sink_step, true, false)
}

fn sink_only() -> Built {
    build(sink_only_step, true, true)
}

/// Read the fixtures, build the loader's stages and the arm's state. An arm
/// that sinks rows already encoded has them encoded here, outside the count.
fn build(step: fn(&mut Batch) -> Done, sunk: bool, encoded: bool) -> Built {
    let payloads = harness::cycle(&harness::lines(&harness::read("w1/events.ndjson")), B);
    let fingerprint = harness::fingerprint(&payloads);
    let schemas = sinks::schemas();
    let mut batch = Batch {
        step,
        template: sinks::messages(&payloads),
        payloads,
        processor: Processor::new(sinks::config(), schemas.clone()),
        encoder: Encoder::new(&schemas),
        sink: Sink::new(),
        kept: Kept::Nothing,
        sunk,
    };
    if encoded {
        batch.encode();
    }
    Built {
        iteration: Box::new(batch),
        fingerprint,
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
    drain(batch)
}

fn sink_only_step(batch: &mut Batch) -> Done {
    drain(batch)
}

/// The encoder's rows into the sink, and what it took.
fn drain(batch: &mut Batch) -> Done {
    batch.sink.begin();
    for row in batch.encoder.rows() {
        batch.sink.take(row);
    }
    batch.sink.done()
}
