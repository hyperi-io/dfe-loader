// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! The config, table schemas, row encoder, sink and fixture readers every
//! workload's arms share.
//!
//! The loader runs on defaults here: `_source` names the table in `dfe`, a
//! record naming none lands in `dfe.main`, and every table has the columns in
//! `fixtures/columns.tsv`. The [`Sink`] stands where the ClickHouse client's
//! HTTP body goes. It drops each row after folding it into a fixed-size
//! digest, with no buffer, so occupancy is the same at every iteration's start.
//!
//! Each step returns the bytes and the records it made, so teardown's sum is N
//! times the bytes in the fixture's `expected.json`. Setup checks the digest
//! of the warm-up step's output against it, outside the count.

use std::sync::Arc;

use bench_harness::fixture;
use dfe_clickhouse::dynamic::{ColumnDef, DynamicRow};
use dfe_loader::clickhouse::{ColumnInfo, ParsedType, TableSchema};
use dfe_loader::config::Config;
use dfe_loader::kafka::KafkaMessage;
use dfe_loader::pipeline::types::ProcessedMessage;
use serde_json::Value;

/// The database every table lives in, the loader's default.
const DATABASE: &str = "dfe";

/// The tables the fixtures route to: one a source, and the default.
const TABLES: [&str; 3] = ["cisco_ios", "cylance", "main"];

/// The topic every message arrives on, one that names no source.
const TOPIC: &str = "events";

/// The column the raw payload is written to as received.
const JSON_COLUMN: &str = "_json";

/// A fixed receive time, so every step builds the same messages.
const RECEIVED_MS: i64 = 1_760_000_000_000;

/// FNV-1a 64's offset basis, the state of an empty digest.
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// The config every arm builds from.
pub fn config() -> Config {
    Config::default()
}

/// The columns of every table, read from `columns.tsv` as name and type.
fn columns() -> Vec<(String, String)> {
    let text = String::from_utf8_lossy(&fixture("columns.tsv")).into_owned();
    text.lines()
        .filter_map(|line| line.split_once('\t'))
        .map(|(name, ty)| (name.to_string(), ty.to_string()))
        .collect()
}

/// Each table's schema, as the schema cache holds it after a read.
pub fn schemas() -> Vec<TableSchema> {
    let columns = columns();
    TABLES
        .iter()
        .map(|table| TableSchema {
            database: DATABASE.to_string(),
            table: (*table).to_string(),
            columns: columns
                .iter()
                .zip(1_u64..)
                .map(|((name, ty), position)| ColumnInfo {
                    name: name.clone(),
                    type_name: ty.clone(),
                    parsed_type: ParsedType::parse(ty),
                    position,
                    default_kind: String::new(),
                    default_expression: String::new(),
                    comment: String::new(),
                    is_in_primary_key: false,
                    is_in_sorting_key: false,
                })
                .collect(),
            comment: String::new(),
        })
        .collect()
}

/// One message a payload, as the transport hands them over.
pub fn messages(payloads: &[Vec<u8>]) -> Vec<KafkaMessage> {
    let topic: Arc<str> = Arc::from(TOPIC);
    payloads
        .iter()
        .zip(0_i64..)
        .map(|(payload, offset)| KafkaMessage {
            payload: payload.clone().into(),
            topic: Arc::clone(&topic),
            partition: 0,
            offset,
            key: None,
            timestamp_ms: Some(RECEIVED_MS),
            token: None,
        })
        .collect()
}

/// An owned copy of `template`, which the intake consumes.
pub fn rebuild(template: &[KafkaMessage]) -> Vec<KafkaMessage> {
    template
        .iter()
        .map(KafkaMessage::clone_for_pending)
        .collect()
}

/// A processed message as text: its table, then each column and its value in
/// the order the extractor made them.
pub fn canonical(message: &ProcessedMessage) -> Vec<u8> {
    let mut text = format!("{}\n", message.table);
    for (name, value) in &message.data {
        text.push_str(name);
        text.push('=');
        text.push_str(&value.to_string());
        text.push('\n');
    }
    text.into_bytes()
}

/// What a step made, as its iteration returns it: the bytes, then the records.
pub fn made<T: AsRef<[u8]>>(out: &[T]) -> (u64, u64) {
    let bytes = out.iter().map(|record| record.as_ref().len() as u64).sum();
    (bytes, out.len() as u64)
}

/// `count` records taken from `records` in order, cycling.
pub fn cycle(records: &[Vec<u8>], count: usize) -> Vec<Vec<u8>> {
    records.iter().cycle().take(count).cloned().collect()
}

/// `count` lines of the fixture at `relative`, cycled in order, each without its LF.
pub fn records(relative: &str, count: usize) -> Vec<Vec<u8>> {
    let lines: Vec<Vec<u8>> = fixture(relative)
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect();
    cycle(&lines, count)
}

/// What one step makes, from `expected.json`: its bytes and its digest.
#[derive(Clone, Copy)]
pub struct Expected {
    bytes: u64,
    digest: u64,
}

impl Expected {
    /// The entry for `arm` in the `expected.json` at `relative`.
    ///
    /// # Panics
    ///
    /// When the file or the entry is missing, or the entry is malformed or
    /// names another B than `b`.
    pub fn read(relative: &str, arm: &str, b: usize) -> Self {
        let document: Value = match serde_json::from_slice(&fixture(relative)) {
            Ok(document) => document,
            Err(e) => panic!("{relative}: {e}"),
        };
        let Some(entry) = document.get(arm) else {
            panic!("{relative} has no entry for {arm}");
        };
        let number = |key: &str| entry.get(key).and_then(Value::as_u64);
        let digest = entry
            .get("digest")
            .and_then(Value::as_str)
            .and_then(|hex| u64::from_str_radix(hex, 16).ok());
        let (Some(records), Some(bytes), Some(digest)) =
            (number("records"), number("bytes"), digest)
        else {
            panic!("{relative}: the entry for {arm} is malformed");
        };
        assert_eq!(
            records, b as u64,
            "{relative}: {arm} expects {records} records a step, the arm's B is {b}"
        );
        Self { bytes, digest }
    }

    /// The sum teardown expects of `n` steps.
    #[allow(
        dead_code,
        reason = "the unit tests call it, and cargo bench compiles them out"
    )]
    pub const fn total(self, n: usize) -> u64 {
        self.bytes * n as u64
    }

    /// Check the warm-up step of `arm` returned `bytes` and kept `out`, by its digest.
    ///
    /// # Panics
    ///
    /// When either differs, so the run never counts a wrong result.
    pub fn check<T: AsRef<[u8]>>(self, arm: &str, bytes: u64, out: &[T]) {
        let digest = digest(out);
        assert!(
            bytes == self.bytes && digest == self.digest,
            "{arm}: the warm-up made {bytes} bytes, digest {digest:016x}, where {} bytes, digest {:016x} were expected",
            self.bytes,
            self.digest
        );
    }
}

/// `state` after FNV-1a 64 folds in `bytes`.
#[inline]
fn fold(mut state: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        state = (state ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    state
}

/// `state` after `record` folds in as its length (8 bytes, little endian) then its bytes.
#[inline]
fn fold_record(state: u64, record: &[u8]) -> u64 {
    fold(fold(state, &(record.len() as u64).to_le_bytes()), record)
}

/// A digest of `records` in order, each as its length then its bytes, as
/// `fixtures/expected.py` computes it.
pub fn digest<T: AsRef<[u8]>>(records: &[T]) -> u64 {
    records.iter().fold(FNV_OFFSET, |state, record| {
        fold_record(state, record.as_ref())
    })
}

/// What an arm's dropped output goes into: its [`Sink`] in the count, a [`Recorder`] at setup.
pub trait Out {
    /// Take one call's bytes.
    fn take(&mut self, bytes: &[u8]);
}

/// Where an arm's dropped output ends. It folds each call into a fixed-size
/// digest and the call schedule, never allocates, and checks both at each
/// step's end against what setup captured.
pub struct Sink {
    expected: u64,
    expected_schedule: u64,
    digest: u64,
    schedule: u64,
    calls: u64,
    bytes: u64,
    step: u64,
}

impl Sink {
    /// A sink that checks each step against the calls `recorder` captured,
    /// which make `expected`.
    ///
    /// # Panics
    ///
    /// When the captured calls don't make `expected`.
    pub fn new(arm: &str, recorder: &Recorder, expected: Expected) -> Self {
        let rows: Vec<&[u8]> = recorder.calls.iter().map(|(_, row)| &row[..]).collect();
        expected.check(arm, made(&rows).0, &rows);
        let schedule = rows.iter().fold(FNV_OFFSET, |state, row| {
            fold(state, &(row.len() as u64).to_le_bytes())
        });
        Self {
            expected: expected.digest,
            expected_schedule: schedule,
            digest: FNV_OFFSET,
            schedule: FNV_OFFSET,
            calls: 0,
            bytes: 0,
            step: 0,
        }
    }

    /// Start a step, so its digest and schedule cover it alone.
    #[inline(never)]
    pub fn begin(&mut self) {
        self.digest = FNV_OFFSET;
        self.schedule = FNV_OFFSET;
        self.calls = 0;
        self.bytes = 0;
    }

    /// End a step: check its digest and schedule, and return its bytes and calls.
    #[inline(never)]
    pub fn end(&mut self) -> (u64, u64) {
        self.step += 1;
        if self.digest != self.expected || self.schedule != self.expected_schedule {
            self.missed();
        }
        (self.bytes, self.calls)
    }

    /// Fail the run, naming the step that missed.
    #[cold]
    #[inline(never)]
    fn missed(&self) -> ! {
        panic!(
            "sink step {} (setup's warm-up is step 1): digest {:016x}, schedule {:016x}, where {:016x} and {:016x} were expected",
            self.step, self.digest, self.schedule, self.expected, self.expected_schedule
        );
    }
}

impl Out for Sink {
    #[inline(never)]
    fn take(&mut self, bytes: &[u8]) {
        let length = (bytes.len() as u64).to_le_bytes();
        self.digest = fold(fold(self.digest, &length), bytes);
        self.schedule = fold(self.schedule, &length);
        self.calls += 1;
        self.bytes += bytes.len() as u64;
    }
}

/// An arm's calls into its sink, captured at setup, each with its offset mod 64.
#[derive(Default)]
pub struct Recorder {
    calls: Vec<(usize, Vec<u8>)>,
}

impl Out for Recorder {
    fn take(&mut self, bytes: &[u8]) {
        self.calls
            .push((bytes.as_ptr().addr() % 64, bytes.to_vec()));
    }
}

/// Captured calls laid out in one buffer, each at its own offset mod 64, so a
/// replay feeds the sink the arm's bytes, lengths and alignment with no copy.
pub struct Replay {
    buffer: Vec<u8>,
    spans: Vec<(usize, usize)>,
}

impl Replay {
    /// Lay out the calls `recorder` captured.
    pub fn new(recorder: &Recorder) -> Self {
        let mut spans = Vec::with_capacity(recorder.calls.len());
        let mut end = 0;
        for (offset, bytes) in &recorder.calls {
            let start = end + (offset + 64 - end % 64) % 64;
            spans.push((start, start + bytes.len()));
            end = start + bytes.len();
        }
        let mut buffer = vec![0_u8; end + 64];
        let base = (64 - buffer.as_ptr().addr() % 64) % 64;
        for ((start, stop), (_, bytes)) in spans.iter_mut().zip(&recorder.calls) {
            *start += base;
            *stop += base;
            buffer[*start..*stop].copy_from_slice(bytes);
        }
        Self { buffer, spans }
    }

    /// Each captured call's bytes, in order.
    pub fn calls(&self) -> impl Iterator<Item = &[u8]> {
        self.spans
            .iter()
            .map(|&(start, stop)| &self.buffer[start..stop])
    }
}

/// Rows encoded as the insert writes them, one arena a batch.
pub struct Encoder {
    tables: Vec<(String, Vec<ColumnDef>)>,
    arena: Vec<u8>,
    ends: Vec<usize>,
}

impl Encoder {
    /// An encoder over `schemas`, with the columns each table's insert resolves.
    pub fn new(schemas: &[TableSchema]) -> Self {
        let tables = schemas
            .iter()
            .map(|schema| {
                let columns = schema
                    .columns
                    .iter()
                    .map(|c| ColumnDef::with_default_kind(&c.name, &c.type_name, &c.default_kind))
                    .collect();
                (format!("{}.{}", schema.database, schema.table), columns)
            })
            .collect();
        Self {
            tables,
            arena: Vec::new(),
            ends: Vec::new(),
        }
    }

    /// Forget the last batch's rows and keep the room they took.
    pub fn begin(&mut self) {
        self.arena.clear();
        self.ends.clear();
    }

    /// Append `message`'s row, and report whether it encoded.
    pub fn push(&mut self, message: &ProcessedMessage) -> bool {
        let Some((_, columns)) = self.tables.iter().find(|(name, _)| *name == message.table) else {
            return false;
        };
        let row = match &message.raw_payload {
            Some(raw) => DynamicRow::with_raw(&message.data, columns, raw, JSON_COLUMN),
            None => DynamicRow::new(&message.data, columns),
        };
        let start = self.arena.len();
        if row.encode_into(&mut self.arena).is_err() {
            self.arena.truncate(start);
            return false;
        }
        self.ends.push(self.arena.len());
        true
    }

    /// The rows appended since [`Encoder::begin`], in order.
    pub fn rows(&self) -> impl Iterator<Item = &[u8]> {
        let mut start = 0;
        self.ends.iter().map(move |&end| {
            let row = &self.arena[start..end];
            start = end;
            row
        })
    }

    /// The bytes and the rows appended since [`Encoder::begin`].
    pub fn made(&self) -> (u64, u64) {
        (self.arena.len() as u64, self.ends.len() as u64)
    }
}
