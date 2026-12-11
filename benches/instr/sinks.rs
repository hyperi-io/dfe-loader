// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! The config, table schemas, row encoder and sink every workload's arms share.
//!
//! The loader runs on defaults here: `_source` names the table in `dfe`, a
//! record naming none lands in `dfe.main`, and every table has the columns in
//! `fixtures/columns.tsv`. The sink stands where the ClickHouse client's HTTP
//! body goes. It drops each row after folding it into a fixed-size digest, with
//! no buffer, so occupancy is the same at every iteration's start.

use std::sync::Arc;

use dfe_clickhouse::dynamic::{ColumnDef, DynamicRow};
use dfe_loader::clickhouse::{ColumnInfo, ParsedType, TableSchema};
use dfe_loader::config::Config;
use dfe_loader::kafka::KafkaMessage;
use dfe_loader::pipeline::types::ProcessedMessage;

use crate::harness::{self, Done};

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

/// The config every arm builds from.
pub fn config() -> Config {
    Config::default()
}

/// The columns of every table, read from `columns.tsv` as name and type.
fn columns() -> Vec<(String, String)> {
    let text = String::from_utf8_lossy(&harness::read("columns.tsv")).into_owned();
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
            payload: payload.clone(),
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

    /// What the rows appended since [`Encoder::begin`] come to.
    pub fn done(&self) -> Done {
        Done {
            records: self.ends.len() as u64,
            bytes: self.arena.len() as u64,
        }
    }
}

/// Where encoded rows end: it folds each into a digest and drops it.
pub struct Sink {
    digest: u64,
    records: u64,
    bytes: u64,
}

impl Sink {
    /// A sink that has taken nothing.
    pub const fn new() -> Self {
        Self {
            digest: harness::FNV_OFFSET,
            records: 0,
            bytes: 0,
        }
    }

    /// Start an iteration over, so its digest covers that iteration alone.
    pub fn begin(&mut self) {
        *self = Self::new();
    }

    /// Fold `row` in.
    #[inline(never)]
    pub fn take(&mut self, row: &[u8]) {
        self.digest = harness::fold_record(self.digest, row);
        self.records += 1;
        self.bytes += row.len() as u64;
    }

    /// The digest of the rows taken since [`Sink::begin`].
    pub const fn digest(&self) -> u64 {
        self.digest
    }

    /// The rows and bytes taken since [`Sink::begin`].
    pub const fn done(&self) -> Done {
        Done {
            records: self.records,
            bytes: self.bytes,
        }
    }
}
