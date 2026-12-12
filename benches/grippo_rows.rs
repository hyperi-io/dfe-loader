// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! The intake and date-time sites measured for a move onto grippo, one bench
//! each, so two builds compare call for call.
//!
//! `control_parse_payload` and `header_keys_plain` run code no swap touches,
//! so between two builds they must read the same cost. Compare builds by
//! instructions, not time:
//!
//! ```text
//! cargo bench --bench grippo_rows --no-run   # prints the executable's path
//! perf stat -e instructions:u <that path> --bench header_keys_escaped
//! ```

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use dfe_loader::datetime;
use dfe_loader::payload::header_keys::duplicated_header_key;
use dfe_loader::payload::{parse_payload, split_json_array, split_ndjson};
use serde_json::Value;

/// An ECS-shaped record of about 900 bytes, one tenant and one source.
const RECORD: &str = r#"{"_org_id":"acme","_source":"cisco-ios","@timestamp":"2026-04-07T07:03:00.123Z","event":{"code":"IPACCESSLOGP","dataset":"cisco_ios.log","kind":"event","category":["network"],"type":["connection","denied"]},"source":{"ip":"192.168.100.197","port":51234},"destination":{"ip":"10.0.0.1","port":443},"network":{"transport":"tcp","direction":"inbound"},"observer":{"vendor":"Cisco","product":"IOS","hostname":"edge-rtr-01"},"log":{"level":"warning","syslog":{"facility":{"code":23},"severity":{"code":4}}},"message":"%SEC-6-IPACCESSLOGP: list 101 denied tcp 192.168.100.197(51234) -> 10.0.0.1(443), 1 packet","tags":["edge","perimeter"],"labels":{"site":"syd-1","rack":"r12"}}"#;

/// The same record carrying an escaped quote, which sends the header check
/// past its no-escape shortcut into reading the keys.
const ESCAPED: &str = r#"{"_org_id":"acme","_source":"cisco-ios","@timestamp":"2026-04-07T07:03:00.123Z","event":{"code":"IPACCESSLOGP","dataset":"cisco_ios.log","kind":"event","category":["network"],"type":["connection","denied"]},"source":{"ip":"192.168.100.197","port":51234},"destination":{"ip":"10.0.0.1","port":443},"network":{"transport":"tcp","direction":"inbound"},"observer":{"vendor":"Cisco","product":"IOS","hostname":"edge-rtr-01"},"log":{"level":"warning","syslog":{"facility":{"code":23},"severity":{"code":4}}},"message":"list \"101\" denied tcp 192.168.100.197(51234) -> 10.0.0.1(443), 1 packet","tags":["edge","perimeter"],"labels":{"site":"syd-1","rack":"r12"}}"#;

/// Records a batch carries.
const BATCH: usize = 10;

const STAMPS: [&str; 4] = [
    "2026-04-07T07:03:00.123Z",
    "2026-04-07T17:03:00.123456+10:00",
    "2026-04-07 07:03:00",
    "2026-04-07 07:03:00.5",
];

fn rows(c: &mut Criterion) {
    let mut group = c.benchmark_group("grippo_rows");

    group.bench_function("control_parse_payload", |b| {
        b.iter(|| parse_payload(black_box(RECORD.as_bytes())));
    });
    group.bench_function("header_keys_plain", |b| {
        b.iter(|| duplicated_header_key(black_box(RECORD.as_bytes())));
    });
    group.bench_function("header_keys_escaped", |b| {
        b.iter(|| duplicated_header_key(black_box(ESCAPED.as_bytes())));
    });

    let array = format!("[{}]", [ESCAPED; BATCH].join(","));
    group.bench_function("split_array", |b| {
        b.iter(|| split_json_array(black_box(array.as_bytes())));
    });
    let ndjson = format!("{}\n", [ESCAPED; BATCH].join("\n"));
    group.bench_function("split_ndjson", |b| {
        b.iter(|| split_ndjson(black_box(ndjson.as_bytes())));
    });

    group.bench_function("datetime_parse", |b| {
        b.iter(|| {
            STAMPS
                .iter()
                .filter(|text| datetime::parse(black_box(text)).is_ok())
                .count()
        });
    });
    let values: Vec<Value> = STAMPS.iter().map(|text| Value::from(*text)).collect();
    group.bench_function("normalise_zoned", |b| {
        b.iter(|| {
            let mut values = values.clone();
            for value in &mut values {
                datetime::normalise_zoned(black_box(value));
            }
            values
        });
    });
    let epochs: Vec<serde_json::Number> = [
        "1775545380",
        "1775545380123",
        "1775545380123456789",
        "1775545380.5",
    ]
    .iter()
    .map(|text| serde_json::from_str(text).unwrap())
    .collect();
    group.bench_function("epoch", |b| {
        b.iter(|| {
            epochs
                .iter()
                .filter(|n| datetime::epoch_instant(black_box(n)).is_some())
                .count()
        });
    });

    group.finish();
}

criterion_group!(grippo_rows, rows);
criterion_main!(grippo_rows);
