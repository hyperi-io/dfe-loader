// Project:   dfe-loader
// File:      fuzz/fuzz_targets/bodies.rs
// Purpose:   Fuzz target bodies, shared by the libFuzzer bins and the stable seed smoke
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One function per target, each fed hostile bytes and required not to panic.
//!
//! This file uses `dfe_loader` and its public dependencies only, so the
//! libFuzzer bins in `fuzz/fuzz_targets` and the stable `cargo test` in
//! `tests/integration/fuzz_seeds.rs` compile the same bodies.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use bytes::Bytes;
use dfe_loader::clickhouse::{ColumnInfo, ParsedType, SchemaCache, SharedSchemaCache, TableSchema};
use dfe_loader::column_meta::{ColumnDirectivesConfig, ColumnMetaCache, parse_directives};
use dfe_loader::config::{ComputedColumnsConfig, Config};
use dfe_loader::datetime::{self, UtcInstant};
use dfe_loader::kafka::KafkaMessage;
use dfe_loader::payload::depth::nests_too_deep;
use dfe_loader::payload::header_keys::duplicated_header_key;
use dfe_loader::pipeline::capture::CaptureOverrides;
use dfe_loader::pipeline::enrichment::EnrichmentPipeline;
use dfe_loader::pipeline::processor::MessageProcessor;
use dfe_loader::pipeline::types::AbsentTables;
use dfe_loader::routing::Router;
use dfe_loader::transform::{ComputedColumnCache, HeaderExtractor, Transformer};
use rustc_hash::FxHashMap;
use serde_json::Value;

/// The floor `datetime::parse` holds every instant to, 0000-01-01T00:00:00Z.
const YEAR_ZERO_SECS: i64 = -62_167_219_200;

/// Date-time text, and the UTC text an instant writes back.
pub fn datetime_parse(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let mut value = Value::String(text.to_owned());
    datetime::normalise_zoned(&mut value);

    let Ok(instant) = datetime::parse(text) else {
        return;
    };
    assert!(instant.nanos < 1_000_000_000, "{} nanos", instant.nanos);
    assert!(
        instant.secs >= YEAR_ZERO_SECS,
        "{} is before year 0",
        instant.secs
    );
    assert!(
        !instant.zoned || datetime::may_name_zone(text),
        "{text:?} names a zone the guard doesn't admit"
    );

    let Some(utc) = instant.utc_text() else {
        return;
    };
    assert_eq!(
        datetime::parse(&utc),
        Ok(UtcInstant {
            zoned: true,
            ..instant
        }),
        "{utc} reads back as another instant"
    );
    if instant.zoned {
        assert_eq!(value, Value::String(utc), "{text:?} was not normalised");
    }
}

/// A column COMMENT read for its directives.
pub fn column_directives(data: &[u8]) {
    let Ok(comment) = std::str::from_utf8(data) else {
        return;
    };
    let parsed = parse_directives(comment);
    let none_or_filled = |text: Option<&str>| text.is_none_or(|text| !text.is_empty());
    assert!(parsed.renamed.iter().all(|path| !path.is_empty()));
    assert!(none_or_filled(parsed.computed.as_deref()));
    assert!(none_or_filled(parsed.coerce.as_deref()));
}

/// Columns of the default table: the common header, then typed columns, some fed by directives.
const COLUMNS: &[(&str, &str, &str)] = &[
    ("_org_id", "LowCardinality(String)", ""),
    (
        "_source",
        "LowCardinality(String)",
        "@source: first(_source) | topic_name - Data source label",
    ),
    ("_timestamp", "DateTime64(3)", ""),
    ("_tags", "Array(String)", ""),
    ("_json", "JSON", ""),
    ("_raw", "String", ""),
    ("action", "String", ""),
    ("user_name", "String", "@source: user.name | \"unknown\""),
    ("src_ip", "IPv4", "@source: first(src_ip/source.ip)"),
    ("count", "UInt64", ""),
    ("seen", "DateTime64(3, 'UTC')", "@source: event.created"),
    ("score", "Float64", "@default:0"),
    ("flags", "Array(UInt8)", ""),
    ("attrs", "Map(String, String)", ""),
];

/// Everything a `MessageProcessor` borrows, built once with the default config.
struct Harness {
    config: Config,
    router: Router,
    transformer: Transformer,
    extractor: HeaderExtractor,
    enrichment: EnrichmentPipeline,
    schema_cache: SharedSchemaCache,
    col_meta_cache: ColumnMetaCache,
    computed_column_cache: ComputedColumnCache,
    capture_overrides: CaptureOverrides,
    absent_tables: AbsentTables,
    default_table: String,
    /// `db.` of the default database, which every routed table starts with.
    db_prefix: String,
}

impl Harness {
    fn new() -> Self {
        let config = Config::default();
        let router = Router::with_metadata(&config.routing, &config.metadata)
            .with_pinned_topics(&config.dlq_load.topics, &config.dlq_load.table);
        let transformer = Transformer::new(
            &config.timestamp_dq,
            &config.metadata,
            &config.field_sanitization,
        );
        let extractor =
            HeaderExtractor::new(&config.metadata, &config.routing, &config.timestamp_dq);
        let enrichment = EnrichmentPipeline {
            ip_fields: config.enrichment.ip_fields.clone(),
            geoip: None,
            reputation: None,
            risk: None,
        };
        let default_table = format!(
            "{}.{}",
            config.routing.default_db, config.routing.default_table
        );

        // Never expires, so the json_primary path keeps its schema for the whole run.
        let schema_cache: SharedSchemaCache = Arc::new(SchemaCache::new(u64::from(u32::MAX)));
        let col_meta_cache = ColumnMetaCache::new(ColumnDirectivesConfig::default());
        let ddl: FxHashMap<_, _> = COLUMNS
            .iter()
            .filter(|(_, _, comment)| !comment.is_empty())
            .map(|(name, _, comment)| ((*name).to_owned(), parse_directives(comment)))
            .collect();
        col_meta_cache.apply_ddl(&default_table, ddl);
        schema_cache.insert(
            default_table.clone(),
            TableSchema {
                database: config.routing.default_db.clone(),
                table: config.routing.default_table.clone(),
                columns: COLUMNS
                    .iter()
                    .zip(1_u64..)
                    .map(|((name, ty, comment), position)| ColumnInfo {
                        name: (*name).to_owned(),
                        type_name: (*ty).to_owned(),
                        parsed_type: ParsedType::parse(ty),
                        position,
                        default_kind: String::new(),
                        default_expression: String::new(),
                        comment: (*comment).to_owned(),
                        is_in_primary_key: false,
                        is_in_sorting_key: false,
                    })
                    .collect(),
                comment: String::new(),
            },
        );

        Self {
            router,
            transformer,
            extractor,
            enrichment,
            schema_cache,
            col_meta_cache,
            computed_column_cache: ComputedColumnCache::new(ComputedColumnsConfig::default()),
            capture_overrides: CaptureOverrides::new(&config.metadata),
            absent_tables: AbsentTables::new(Duration::from_secs(60), 16),
            db_prefix: format!("{}.", config.routing.default_db),
            default_table,
            config,
        }
    }

    fn processor(&self, json_primary_mode: bool) -> MessageProcessor<'_> {
        MessageProcessor {
            config: &self.config,
            router: &self.router,
            transformer: &self.transformer,
            extractor: &self.extractor,
            json_primary_mode,
            enrichment: &self.enrichment,
            schema_cache: &self.schema_cache,
            col_meta_cache: &self.col_meta_cache,
            field_mapping_cache: None,
            computed_column_cache: &self.computed_column_cache,
            capture_overrides: &self.capture_overrides,
            absent_tables: &self.absent_tables,
            default_table: &self.default_table,
        }
    }
}

static HARNESS: LazyLock<Harness> = LazyLock::new(Harness::new);

/// One Kafka payload through the message processor on both pipeline paths.
pub fn process_message(data: &[u8]) {
    // The orchestrator drops a record that fails either gate before `process` sees it.
    if nests_too_deep(data) || duplicated_header_key(data).is_some() {
        return;
    }
    let msg = KafkaMessage {
        payload: Bytes::copy_from_slice(data),
        topic: Arc::from("events"),
        partition: 0,
        offset: 1,
        key: None,
        timestamp_ms: Some(1_700_000_000_000),
        token: None,
    };
    let harness = &*HARNESS;
    for json_primary_mode in [false, true] {
        if let Ok(done) = harness.processor(json_primary_mode).process(&msg) {
            let table = done.table;
            let named = table.strip_prefix(&harness.db_prefix);
            assert!(
                table == harness.default_table || named.is_some_and(is_safe_table_name),
                "routed to {table:?}"
            );
        }
    }
}

/// The router's rule for a table name a record supplies, which its own copy keeps private.
fn is_safe_table_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    bytes.len() <= 128
        && bytes
            .first()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || *byte == b'_')
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// The repeated header key check on a record, then on the bytes cut at NULs into an object.
pub fn header_keys(data: &[u8]) {
    check_header_keys(data);

    let mut object = vec![b'{'];
    for (index, chunk) in data.split(|&byte| byte == 0).enumerate() {
        if index > 0 {
            object.push(if index % 2 == 1 { b':' } else { b',' });
        }
        object.push(b'"');
        object.extend_from_slice(chunk);
        object.push(b'"');
    }
    object.push(b'}');
    check_header_keys(&object);
}

fn check_header_keys(payload: &[u8]) {
    if let Some(key) = duplicated_header_key(payload) {
        assert!(matches!(key, "_org_id" | "_source"), "named {key}");
    }
}
