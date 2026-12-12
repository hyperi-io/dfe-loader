// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Autoparse over the records of external-pipeline topics.
//!
//! A topic with autoparse on has a plan compiled when the config loads or
//! reloads, never per record. A batch is parsed in chunks on the worker pool,
//! each chunk adding to grippo's counters once. A record a format takes is
//! replaced by its fields' JSON, the original dropped. Any other record is left
//! as it came, and parsing it allocates nothing.

use std::cell::RefCell;

use rustc_hash::FxHashMap;
use scalo::grippo::number::NumberReading;
use scalo::grippo::parse::{Batch, FieldBuffers, ParsePlan, ParseStatus};
use scalo::worker::AdaptiveWorkerPool;
use tracing::warn;

use crate::config::Config;
use crate::kafka::KafkaMessage;
use crate::payload::parse::opens_json_document;

thread_local! {
    /// The field buffers this thread parses into, kept between records.
    static BUFFERS: RefCell<FieldBuffers> = RefCell::new(FieldBuffers::new());
    /// The JSON of the record this thread is writing, kept between records.
    static SCRATCH: RefCell<String> = const { RefCell::new(String::new()) };
}

struct Autoparser {
    plan: ParsePlan,
    /// A JSON record goes to the plan only when a candidate reads JSON.
    reads_json: bool,
}

/// The autoparse plans of every external topic that has autoparse on.
#[derive(Default)]
pub(crate) struct Autoparsers {
    topics: FxHashMap<String, usize>,
    parsers: Vec<Autoparser>,
}

/// One batch's autoparse counts.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    /// Records each format took.
    pub hits: Vec<(&'static str, u64)>,
    /// Records on an autoparse topic that no format took.
    pub misses: u64,
}

impl Tally {
    fn hit(&mut self, format: &'static str) {
        match self.hits.iter_mut().find(|(name, _)| *name == format) {
            Some((_, n)) => *n += 1,
            None => self.hits.push((format, 1)),
        }
    }

    fn merge(mut self, other: Self) -> Self {
        for (format, n) in other.hits {
            match self.hits.iter_mut().find(|(name, _)| *name == format) {
                Some((_, held)) => *held += n,
                None => self.hits.push((format, n)),
            }
        }
        self.misses += other.misses;
        self
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.hits.is_empty() && self.misses == 0
    }
}

impl Autoparsers {
    /// The plans `config` asks for. None on the gRPC transport, which carries
    /// JSON the receiver wrote.
    pub(crate) fn new(config: &Config) -> Self {
        let mut built = Self::default();
        if config.is_direct() {
            return built;
        }
        for (i, external) in config.routing.external_topics.iter().enumerate() {
            let key = format!("routing.external_topics[{i}].autoparse");
            match external.autoparse.plan(&key, &external.topic) {
                Ok(Some(plan)) => {
                    built
                        .topics
                        .insert(external.topic.clone(), built.parsers.len());
                    built.parsers.push(Autoparser {
                        plan,
                        reads_json: external.autoparse.reads_json(),
                    });
                }
                Ok(None) => {}
                // The config load compiled the same block, so this can't fail
                // once the load has passed.
                Err(e) => warn!(topic = %external.topic, error = %e, "autoparse left off"),
            }
        }
        built
    }

    /// Parse every record on an autoparse topic, on `pool` when there is one.
    pub(crate) fn apply(
        &self,
        messages: &mut [KafkaMessage],
        pool: Option<&AdaptiveWorkerPool>,
    ) -> Tally {
        if self.parsers.is_empty() || !messages.iter().any(|m| self.topics.contains_key(&*m.topic))
        {
            return Tally::default();
        }
        let chunks = pool.map_or(1, AdaptiveWorkerPool::target_threads);
        match pool {
            Some(pool) if chunks > 1 && messages.len() > 1 => {
                let size = messages.len().div_ceil(chunks);
                pool.map_owned(messages.chunks_mut(size).collect(), |chunk| self.run(chunk))
                    .into_iter()
                    .fold(Tally::default(), Tally::merge)
            }
            _ => self.run(messages),
        }
    }

    fn run(&self, messages: &mut [KafkaMessage]) -> Tally {
        let mut tally = Tally::default();
        let mut batches: Vec<Option<Batch<'_>>> = self.parsers.iter().map(|_| None).collect();
        let mut buffers = BUFFERS.take();
        let mut json = SCRATCH.take();
        for msg in messages {
            let Some(&at) = self.topics.get(&*msg.topic) else {
                continue;
            };
            let parser = &self.parsers[at];
            if !parser.reads_json && opens_json_document(&msg.payload) {
                tally.misses += 1;
                continue;
            }
            let batch = batches[at].get_or_insert_with(|| parser.plan.batch());
            let (back, hit) = parse_one(batch, &msg.payload, buffers, &mut json);
            buffers = back;
            match hit {
                Some(format) => {
                    // The record's own buffer, grown only to the JSON's length,
                    // so the memory guard's count of it holds.
                    msg.payload.clear();
                    msg.payload.reserve_exact(json.len());
                    msg.payload.extend_from_slice(json.as_bytes());
                    tally.hit(format);
                }
                None => tally.misses += 1,
            }
        }
        BUFFERS.set(buffers);
        SCRATCH.set(json);
        tally
    }
}

/// The format that took `input`, its fields' JSON then in `json`, or `None`
/// when no format took it or its fields can't be written as JSON.
fn parse_one(
    batch: &mut Batch<'_>,
    input: &[u8],
    buffers: FieldBuffers,
    json: &mut String,
) -> (FieldBuffers, Option<&'static str>) {
    let mut fields = buffers.open(input);
    let outcome = batch.parse(input, &mut fields);
    let hit = outcome
        .format()
        .filter(|_| outcome.layers() > 0 && outcome.status != ParseStatus::Rejected)
        .filter(|_| {
            json.clear();
            fields.write_json(NumberReading::Exact, json).is_ok()
        });
    (fields.close(), hit)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::config::{AutoparseConfig, ExternalTopic};

    const CEF: &str = "CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1 act=deny";
    const GELF: &str =
        r#"{"version":"1.1","host":"web-1","short_message":"disk full","_marker":"m1"}"#;
    const PLAIN: &str = r#"{"id":1,"data_stream":{"dataset":"x"}}"#;
    const WINDOWS: &str = "<Event><EventData><Data Name=\"a\">1</Data><Data Name=\"b\">2</Data>\
                           </EventData></Event>";

    fn topic(name: &str, enabled: bool, candidates: Option<&[&str]>) -> ExternalTopic {
        ExternalTopic {
            topic: name.to_string(),
            org_id: "acme".to_string(),
            allowed_org_ids: vec![],
            source: "fw".to_string(),
            allowed_sources: vec![],
            autoparse: AutoparseConfig {
                enabled,
                candidates: candidates.map(|c| c.iter().map(ToString::to_string).collect()),
            },
        }
    }

    fn autoparsers(transport: &str) -> Autoparsers {
        let mut config = Config::default();
        config.transport = transport.to_string();
        config.routing.external_topics = vec![
            topic("on", true, None),
            topic("cef_only", true, Some(&["cef"])),
            topic("off", false, None),
        ];
        Autoparsers::new(&config)
    }

    fn message(topic: &str, payload: &str) -> KafkaMessage {
        KafkaMessage {
            payload: payload.as_bytes().to_vec(),
            topic: Arc::from(topic),
            partition: 0,
            offset: 0,
            key: None,
            timestamp_ms: None,
            token: None,
        }
    }

    /// A field of the loaded record, `None` when the record was left as sent.
    fn field(payload: &[u8], path: &[&str]) -> Option<serde_json::Value> {
        let value: serde_json::Value = serde_json::from_slice(payload).ok()?;
        path.iter().try_fold(&value, |v, key| v.get(key)).cloned()
    }

    /// Each topic and record, what the record loads as, and what is counted.
    #[test]
    fn a_record_loads_as_its_fields_or_as_it_came() {
        let parsers = autoparsers("kafka");
        // (topic, payload, the format that took it or None, a field it then holds)
        let cases: [(&str, &str, Option<&str>, Option<(&[&str], &str)>); 9] = [
            ("on", CEF, Some("cef"), Some((&["device_vendor"], "Acme"))),
            ("on", GELF, Some("gelf"), Some((&["marker"], "m1"))),
            (
                "on",
                &format!("<134>1 2026-12-12T10:00:00Z fw01 app - - - {CEF}"),
                Some("syslog"),
                Some((&["cef", "device_vendor"], "Acme")),
            ),
            ("on", PLAIN, None, None),
            ("on", "a plain message", None, None),
            ("on", WINDOWS, None, None),
            ("cef_only", GELF, None, None),
            ("off", CEF, None, None),
            ("elsewhere", CEF, None, None),
        ];
        for (name, payload, format, holds) in cases {
            let mut batch = [message(name, payload)];
            let tally = parsers.apply(&mut batch, None);
            let counted = name != "off" && name != "elsewhere";
            let want = Tally {
                hits: format.map(|f| (f, 1)).into_iter().collect(),
                misses: u64::from(counted && format.is_none()),
            };
            assert_eq!(tally, want, "{name}: {payload}");
            match holds {
                Some((path, value)) => {
                    assert_eq!(
                        field(&batch[0].payload, path),
                        Some(value.into()),
                        "{payload}"
                    );
                    // A hit reuses the record's buffer, grown only to the JSON.
                    let loaded = &batch[0].payload;
                    assert_eq!(
                        loaded.capacity(),
                        loaded.len().max(payload.len()),
                        "{payload}"
                    );
                }
                None => assert_eq!(batch[0].payload, payload.as_bytes(), "{name}: {payload}"),
            }
        }
    }

    /// The pool path parses every record in place and counts each once.
    #[test]
    fn a_batch_on_the_pool_counts_every_record() {
        let parsers = autoparsers("kafka");
        let pool = AdaptiveWorkerPool::new(scalo::worker::WorkerPoolConfig {
            min_threads: 4,
            max_threads: 4,
            ..Default::default()
        });
        let mut batch: Vec<KafkaMessage> = (0..40)
            .map(|i| message(if i % 2 == 0 { "on" } else { "off" }, CEF))
            .collect();
        let tally = parsers.apply(&mut batch, Some(&pool));
        assert_eq!(
            tally,
            Tally {
                hits: vec![("cef", 20)],
                misses: 0
            }
        );
        for (i, msg) in batch.iter().enumerate() {
            let parsed = field(&msg.payload, &["device_vendor"]).is_some();
            assert_eq!(parsed, i % 2 == 0, "record {i}");
        }
    }

    /// The gRPC transport carries JSON the receiver wrote, so it builds no plan.
    #[test]
    fn grpc_builds_no_plan() {
        let parsers = autoparsers("grpc");
        let mut batch = [message("on", CEF)];
        assert!(parsers.apply(&mut batch, None).is_empty());
        assert_eq!(batch[0].payload, CEF.as_bytes());
    }
}
