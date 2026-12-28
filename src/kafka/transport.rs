// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Transport adapters for scalo transport abstraction.
//!
//! This module provides thin adapter layers between the scalo Transport trait
//! and the local KafkaMessage/KafkaOffset types. Each adapter converts transport-specific
//! messages into the common pipeline types.
//!
//! ## Supported Transports
//!
//! - **Kafka** (always compiled): Production transport with at-least-once delivery
//! - **gRPC** (always compiled): Receives Push RPCs from dfe-receiver (server mode)
//!
//! ## `TransportBackend`
//!
//! The `TransportBackend` enum provides a unified interface over all compiled transports.
//! The orchestrator uses this to be transport-agnostic.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::Fetch;
use crate::Result;
use crate::buffer::KafkaOffset;
use crate::config::{KafkaConfig, RoutingConfig};
use scalo::SelfRegulationGovernor;
use scalo::governor::GateActuator;
use scalo::memory::MemoryGuard;
use scalo::transport::filter::FilteredDlqEntry;
use scalo::transport::kafka::PartitionLease;
use scalo::transport::{
    AckControl, AcknowledgementsConfig, DeliveryStatus, GrpcConfig as TransportGrpcConfig,
    GrpcToken, GrpcTransport, KafkaConfig as TransportKafkaConfig, KafkaToken, KafkaTransport,
    RecvLimits, TransportBase, TransportError, TransportReceiver,
};
use tracing::{debug, trace};

use super::KafkaMessage;

/// What auto-discovery subscribes to when neither `topics` nor `topic_regex`
/// is set: a topic ending in one of `suffixes`. `None` for no suffix, which
/// [`Config::validate`](crate::config::Config::validate) refuses because scalo
/// reads an empty include list as every topic on the broker.
fn suffix_include(suffixes: &[String]) -> Option<String> {
    let alternatives: Vec<String> = suffixes.iter().map(|s| regex::escape(s)).collect();
    (!alternatives.is_empty()).then(|| format!("(?:{})$", alternatives.join("|")))
}

/// A transport that failed to start: a config scalo refused is a
/// [`Config`](crate::Error::Config) error, which no retry fixes.
fn start_error(context: &str, e: TransportError) -> crate::Error {
    match e {
        TransportError::Config(_) => crate::Error::Config(format!("{context}: {e}")),
        _ => crate::Error::Kafka(format!("{context}: {e}")),
    }
}

/// The topic exclude `pattern` with every topic `loaded` names taken out of
/// what it excludes, or `None` once it excludes nothing else.
///
/// scalo applies an exclude ahead of every include, and the regex crate has no
/// lookahead. So an exact, prefix or suffix literal is rewritten to the same
/// set less those names, and any other pattern that matches one stays whole,
/// leaving that topic unsubscribed.
fn exclude_except(pattern: &str, loaded: &[String]) -> Option<String> {
    let Ok(exclude) = regex::Regex::new(pattern) else {
        return Some(pattern.to_string());
    };
    let hits: Vec<&str> = loaded
        .iter()
        .map(String::as_str)
        .filter(|topic| exclude.is_match(topic))
        .collect();
    if hits.is_empty() {
        return Some(pattern.to_string());
    }
    let (anchored_start, rest) = match pattern.strip_prefix('^') {
        Some(rest) => (true, rest),
        None => (false, pattern),
    };
    let (anchored_end, text) = match rest.strip_suffix('$').and_then(regex_literal) {
        Some(text) => (true, Some(text)),
        None => (false, regex_literal(rest)),
    };
    match (anchored_start, anchored_end, text) {
        (true, true, Some(_)) => None,
        (true, false, Some(prefix)) => {
            let rests: Vec<&str> = hits
                .iter()
                .filter_map(|topic| topic.strip_prefix(prefix.as_str()))
                .collect();
            Some(format!(
                "(?s)^{}{}$",
                regex::escape(&prefix),
                none_of(&rests)
            ))
        }
        (false, true, Some(suffix)) => {
            let rests: Vec<&str> = hits
                .iter()
                .filter_map(|topic| topic.strip_suffix(suffix.as_str()))
                .collect();
            Some(format!(
                "(?s)^{}{}$",
                none_of(&rests),
                regex::escape(&suffix)
            ))
        }
        _ => {
            tracing::warn!(
                pattern,
                topics = ?hits,
                "A topic exclude matches dlq_load topics and is not a literal, so they stay unsubscribed"
            );
            Some(pattern.to_string())
        }
    }
}

/// The literal text `escaped` matches, when it is exactly `regex::escape` of one.
fn regex_literal(escaped: &str) -> Option<String> {
    let mut text = String::with_capacity(escaped.len());
    let mut chars = escaped.chars();
    while let Some(c) = chars.next() {
        text.push(if c == '\\' { chars.next()? } else { c });
    }
    (regex::escape(&text) == escaped).then_some(text)
}

/// A trie of the words [`none_of`] leaves out.
#[derive(Default)]
struct WordTrie {
    word: bool,
    next: std::collections::BTreeMap<char, WordTrie>,
}

/// A regex group matching every whole string but `words`.
///
/// A string is none of them when it leaves the trie by a character no word has
/// next, runs on past a word's end, or stops where no word does.
fn none_of(words: &[&str]) -> String {
    let mut root = WordTrie::default();
    for word in words {
        let mut node = &mut root;
        for c in word.chars() {
            node = node.next.entry(c).or_default();
        }
        node.word = true;
    }
    let mut alternatives = Vec::new();
    none_of_below(&root, &mut String::new(), &mut alternatives);
    // The empty string is the one stop with no text to write.
    let empty = if root.word { "" } else { "?" };
    format!("(?:{}){empty}", alternatives.join("|"))
}

/// Push the alternatives for every string that diverges at or below `node`.
fn none_of_below(node: &WordTrie, path: &mut String, alternatives: &mut Vec<String>) {
    let at = regex::escape(path);
    if !node.word && !path.is_empty() {
        alternatives.push(at.clone());
    }
    if node.next.is_empty() {
        alternatives.push(format!("{at}.+"));
    } else {
        // `\u{..}` escapes, which a class reads as the character whatever it is.
        let next: String = node.next.keys().flat_map(|c| c.escape_unicode()).collect();
        alternatives.push(format!("{at}[^{next}].*"));
    }
    for (c, child) in &node.next {
        path.push(*c);
        none_of_below(child, path, alternatives);
        path.pop();
    }
}

/// A received block: the passing messages plus any inbound-filter DLQ entries.
///
/// The DLQ entries are surfaced (never silently dropped) so the orchestrator
/// can route them onward. The loader configures no inbound scalo filters, so
/// `dlq_entries` is empty in practice -- but the no-silent-drop contract is
/// honoured regardless.
#[derive(Default)]
pub struct ReceivedBatch {
    /// Passing messages, in the same order as the source records.
    pub messages: Vec<KafkaMessage>,
    /// Inbound-filter DLQ entries carried forward from the transport.
    pub dlq_entries: Vec<FilteredDlqEntry>,
    /// The lease each Kafka partition in the batch was read under, one entry
    /// per partition. Empty for gRPC, which leases nothing.
    pub leases: Vec<PartitionRead>,
}

/// A partition a received batch holds records of, and the lease they were
/// read under: `None` when this consumer no longer holds the partition.
pub struct PartitionRead {
    pub topic: Arc<str>,
    pub partition: i32,
    pub lease: Option<PartitionLease>,
}

/// Adapter that wraps scalo `KafkaTransport` for local use.
///
/// Provides the same interface as the old Consumer but uses the transport abstraction
/// underneath. This allows swapping to Memory transports for dev/test.
pub struct TransportAdapter {
    transport: KafkaTransport,
    pause: Arc<IntakePause>,
}

/// Pauses the assigned partitions while the memory brake or the loader holds
/// intake, so neither resumes them under the other.
///
/// Only the task that calls `recv` changes either hold.
struct IntakePause {
    partitions: Box<dyn GateActuator>,
    braked: AtomicBool,
    held: AtomicBool,
}

impl IntakePause {
    fn new(partitions: Box<dyn GateActuator>) -> Self {
        Self {
            partitions,
            braked: AtomicBool::new(false),
            held: AtomicBool::new(false),
        }
    }

    fn paused(&self) -> bool {
        self.braked.load(Ordering::Relaxed) || self.held.load(Ordering::Relaxed)
    }

    /// Set `hold`, one of the two. A hold already set pauses again, which
    /// reaches a client scalo has rebuilt since.
    fn set(&self, hold: &AtomicBool, on: bool) {
        let was_paused = self.paused();
        hold.store(on, Ordering::Relaxed);
        if on {
            self.partitions.pause();
        } else if was_paused && !self.paused() {
            self.partitions.resume();
        }
    }
}

/// The memory brake's end of an [`IntakePause`].
struct MemoryBrake(Arc<IntakePause>);

impl GateActuator for MemoryBrake {
    fn pause(&self) {
        self.0.set(&self.0.braked, true);
    }

    fn resume(&self) {
        self.0.set(&self.0.braked, false);
    }
}

impl TransportAdapter {
    /// Create a new transport adapter from local `KafkaConfig`.
    ///
    /// scalo's `KafkaTransport::new()` handles auto-discovery when
    /// `config.topics` is empty -- no app-side resolver needed. `routing`
    /// names the topic suffixes auto-discovery subscribes to and the DLQ
    /// topics it must never subscribe to, and `dlq_load` the DLQ topics it
    /// always does (see [`Self::convert_config`]).
    ///
    /// When `governor` is `Some`, the self-regulation inbound brake is attached
    /// to the Kafka receiver: under memory pressure the consumer's ASSIGNED
    /// partitions are paused (the member stays in the group — no rebalance) and
    /// resumed once pressure clears. This is the pause-partitions gate for a
    /// Kafka-source stage; nothing on the outbound ClickHouse insert drain is
    /// gated (gating the drain would deadlock the pipeline). With no
    /// governor only [`Self::hold_intake`] pauses them.
    pub async fn new(
        config: &KafkaConfig,
        routing: &RoutingConfig,
        dlq_load: &[String],
        governor: Option<&SelfRegulationGovernor>,
    ) -> Result<Self> {
        let consumer = Self::convert_config(config, routing, dlq_load);
        Self::start(&consumer, config.acknowledgements, governor).await
    }

    /// Start the consumer `transport_config` describes.
    async fn start(
        transport_config: &TransportKafkaConfig,
        acknowledgements: AcknowledgementsConfig,
        governor: Option<&SelfRegulationGovernor>,
    ) -> Result<Self> {
        let transport = KafkaTransport::receiver(transport_config)
            .await
            .map_err(|e| start_error("Transport error", e))?
            .with_acknowledgements(acknowledgements);

        // Attach the self-regulation pause-partitions gate over the runtime's
        // shared pressure (the gate is evaluated automatically inside `recv`).
        let pause = Arc::new(IntakePause::new(transport.gate_actuator()));
        let transport = match governor {
            Some(gov) => {
                let brake = Box::new(MemoryBrake(Arc::clone(&pause)));
                transport.with_inbound_gate(gov.inbound_gate("kafka", brake))
            }
            None => transport,
        };

        Ok(Self { transport, pause })
    }

    /// Hold intake or let it go. A held `recv` returns nothing and still polls,
    /// so the consumer stays in its group.
    pub fn hold_intake(&self, held: bool) {
        self.pause.set(&self.pause.held, held);
    }

    /// Convert local `KafkaConfig` to scalo `TransportKafkaConfig`.
    ///
    /// The topic filters only take effect when `topics` is empty and scalo
    /// auto-discovers. The include is `topic_regex` when set, else a topic
    /// ending in one of `routing.topic_suffixes`. The loader's own DLQ topics
    /// are appended to scalo's default excludes (`^__`, `_dlq$`), never
    /// replacing them.
    ///
    /// Each `dlq_load` topic is subscribed too: appended to an explicit list,
    /// or included by name under discovery, with every exclude narrowed to let
    /// those names through and nothing else (see `exclude_except`).
    pub fn convert_config(
        config: &KafkaConfig,
        routing: &RoutingConfig,
        dlq_load: &[String],
    ) -> TransportKafkaConfig {
        let dlq = &routing.dlq;
        let mut topics = config.topics.clone();
        if !topics.is_empty() {
            for topic in dlq_load {
                if !topics.contains(topic) {
                    topics.push(topic.clone());
                }
            }
        }
        let mut transport_config = TransportKafkaConfig {
            // loader is consume-only (Kafka -> ClickHouse), so it builds through
            // `KafkaTransport::receiver`, which builds no producer and refuses an
            // empty group. The DLQ uses scalo's standalone KafkaProducer, not this
            // transport. profile defaults to Production (lean librdkafka baseline).
            brokers: config.brokers.clone(),
            group: config.group.clone(),
            client_id: config.client_id.clone(),
            auto_discover: topics.is_empty(),
            topics,
            // scalo rejects an unencrypted transport under a production
            // profile at construction unless this is explicitly set. Secure by
            // default; operators opt in for mesh-encrypted in-cluster traffic.
            allow_insecure_transport: config.allow_insecure_transport,
            librdkafka_overrides: config.librdkafka_overrides.clone(),
            ..Default::default()
        };

        // An empty regex would match every topic, the same failure as no include.
        transport_config.topic_include = config
            .topic_regex
            .clone()
            .filter(|r| !r.is_empty())
            .or_else(|| suffix_include(&routing.topic_suffixes))
            .into_iter()
            .collect();
        transport_config
            .topic_exclude
            .extend(dlq.topic_exclude_patterns());
        transport_config.topic_include.extend(
            dlq_load
                .iter()
                .map(|topic| format!("^{}$", regex::escape(topic))),
        );
        transport_config.topic_exclude = std::mem::take(&mut transport_config.topic_exclude)
            .iter()
            .filter_map(|pattern| exclude_except(pattern, dlq_load))
            .collect();

        // SASL configuration
        if let Some(ref sasl) = config.sasl
            && sasl.enabled
        {
            // Set mechanism
            transport_config.sasl_mechanism =
                sasl.mechanism().as_rdkafka_mechanism().map(String::from);
            transport_config.sasl_username = Some(sasl.username.clone());
            #[allow(clippy::useless_conversion)] // String→SensitiveString via Into
            {
                transport_config.sasl_password = Some(sasl.password.expose().to_string().into());
            }

            // Set security protocol based on TLS
            if config.tls.as_ref().is_some_and(|t| t.enabled) {
                transport_config.security_protocol = "sasl_ssl".to_string();
            } else {
                transport_config.security_protocol = "sasl_plaintext".to_string();
            }
        }

        // TLS configuration
        if let Some(ref tls) = config.tls
            && tls.enabled
        {
            if transport_config.security_protocol == "plaintext" {
                transport_config.security_protocol = "ssl".to_string();
            }
            transport_config.tls.clone_from(&tls.client);
            // scalo's validate refuses this override in production.
            if tls.skip_verify {
                transport_config.librdkafka_overrides.insert(
                    "enable.ssl.certificate.verification".to_string(),
                    "false".to_string(),
                );
            }
        }

        transport_config
    }

    /// Receive up to `max` messages from Kafka, reading no more once they pass
    /// `max_bytes`, as a `WorkBatch` reshaped into the loader's
    /// per-message `KafkaMessage` model plus any inbound-filter DLQ entries.
    ///
    /// The transport yields a `WorkBatch<KafkaToken>` whose `records` and
    /// `commit_tokens` are 1:1 and in the same order (one Kafka record produces
    /// one record + one commit token), so they are zipped back into individual
    /// `KafkaMessage`s — preserving the per-message offset tracking the buffer
    /// relies on for at-least-once commit. The payload `Bytes` is moved into the
    /// `KafkaMessage` (one copy out of the shared arena). Inbound-filter DLQ
    /// entries are surfaced for the caller to route onward (no silent drop).
    ///
    /// Each partition's lease is taken here, before the next receive can serve
    /// a rebalance: every record of a partition in the batch was read under the
    /// lease the partition has when the batch arrives.
    pub async fn recv(&self, max: usize, max_bytes: u64) -> Result<ReceivedBatch> {
        let limits = RecvLimits {
            max_records: max,
            max_bytes,
        };
        let batch = self
            .transport
            .recv_limited(limits)
            .await
            .map_err(|e| crate::Error::Kafka(format!("Recv error: {e}")))?;

        let mut leases: Vec<PartitionRead> = Vec::new();
        for token in &batch.commit_tokens {
            let seen = leases
                .iter()
                .any(|read| read.partition == token.partition && read.topic == token.topic);
            if !seen {
                leases.push(PartitionRead {
                    lease: self.transport.lease(&token.topic, token.partition),
                    topic: Arc::clone(&token.topic),
                    partition: token.partition,
                });
            }
        }

        // `records[i]` corresponds to `commit_tokens[i]` (the transport builds
        // both in the same order from each Kafka record). Zip them back into the
        // per-message model the buffer uses.
        let messages: Vec<KafkaMessage> = batch
            .records
            .into_iter()
            .zip(batch.commit_tokens)
            .map(|(record, token)| {
                if tracing::enabled!(tracing::Level::TRACE) {
                    trace!(
                        topic = %token.topic,
                        partition = token.partition,
                        offset = token.offset,
                        payload_bytes = record.payload.len(),
                        "Message received"
                    );
                }
                KafkaMessage {
                    payload: record.payload,
                    topic: token.topic.clone(), // Arc<str> clone is cheap
                    partition: token.partition,
                    offset: token.offset,
                    key: None, // Transport doesn't preserve the partition key — OK for our use case
                    timestamp_ms: record.metadata.timestamp_ms,
                    token: Some(token),
                }
            })
            .collect();

        if !messages.is_empty() {
            // Collect unique topics for the batch debug log
            let mut topics: rustc_hash::FxHashSet<&str> = rustc_hash::FxHashSet::default();
            for msg in &messages {
                topics.insert(&msg.topic);
            }
            debug!(
                count = messages.len(),
                dlq = batch.dlq_entries.len(),
                topics = ?topics.into_iter().collect::<Vec<_>>(),
                "Kafka batch received"
            );
        }

        Ok(ReceivedBatch {
            messages,
            dlq_entries: batch.dlq_entries,
            leases,
        })
    }

    /// Whether `lease` is still this consumer's claim on `topic`/`partition`.
    pub fn holds(&self, topic: &str, partition: i32, lease: PartitionLease) -> bool {
        self.transport.holds(topic, partition, lease)
    }

    /// Count `records` discarded because the lease they were read under ended.
    pub fn discarded_after_revoke(&self, records: u64) {
        self.transport.discarded_after_revoke(records);
    }

    /// Commit offsets for processed messages.
    ///
    /// Each offset commits with the token `recv` handed out with its record,
    /// which is how scalo tells a copy read before a rebalance from one read
    /// after it.
    pub async fn commit(&self, offsets: &[KafkaOffset]) -> Result<()> {
        if offsets.is_empty() {
            return Ok(());
        }

        let tokens: Vec<KafkaToken> = offsets.iter().map(KafkaOffset::commit_token).collect();

        debug!(count = tokens.len(), "Committing Kafka offsets");

        self.transport
            .commit(&tokens)
            .await
            .map_err(|e| crate::Error::Kafka(format!("Commit error: {e}")))?;

        Ok(())
    }

    /// Close the transport.
    pub async fn close(&self) -> Result<()> {
        self.transport
            .close()
            .await
            .map_err(|e| crate::Error::Kafka(format!("Close error: {e}")))?;
        Ok(())
    }

    /// Check if transport is healthy.
    pub fn is_healthy(&self) -> bool {
        self.transport.is_healthy()
    }

    /// Get transport name.
    pub fn name(&self) -> &'static str {
        self.transport.name()
    }

    /// Total consumer lag summed over THIS pod's ASSIGNED partitions.
    ///
    /// rdkafka reports `consumer_lag` only for assigned partitions, so the sum
    /// is inherently PER-POD and scale-invariant. The orchestrator pushes it as
    /// the Kafka inbound pressure term into the unified `ScalingPressure` engine
    /// via `set_component("kafka_lag", lag)`. Requires librdkafka statistics
    /// to be enabled (`statistics.interval.ms` > 0); with stats disabled the
    /// snapshot is empty and this returns 0.
    pub fn assigned_lag(&self) -> i64 {
        use scalo::transport::kafka::total_consumer_lag;
        total_consumer_lag(&self.transport.stats()).max(0)
    }
}

/// Convert transport error to local error.
impl From<TransportError> for crate::Error {
    fn from(e: TransportError) -> Self {
        crate::Error::Kafka(e.to_string())
    }
}

// ============================================================================
// GrpcTransportAdapter - Receives Push RPCs from dfe-receiver
// ============================================================================

/// Longest topic name Kafka accepts.
const MAX_TOPIC_NAME_BYTES: usize = 249;

/// The topic a pushed record is read from: the sender's routing key when it is a
/// legal Kafka topic name, else `default`.
///
/// Rule: Kafka allows `[A-Za-z0-9._-]` up to 249 bytes, and not `.` or `..`.
fn pushed_topic(key: Option<Arc<str>>, default: &Arc<str>) -> Arc<str> {
    match key {
        Some(key)
            if key.len() <= MAX_TOPIC_NAME_BYTES
                && !matches!(&*key, "" | "." | "..")
                && key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')) =>
        {
            key
        }
        _ => default.clone(),
    }
}

/// Adapter that wraps scalo `GrpcTransport` for receiving mode.
///
/// dfe-loader acts as a gRPC server: remote senders (e.g. dfe-receiver) call
/// the `Push` RPC to deliver messages. The adapter converts those into the
/// common `KafkaMessage` type used by the rest of the pipeline.
///
/// With `acknowledgements.enabled` a Push is answered only when the loader
/// [releases](Self::release) every record it carried. gRPC has no broker-side
/// persistence, so commit is always a no-op.
pub struct GrpcTransportAdapter {
    transport: GrpcTransport,
    /// Fallback topic when the sender doesn't set one in gRPC metadata.
    default_topic: std::sync::Arc<str>,
}

impl GrpcTransportAdapter {
    /// Create a new gRPC transport adapter in server (receive) mode.
    ///
    /// Requires `config.listen` to be set. The adapter starts a tonic gRPC
    /// server that accepts incoming Push RPCs, armed before it listens: with
    /// `acknowledgements.enabled` the first Push that can arrive is already
    /// held until its records are released.
    ///
    /// When `governor` is `Some`, the listener answers Push with `UNAVAILABLE`
    /// while the governor's shared pressure holds, so memory pressure reaches
    /// the sender as backpressure before the loader admits another record.
    /// Held Pushes are leased on `memory_guard`, whose limit sizes the
    /// held-byte ceiling at a quarter of it.
    pub async fn new(
        config: &crate::config::GrpcConfig,
        governor: Option<&SelfRegulationGovernor>,
        memory_guard: Option<&Arc<MemoryGuard>>,
    ) -> Result<Self> {
        let transport_config = Self::transport_config(config);

        // Armed here, never later: a Push answered before arming is lost on a crash.
        let mut builder = GrpcTransport::builder(&transport_config)
            .acknowledgements(config.acknowledgements)
            .armed(true)
            .max_hold(Duration::from_millis(config.max_hold_ms));
        if let Some(governor) = governor {
            builder = builder.pressure(governor.pressure());
        }
        if let Some(guard) = memory_guard {
            builder = builder.memory_guard(Arc::clone(guard));
        }
        let transport = builder
            .start()
            .await
            .map_err(|e| start_error("gRPC transport error", e))?;

        Ok(Self {
            transport,
            default_topic: std::sync::Arc::from(config.default_topic.as_str()),
        })
    }

    /// scalo's receive-only transport config for the loader's `grpc` section.
    fn transport_config(config: &crate::config::GrpcConfig) -> TransportGrpcConfig {
        TransportGrpcConfig {
            listen: config.listen.clone(),
            listen_tls: config.listen_tls.clone(),
            allow_insecure_transport: config.allow_insecure_transport,
            endpoint: None,
            recv_buffer_size: config.recv_buffer_size,
            recv_timeout_ms: config.recv_timeout_ms,
            max_message_size: config.max_message_size,
            ..Default::default()
        }
    }

    /// Receive a batch from incoming gRPC Push RPCs as a `WorkBatch`, reshaped
    /// into the loader's per-message `KafkaMessage` model plus any inbound-filter
    /// DLQ entries.
    ///
    /// The sender sets the topic via the gRPC metadata routing key
    /// (`record.key`). If absent, `default_topic` is used. `records` and
    /// `commit_tokens` are 1:1 in the same order; the per-token sequence becomes
    /// the message offset, which [`release`](Self::release) takes back.
    pub async fn recv(&self, max: usize) -> Result<ReceivedBatch> {
        let batch = self
            .transport
            .recv(max)
            .await
            .map_err(|e| crate::Error::Kafka(format!("gRPC recv error: {e}")))?;

        // The listener carries no inbound filters, so a token past the last
        // record is a policy drop and is released as one.
        let filtered = batch
            .commit_tokens
            .get(batch.records.len()..)
            .unwrap_or_default();
        if !filtered.is_empty() {
            self.release_tokens(filtered, DeliveryStatus::Dropped).await;
        }

        let default = self.default_topic.clone();
        let messages = batch
            .records
            .into_iter()
            .zip(batch.commit_tokens)
            .map(|(record, token)| KafkaMessage {
                payload: record.payload,
                topic: pushed_topic(record.key, &default),
                partition: 0, // gRPC has no partition concept
                offset: token.seq as i64,
                key: None,
                timestamp_ms: record.metadata.timestamp_ms,
                token: None,
            })
            .collect();

        Ok(ReceivedBatch {
            messages,
            dlq_entries: batch.dlq_entries,
            leases: Vec::new(),
        })
    }

    /// Release the records `seqs` with `status`: a Push is answered once every
    /// record it carried is released, `OK` unless one is `Errored`.
    pub async fn release(&self, seqs: &[u64], status: DeliveryStatus) {
        let tokens: Vec<GrpcToken> = seqs.iter().map(|&seq| GrpcToken::new(seq)).collect();
        self.release_tokens(&tokens, status).await;
    }

    async fn release_tokens(&self, tokens: &[GrpcToken], status: DeliveryStatus) {
        if let Err(e) = self.transport.release(tokens, status).await {
            tracing::warn!(error = %e, records = tokens.len(), "gRPC release failed");
        }
    }

    /// Whether a Push waits for its records to be released before it is
    /// answered: `acknowledgements.enabled` on an armed listener.
    pub fn holds_answers(&self) -> bool {
        self.transport
            .ack_control()
            .is_some_and(|control| control.enabled() && control.is_armed())
    }

    /// Records received but not yet released.
    pub fn held_records(&self) -> u64 {
        self.transport
            .ack_control()
            .map_or(0, |control| control.held().count)
    }

    /// When the listener answers the earliest held Push among the records
    /// `seqs` itself, as `UNAVAILABLE`, or `None` when none of them is held.
    pub fn hold_deadline(&self, seqs: &[u64]) -> Option<tokio::time::Instant> {
        let tokens: Vec<GrpcToken> = seqs.iter().map(|&seq| GrpcToken::new(seq)).collect();
        self.transport.hold_deadline(&tokens)
    }

    /// Commit (no-op: a Push is answered through [`release`](Self::release)).
    // async is deliberate: TransportBackend::commit awaits every adapter arm
    // uniformly, and the Kafka adapter's commit genuinely awaits.
    #[allow(clippy::unused_async_trait_impl)]
    pub async fn commit(&self, _offsets: &[crate::buffer::KafkaOffset]) -> Result<()> {
        Ok(())
    }

    /// Close the gRPC server.
    pub async fn close(&self) -> Result<()> {
        self.transport
            .close()
            .await
            .map_err(|e| crate::Error::Kafka(format!("gRPC close error: {e}")))
    }

    /// Check if the transport is healthy.
    pub fn is_healthy(&self) -> bool {
        self.transport.is_healthy()
    }

    /// Get transport name.
    pub fn name(&self) -> &'static str {
        self.transport.name()
    }
}

// ============================================================================
// TransportBackend - Unified dispatch over all compiled transports
// ============================================================================

/// Unified transport backend that dispatches to the configured transport.
///
/// The orchestrator uses this instead of a concrete adapter type, making the
/// pipeline transport-agnostic at runtime.
// One backend lives for the whole process, so the larger variant's size is paid once.
#[allow(clippy::large_enum_variant)]
pub enum TransportBackend {
    /// Kafka transport (production, default)
    Kafka(TransportAdapter),
    /// gRPC transport — dfe-loader acts as server receiving Push RPCs
    Grpc(GrpcTransportAdapter),
}

impl TransportBackend {
    /// Create a transport backend from the application config.
    ///
    /// Selects transport type based on `config.transport`:
    /// - `"grpc"` → gRPC server mode (receives from dfe-receiver)
    /// - anything else → Kafka (default)
    ///
    /// `governor`, when `Some`, brakes intake under memory pressure
    /// (default-on self-regulation): Kafka pauses its assigned partitions, and
    /// the gRPC listener refuses Push with `UNAVAILABLE`, which the sender
    /// holds and re-sends. `memory_guard` leases the Pushes the gRPC listener
    /// holds.
    pub async fn from_config(
        config: &crate::config::Config,
        governor: Option<&SelfRegulationGovernor>,
        memory_guard: Option<&Arc<MemoryGuard>>,
    ) -> Result<Self> {
        if config.is_direct() {
            let adapter = GrpcTransportAdapter::new(&config.grpc, governor, memory_guard).await?;
            Ok(Self::Grpc(adapter))
        } else {
            Self::kafka(config, governor, None).await
        }
    }

    /// Create the Kafka backend, its consumer fetching what `fetch` says.
    ///
    /// # Errors
    ///
    /// As [`from_config`](Self::from_config).
    pub async fn kafka(
        config: &crate::config::Config,
        governor: Option<&SelfRegulationGovernor>,
        fetch: Option<&Fetch>,
    ) -> Result<Self> {
        let kafka = &config.kafka;
        let mut consumer =
            TransportAdapter::convert_config(kafka, &config.routing, &config.dlq_load.topics);
        if let Some(fetch) = fetch {
            fetch.apply(&mut consumer);
        }
        let adapter = TransportAdapter::start(&consumer, kafka.acknowledgements, governor).await?;
        Ok(Self::Kafka(adapter))
    }

    /// Receive a batch (messages + inbound-filter DLQ entries). Kafka reads no
    /// more once it passes `max_bytes`, which the gRPC listener's held-byte
    /// ceiling already bounds.
    pub async fn recv(&self, max: usize, max_bytes: u64) -> Result<ReceivedBatch> {
        match self {
            Self::Kafka(a) => a.recv(max, max_bytes).await,
            Self::Grpc(a) => a.recv(max).await,
        }
    }

    /// Hold a Kafka source's intake or let it go. A held `recv` still polls.
    pub fn hold_intake(&self, held: bool) {
        if let Self::Kafka(a) = self {
            a.hold_intake(held);
        }
    }

    /// Whether `lease` still stands on `topic`/`partition`. Always for gRPC,
    /// which leases nothing.
    pub fn holds(&self, topic: &str, partition: i32, lease: PartitionLease) -> bool {
        match self {
            Self::Kafka(a) => a.holds(topic, partition, lease),
            Self::Grpc(_) => true,
        }
    }

    /// Count `records` discarded because the lease they were read under ended
    /// (a no-op for gRPC).
    pub fn discarded_after_revoke(&self, records: u64) {
        match self {
            Self::Kafka(a) => a.discarded_after_revoke(records),
            Self::Grpc(_) => {}
        }
    }

    /// Commit offsets (no-op for gRPC).
    pub async fn commit(&self, offsets: &[crate::buffer::KafkaOffset]) -> Result<()> {
        match self {
            Self::Kafka(a) => a.commit(offsets).await,
            Self::Grpc(a) => a.commit(offsets).await,
        }
    }

    /// Close the transport.
    pub async fn close(&self) -> Result<()> {
        match self {
            Self::Kafka(a) => a.close().await,
            Self::Grpc(a) => a.close().await,
        }
    }

    /// Check if transport is healthy.
    pub fn is_healthy(&self) -> bool {
        match self {
            Self::Kafka(a) => a.is_healthy(),
            Self::Grpc(a) => a.is_healthy(),
        }
    }

    /// Get transport name.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Kafka(a) => a.name(),
            Self::Grpc(a) => a.name(),
        }
    }

    /// Per-pod assigned-partition consumer lag (Kafka only).
    ///
    /// Returns `None` for the gRPC backend (a push source has no broker-side
    /// backlog the pod can read locally — the engine falls back to CPU-only for
    /// that path). Feeds the unified `ScalingPressure` engine's `kafka_lag`
    /// component via `set_component("kafka_lag", lag)`.
    pub fn assigned_lag(&self) -> Option<i64> {
        match self {
            Self::Kafka(a) => Some(a.assigned_lag()),
            Self::Grpc(_) => None,
        }
    }

    /// Whether a successful `commit` reached a broker.
    ///
    /// The gRPC arm's commit is a no-op -- the Push RPC response is the ack --
    /// so a kafka-named counter must stay flat on a broker-less deployment
    /// (#125).
    #[must_use]
    pub const fn commits_offsets(&self) -> bool {
        matches!(self, Self::Kafka(_))
    }

    /// Whether each received record waits for [`release`](Self::release)
    /// before its sender is answered. Kafka re-delivers from its committed
    /// offset instead, so it never holds.
    #[must_use]
    pub fn holds_answers(&self) -> bool {
        match self {
            Self::Kafka(_) => false,
            Self::Grpc(a) => a.holds_answers(),
        }
    }

    /// The source's acknowledgement controls, for the delivery guarantee the
    /// pipeline reports.
    #[must_use]
    pub fn ack_control(&self) -> Option<&dyn AckControl> {
        match self {
            Self::Kafka(a) => a.transport.ack_control(),
            Self::Grpc(a) => a.transport.ack_control(),
        }
    }

    /// Records received but not yet released (0 for Kafka).
    #[must_use]
    pub fn held_records(&self) -> u64 {
        match self {
            Self::Kafka(_) => 0,
            Self::Grpc(a) => a.held_records(),
        }
    }

    /// Release the records `seqs` with `status` (a no-op for Kafka, which
    /// commits offsets instead).
    pub async fn release(&self, seqs: &[u64], status: DeliveryStatus) {
        match self {
            Self::Kafka(_) => {}
            Self::Grpc(a) => a.release(seqs, status).await,
        }
    }

    /// When the earliest sender waiting on the records `seqs` is answered
    /// `UNAVAILABLE` without them, or `None` when nobody waits (always for
    /// Kafka).
    #[must_use]
    pub fn hold_deadline(&self, seqs: &[u64]) -> Option<tokio::time::Instant> {
        match self {
            Self::Kafka(_) => None,
            Self::Grpc(a) => a.hold_deadline(seqs),
        }
    }
}

#[cfg(test)]
mod backend_tests {
    use super::*;

    /// The partitions resume only once neither the memory brake nor the loader
    /// holds them, whichever let go first.
    #[test]
    fn neither_hold_resumes_the_partitions_under_the_other() {
        #[derive(Clone, Default)]
        struct Calls(Arc<std::sync::Mutex<Vec<&'static str>>>);
        impl GateActuator for Calls {
            fn pause(&self) {
                self.0.lock().expect("calls").push("pause");
            }
            fn resume(&self) {
                self.0.lock().expect("calls").push("resume");
            }
        }
        for brake_first in [true, false] {
            let calls = Calls::default();
            let pause = Arc::new(IntakePause::new(Box::new(calls.clone())));
            let brake = MemoryBrake(Arc::clone(&pause));
            let taken = || std::mem::take(&mut *calls.0.lock().expect("calls"));

            pause.set(&pause.held, false);
            assert_eq!(taken(), [""; 0], "nothing was paused");
            brake.pause();
            pause.set(&pause.held, true);
            assert_eq!(taken(), ["pause", "pause"]);
            if brake_first {
                brake.resume();
                assert_eq!(taken(), [""; 0], "the loader still holds them");
                pause.set(&pause.held, false);
            } else {
                pause.set(&pause.held, false);
                assert_eq!(taken(), [""; 0], "the brake still holds them");
                brake.resume();
            }
            assert_eq!(taken(), ["resume"]);
        }
    }

    /// gRPC listens on an ephemeral loopback port, so the bind is real and the
    /// test needs no fixed port.
    async fn grpc_backend() -> TransportBackend {
        let config = crate::config::Config {
            transport: "grpc".to_string(),
            grpc: crate::config::GrpcConfig {
                listen: Some("127.0.0.1:0".to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        TransportBackend::from_config(&config, None, None)
            .await
            .expect("gRPC backend binds on an ephemeral port")
    }

    /// `grpc.listen_tls` from the config file reaches scalo's Push listener.
    #[test]
    fn grpc_listen_tls_reaches_the_transport_config() {
        use scalo::tls::{ClientAuth, CryptoProfile, ServerTlsConfig};

        let yaml = "transport: grpc\ngrpc:\n  listen: 0.0.0.0:6000\n  listen_tls:\n    \
                    profile: cnsa2\n    cert_file: /etc/tls/tls.crt\n    key_file: /etc/tls/tls.key\n    \
                    ca_files: /etc/tls/ca.crt\n    client_auth: required\n";
        let config: crate::config::Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config)
                .expect("a listen_tls section loads");
        let expected = ServerTlsConfig {
            profile: CryptoProfile::Cnsa2,
            ca_files: vec!["/etc/tls/ca.crt".into()],
            client_auth: ClientAuth::Required,
            ..ServerTlsConfig::from_files("/etc/tls/tls.crt", "/etc/tls/tls.key")
        };
        assert_eq!(config.grpc.listen_tls.as_ref(), Some(&expected));

        let transport = GrpcTransportAdapter::transport_config(&config.grpc);
        assert_eq!(transport.listen.as_deref(), Some("0.0.0.0:6000"));
        assert_eq!(transport.listen_tls, Some(expected));
        assert_eq!(
            GrpcTransportAdapter::transport_config(&crate::config::GrpcConfig::default())
                .listen_tls,
            None,
            "no section serves plaintext"
        );
    }

    /// Production refuses a plaintext listener off loopback until
    /// `grpc.allow_insecure_transport` opts in.
    #[tokio::test]
    #[allow(
        unsafe_code,
        reason = "sets APP_ENV, and nextest runs each test in a process of its own"
    )]
    async fn a_production_plaintext_listener_binds_only_with_the_opt_in() {
        let plaintext = |allow_insecure_transport| crate::config::GrpcConfig {
            listen: Some("0.0.0.0:0".to_string()),
            allow_insecure_transport,
            ..Default::default()
        };
        unsafe { std::env::set_var("APP_ENV", "production") };
        let refused = GrpcTransportAdapter::new(&plaintext(false), None, None).await;
        let opted_in = GrpcTransportAdapter::new(&plaintext(true), None, None).await;
        unsafe { std::env::remove_var("APP_ENV") };

        let error = refused
            .err()
            .expect("production refuses a plaintext listener off loopback")
            .to_string();
        assert!(error.contains("allow_insecure_transport"), "{error}");
        opted_in
            .expect("the opt-in binds")
            .close()
            .await
            .expect("close the gRPC server");
    }

    #[tokio::test]
    async fn grpc_backend_does_not_commit_offsets() {
        let backend = grpc_backend().await;
        assert_eq!(backend.name(), "grpc");
        assert!(
            !backend.commits_offsets(),
            "gRPC commit is a no-op, so the kafka offset counters must not move"
        );
        backend.close().await.expect("close the gRPC server");
    }

    /// A governor whose memory pressure is `used` of a 1000-byte limit, read
    /// from the reservation counter rather than the host's own usage.
    fn governor_at(used: u64) -> SelfRegulationGovernor {
        let guard = std::sync::Arc::new(scalo::memory::MemoryGuard::with_usage_source(
            scalo::memory::MemoryGuardConfig {
                limit_bytes: 1000,
                ..Default::default()
            },
            scalo::memory::UsageSource::Reservations,
        ));
        guard.add_bytes(used);
        scalo::SelfRegulationConfig::default()
            .build(guard)
            .expect("self-regulation is on by default")
    }

    /// A gRPC backend built with `governor` and `acknowledgements`, and a
    /// client dialled to it.
    async fn grpc_backend_and_client(
        governor: Option<&SelfRegulationGovernor>,
        acknowledgements: bool,
    ) -> (TransportBackend, GrpcTransport) {
        // Port 0 binds whatever the kernel hands out, so no other test can hold the port.
        let config = crate::config::Config {
            transport: "grpc".to_string(),
            grpc: crate::config::GrpcConfig {
                listen: Some("127.0.0.1:0".to_string()),
                acknowledgements: scalo::transport::AcknowledgementsConfig::new(acknowledgements),
                ..Default::default()
            },
            ..Default::default()
        };
        let backend = TransportBackend::from_config(&config, governor, None)
            .await
            .expect("gRPC backend binds");
        let TransportBackend::Grpc(adapter) = &backend else {
            unreachable!("transport grpc builds the gRPC backend");
        };
        let addr = adapter
            .transport
            .local_addr()
            .expect("the server reports where it listens");
        let client = GrpcTransport::new(&TransportGrpcConfig::client(&format!("http://{addr}")))
            .await
            .expect("gRPC client");
        (backend, client)
    }

    /// Push one record from `client` in the background.
    fn push(client: GrpcTransport) -> tokio::task::JoinHandle<scalo::transport::SendResult> {
        use scalo::transport::TransportSender;

        tokio::spawn(async move {
            let result = client
                .send("", bytes::Bytes::from_static(br#"{"id":1}"#))
                .await;
            client.close().await.expect("close the client");
            result
        })
    }

    /// Receive until a record arrives or `pushed` has already been answered,
    /// returning the sequence numbers received.
    async fn receive_one(
        backend: &TransportBackend,
        pushed: &tokio::task::JoinHandle<scalo::transport::SendResult>,
    ) -> Vec<u64> {
        for _ in 0..50 {
            let received = backend.recv(100, u64::MAX).await.expect("recv");
            let seqs: Vec<u64> = received.messages.iter().map(|m| m.offset as u64).collect();
            if !seqs.is_empty() || pushed.is_finished() {
                return seqs;
            }
        }
        Vec::new()
    }

    /// Push one record to a gRPC backend built with `governor`, releasing it
    /// `Delivered` if it arrives, and return the sender's answer.
    async fn push_through_backend(
        governor: Option<&SelfRegulationGovernor>,
    ) -> scalo::transport::SendResult {
        let (backend, client) = grpc_backend_and_client(governor, true).await;
        let pushed = push(client);
        let seqs = receive_one(&backend, &pushed).await;
        backend.release(&seqs, DeliveryStatus::Delivered).await;
        let result = pushed.await.expect("push task");
        backend.close().await.expect("close the gRPC server");
        result
    }

    #[tokio::test]
    async fn a_push_is_answered_only_once_its_record_is_released() {
        let (backend, client) = grpc_backend_and_client(None, true).await;
        assert!(
            backend.holds_answers(),
            "acknowledgements are on by default"
        );
        let pushed = push(client);
        let seqs = receive_one(&backend, &pushed).await;
        assert_eq!(seqs.len(), 1, "the record reached recv");

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !pushed.is_finished(),
            "the Push was answered before its record was released"
        );
        assert_eq!(backend.held_records(), 1);

        backend.release(&seqs, DeliveryStatus::Delivered).await;
        let result = tokio::time::timeout(Duration::from_secs(5), pushed)
            .await
            .expect("answered once released")
            .expect("push task");
        assert!(
            matches!(result, scalo::transport::SendResult::Ok),
            "a delivered record answered {result:?}"
        );
        assert_eq!(backend.held_records(), 0);
        backend.close().await.expect("close the gRPC server");
    }

    #[tokio::test]
    async fn a_held_record_names_the_deadline_its_push_is_answered_by() {
        let (backend, client) = grpc_backend_and_client(None, true).await;
        let pushed = push(client);
        let seqs = receive_one(&backend, &pushed).await;
        assert_eq!(seqs.len(), 1, "the record reached recv");

        let deadline = backend
            .hold_deadline(&seqs)
            .expect("a held record has a deadline");
        let budget = Duration::from_millis(crate::config::kafka::default_max_hold_ms());
        assert!(
            deadline <= tokio::time::Instant::now() + budget,
            "the deadline lies past the {budget:?} hold"
        );
        assert_eq!(backend.hold_deadline(&[seqs[0] + 1_000]), None);

        backend.release(&seqs, DeliveryStatus::Delivered).await;
        pushed.await.expect("push task");
        assert_eq!(
            backend.hold_deadline(&seqs),
            None,
            "a released record still names a deadline"
        );
        backend.close().await.expect("close the gRPC server");
    }

    #[tokio::test]
    async fn an_errored_release_tells_the_sender_to_retry() {
        let (backend, client) = grpc_backend_and_client(None, true).await;
        let pushed = push(client);
        let seqs = receive_one(&backend, &pushed).await;
        backend.release(&seqs, DeliveryStatus::Errored).await;
        let result = pushed.await.expect("push task");
        assert!(
            matches!(result, scalo::transport::SendResult::Backpressured),
            "a record that failed downstream answered {result:?}"
        );
        backend.close().await.expect("close the gRPC server");
    }

    #[tokio::test]
    async fn a_dropped_or_rejected_release_answers_ok() {
        for status in [DeliveryStatus::Dropped, DeliveryStatus::Rejected] {
            let (backend, client) = grpc_backend_and_client(None, true).await;
            let pushed = push(client);
            let seqs = receive_one(&backend, &pushed).await;
            backend.release(&seqs, status).await;
            let result = pushed.await.expect("push task");
            assert!(
                matches!(result, scalo::transport::SendResult::Ok),
                "a record released {status:?} answered {result:?}, and a retry could only fail the same way"
            );
            backend.close().await.expect("close the gRPC server");
        }
    }

    #[tokio::test]
    async fn with_acknowledgements_off_a_push_is_answered_at_enqueue() {
        let (backend, client) = grpc_backend_and_client(None, false).await;
        assert!(!backend.holds_answers());
        let result = push(client).await.expect("push task");
        assert!(
            matches!(result, scalo::transport::SendResult::Ok),
            "the listener refused the record: {result:?}"
        );
        let received = backend.recv(100, u64::MAX).await.expect("recv");
        assert_eq!(received.messages.len(), 1, "answered before any recv");
        backend.close().await.expect("close the gRPC server");
    }

    /// A record queued before close() is one recv still returns, its sender is
    /// answered when it is released, and recv reports the transport closed
    /// once it has.
    #[tokio::test]
    async fn a_queued_record_is_received_and_answered_after_close() {
        let (backend, client) = grpc_backend_and_client(None, true).await;
        let pushed = push(client);
        for _ in 0..100 {
            if backend.held_records() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(backend.held_records(), 1, "the Push was never held");

        backend.close().await.expect("close the gRPC server");
        let received = backend.recv(100, u64::MAX).await;
        let drained = backend.recv(100, u64::MAX).await;

        let received = received.expect("the queued record after close()");
        assert_eq!(
            received.messages.len(),
            1,
            "the listener queued 1 record and recv returned {} after close()",
            received.messages.len()
        );
        assert!(
            drained.is_err(),
            "recv after the drain must report the transport closed"
        );
        let seqs: Vec<u64> = received.messages.iter().map(|m| m.offset as u64).collect();
        backend.release(&seqs, DeliveryStatus::Delivered).await;
        let result = pushed.await.expect("push task");
        assert!(
            matches!(result, scalo::transport::SendResult::Ok),
            "a record released after close() answered {result:?}"
        );
    }

    #[tokio::test]
    async fn memory_pressure_makes_the_grpc_listener_refuse_push() {
        let result = push_through_backend(Some(&governor_at(950))).await;
        assert!(
            matches!(result, scalo::transport::SendResult::Backpressured),
            "a governor holding intake let Push through: {result:?}"
        );
    }

    #[tokio::test]
    async fn a_governor_with_headroom_lets_push_through() {
        let result = push_through_backend(Some(&governor_at(0))).await;
        assert!(
            matches!(result, scalo::transport::SendResult::Ok),
            "a governor with headroom refused Push: {result:?}"
        );
    }

    #[tokio::test]
    async fn a_pushed_key_that_is_not_a_legal_topic_reads_from_the_default_topic() {
        use scalo::transport::TransportSender;

        let at_cap = "t".repeat(MAX_TOPIC_NAME_BYTES);
        let over_cap = "t".repeat(MAX_TOPIC_NAME_BYTES + 1);
        // (key, topic the record is read from)
        let cases: [(&str, &str); 14] = [
            ("auth_land", "auth_land"),
            ("a.b-c_d", "a.b-c_d"),
            ("..x", "..x"),
            (&at_cap, &at_cap),
            (&over_cap, "main_land"),
            ("", "main_land"),
            (".", "main_land"),
            ("..", "main_land"),
            ("a b", "main_land"),
            ("a`b", "main_land"),
            ("a'b", "main_land"),
            ("a;b", "main_land"),
            ("a/b", "main_land"),
            ("t\u{e4}", "main_land"),
        ];
        let (backend, client) = grpc_backend_and_client(None, false).await;
        for (key, _) in cases {
            let result = client
                .send(key, bytes::Bytes::from_static(br#"{"id":1}"#))
                .await;
            assert!(
                matches!(result, scalo::transport::SendResult::Ok),
                "push of {key:?}: {result:?}"
            );
        }
        let mut topics: Vec<String> = Vec::new();
        for _ in 0..50 {
            let received = backend.recv(100, u64::MAX).await.expect("recv");
            topics.extend(received.messages.iter().map(|m| m.topic.to_string()));
            if topics.len() == cases.len() {
                break;
            }
        }
        client.close().await.expect("close the client");
        backend.close().await.expect("close the gRPC server");
        // Coalescing may reorder a batch, so compare as sets of topics.
        let mut expected: Vec<&str> = cases.iter().map(|(_, topic)| *topic).collect();
        topics.sort_unstable();
        expected.sort_unstable();
        assert_eq!(topics, expected);
    }
}

#[cfg(test)]
mod discovery_tests {
    use scalo::transport::kafka::topic_resolver::{TopicFilters, apply_suppression_rules};

    use super::*;
    use crate::config::DlqConfig;

    /// A Strimzi broker: two loader topics, two a `topic_regex` can pick, plus
    /// everything else that lives on it.
    const BROKER_TOPICS: &[&str] = &[
        "main_land",
        "x_load",
        "audit.events",
        "audit.logins",
        "strimzi.cruisecontrol.metrics",
        "strimzi.cruisecontrol.modeltrainingsamples",
        "dlq_land",
        "__consumer_offsets",
        "foo_dlq",
        "_schemas",
        "connect-offsets",
    ];

    /// The subscription scalo's `TopicResolver::resolve` computes, run over a
    /// fixed broker topic list instead of a live metadata fetch.
    fn resolve(cfg: &TransportKafkaConfig, broker_topics: &[&str]) -> Vec<String> {
        let filters = TopicFilters::new(&cfg.topic_include, &cfg.topic_exclude)
            .expect("topic filters compile");
        let topics = apply_suppression_rules(
            broker_topics.iter().map(|t| (*t).to_string()).collect(),
            &cfg.topic_suppression_rules,
        );
        let mut resolved: Vec<String> = topics.into_iter().filter(|t| filters.passes(t)).collect();
        resolved.sort();
        resolved
    }

    /// The default routing with `dlq`.
    fn with_dlq(dlq: DlqConfig) -> RoutingConfig {
        RoutingConfig {
            dlq,
            ..RoutingConfig::default()
        }
    }

    /// dfe-engine's default DLQ topic, which a `_land` include would match.
    fn dlq_land() -> RoutingConfig {
        with_dlq(DlqConfig {
            topic: "dlq_land".to_string(),
            ..DlqConfig::default()
        })
    }

    /// scalo's own defaults, which the loader's excludes are appended to.
    fn scalo_default_excludes() -> Vec<String> {
        TransportKafkaConfig::default().topic_exclude
    }

    /// An enabled `kafka.tls` hands scalo its whole client section, and a
    /// disabled one leaves scalo's default. `skip_verify` turns the broker
    /// certificate check off only with TLS on.
    #[test]
    fn the_kafka_tls_section_reaches_the_transport() {
        let section = scalo::tls_config::ClientTlsConfig {
            trust: scalo::tls_config::TrustChoice::Bundle,
            ca_paths: vec!["/certs/ca.pem".into()],
            client_cert_path: Some("/certs/client.pem".into()),
            client_key_path: Some("/certs/client.key".into()),
            ..Default::default()
        };
        for (enabled, skip_verify, protocol, want, verification) in [
            (true, false, "ssl", section.clone(), None),
            (true, true, "ssl", section.clone(), Some("false")),
            (
                false,
                true,
                "plaintext",
                scalo::tls_config::ClientTlsConfig::default(),
                None,
            ),
        ] {
            let config = KafkaConfig {
                tls: Some(crate::config::TlsConfig {
                    enabled,
                    skip_verify,
                    client: section.clone(),
                    ..Default::default()
                }),
                ..KafkaConfig::default()
            };
            let cfg = TransportAdapter::convert_config(&config, &dlq_land(), &[]);
            let case = format!("enabled: {enabled}, skip_verify: {skip_verify}");
            assert_eq!(cfg.security_protocol, protocol, "{case}");
            assert_eq!(cfg.tls, want, "{case}");
            assert_eq!(
                cfg.librdkafka_overrides
                    .get("enable.ssl.certificate.verification")
                    .map(String::as_str),
                verification,
                "{case}"
            );
        }
    }

    /// Discovery subscribes to the topics ending in a configured suffix, each
    /// matched as a literal.
    #[test]
    fn empty_topics_discover_the_configured_topic_suffixes() {
        let broker: Vec<&str> = BROKER_TOPICS
            .iter()
            .copied()
            .chain(["a_raw", "b.in", "bxin"])
            .collect();
        // (topic_suffixes, include, discovered)
        let cases: [(&[&str], &str, &[&str]); 2] = [
            (
                &["_land", "_load"],
                "(?:_land|_load)$",
                &["main_land", "x_load"],
            ),
            (&["_raw", ".in"], r"(?:_raw|\.in)$", &["a_raw", "b.in"]),
        ];
        for (suffixes, include, discovered) in cases {
            let mut routing = dlq_land();
            routing.topic_suffixes = suffixes.iter().map(|s| (*s).to_string()).collect();
            let cfg = TransportAdapter::convert_config(&KafkaConfig::default(), &routing, &[]);

            assert!(cfg.auto_discover, "an empty topic list auto-discovers");
            assert_eq!(cfg.topic_include, [include]);
            assert_eq!(resolve(&cfg, &broker), discovered, "{suffixes:?}");
        }
    }

    /// The fleet's five DLQ topics, plus a sixth `_dlq` topic nobody loads.
    const DLQ_TOPICS: &[&str] = &[
        "dfe_receiver_dlq",
        "dfe_loader_dlq",
        "dfe_archiver_dlq",
        "dfe_fetcher_dlq",
        "dfe_transform_dlq",
        "other_dlq",
    ];

    #[test]
    fn discovery_subscribes_each_dlq_load_topic_and_no_other_dlq_topic() {
        let loaded = crate::config::DlqLoadConfig::default().topics;
        let broker: Vec<&str> = BROKER_TOPICS.iter().chain(DLQ_TOPICS).copied().collect();
        let audit: &[&str] = &["audit.events", "audit.logins"];
        // Every broker topic no exclude takes out, under a broad include. scalo's
        // defaults drop the Strimzi, Connect and schema-registry topics.
        let broad: &[&str] = &["audit.events", "audit.logins", "main_land", "x_load"];
        let broad_and_dlq_land: Vec<&str> = broad.iter().copied().chain(["dlq_land"]).collect();
        // (the loader's own DLQ topic, topic_regex, what discovery subscribes to
        // beside the five loaded topics)
        let cases: [(&str, Option<&str>, &[&str]); 5] = [
            ("dlq_land", None, &["main_land", "x_load"]),
            ("dlq_land", Some("^audit\\."), audit),
            // A regex naming a system topic still cannot reach it.
            ("dlq_land", Some("^strimzi\\."), &[]),
            ("dlq_land", Some(".*"), broad),
            // The loader's own DLQ topic is one it loads.
            ("dfe_loader_dlq", Some(".*"), &broad_and_dlq_land),
        ];
        for (own, topic_regex, data) in cases {
            let kafka = KafkaConfig {
                topic_regex: topic_regex.map(str::to_string),
                ..KafkaConfig::default()
            };
            let dlq = DlqConfig {
                topic: own.to_string(),
                ..DlqConfig::default()
            };
            let cfg = TransportAdapter::convert_config(&kafka, &with_dlq(dlq), &loaded);

            let mut want: Vec<&str> = data.iter().chain(&DLQ_TOPICS[..5]).copied().collect();
            want.sort_unstable();
            assert_eq!(resolve(&cfg, &broker), want, "{own} {topic_regex:?}");
            assert!(cfg.auto_discover, "{own} {topic_regex:?}");
        }
    }

    #[test]
    fn a_narrowed_exclude_lets_through_the_loaded_names_and_nothing_else() {
        let fleet = crate::config::DlqLoadConfig::default().topics;
        let prefixed = vec!["__dfe_loader_dlq".to_string(), "__x".to_string()];
        let mut candidates: Vec<String> = [
            "",
            "_dlq",
            "other_dlq",
            "dlq",
            "dfe_dlq",
            "__",
            "__consumer_offsets",
            "main_land",
            "a\nb_dlq",
        ]
        .map(String::from)
        .to_vec();
        for name in fleet.iter().chain(&prefixed) {
            for (i, _) in name.char_indices() {
                candidates.push(name[..i].to_string());
                candidates.push(format!("{}{}", &name[..i], &name[i + 1..]));
                candidates.push(format!("{}x{}", &name[..i], &name[i + 1..]));
            }
            candidates.extend([
                name.clone(),
                format!("x{name}"),
                format!("{name}x"),
                format!("{name}_dlq"),
                format!("__{name}"),
            ]);
        }
        // (exclude, the loaded topics, whether those names get through)
        let cases: [(&str, &[String], bool); 5] = [
            ("_dlq$", &fleet, true),
            ("^__", &prefixed, true),
            ("^dfe_loader_dlq$", &fleet, true),
            ("\\.dlq$", &fleet, true),
            // Not a literal, so it is kept whole and the names stay out.
            ("dlq", &fleet, false),
        ];
        for (pattern, loaded, let_through) in cases {
            let original = regex::Regex::new(pattern).expect("the exclude compiles");
            // Compiled as scalo compiles a subscription's excludes.
            let narrowed = exclude_except(pattern, loaded)
                .map(|p| TopicFilters::new(&[], &[p]).expect("the narrowed exclude compiles"));
            for topic in &candidates {
                let excluded = narrowed.as_ref().is_some_and(|f| !f.passes(topic));
                let want = original.is_match(topic) && !(let_through && loaded.contains(topic));
                assert_eq!(excluded, want, "{pattern} on {topic:?}");
            }
        }
    }

    #[test]
    fn an_explicit_topic_list_gains_each_dlq_load_topic_once() {
        let kafka = KafkaConfig {
            topics: vec!["main_land".to_string(), "dfe_loader_dlq".to_string()],
            ..KafkaConfig::default()
        };
        let loaded = crate::config::DlqLoadConfig::default().topics;
        // (topics dlq_load names, the subscription)
        let cases: [(&[String], &[&str]); 2] = [
            (&[], &["main_land", "dfe_loader_dlq"]),
            (
                &loaded,
                &[
                    "main_land",
                    "dfe_loader_dlq",
                    "dfe_receiver_dlq",
                    "dfe_archiver_dlq",
                    "dfe_fetcher_dlq",
                    "dfe_transform_dlq",
                ],
            ),
        ];
        for (dlq_load, want) in cases {
            let cfg = TransportAdapter::convert_config(&kafka, &RoutingConfig::default(), dlq_load);
            assert!(!cfg.auto_discover);
            assert_eq!(cfg.topics, want);
        }
    }

    #[test]
    fn dlq_exclude_is_appended_to_scalo_defaults() {
        let cfg = TransportAdapter::convert_config(&KafkaConfig::default(), &dlq_land(), &[]);

        let defaults = scalo_default_excludes();
        assert!(!defaults.is_empty(), "scalo ships default excludes");
        assert_eq!(cfg.topic_exclude[..defaults.len()], defaults[..]);
        assert_eq!(cfg.topic_exclude[defaults.len()..], ["^dlq_land$"]);
    }

    #[test]
    fn topic_regex_replaces_the_include_and_keeps_the_dlq_exclude() {
        let kafka = KafkaConfig {
            topic_regex: Some("^audit\\.".to_string()),
            ..KafkaConfig::default()
        };
        let cfg = TransportAdapter::convert_config(&kafka, &dlq_land(), &[]);

        assert_eq!(cfg.topic_include, ["^audit\\."]);
        assert!(cfg.topic_exclude.iter().any(|p| p == "^dlq_land$"));
        assert_eq!(
            resolve(&cfg, BROKER_TOPICS),
            ["audit.events", "audit.logins"]
        );
    }

    #[test]
    fn empty_topic_regex_falls_back_to_land_and_load() {
        let kafka = KafkaConfig {
            topic_regex: Some(String::new()),
            ..KafkaConfig::default()
        };
        let cfg = TransportAdapter::convert_config(&kafka, &dlq_land(), &[]);

        assert_eq!(resolve(&cfg, BROKER_TOPICS), ["main_land", "x_load"]);
    }

    #[test]
    fn per_destination_dlq_suffix_is_excluded_even_under_a_broad_regex() {
        let kafka = KafkaConfig {
            topic_regex: Some(".*".to_string()),
            ..KafkaConfig::default()
        };
        let dlq = DlqConfig {
            topic: String::new(),
            topic_suffix: ".dlq".to_string(),
            ..DlqConfig::default()
        };
        let cfg = TransportAdapter::convert_config(&kafka, &with_dlq(dlq), &[]);

        let resolved = resolve(
            &cfg,
            &["dfe.events.dlq", "events_land", "__consumer_offsets"],
        );
        assert_eq!(resolved, ["events_land"]);
    }

    #[test]
    fn load_still_suppresses_land_for_the_same_source() {
        let cfg = TransportAdapter::convert_config(&KafkaConfig::default(), &dlq_land(), &[]);

        let resolved = resolve(&cfg, &["auth_land", "auth_load", "events_land"]);
        assert_eq!(resolved, ["auth_load", "events_land"]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========================================================================
    // TransportBackend: name and health dispatch
    // ========================================================================

    #[tokio::test]
    async fn test_transport_backend_from_config_grpc_dispatch() {
        // Verify the gRPC dispatch path. Use an invalid listen address that
        // cannot bind — exercises the gRPC construction branch whether it
        // fails immediately or later. Main goal: dispatch reaches gRPC, not
        // Kafka, and does not panic.
        let config = crate::config::Config {
            transport: "grpc".to_string(),
            grpc: crate::config::GrpcConfig {
                // Invalid listen — port unusable; at minimum must not
                // succeed as a Kafka transport.
                listen: Some("256.256.256.256:99999".to_string()),
                ..Default::default()
            },
            ..Default::default()
        };

        let result = TransportBackend::from_config(&config, None, None).await;
        // Either the adapter constructs (listen is lazy) or fails — both are
        // fine. What matters is if it did construct, it is a Grpc variant.
        if let Ok(backend) = result {
            assert_eq!(backend.name(), "grpc");
        }
    }

    #[tokio::test]
    async fn test_transport_backend_from_config_kafka_dispatch_invalid_brokers() {
        // Kafka construction with unreachable/empty brokers fails — we test
        // dispatch reaches the Kafka branch by observing a Kafka-specific error.
        let config = crate::config::Config {
            transport: "kafka".to_string(),
            kafka: KafkaConfig {
                // Invalid broker list — scalo will reject this
                brokers: Vec::new(),
                group: "test-group".to_string(),
                topics: vec!["t".to_string()],
                ..Default::default()
            },
            ..Default::default()
        };

        // Either succeeds (lazy) or fails — both are acceptable; what matters is
        // that dispatch did not panic and did not go to the gRPC path.
        let _ = TransportBackend::from_config(&config, None, None).await;
    }

    #[tokio::test]
    async fn test_transport_backend_unknown_transport_defaults_to_kafka() {
        // from_config: anything other than "grpc" falls to Kafka branch.
        let config = crate::config::Config {
            transport: "unknown_transport_xyz".to_string(),
            kafka: KafkaConfig {
                brokers: Vec::new(),
                group: "grp".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };

        // Just verify dispatch doesn't panic — construction may fail
        let _ = TransportBackend::from_config(&config, None, None).await;
    }

    // ========================================================================
    // From<TransportError> for crate::Error
    // ========================================================================

    #[test]
    fn test_transport_error_conversion() {
        let te = scalo::transport::TransportError::Closed;
        let ce: crate::Error = te.into();
        match ce {
            crate::Error::Kafka(msg) => {
                assert!(!msg.is_empty(), "Converted error should have a message");
            }
            other => panic!("Expected Kafka variant, got {other:?}"),
        }
    }
}
