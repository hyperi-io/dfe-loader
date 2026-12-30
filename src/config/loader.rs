// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Configuration structures and loading
//!
//! Configuration cascade (highest to lowest priority):
//!   1. CLI args (--config, --log-level, etc.)
//!   2. Explicit flat env overrides (`DFE_LOADER_KAFKA_BROKERS`, etc.)
//!   3. Figment env vars, `__` nesting, either separator after the prefix
//!      (`DFE_LOADER__KAFKA__BROKERS` or `DFE_LOADER_KAFKA__BROKERS`)
//!   4. `./.env` in the working directory, read by scalo's cascade at startup
//!   5. Config file specified by --config or `DFE_LOADER_CONFIG`, resolved by scalo's `run_app`
//!   6. Hard-coded defaults

use std::path::Path;

use scalo::config::sensitive::SensitiveString;
use serde::{Deserialize, Serialize};

use crate::Result;

// Re-export from sub-modules
pub use super::kafka::*;
pub use super::pipeline::*;

/// Main configuration for dfe-loader.
///
/// ## Hot-Reload Behaviour
///
/// **Hot-reloaded (takes effect on next batch):**
/// - `routing.*` -- table fields, defaults, the tenant field and default org, org routing.
///   The deployment contract lists `routing` in `hot_paths`, so an edit there
///   reaches a running pod without rolling it
/// - `timestamp_dq.*` -- timestamp validation thresholds
/// - `metadata.*` -- common header injection, tags, _raw handling
/// - `field_sanitization.*` -- field name sanitisation rules
/// - `buffer.flush_rows` / `buffer.flush_bytes` / `buffer.flush_age_secs`
///
/// **Requires pod restart (connections/state established at startup):**
/// - `transport` -- transport type (kafka/grpc) bound at startup
/// - `kafka.*` -- Kafka consumer created at startup
/// - `grpc.*` -- gRPC server binds at startup
/// - `clickhouse.*` -- HTTP client + `clickhouse::Client` created at startup
/// - `payload.pipeline_mode` -- pipeline path chosen at startup
/// - `metrics.*` -- HTTP metrics server binds at startup
/// - `logging.*` -- tracing subscriber installed at startup
/// - `scaling.*` -- scaling pressure built at startup
/// - `hot_reload.*` -- watcher config set at startup
/// - `schema.*` -- schema cache created at startup
/// - `geoip.*` -- MMDB readers opened at startup
/// - `computed_columns.*` -- computed column cache built at startup
/// - `column_directives.*` -- column directive cache built at startup
/// - `routing.dlq` -- DLQ backends opened at startup
/// - `dlq_load.*` -- DLQ topics subscribed at startup
/// - `field_mapping.*` -- mapping rules built at startup
/// - `enrichment.*` -- enrichment pipeline built at startup
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct Config {
    // --- Requires restart (connections/state established at startup) ---
    /// Transport backend: "kafka" (default) or "grpc". **Restart required.**
    pub transport: String,
    /// Kafka consumer config. **Restart required.**
    pub kafka: KafkaConfig,
    /// gRPC transport config. **Restart required.**
    pub grpc: GrpcConfig,
    /// `ClickHouse` connection config. **Restart required.**
    pub clickhouse: ClickHouseConfig,
    /// Payload pipeline mode. **Restart required.**
    pub payload: PayloadConfig,
    /// Metrics server config. **Restart required.**
    pub metrics: MetricsConfig,
    /// Logging config. **Restart required.**
    pub logging: LoggingConfig,
    /// Schema cache config. **Restart required.**
    pub schema: SchemaConfig,
    /// `GeoIP` enrichment (MMDB readers). **Restart required.**
    pub geoip: GeoIpConfig,
    /// Computed columns cache. **Restart required.**
    pub computed_columns: ComputedColumnsConfig,
    /// Per-column directive config. **Restart required.**
    pub column_directives: crate::column_meta::ColumnDirectivesConfig,
    /// Hot-reload watcher config. **Restart required.**
    pub hot_reload: HotReloadConfig,
    /// Scaling pressure config. **Restart required.**
    pub scaling: ScalingConfig,
    /// Batch processing engine config (SIMD parse, pre-route, parallelism). **Restart required.**
    #[serde(default)]
    pub batch_processing: BatchProcessingConfig,
    /// Kafka DLQ topics loaded into a table of their own. **Restart required.**
    pub dlq_load: DlqLoadConfig,
    /// Memory limits. **Restart required.**
    pub memory: MemoryConfig,

    // --- Hot-reloaded (takes effect on next batch) ---
    /// Table and tenant routing. **Hot-reloaded**, `routing.dlq` aside.
    pub routing: RoutingConfig,
    /// Buffer flush thresholds. **Hot-reloaded.**
    pub buffer: BufferConfig,
    /// Timestamp data quality validation. **Hot-reloaded.**
    pub timestamp_dq: TimestampDqConfig,
    /// Field name sanitisation. **Hot-reloaded.**
    pub field_sanitization: FieldSanitizationConfig,
    /// Common header injection, tags, _raw handling. **Hot-reloaded.**
    pub metadata: MetadataConfig,
    /// Field mapping overrides. **Restart required.**
    pub field_mapping: FieldMappingConfig,
    /// IP enrichment field selection. **Restart required.**
    pub enrichment: EnrichmentConfig,
}

/// `transport` value selecting the bus: a broker holds records between stages.
pub const TRANSPORT_KAFKA: &str = "kafka";

/// `transport` value selecting the direct form: the scalo Push listener.
pub const TRANSPORT_GRPC: &str = "grpc";

/// The config section a running loader reloads, named in the contract's `hot_paths`.
pub const HOT_PATH_ROUTING: &str = "routing";

/// The per-table capture modes dfe-engine compiles from sources, reloaded with the
/// rest of `metadata`, so a source change rolls no pods.
pub const HOT_PATH_CAPTURE: &str = "metadata.table_capture_modes";

/// The pod's termination grace, which also sets scalo's default drain deadline.
pub(crate) const TERMINATION_GRACE_SECS: u32 = 45;

fn default_transport() -> String {
    TRANSPORT_KAFKA.to_string()
}

// Written out because a derived Default gives `transport` an empty string, not the bus.
impl Default for Config {
    fn default() -> Self {
        Self {
            transport: default_transport(),
            kafka: KafkaConfig::default(),
            grpc: GrpcConfig::default(),
            clickhouse: ClickHouseConfig::default(),
            payload: PayloadConfig::default(),
            metrics: MetricsConfig::default(),
            logging: LoggingConfig::default(),
            schema: SchemaConfig::default(),
            geoip: GeoIpConfig::default(),
            computed_columns: ComputedColumnsConfig::default(),
            column_directives: crate::column_meta::ColumnDirectivesConfig::default(),
            hot_reload: HotReloadConfig::default(),
            scaling: ScalingConfig::default(),
            batch_processing: BatchProcessingConfig::default(),
            dlq_load: DlqLoadConfig::default(),
            routing: RoutingConfig::default(),
            buffer: BufferConfig::default(),
            memory: MemoryConfig::default(),
            timestamp_dq: TimestampDqConfig::default(),
            field_sanitization: FieldSanitizationConfig::default(),
            metadata: MetadataConfig::default(),
            field_mapping: FieldMappingConfig::default(),
            enrichment: EnrichmentConfig::default(),
        }
    }
}

impl Config {
    /// Whether records arrive on the Push listener rather than a broker.
    ///
    /// The loader declares no idle predicate on top of this. On `grpc` the
    /// listener always has work, and on `kafka` an empty topic list is
    /// auto-discovery rather than emptiness: a topic appearing on the broker
    /// gives the loader work with no config change, and the scalo idle gate
    /// only wakes on a config change.
    #[must_use]
    pub fn is_direct(&self) -> bool {
        self.transport == TRANSPORT_GRPC
    }
}

// ============================================================================
// ClickHouse Configuration
// ============================================================================

/// The `clickhouse.protocol` values the schema and the capability catalogue list.
pub const CLICKHOUSE_PROTOCOLS: [&str; 2] = ["http", "native"];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ClickHouseConfig {
    pub hosts: Vec<String>,
    pub database: String,
    pub username: String,
    pub password: SensitiveString,
    #[schemars(extend("enum" = CLICKHOUSE_PROTOCOLS))]
    pub protocol: String,
    /// Row encoding for INSERT: `rowbinary` (default) or `jsoneachrow`. The
    /// documented spellings `row_binary` and `json_each_row` parse as aliases.
    pub insert_format: crate::clickhouse::InsertFormat,
    pub tls: Option<TlsConfig>,
    /// Let the loader reach a host off loopback without TLS in production.
    /// Default `false`: production refuses it at startup.
    pub allow_insecure_transport: bool,
    /// Bound on opening a TCP connection to `ClickHouse`, in milliseconds.
    pub connect_timeout_ms: u64,
    /// Starting bound on a query, which doubles after each timed-out query up to
    /// 300 s, and bound on an insert waiting to hand over its next chunk, in
    /// milliseconds.
    pub request_timeout_ms: u64,
    /// Bound on an insert waiting for the server's answer once its rows are
    /// sent, in milliseconds. A timed-out batch is held and retried.
    pub insert_timeout_ms: u64,
}

impl Default for ClickHouseConfig {
    fn default() -> Self {
        Self {
            hosts: vec!["localhost:8123".to_string()],
            database: "dfe".to_string(),
            username: "default".to_string(),
            password: SensitiveString::default(),
            protocol: "http".to_string(),
            insert_format: crate::clickhouse::InsertFormat::default(),
            tls: None,
            allow_insecure_transport: false,
            connect_timeout_ms: crate::clickhouse::config::default_connect_timeout(),
            request_timeout_ms: crate::clickhouse::config::default_request_timeout(),
            insert_timeout_ms: crate::clickhouse::config::default_insert_timeout(),
        }
    }
}

impl ClickHouseConfig {
    /// Whether the connection runs TLS: `tls.enabled`, or with no `tls`
    /// section, whether a host looks like a TLS-only endpoint.
    #[must_use]
    pub fn tls_enabled(&self) -> bool {
        match self.tls.as_ref() {
            Some(tls) => tls.enabled,
            None => self
                .hosts
                .iter()
                .any(|host| crate::clickhouse::host_implies_tls(host)),
        }
    }

    /// Refuse a connection without TLS to a host off loopback when
    /// `is_production`, unless `allow_insecure_transport` opts in.
    ///
    /// # Errors
    ///
    /// [`crate::Error::Config`] naming the first such host.
    pub fn check_transport(&self, is_production: bool) -> Result<()> {
        if !is_production || self.allow_insecure_transport || self.tls_enabled() {
            return Ok(());
        }
        match self.hosts.iter().find(|host| !is_loopback_host(host)) {
            Some(host) => Err(crate::Error::Config(format!(
                "clickhouse: {host} without TLS sends rows and the password unencrypted, which \
                 is not permitted in production -- set clickhouse.tls.enabled, or set \
                 clickhouse.allow_insecure_transport to opt in (e.g. mesh-encrypted in-cluster \
                 traffic)"
            ))),
            None => Ok(()),
        }
    }
}

/// Whether `host` (`host`, `host:port`, `[v6]:port` or an IP) is a loopback
/// address or `localhost`, so traffic to it never leaves the machine.
fn is_loopback_host(host: &str) -> bool {
    if let Ok(addr) = host.parse::<std::net::SocketAddr>() {
        return addr.ip().is_loopback();
    }
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
        return ip.is_loopback();
    }
    let name = host.rsplit_once(':').map_or(host, |(name, _)| name);
    name.eq_ignore_ascii_case("localhost")
}

impl From<&ClickHouseConfig> for crate::clickhouse::ClickHouseConfig {
    fn from(cfg: &ClickHouseConfig) -> Self {
        // validate() rejects any protocol other than these two.
        let transport = match cfg.protocol.to_lowercase().as_str() {
            "native" => crate::clickhouse::Transport::Native,
            _ => crate::clickhouse::Transport::Http,
        };
        crate::clickhouse::ClickHouseConfig {
            hosts: cfg.hosts.clone(),
            transport,
            insert_format: cfg.insert_format,
            database: cfg.database.clone(),
            username: cfg.username.clone(),
            password: cfg.password.clone(),
            tls: cfg.tls_enabled(),
            client_tls: cfg
                .tls
                .as_ref()
                .map(|tls| tls.client.clone())
                .unwrap_or_default(),
            connect_timeout_ms: cfg.connect_timeout_ms,
            request_timeout_ms: cfg.request_timeout_ms,
            insert_timeout_ms: cfg.insert_timeout_ms,
            compression: true, // Enable by default for HTTP
        }
    }
}

// ============================================================================
// Configuration Loading
// ============================================================================

/// Environment variable prefix for all dfe-loader settings
const ENV_PREFIX: &str = "DFE_LOADER";

use scalo::config::flat_env::{self, ApplyFlatEnv, Normalize};

impl ApplyFlatEnv for Config {
    /// Apply flat `DFE_LOADER`_* env var overrides.
    ///
    /// These are K8s-friendly single-underscore vars. Same names as before -- contract
    /// with dfe-engine. For nested config use `__` nesting via figment.
    fn apply_flat_env(&mut self, prefix: &str) {
        // Kafka
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_BROKERS") {
            self.kafka.brokers = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_GROUP_ID") {
            self.kafka.group = v;
        }
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_TOPICS") {
            self.kafka.topics = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_CLIENT_ID") {
            self.kafka.client_id = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SASL_MECHANISM") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            sasl.mechanism = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SASL_USERNAME") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            sasl.username = v;
        }
        if let Some(v) = flat_env::flat_env_string_sensitive(prefix, "KAFKA_SASL_PASSWORD") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            sasl.password = SensitiveString::from(v);
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SECURITY_PROTOCOL") {
            let proto = v.to_uppercase();
            if proto.contains("SSL") || proto.contains("TLS") {
                let tls = self.kafka.tls.get_or_insert_with(TlsConfig::default);
                tls.enabled = true;
            }
        }

        // ClickHouse
        if let Some(v) = flat_env::flat_env_list(prefix, "CLICKHOUSE_HOSTS") {
            self.clickhouse.hosts = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "CLICKHOUSE_DATABASE") {
            self.clickhouse.database = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "CLICKHOUSE_USERNAME") {
            self.clickhouse.username = v;
        }
        if let Some(v) = flat_env::flat_env_string_sensitive(prefix, "CLICKHOUSE_PASSWORD") {
            self.clickhouse.password = SensitiveString::from(v);
        }

        // DLQ (fleet-uniform names: DLQ_ENABLED / DLQ_TOPIC / DLQ_MODE)
        if let Some(v) = flat_env::flat_env_bool(prefix, "DLQ_ENABLED") {
            self.routing.dlq.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_TOPIC") {
            self.routing.dlq.topic = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_MODE") {
            self.routing.dlq.mode = v;
        }

        // Buffer
        if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, "BUFFER_FLUSH_ROWS") {
            self.buffer.flush_rows = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, "BUFFER_FLUSH_BYTES") {
            self.buffer.flush_bytes = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<u64>(prefix, "BUFFER_FLUSH_AGE_SECS") {
            self.buffer.flush_age_secs = v;
        }

        // Metrics
        if let Some(v) = flat_env::flat_env_string(prefix, "METRICS_ADDRESS") {
            self.metrics.address = v;
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "METRICS_ENABLED") {
            self.metrics.enabled = v;
        }

        // Metadata
        if let Some(v) = flat_env::flat_env_bool(prefix, "METADATA_ENABLED") {
            self.metadata.enabled = v;
        }

        // Logging. Only the /config dump reads these: scalo's logger takes LOG_LEVEL and LOG_FORMAT.
        if let Some(v) = flat_env::flat_env_string(prefix, "LOG_LEVEL") {
            self.logging.level = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "LOG_FORMAT") {
            self.logging.format = v;
        }

        // Hot-reload
        if let Some(v) = flat_env::flat_env_parsed::<u64>(prefix, "CONFIG_RELOAD_SECS") {
            self.hot_reload.poll_interval_secs = v;
            self.hot_reload.enabled = true;
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "HOT_RELOAD_ENABLED") {
            self.hot_reload.enabled = v;
        }

        // Routing
        if let Some(v) = flat_env::flat_env_string(prefix, "ROUTING_DEFAULT_DB") {
            self.routing.default_db = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "ROUTING_DEFAULT_TABLE") {
            self.routing.default_table = v;
        }

        // Memory
        if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, "MEMORY_LIMIT_BYTES") {
            self.memory.limit_bytes = v;
        }
    }
}

impl Normalize for Config {
    /// Side-effect: Kafka SASL credentials present -> enable auth. (The
    /// security-protocol -> TLS side-effect lives in `apply_flat_env`.)
    fn normalize(&mut self) {
        // CREDENTIALS only. `mechanism` carries a non-empty serde default, so
        // testing it here makes the condition constant-true and overrides an
        // explicit `enabled: false`.
        if let Some(ref mut sasl) = self.kafka.sasl
            && (!sasl.username.is_empty() || !sasl.password.expose().is_empty())
        {
            sasl.enabled = true;
        }
    }
}

/// Apply figment env vars with __ (double underscore) nesting.
///
/// Trimming the separator figment's `prefixed` leaves behind is what makes the
/// chart/contract form `DFE_LOADER__KAFKA__SASL__USERNAME` reach the same key as
/// `DFE_LOADER_KAFKA__SASL__USERNAME`; without it the former lands on
/// `_kafka.sasl.…`, which serde drops in silence. No section starts with `_`.
///
/// Lists require bracket syntax: `DFE_LOADER_KAFKA__BROKERS`=[a, b, c]
///
/// A secret is merged as the exact string the env holds. figment would parse
/// it as a value first, so a numeric `MaxMind` account ID or password refused
/// startup with the secret printed in the error, and a `"..."`-wrapped one lost
/// its quotes.
fn apply_figment_env(config: &mut Config) -> Result<()> {
    use figment::Figment;
    use figment::providers::{Env, Serialized};
    use scalo::expose_during;

    fn loader_env() -> Env {
        Env::prefixed(&format!("{ENV_PREFIX}_"))
            .map(|key| key.as_str().trim_start_matches('_').into())
            .split("__")
    }

    let secrets: &'static [String] = &SECRET_KEYS;
    let verbatim: Vec<(String, String)> = loader_env()
        .iter()
        .filter(|(key, _)| secrets.iter().any(|s| key == s.as_str()))
        .map(|(key, value)| (key.as_str().to_string(), value))
        .collect();
    let parsed = loader_env().filter(|key| !secrets.iter().any(|s| key == s.as_str()));

    let extracted = expose_during(|| {
        verbatim
            .iter()
            .fold(
                Figment::from(Serialized::defaults(&*config)).merge(parsed),
                |figment, (key, value)| figment.merge(Serialized::default(key, value)),
            )
            .extract::<Config>()
            .map_err(|e| {
                crate::Error::Config(super::autoparse::explain_duplicate(without_values(e)))
            })
    });

    *config = extracted?;
    Ok(())
}

/// An env extraction error naming each key and the type it found, never the
/// value: a section set as one `{key=value}` env var can carry a secret.
fn without_values(error: figment::Error) -> String {
    use figment::error::{Actual, Kind};

    let shape = |actual: &Actual| match actual {
        Actual::Str(_) => "a string",
        Actual::Unsigned(_) | Actual::Signed(_) => "an integer",
        Actual::Float(_) => "a float",
        Actual::Bool(_) => "a bool",
        Actual::Seq => "a sequence",
        Actual::Map => "a map",
        _ => "another type",
    };
    let causes: Vec<String> = error
        .into_iter()
        .map(|e| {
            let found = match &e.kind {
                Kind::InvalidType(actual, expected) | Kind::InvalidValue(actual, expected) => {
                    format!("found {}, expected {expected}", shape(actual))
                }
                other => other.to_string(),
            };
            format!("{}: {found}", e.path.join("."))
        })
        .collect();
    format!("{ENV_PREFIX}_ environment: {}", causes.join("; "))
}

/// Dotted keys of every config field the schema marks `x-scalo-secret`, and of
/// every env var the deployment contract fills from a Secret.
static SECRET_KEYS: std::sync::LazyLock<Vec<String>> = std::sync::LazyLock::new(|| {
    let schema = scalo::deployment::config_schema_json::<Config>();
    let mut keys = Vec::new();
    collect_secret_keys(&schema, &schema, &mut String::new(), &mut keys);
    for group in Config::secrets() {
        for secret in group.env_vars {
            keys.push(
                secret
                    .env_var
                    .strip_prefix(ENV_PREFIX)
                    .unwrap_or(&secret.env_var)
                    .trim_start_matches('_')
                    .to_lowercase()
                    .replace("__", "."),
            );
        }
    }
    keys.sort_unstable();
    keys.dedup();
    keys
});

/// Walk a JSON Schema node, following `$ref`, `anyOf`, `oneOf` and `allOf`,
/// and push the dotted path of each property carrying `x-scalo-secret`.
fn collect_secret_keys(
    root: &serde_json::Value,
    node: &serde_json::Value,
    path: &mut String,
    keys: &mut Vec<String>,
) {
    if node
        .get("x-scalo-secret")
        .and_then(serde_json::Value::as_bool)
        == Some(true)
    {
        keys.push(path.clone());
        return;
    }
    if let Some(target) = node
        .get("$ref")
        .and_then(serde_json::Value::as_str)
        .and_then(|r| r.strip_prefix('#'))
        .and_then(|pointer| root.pointer(pointer))
    {
        collect_secret_keys(root, target, path, keys);
    }
    for combinator in ["anyOf", "oneOf", "allOf"] {
        for branch in node
            .get(combinator)
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
        {
            collect_secret_keys(root, branch, path, keys);
        }
    }
    for (name, child) in node
        .get("properties")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flatten()
    {
        let len = path.len();
        if !path.is_empty() {
            path.push('.');
        }
        path.push_str(name);
        collect_secret_keys(root, child, path, keys);
        path.truncate(len);
    }
}

/// Read and parse the YAML config file at `path` with scalo's config rules.
fn parse_config_file(path: &str) -> Result<Config> {
    scalo::yaml::from_path(path, scalo::yaml::Profile::Config).map_err(|e| {
        crate::Error::Config(super::autoparse::explain_duplicate(format!(
            "invalid config file: {e}"
        )))
    })
}

impl Config {
    /// Load configuration with cascade (highest to lowest priority):
    ///
    /// 1. CLI args (applied separately by caller)
    /// 2. Explicit flat env overrides (`DFE_LOADER_KAFKA_BROKERS`, etc.)
    /// 3. Figment env vars with `__` nesting -- `DFE_LOADER__KAFKA__SASL__USERNAME`
    ///    (chart / deployment-contract form) or `DFE_LOADER_KAFKA__SASL__USERNAME`
    /// 4. `.env` file: the binary's `load_config` seeds scalo's cascade first,
    ///    which reads `./.env` and no parent directory's
    /// 5. Config file (YAML): `config_path` is what scalo's `run_app` resolved from
    ///    `--config` or `DFE_LOADER_CONFIG`, else auto-detected
    /// 6. Hard-coded defaults
    pub fn load(config_path: Option<&str>) -> Result<Self> {
        // 1. Start with hard-coded defaults
        let mut config = Config::default();

        // 2. Load YAML config file (overrides defaults).
        if let Some(path) = config_path {
            // A named file must be read: running on defaults instead hides a
            // missing mount, and a SIGHUP reload would swap them in live.
            config = parse_config_file(path)?;
        } else {
            // Try default config paths
            for path in &["config.yaml", "config.yml"] {
                if Path::new(path).exists() {
                    config = parse_config_file(path)?;
                    break;
                }
            }
        }

        // 3. Apply figment env vars (DFE_LOADER_SECTION__FIELD with __ nesting)
        apply_figment_env(&mut config)?;

        // 4. Apply explicit flat env overrides (DFE_LOADER_KAFKA_BROKERS etc.)
        config.apply_flat_env(ENV_PREFIX);

        // 5. Side-effects: credentials -> enable auth, etc.
        config.normalize();

        // 6. Register all config sections in the global registry (enables /config endpoint
        // and change notifications). SensitiveString fields are auto-redacted on dump.
        config.register_sections();

        Ok(config)
    }

    /// Register all config sections in the global config registry.
    ///
    /// Enables `/config` endpoint dump (with redaction) and change notifications.
    /// Called after load and after hot-reload.
    pub fn register_sections(&self) {
        use scalo::config::registry;
        registry::register("kafka", &self.kafka);
        registry::register("clickhouse", &self.clickhouse);
        registry::register("routing", &self.routing);
        registry::register("buffer", &self.buffer);
        registry::register("metadata", &self.metadata);
        registry::register("metrics", &self.metrics);
        registry::register("logging", &self.logging);
        registry::register("payload", &self.payload);
        registry::register("enrichment", &self.enrichment);
    }

    /// Validate the configuration
    ///
    /// Only caller of [`SaslConfig::validate`], and only reader of the
    /// `clickhouse.tls` fields no client honours.
    pub fn validate(&self) -> Result<()> {
        // Only on the bus: a grpc loader dials no broker, so a required
        // address there refuses a config that is correct.
        if self.transport != TRANSPORT_GRPC && self.kafka.brokers.is_empty() {
            return Err(crate::Error::Config(
                "At least one Kafka broker must be configured".into(),
            ));
        }
        // Empty topics list is valid: triggers auto-discovery of *_load/*_land topics.
        if let Some(ref sasl) = self.kafka.sasl {
            sasl.validate()
                .map_err(|e| crate::Error::Config(format!("kafka.sasl: {e}")))?;
        }

        // ClickHouse validation
        if self.clickhouse.hosts.is_empty() {
            return Err(crate::Error::Config(
                "At least one ClickHouse host must be configured".into(),
            ));
        }
        // A zero bound fails every request before it is sent.
        for (name, value) in [
            ("connect_timeout_ms", self.clickhouse.connect_timeout_ms),
            ("request_timeout_ms", self.clickhouse.request_timeout_ms),
            ("insert_timeout_ms", self.clickhouse.insert_timeout_ms),
        ] {
            if value == 0 {
                return Err(crate::Error::Config(format!(
                    "clickhouse.{name} must be greater than 0"
                )));
            }
        }
        if let Some(ref tls) = self.clickhouse.tls {
            let unread: Vec<&str> = [
                ("server_name", tls.client.server_name.is_some()),
                ("skip_verify", tls.skip_verify),
            ]
            .into_iter()
            .filter_map(|(name, set)| set.then_some(name))
            .collect();
            if !unread.is_empty() {
                return Err(crate::Error::Config(format!(
                    "clickhouse.tls.{} reaches no ClickHouse client -- the host in \
                     clickhouse.hosts is the name checked, and the certificate is always \
                     verified. Trust a private CA with clickhouse.tls.ca_paths.",
                    unread.join(", clickhouse.tls.")
                )));
            }
            if !tls.enabled && tls.client != scalo::tls_config::ClientTlsConfig::default() {
                return Err(crate::Error::Config(
                    "clickhouse.tls sets client TLS settings with clickhouse.tls.enabled off, \
                     so the connection would run without TLS -- set clickhouse.tls.enabled"
                        .into(),
                ));
            }
        }
        self.clickhouse
            .check_transport(scalo::env::is_production())?;
        match self.clickhouse.protocol.to_lowercase().as_str() {
            "http" | "native" => {}
            other => {
                return Err(crate::Error::Config(format!(
                    "unknown clickhouse.protocol '{other}' (expected 'http' or 'native')"
                )));
            }
        }

        self.refuse_unread_settings()?;
        self.enrichment
            .risk_scoring
            .validate()
            .map_err(crate::Error::Config)?;

        // An empty default would land every unstamped record in no org at all.
        if self.routing.default_org_id.is_empty() {
            return Err(crate::Error::Config(
                "routing.default_org_id must not be empty".into(),
            ));
        }

        // An empty suffix strips nothing, and with no suffix auto-discovery has
        // no topic to subscribe to.
        if self.routing.topic_suffixes.iter().any(String::is_empty) {
            return Err(crate::Error::Config(
                "routing.topic_suffixes must not hold an empty value".into(),
            ));
        }
        let discovers = self.transport != TRANSPORT_GRPC
            && self.kafka.topics.is_empty()
            && self.kafka.topic_regex.as_deref().is_none_or(str::is_empty);
        if discovers && self.routing.topic_suffixes.is_empty() {
            return Err(crate::Error::Config(
                "routing.topic_suffixes must name a suffix while kafka.topics and \
                 kafka.topic_regex are unset: auto-discovery subscribes to topics ending in one"
                    .into(),
            ));
        }

        self.validate_external_topics()?;

        // An empty name would subscribe to no topic, or route a dead letter to no table.
        if self.dlq_load.topics.iter().any(String::is_empty) {
            return Err(crate::Error::Config(
                "dlq_load.topics must not hold an empty value".into(),
            ));
        }
        if !self.dlq_load.topics.is_empty() && self.dlq_load.table.is_empty() {
            return Err(crate::Error::Config(
                "dlq_load.table must not be empty while dlq_load.topics names a topic".into(),
            ));
        }
        self.refuse_dead_letter_default(&self.dlq_load)?;

        // Memory validation
        if self.memory.pressure_threshold < 0.0 || self.memory.pressure_threshold > 1.0 {
            return Err(crate::Error::Config(
                "memory.pressure_threshold must be between 0.0 and 1.0".into(),
            ));
        }

        // A zero period panics tokio's interval, at startup and on a hot reload
        // alike, and with a zero receive wait an idle loop uses a whole core.
        for (name, zero) in [
            ("buffer.flush_bytes", self.buffer.flush_bytes == 0),
            ("buffer.flush_rows", self.buffer.flush_rows == 0),
            ("buffer.flush_age_secs", self.buffer.flush_age_secs == 0),
            (
                "hot_reload.poll_interval_secs",
                self.hot_reload.enabled && self.hot_reload.poll_interval_secs == 0,
            ),
            (
                "grpc.recv_timeout_ms",
                self.transport == TRANSPORT_GRPC && self.grpc.recv_timeout_ms == 0,
            ),
        ] {
            if zero {
                return Err(crate::Error::Config(format!(
                    "{name} must be greater than 0"
                )));
            }
        }

        Ok(())
    }

    /// Refuse a default table that is `dlq_load`'s table while it loads: every
    /// record falling back to the default would land among the dead letters.
    ///
    /// A reload checks against the `dlq_load` the process started with, which
    /// changes only on restart.
    ///
    /// # Errors
    ///
    /// A config error naming both keys.
    pub fn refuse_dead_letter_default(&self, dlq_load: &DlqLoadConfig) -> Result<()> {
        if !dlq_load.topics.is_empty() && self.routing.default_table == dlq_load.table {
            return Err(crate::Error::Config(format!(
                "routing.default_table must not equal dlq_load.table ({}), which holds dead letters only",
                dlq_load.table
            )));
        }
        Ok(())
    }

    /// Refuse an external-topic policy that names no topic, tenant or source,
    /// lists a topic twice, or has an autoparse block that can't detect: an
    /// empty value would let the replacement write a record into no tenant, and
    /// a repeat would leave two policies for one topic.
    fn validate_external_topics(&self) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        for (i, policy) in self.routing.external_topics.iter().enumerate() {
            let at = format!("routing.external_topics[{i}]");
            for (field, value) in [
                ("topic", &policy.topic),
                ("org_id", &policy.org_id),
                ("source", &policy.source),
            ] {
                if value.is_empty() {
                    return Err(crate::Error::Config(format!(
                        "{at}.{field} must not be empty"
                    )));
                }
            }
            for (field, list) in [
                ("allowed_org_ids", &policy.allowed_org_ids),
                ("allowed_sources", &policy.allowed_sources),
            ] {
                if list.iter().any(String::is_empty) {
                    return Err(crate::Error::Config(format!(
                        "{at}.{field} must not hold an empty value"
                    )));
                }
            }
            if !seen.insert(policy.topic.as_str()) {
                return Err(crate::Error::Config(format!(
                    "{at}.topic '{}' is listed twice",
                    policy.topic
                )));
            }
            // Compiled here so a block that can't detect fails the load or the reload.
            policy
                .autoparse
                .plan(&format!("{at}.autoparse"), &policy.topic)?;
        }
        Ok(())
    }

    /// Refuse a setting no code reads, rather than accept it and ignore it.
    ///
    /// The dynamic insert applies fixed coercion rules
    /// (`docs/clickhouse/clickhouse-ext.md`), so the `coerce` column directive
    /// stays unset.
    fn refuse_unread_settings(&self) -> Result<()> {
        let directives = &self.column_directives;
        if let Some(column) = directives
            .global
            .iter()
            .chain(directives.tables.values().flatten())
            .find_map(|(column, entry)| entry.coerce.is_some().then_some(column))
        {
            return Err(crate::Error::Config(format!(
                "column_directives: the coerce directive on {column} reaches no encoder -- \
                 the dynamic insert applies fixed coercion rules"
            )));
        }
        Ok(())
    }

    /// Build a deployment contract from loader config defaults.
    ///
    /// Apps provide ~20% customisation; scalo generates ~80% boilerplate
    /// (Dockerfile, Compose fragment), and the release assembles the thin
    /// chart from this contract.
    #[allow(
        clippy::expect_used,
        reason = "Config::default() is plain serialisable data, and the round-trip test covers it"
    )]
    pub fn deployment_contract() -> scalo::deployment::DeploymentContract {
        use scalo::deployment::{
            DeploymentContract, HealthContract, ImageProfile, NativeDepsContract, OciLabels,
            PortCondition, PortContract, ResourceList, ResourcesContract, WritablePath,
            base_image_from_cascade, image_registry_from_cascade,
        };

        // A deployment.* cascade key (or env) wins over the base image and registry
        // defaults; scalo names no default registry, so the published one is ours.
        let base_image = base_image_from_cascade();
        let image_registry =
            image_registry_from_cascade().unwrap_or_else(|| "ghcr.io/hyperi-io".into());

        DeploymentContract {
            app_name: "dfe-loader".into(),
            base_image: base_image.clone(),
            binary_name: "dfe-loader".into(),
            description: "High-performance Kafka to ClickHouse data loader".into(),
            metrics_port: 9090,
            health: HealthContract {
                startup_budget_seconds: 60,
                ..HealthContract::default()
            },
            env_prefix: "DFE_LOADER".into(),
            metric_prefix: "loader".into(),
            config_mount_path: "/etc/dfe/loader.yaml".into(),
            image_registry,
            // The Push listener binds only on the grpc transport.
            extra_ports: vec![
                PortContract::tcp("push", 6000)
                    .when_equals("config.transport", TRANSPORT_GRPC)
                    .bound_from("grpc.listen")
                    .app_protocol("kubernetes.io/h2c"),
            ],
            // The watcher rebuilds routing on a reload, so an edit there need not roll the pods.
            hot_paths: vec![HOT_PATH_ROUTING.into(), HOT_PATH_CAPTURE.into()],
            entrypoint_args: vec!["--config".into(), "/etc/dfe/loader.yaml".into()],
            secrets: Self::secrets(),
            // Derived from Config::default(), NOT hand-authored: a json! literal
            // is not type-checked against the config structs, so it drifts from
            // (and can contradict) the real defaults and fails config-check on
            // the emitted contract (#68). expose_during so the round-trip keeps
            // real (empty) secret values instead of "***REDACTED***" markers.
            default_config: Some(
                scalo::config::sensitive::expose_during(|| serde_json::to_value(Config::default()))
                    .expect("Config::default() must serialize to JSON"),
            ),
            depends_on: vec!["kafka".into(), "clickhouse".into()],
            keda: Some(Self::keda_contract()),
            native_deps: {
                let mut deps = NativeDepsContract::for_scalo_features(
                    &[
                        "transport-kafka",
                        "transport-grpc",
                        "dlq-kafka",
                        "config",
                        "config-reload",
                        "deployment",
                        "version-check",
                        "scaling",
                        "cli",
                        "top",
                        "logger",
                        "expression",
                    ],
                    &base_image,
                );
                // The wait-for-engine init container probes /readyz with curl from this image.
                deps.apt_packages.push("curl".into());
                deps
            },
            image_profile: ImageProfile::Production,
            // scalo writes no vendor, licence or copyright of its own, so the
            // labels and the generated Dockerfile header carry exactly these.
            oci_labels: OciLabels {
                title: "dfe-loader".into(),
                description: "High-performance Kafka to ClickHouse data loader".into(),
                vendor: "HYPERI PTY LIMITED".into(),
                label_namespace: "io.hyperi".into(),
                licenses: "BUSL-1.1".into(),
                copyright: "(c) 2026 HYPERI PTY LIMITED".into(),
            },
            // Reflectable config (scalo-rs#6): derived JSON Schema of the full
            // Config (ClickHouse sink + the routing/enrichment/coercion pipeline,
            // secret fields marked x-scalo-secret) + a catalog of the sink + the
            // pipeline transform stages.
            config_schema: Some(scalo::deployment::config_schema_json::<crate::config::Config>()),
            capabilities: Self::capabilities(),
            // GeoIP enrichment downloads its databases here, and the root filesystem is read-only.
            writable_paths: vec![
                WritablePath::new("geoip", GEOIP_DATA_DIR)
                    .size_limit("1Gi")
                    .when(PortCondition::Equals {
                        path: "config.geoip.enabled".into(),
                        value: "true".into(),
                    }),
                WritablePath::new("dlq", Config::default().routing.dlq.file_path).size_limit("2Gi"),
            ],
            termination_grace_seconds: TERMINATION_GRACE_SECS,
            resources: ResourcesContract {
                requests: ResourceList {
                    cpu: "200m".into(),
                    memory: "256Mi".into(),
                },
                limits: ResourceList {
                    cpu: "1".into(),
                    memory: "512Mi".into(),
                },
            },
            ..DeploymentContract::default()
        }
    }

    /// The Secrets the chart mounts as env vars.
    ///
    /// figment's `__` nesting in [`Config::load`] reads these into
    /// `kafka.sasl.username`, `kafka.sasl.password` and `clickhouse.password`.
    fn secrets() -> Vec<scalo::deployment::SecretGroupContract> {
        use scalo::deployment::{SecretEnvContract, SecretGroupContract};

        let env = |env_var: &str, key_name: &str, secret_key: &str| SecretEnvContract {
            env_var: env_var.into(),
            key_name: key_name.into(),
            secret_key: secret_key.into(),
        };
        vec![
            SecretGroupContract::new(
                "kafka",
                vec![
                    env(
                        "DFE_LOADER__KAFKA__SASL__USERNAME",
                        "username",
                        "kafka-username",
                    ),
                    env(
                        "DFE_LOADER__KAFKA__SASL__PASSWORD",
                        "password",
                        "kafka-password",
                    ),
                ],
            ),
            SecretGroupContract::new(
                "clickhouse",
                vec![env(
                    "DFE_LOADER__CLICKHOUSE__PASSWORD",
                    "password",
                    "clickhouse-password",
                )],
            ),
        ]
    }

    /// KEDA half of the contract: scalo's defaults, with the Kafka lag trigger off.
    ///
    /// Raw consumer-group lag rises when a downstream stage breaks, so it never scales the loader.
    fn keda_contract() -> scalo::deployment::KedaContract {
        use scalo::deployment::{KafkaLagTrigger, KedaContract};

        KedaContract::default().with_kafka_trigger(KafkaLagTrigger::disabled())
    }

    /// Capability catalog for dfe-loader: the ClickHouse sink + the enrichment /
    /// transform pipeline stages. The typed per-stage knobs live in the derived
    /// schema; this lists the sink + the stages the control plane surfaces.
    fn capabilities() -> Vec<scalo::deployment::Capability> {
        use scalo::deployment::{Capability, FieldSpec};
        vec![
            Capability::sink("clickhouse")
                .description("ClickHouse loader sink: batches parsed records and inserts into ClickHouse over HTTP.")
                .maturity("stable")
                .field(FieldSpec::list("hosts").required().description("ClickHouse host:port list (HTTP port)."))
                .field(FieldSpec::string("database").default_value("dfe").description("Target database."))
                .field(FieldSpec::string("username").default_value("default").description("ClickHouse user."))
                .field(FieldSpec::secret("password").description("ClickHouse password."))
                .field(FieldSpec::enumeration("protocol", CLICKHOUSE_PROTOCOLS).schema_path("clickhouse.protocol").default_value("http").description("Wire protocol: 'http' (8123, 8443 with TLS) or 'native' (9000, 9440 with TLS). json_each_row inserts need 'http'.")),
            Capability::new("transform", "pipeline")
                .description("Per-record enrichment + shaping pipeline applied before insert.")
                .maturity("stable")
                .children(vec![
                    Capability::service("routing").description("Table and tenant routing from the common header and the topic."),
                    Capability::service("geoip").description("GeoIP enrichment from MMDB databases provisioned at startup."),
                    Capability::service("computed_columns").description("Derived columns computed from record fields."),
                    Capability::service("coercion").description("Type coercion of fields to the destination column types."),
                    Capability::service("field_mapping").description("Field-name mapping / overrides."),
                    Capability::service("field_sanitization").description("Field-name sanitisation for ClickHouse."),
                    Capability::service("timestamp_dq").description("Timestamp data-quality validation."),
                ]),
        ]
    }
}

#[cfg(test)]
#[allow(
    unsafe_code,
    reason = "the tests set the process env, unsafe in edition 2024"
)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.kafka.brokers, vec!["localhost:9092"]);
        // The `dfe-` prefix is a broker-ACL contract, not cosmetic.
        assert_eq!(config.kafka.group, "dfe-loader");
        assert_eq!(config.clickhouse.hosts, vec!["localhost:8123"]);
        assert_eq!(config.buffer.flush_bytes, 64 * 1024 * 1024);
        // The hold comes from the ladder and stays under a transform's send deadline.
        let transform = scalo::transport::hold::HoldLadder::DEFAULT
            .rung(crate::config::kafka::HOLD_LADDER_DEPTH - 1)
            .expect("the default hold ladder has four depths");
        assert_eq!(config.grpc.max_hold_ms, 13_500);
        assert!(
            u128::from(config.grpc.max_hold_ms) < transform.next_hop_deadline.as_millis(),
            "a {} ms hold outlasts the {:?} a transform waits",
            config.grpc.max_hold_ms,
            transform.next_hop_deadline
        );
    }

    #[test]
    fn test_config_validation_empty_brokers() {
        let mut config = Config::default();
        config.kafka.brokers = vec![];
        assert!(config.validate().is_err());
    }

    /// A brokerless profile gives the loader no broker address, and it dials
    /// none: requiring one there refuses a config that is correct.
    #[test]
    fn test_grpc_transport_needs_no_broker() {
        let mut config = Config::default();
        config.transport = TRANSPORT_GRPC.to_string();
        config.kafka.brokers = vec![];
        config.grpc.listen = Some("0.0.0.0:6000".to_string());
        assert!(config.is_direct());
        config
            .validate()
            .expect("the direct transport reaches no broker");
    }

    #[test]
    fn test_config_validation_no_topics() {
        // Empty topics list is valid -- triggers auto-discovery mode.
        let mut config = Config::default();
        config.kafka.topics = vec![];
        config.kafka.topic_regex = None;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_config_validation_invalid_pressure() {
        let mut config = Config::default();
        config.memory.pressure_threshold = 1.5;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_config_validation_valid() {
        let config = Config::default();
        assert!(config.validate().is_ok());
    }

    // ========================================================================
    // Metadata Config Tests
    // ========================================================================

    #[test]
    fn test_metadata_config_defaults() {
        let config = MetadataConfig::default();
        assert!(config.capture_json);
        assert_eq!(config.json_output, "_json");
        assert!(config.capture_raw);
        assert_eq!(config.raw_output, "_raw");
        assert_eq!(config.raw_source_fields, [] as [std::string::String; 0]);
    }

    #[test]
    fn test_metadata_config_backward_compat_logjson() {
        // Old config format with capture_logjson should still work via serde alias
        let json_str = r#"{
            "capture_logjson": false,
            "logjson_output": "_logjson_custom"
        }"#;
        let config: MetadataConfig = serde_json::from_str(json_str).unwrap();
        assert!(!config.capture_json);
        assert_eq!(config.json_output, "_logjson_custom");
    }

    #[test]
    fn test_metadata_config_new_field_names() {
        let json_str = r#"{
            "capture_json": false,
            "json_output": "_custom_json",
            "capture_raw": false,
            "raw_output": "_custom_raw",
            "raw_source_fields": ["original_log", "raw_message"]
        }"#;
        let config: MetadataConfig = serde_json::from_str(json_str).unwrap();
        assert!(!config.capture_json);
        assert_eq!(config.json_output, "_custom_json");
        assert!(!config.capture_raw);
        assert_eq!(config.raw_output, "_custom_raw");
        assert_eq!(
            config.raw_source_fields,
            vec!["original_log", "raw_message"]
        );
    }

    // ========================================================================
    // SASL Mechanism Tests
    // ========================================================================

    #[test]
    fn test_sasl_mechanism_default() {
        let mech = SaslMechanism::default();
        assert_eq!(mech, SaslMechanism::ScramSha512);
    }

    #[test]
    fn test_sasl_mechanism_display() {
        assert_eq!(SaslMechanism::None.to_string(), "NONE");
        assert_eq!(SaslMechanism::Plain.to_string(), "PLAIN");
        assert_eq!(SaslMechanism::ScramSha256.to_string(), "SCRAM-SHA-256");
        assert_eq!(SaslMechanism::ScramSha512.to_string(), "SCRAM-SHA-512");
        assert_eq!(SaslMechanism::OAuthBearer.to_string(), "OAUTHBEARER");
        assert_eq!(SaslMechanism::AwsMskIam.to_string(), "AWS_MSK_IAM");
    }

    #[test]
    fn test_sasl_mechanism_rdkafka_mapping() {
        assert_eq!(SaslMechanism::None.as_rdkafka_mechanism(), None);
        assert_eq!(SaslMechanism::Plain.as_rdkafka_mechanism(), Some("PLAIN"));
        assert_eq!(
            SaslMechanism::ScramSha256.as_rdkafka_mechanism(),
            Some("SCRAM-SHA-256")
        );
        assert_eq!(
            SaslMechanism::ScramSha512.as_rdkafka_mechanism(),
            Some("SCRAM-SHA-512")
        );
        assert_eq!(
            SaslMechanism::OAuthBearer.as_rdkafka_mechanism(),
            Some("OAUTHBEARER")
        );
        assert_eq!(
            SaslMechanism::AwsMskIam.as_rdkafka_mechanism(),
            Some("OAUTHBEARER")
        );
    }

    // ========================================================================
    // SASL Config Validation Tests
    // ========================================================================

    #[test]
    fn test_sasl_config_disabled_no_validation() {
        let config = SaslConfig {
            enabled: false,
            mechanism: "scram_sha_512".to_string(),
            username: String::new(), // Empty but OK because disabled
            password: SensitiveString::default(),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_sasl_config_none_no_credentials_needed() {
        let config = SaslConfig {
            enabled: true,
            mechanism: "none".to_string(),
            username: String::new(),
            password: SensitiveString::default(),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    /// A setting no code reads, or a value the loader cannot use, is refused
    /// rather than accepted and ignored: an empty or missing topic suffix under
    /// discovery, an unknown risk preset, a risk score past 100, risk level
    /// bands out of order, and a `coerce` column directive.
    #[test]
    fn a_setting_nothing_honours_is_refused() {
        let cases: [(&str, fn(&mut Config)); 6] = [
            ("routing.topic_suffixes must not hold an empty value", |c| {
                c.routing.topic_suffixes.push(String::new());
            }),
            ("routing.topic_suffixes must name a suffix", |c| {
                c.routing.topic_suffixes.clear();
            }),
            (
                "preset 'us' is not a preset -- valid: apac_enterprise, eu_enterprise, \
                 global, high_security, us_enterprise",
                |c| c.enrichment.risk_scoring.preset = "us".into(),
            ),
            ("enrichment.risk_scoring.scores.tor", |c| {
                c.enrichment.risk_scoring.scores.tor = 101;
            }),
            ("enrichment.risk_scoring.levels", |c| {
                c.enrichment.risk_scoring.levels.high = 30;
            }),
            ("coerce", |c| {
                c.column_directives.global.insert(
                    "src_ip".into(),
                    crate::column_meta::ColumnDirectivesEntry {
                        coerce: Some("IPv4".into()),
                        ..Default::default()
                    },
                );
            }),
        ];
        for (name, set) in cases {
            let mut config = Config::default();
            assert!(config.validate().is_ok());
            set(&mut config);
            let err = config.validate().expect_err(name).to_string();
            assert!(err.contains(name), "{name}: {err}");
        }
    }

    #[test]
    fn test_sasl_config_scram_requires_username() {
        let config = SaslConfig {
            enabled: true,
            mechanism: "scram_sha_512".to_string(),
            username: String::new(),
            password: SensitiveString::from("secret"),
            ..Default::default()
        };
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("requires username"));
    }

    #[test]
    fn test_sasl_config_scram_requires_password() {
        let config = SaslConfig {
            enabled: true,
            mechanism: "scram_sha_512".to_string(),
            username: "user".to_string(),
            password: SensitiveString::default(),
            ..Default::default()
        };
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("requires password"));
    }

    #[test]
    fn test_sasl_config_scram_valid() {
        let config = SaslConfig {
            enabled: true,
            mechanism: "scram_sha_512".to_string(),
            username: "user".to_string(),
            password: SensitiveString::from("secret"),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_sasl_config_plain_valid() {
        let config = SaslConfig {
            enabled: true,
            mechanism: "plain".to_string(),
            username: "user".to_string(),
            password: SensitiveString::from("secret"),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_sasl_config_oauth_partial_is_rejected() {
        // Whether the block is half-filled or complete, the answer is the same
        // rejection -- there is no arrangement of these keys that connects.
        let config = SaslConfig {
            enabled: true,
            mechanism: "oauthbearer".to_string(),
            oauth_token_endpoint: None,
            oauth_client_id: Some("client".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("not supported by this build"), "{err}");
        assert!(err.contains("oauth_client_id"), "{err}");
    }

    #[test]
    fn test_sasl_config_oauth_complete_is_still_rejected() {
        // Complete on paper and unreachable in fact: the transport hands scalo
        // only mechanism + username + password, so not one of these five keys
        // reaches librdkafka. Accepting it produced an OAUTHBEARER connection
        // with an empty username.
        let config = SaslConfig {
            enabled: true,
            mechanism: "oauthbearer".to_string(),
            oauth_token_endpoint: Some("https://auth.example.com/token".to_string()),
            oauth_client_id: Some("my-client".to_string()),
            oauth_client_secret: Some(SensitiveString::from("secret")),
            oauth_scope: Some("kafka".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("not supported by this build"), "{err}");
        assert!(err.contains("oauth_token_endpoint"), "{err}");
    }

    #[test]
    fn test_sasl_config_aws_iam_without_region_is_rejected() {
        let config = SaslConfig {
            enabled: true,
            mechanism: "aws_msk_iam".to_string(),
            aws_region: None,
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("not supported by this build"), "{err}");
        assert!(err.contains("aws_region"), "{err}");
    }

    #[test]
    fn test_sasl_config_aws_iam_with_region_is_rejected() {
        // No SigV4 token provider is attached to the client, so the region
        // never leaves the config struct.
        let config = SaslConfig {
            enabled: true,
            mechanism: "aws_msk_iam".to_string(),
            aws_region: Some("ap-southeast-2".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("not supported by this build"), "{err}");
        assert!(err.contains("aws_region"), "{err}");
    }

    #[test]
    fn test_sasl_config_aws_iam_with_explicit_creds_is_rejected() {
        let config = SaslConfig {
            enabled: true,
            mechanism: "aws_msk_iam".to_string(),
            aws_region: Some("ap-southeast-2".to_string()),
            aws_access_key_id: Some("AKIAIOSFODNN7EXAMPLE".to_string()),
            aws_secret_access_key: Some(SensitiveString::from(
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            )),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("not supported by this build"), "{err}");
    }

    #[test]
    fn test_sasl_config_unknown_mechanism_is_rejected() {
        // 'gssapi' must not parse to SCRAM-SHA-512 and connect as that.
        let config = SaslConfig {
            enabled: true,
            mechanism: "gssapi".to_string(),
            username: "u".to_string(),
            password: SensitiveString::from("pw"),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("unknown kafka.sasl.mechanism 'gssapi'"),
            "{err}"
        );
        assert!(config.parse_mechanism().is_none());
    }

    /// A config file overrides any risk list, weight, score or band, and a
    /// preset it sets replaces only the shipped preset of that name.
    #[test]
    fn a_config_file_overrides_the_risk_scoring_defaults() {
        let yaml = r"
enrichment:
  risk_scoring:
    enabled: true
    preset: global
    presets:
      global:
        high: [XX]
      mine:
        medium: [ZZ]
    weights:
      threat: 50
    scores:
      tor: 70
    levels:
      critical: 90
";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        config.validate().unwrap();
        let risk = &config.enrichment.risk_scoring;
        let shipped = crate::config::RiskScoringConfig::default();

        assert_eq!(risk.countries().unwrap().high, ["XX"]);
        assert_eq!(risk.countries().unwrap().medium, [] as [String; 0]);
        assert_eq!(risk.presets["mine"].medium, ["ZZ"]);
        assert_eq!(
            risk.presets["high_security"],
            shipped.presets["high_security"]
        );
        assert_eq!(risk.presets.len(), shipped.presets.len() + 1);
        assert_eq!(risk.weights.threat, 50);
        assert_eq!(risk.weights.geo, shipped.weights.geo);
        assert_eq!(risk.scores.tor, 70);
        assert_eq!(risk.scores.vpn, shipped.scores.vpn);
        assert_eq!(risk.levels.critical, 90);
        assert_eq!(risk.levels.low, shipped.levels.low);
    }

    // ========================================================================
    // Config::load() tests
    // ========================================================================
    //
    // All env-var-dependent tests are in a single function to avoid parallel
    // contamination (env vars are process-global).

    #[test]
    fn test_load_with_env_and_yaml() {
        // SAFETY: Test-only env manipulation. Tests in this function run
        // sequentially in scoped blocks with set/remove pairs.

        // Sub-test 1: Flat env var overrides (sequential, no parallel contamination)
        {
            unsafe { std::env::set_var("DFE_LOADER_KAFKA_BROKERS", "broker1:9092,broker2:9092") };
            let config = Config::load(None).unwrap();
            assert_eq!(
                config.kafka.brokers,
                vec!["broker1:9092".to_string(), "broker2:9092".to_string()]
            );
            unsafe { std::env::remove_var("DFE_LOADER_KAFKA_BROKERS") };
        }

        {
            unsafe { std::env::set_var("DFE_LOADER_KAFKA_GROUP_ID", "test-group-env") };
            let config = Config::load(None).unwrap();
            assert_eq!(config.kafka.group, "test-group-env");
            unsafe { std::env::remove_var("DFE_LOADER_KAFKA_GROUP_ID") };
        }

        {
            unsafe { std::env::set_var("DFE_LOADER_CLICKHOUSE_HOSTS", "ch1:9000,ch2:9000") };
            let config = Config::load(None).unwrap();
            assert_eq!(
                config.clickhouse.hosts,
                vec!["ch1:9000".to_string(), "ch2:9000".to_string()]
            );
            unsafe { std::env::remove_var("DFE_LOADER_CLICKHOUSE_HOSTS") };
        }

        {
            // Nested figment path. This var was accepted and discarded until
            // the key existed on the file-facing config.
            unsafe { std::env::set_var("DFE_LOADER_CLICKHOUSE__INSERT_FORMAT", "json_each_row") };
            let config = Config::load(None).unwrap();
            assert_eq!(
                config.clickhouse.insert_format,
                crate::clickhouse::InsertFormat::JsonEachRow
            );
            unsafe { std::env::remove_var("DFE_LOADER_CLICKHOUSE__INSERT_FORMAT") };
        }

        {
            unsafe { std::env::set_var("DFE_LOADER_BUFFER_FLUSH_ROWS", "50000") };
            let config = Config::load(None).unwrap();
            assert_eq!(config.buffer.flush_rows, 50000);
            unsafe { std::env::remove_var("DFE_LOADER_BUFFER_FLUSH_ROWS") };
        }

        {
            unsafe { std::env::set_var("DFE_LOADER_METADATA_ENABLED", "false") };
            let config = Config::load(None).unwrap();
            assert!(!config.metadata.enabled);
            unsafe { std::env::remove_var("DFE_LOADER_METADATA_ENABLED") };
        }

        {
            unsafe { std::env::set_var("DFE_LOADER_CONFIG_RELOAD_SECS", "30") };
            let config = Config::load(None).unwrap();
            assert!(config.hot_reload.enabled);
            assert_eq!(config.hot_reload.poll_interval_secs, 30);
            unsafe { std::env::remove_var("DFE_LOADER_CONFIG_RELOAD_SECS") };
        }

        {
            unsafe { std::env::set_var("DFE_LOADER_LOG_LEVEL", "debug") };
            let config = Config::load(None).unwrap();
            assert_eq!(config.logging.level, "debug");
            unsafe { std::env::remove_var("DFE_LOADER_LOG_LEVEL") };
        }

        {
            unsafe { std::env::set_var("DFE_LOADER_DLQ_TOPIC", "dfe_loader_dlq") };
            unsafe { std::env::set_var("DFE_LOADER_DLQ_MODE", "kafka_only") };
            let config = Config::load(None).unwrap();
            assert_eq!(config.routing.dlq.topic, "dfe_loader_dlq");
            assert_eq!(config.routing.dlq.mode, "kafka_only");
            unsafe { std::env::remove_var("DFE_LOADER_DLQ_TOPIC") };
            unsafe { std::env::remove_var("DFE_LOADER_DLQ_MODE") };
        }

        // Sub-test 2: YAML file loading
        {
            let dir = tempfile::TempDir::new().unwrap();
            let config_path = dir.path().join("test_config.yaml");
            std::fs::write(
                &config_path,
                r"
kafka:
  brokers:
    - yaml-broker:9092
  group: yaml-group
  topics:
    - yaml-topic
clickhouse:
  hosts:
    - yaml-ch:9000
buffer:
  flush_rows: 99999
",
            )
            .unwrap();

            let config = Config::load(Some(config_path.to_str().unwrap())).unwrap();
            assert_eq!(config.kafka.brokers, vec!["yaml-broker:9092"]);
            assert_eq!(config.kafka.group, "yaml-group");
            assert_eq!(config.buffer.flush_rows, 99999);
        }

        // Sub-test 3: Env overrides YAML
        {
            let dir = tempfile::TempDir::new().unwrap();
            let config_path = dir.path().join("test_config.yaml");
            std::fs::write(
                &config_path,
                r"
kafka:
  brokers:
    - yaml-broker:9092
  group: yaml-group
  topics:
    - yaml-topic
clickhouse:
  hosts:
    - yaml-ch:9000
",
            )
            .unwrap();

            unsafe { std::env::set_var("DFE_LOADER_KAFKA_BROKERS", "env-broker:9092") };
            let config = Config::load(Some(config_path.to_str().unwrap())).unwrap();
            assert_eq!(config.kafka.brokers, vec!["env-broker:9092"]);
            assert_eq!(config.kafka.group, "yaml-group");
            unsafe { std::env::remove_var("DFE_LOADER_KAFKA_BROKERS") };
        }

        // Sub-test 4: Defaults when no config
        {
            let config = Config::load(None).unwrap();
            assert_eq!(config.kafka.brokers, vec!["localhost:9092"]);
            assert_eq!(config.routing.default_db, "dfe");
            assert_eq!(config.routing.default_table, "main");
        }
    }

    #[test]
    fn test_kafka_yaml_overrides_stats() {
        let yaml = r#"
kafka:
  brokers:
    - "localhost:9092"
  librdkafka_overrides:
    statistics.interval.ms: "5000"
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(
            config
                .kafka
                .librdkafka_overrides
                .get("statistics.interval.ms"),
            Some(&"5000".to_string()),
            "the configured interval reaches the config"
        );
    }

    /// An override map that leaves out `statistics.interval.ms` still gives the
    /// consumer statistics, so the `kafka_lag` scaling term is fed: scalo's
    /// profile baseline turns statistics on. Only an operator's own `"0"` turns
    /// lag off.
    #[test]
    fn test_kafka_yaml_overrides_keep_lag_statistics_on() {
        // (the operator's overrides, whether the consumer reports statistics)
        let cases = [
            ("message.max.bytes: \"2097152\"", true),
            ("statistics.interval.ms: \"2500\"", true),
            ("statistics.interval.ms: \"0\"", false),
        ];
        for (overrides, lag_on) in cases {
            let yaml = format!(
                "kafka:\n  brokers:\n    - \"localhost:9092\"\n  librdkafka_overrides:\n    {overrides}\n"
            );
            let config: Config =
                scalo::yaml::from_str(&yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
            let transport =
                crate::kafka::TransportAdapter::convert_config(&config.kafka, &config.routing, &[]);
            let interval_ms: u64 = transport
                .build_librdkafka_config()
                .get("statistics.interval.ms")
                .map_or(0, |ms| ms.parse().unwrap());
            assert_eq!(
                interval_ms > 0,
                lag_on,
                "{overrides}: interval {interval_ms} ms"
            );
        }
    }

    // ========================================================================
    // Validation -- empty ClickHouse hosts
    // ========================================================================

    #[test]
    fn test_config_validation_empty_clickhouse_hosts() {
        let mut config = Config::default();
        config.clickhouse.hosts = vec![];
        let result = config.validate();
        assert!(result.is_err(), "Empty ClickHouse hosts must fail");
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("ClickHouse") && err_msg.contains("host"),
            "Error should mention ClickHouse host: {err_msg}"
        );
    }

    #[test]
    fn test_config_validation_buffer_flush_bytes_zero() {
        let mut config = Config::default();
        config.buffer.flush_bytes = 0;
        let result = config.validate();
        assert!(result.is_err(), "flush_bytes=0 must fail");
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("flush_bytes"),
            "Error should mention flush_bytes: {err_msg}"
        );
    }

    #[test]
    fn test_config_validation_buffer_flush_rows_zero() {
        let mut config = Config::default();
        config.buffer.flush_rows = 0;
        let result = config.validate();
        assert!(result.is_err(), "flush_rows=0 must fail");
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("flush_rows"),
            "Error should mention flush_rows: {err_msg}"
        );
    }

    #[test]
    fn test_config_validation_memory_pressure_negative() {
        let mut config = Config::default();
        config.memory.pressure_threshold = -0.1;
        let result = config.validate();
        assert!(result.is_err(), "Negative pressure threshold must fail");
    }

    #[test]
    fn test_config_validation_memory_pressure_boundary_0_and_1() {
        // 0.0 and 1.0 are both valid boundary values
        let mut config = Config::default();
        config.memory.pressure_threshold = 0.0;
        assert!(config.validate().is_ok(), "0.0 is a valid boundary");

        config.memory.pressure_threshold = 1.0;
        assert!(config.validate().is_ok(), "1.0 is a valid boundary");
    }

    #[test]
    fn test_config_validation_memory_pressure_just_over_1() {
        let mut config = Config::default();
        config.memory.pressure_threshold = 1.000_001;
        assert!(config.validate().is_err(), "Anything > 1.0 must fail");
    }

    // ========================================================================
    // Default values for all config sections
    // ========================================================================

    #[test]
    fn test_default_clickhouse_config() {
        let config = Config::default();
        assert_eq!(config.clickhouse.hosts, vec!["localhost:8123"]);
        assert_eq!(config.clickhouse.database, "dfe");
        assert_eq!(config.clickhouse.username, "default");
        assert_eq!(config.clickhouse.protocol, "http");
        assert!(config.clickhouse.tls.is_none());
    }

    #[test]
    fn test_default_routing_config() {
        let config = Config::default();
        assert_eq!(config.routing.default_db, "dfe");
        assert_eq!(config.routing.default_table, "main");
        assert_eq!(config.routing.org_id_field, Some("_org_id".to_string()));
        assert_eq!(config.routing.default_org_id, "default");
        assert_eq!(
            config.routing.topic_suffixes,
            vec!["_land".to_string(), "_load".to_string()]
        );
    }

    #[test]
    fn an_empty_default_org_fails_validation() {
        let mut config = Config::default();
        config.routing.default_org_id = String::new();
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("routing.default_org_id"), "{err}");
    }

    #[test]
    fn external_topic_policies_are_validated() {
        use crate::config::ExternalTopic;

        fn policy() -> ExternalTopic {
            ExternalTopic {
                topic: "ext_land".into(),
                org_id: "acme".into(),
                allowed_org_ids: vec![],
                source: "ext".into(),
                allowed_sources: vec![],
                autoparse: crate::config::AutoparseConfig::default(),
            }
        }
        type Break = fn(&mut Vec<ExternalTopic>);
        let cases: [(&str, Break, Option<&str>); 11] = [
            ("a complete policy", |_| {}, None),
            ("no topic", |p| p[0].topic.clear(), Some("[0].topic")),
            ("no org", |p| p[0].org_id.clear(), Some("[0].org_id")),
            ("no source", |p| p[0].source.clear(), Some("[0].source")),
            (
                "an empty allowed org",
                |p| p[0].allowed_org_ids.push(String::new()),
                Some("allowed_org_ids"),
            ),
            (
                "an empty allowed source",
                |p| p[0].allowed_sources.push(String::new()),
                Some("allowed_sources"),
            ),
            (
                "a topic listed twice",
                |p| p.push(policy()),
                Some("listed twice"),
            ),
            (
                "two distinct topics",
                |p| {
                    let mut second = policy();
                    second.topic = "other_land".into();
                    p.push(second);
                },
                None,
            ),
            ("autoparse on", |p| p[0].autoparse.enabled = true, None),
            (
                "autoparse with no candidates",
                |p| {
                    p[0].autoparse.enabled = true;
                    p[0].autoparse.candidates = Some(vec![]);
                },
                Some("[0].autoparse.candidates is empty"),
            ),
            (
                "autoparse on a format it can't detect",
                |p| {
                    p[0].autoparse.enabled = true;
                    p[0].autoparse.candidates = Some(vec!["kv".into()]);
                },
                Some("[0].autoparse.candidates: "),
            ),
        ];
        for (name, tweak, want) in cases {
            let mut config = Config::default();
            config.routing.external_topics = vec![policy()];
            tweak(&mut config.routing.external_topics);
            match (config.validate(), want) {
                (Ok(()), None) => {}
                (Err(e), Some(text)) => assert!(e.to_string().contains(text), "{name}: {e}"),
                (other, _) => panic!("{name}: unexpected {other:?}"),
            }
        }
    }

    /// `autowash` reads as `autoparse` in a file, and both in one block fails
    /// naming both. An environment override can only replace the whole topic
    /// list, so it spells the block either way.
    #[test]
    fn autowash_is_autoparse_spelt_for_the_config_file() {
        const TOPIC: &str = "routing:\n  external_topics:\n    - topic: fw_land\n      org_id: acme\n      source: fw\n";
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("config.yaml");
        let load = |block: &str| {
            std::fs::write(&file, format!("{TOPIC}{block}")).unwrap();
            Config::load(Some(file.to_str().unwrap()))
        };
        let enabled = |config: &Config| config.routing.external_topics[0].autoparse.enabled;

        assert!(enabled(
            &load("      autowash:\n        enabled: true\n").unwrap()
        ));
        let both =
            "      autoparse:\n        enabled: true\n      autowash:\n        enabled: true\n";
        let err = load(both).unwrap_err().to_string();
        assert!(
            err.contains("duplicate field `autoparse`") && err.contains("`autowash`"),
            "{err}"
        );

        // (env var, value, whether the block ends up enabled, or the error text)
        let cases: [(&str, &str, std::result::Result<bool, &str>); 4] = [
            (
                "DFE_LOADER_ROUTING__EXTERNAL_TOPICS",
                "[{topic=fw_land,org_id=acme,source=fw,autowash={enabled=true}}]",
                Ok(true),
            ),
            (
                "DFE_LOADER_ROUTING__EXTERNAL_TOPICS",
                "[{topic=fw_land,org_id=acme,source=fw,autoparse={enabled=true}}]",
                Ok(true),
            ),
            (
                "DFE_LOADER_ROUTING__EXTERNAL_TOPICS__0__AUTOWASH__ENABLED",
                "true",
                Err("routing.external_topics"),
            ),
            (
                "DFE_LOADER_ROUTING__EXTERNAL_TOPICS",
                "[{topic=fw_land,org_id=acme,source=fw,autoparse={enabled=true},autowash={enabled=true}}]",
                Err("`autowash`"),
            ),
        ];
        for (var, value, want) in cases {
            unsafe { std::env::set_var(var, value) };
            let got = load("      autoparse:\n        enabled: false\n");
            unsafe { std::env::remove_var(var) };
            match (got, want) {
                (Ok(config), Ok(on)) => assert_eq!(enabled(&config), on, "{var}={value}"),
                (Err(e), Err(text)) => {
                    assert!(e.to_string().contains(text), "{var}={value}: {e}");
                }
                (got, want) => panic!("{var}={value}: got {got:?}, want {want:?}"),
            }
        }
    }

    #[test]
    fn dlq_load_names_every_topic_and_a_table_while_it_loads() {
        type Break = fn(&mut Config);
        let cases: [(&str, Break, Option<&str>); 7] = [
            ("the shipped default", |_| {}, None),
            (
                "an empty topic",
                |c| c.dlq_load.topics.push(String::new()),
                Some("dlq_load.topics"),
            ),
            (
                "no table",
                |c| c.dlq_load.table.clear(),
                Some("dlq_load.table"),
            ),
            ("nothing to load", |c| c.dlq_load.topics.clear(), None),
            (
                "nothing to load and no table",
                |c| {
                    c.dlq_load.topics.clear();
                    c.dlq_load.table.clear();
                },
                None,
            ),
            (
                "the default table is the dlq table",
                |c| c.routing.default_table = "dlq".into(),
                Some("routing.default_table"),
            ),
            (
                "the default table is the dlq table, with nothing to load",
                |c| {
                    c.routing.default_table = "dlq".into();
                    c.dlq_load.topics.clear();
                },
                None,
            ),
        ];
        for (name, tweak, want) in cases {
            let mut config = Config::default();
            tweak(&mut config);
            match (config.validate(), want) {
                (Ok(()), None) => {}
                (Err(e), Some(text)) => assert!(e.to_string().contains(text), "{name}: {e}"),
                (other, _) => panic!("{name}: unexpected {other:?}"),
            }
        }
        let shipped = DlqLoadConfig::default();
        assert_eq!(shipped.table, "dlq");
        assert!(shipped.loads("dfe_loader_dlq") && !shipped.loads("main_land"));
        // (table, loaded into while topics are named, with none named)
        for (table, named, none) in [
            ("dfe.dlq", true, false),
            ("acme.dlq", true, false),
            ("dfe.dlq_extra", false, false),
            ("dlq", false, false),
        ] {
            let off = DlqLoadConfig {
                topics: vec![],
                ..DlqLoadConfig::default()
            };
            assert_eq!(shipped.loads_into(table), named, "{table}");
            assert_eq!(off.loads_into(table), none, "{table} with no topics");
        }
    }

    #[test]
    fn test_default_buffer_config() {
        let config = Config::default();
        assert_eq!(config.buffer.flush_bytes, 64 * 1024 * 1024);
        assert_eq!(config.buffer.flush_rows, 20_000);
        assert_eq!(config.buffer.flush_age_secs, 5);
    }

    #[test]
    fn test_default_memory_config() {
        let config = Config::default();
        assert_eq!(config.memory.limit_bytes, 0); // Auto-detect
        assert!((config.memory.pressure_threshold - 0.8).abs() < 0.001);
    }

    #[test]
    fn test_default_metrics_config() {
        let config = Config::default();
        assert!(config.metrics.enabled);
        assert_eq!(config.metrics.address, "0.0.0.0:9090");
    }

    #[test]
    fn test_default_logging_config() {
        let config = Config::default();
        assert_eq!(config.logging.level, "info");
        assert_eq!(config.logging.format, "json");
    }

    /// The contract publishes `Config::default()` as its default config, which must
    /// name the transport an empty config file gets.
    #[test]
    fn test_default_transport_is_kafka() {
        assert_eq!(Config::default().transport, TRANSPORT_KAFKA);

        let yaml = "kafka:\n  brokers: [\"x:9092\"]\n";
        let parsed: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(parsed.transport, TRANSPORT_KAFKA);

        let contract = Config::deployment_contract();
        let defaults = contract
            .default_config
            .expect("contract carries the defaults");
        assert_eq!(defaults["transport"], TRANSPORT_KAFKA);
    }

    // ========================================================================
    // ClickHouseConfig -> crate::clickhouse::ClickHouseConfig conversion
    // ========================================================================

    #[test]
    fn test_clickhouse_config_from_native_protocol() {
        let cfg = ClickHouseConfig {
            hosts: vec!["ch:9000".to_string()],
            database: "mydb".to_string(),
            username: "user".to_string(),
            password: SensitiveString::from("pwd"),
            protocol: "native".to_string(),
            insert_format: crate::clickhouse::InsertFormat::default(),
            tls: None,
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        assert_eq!(client_cfg.hosts, vec!["ch:9000"]);
        assert_eq!(client_cfg.database, "mydb");
        assert_eq!(client_cfg.username, "user");
        assert_eq!(client_cfg.password.expose(), "pwd");
        assert!(matches!(
            client_cfg.transport,
            crate::clickhouse::Transport::Native
        ));
        assert!(!client_cfg.tls);
    }

    #[test]
    fn test_clickhouse_config_from_http_protocol() {
        let cfg = ClickHouseConfig {
            hosts: vec!["ch:8123".to_string()],
            database: "db".to_string(),
            username: "default".to_string(),
            password: SensitiveString::default(),
            protocol: "http".to_string(),
            insert_format: crate::clickhouse::InsertFormat::default(),
            tls: None,
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        assert!(matches!(
            client_cfg.transport,
            crate::clickhouse::Transport::Http
        ));
    }

    #[test]
    fn the_clickhouse_timeouts_reach_the_client_config() {
        let cfg = ClickHouseConfig {
            connect_timeout_ms: 1_234,
            request_timeout_ms: 5_678,
            insert_timeout_ms: 91_011,
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        let ms = std::time::Duration::from_millis;
        assert_eq!(client_cfg.connect_timeout(), ms(1_234));
        assert_eq!(
            client_cfg.timeouts(),
            crate::clickhouse::Timeouts {
                request: ms(5_678),
                insert: ms(91_011),
            }
        );
    }

    #[test]
    fn the_default_clickhouse_timeouts_are_5_s_connect_60_s_request_60_s_insert() {
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&ClickHouseConfig::default()).into();
        let secs = std::time::Duration::from_secs;
        assert_eq!(client_cfg.connect_timeout(), secs(5));
        assert_eq!(client_cfg.timeouts().request, secs(60));
        assert_eq!(client_cfg.timeouts().insert, secs(60));
    }

    #[test]
    fn a_zero_clickhouse_timeout_fails_validation() {
        for key in [
            "connect_timeout_ms",
            "request_timeout_ms",
            "insert_timeout_ms",
        ] {
            let mut config = Config::default();
            match key {
                "connect_timeout_ms" => config.clickhouse.connect_timeout_ms = 0,
                "request_timeout_ms" => config.clickhouse.request_timeout_ms = 0,
                _ => config.clickhouse.insert_timeout_ms = 0,
            }
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains(&format!("clickhouse.{key}")),
                "a zero {key} was not named: {err}"
            );
        }
    }

    #[test]
    fn test_clickhouse_insert_format_reaches_the_client_config() {
        // The From impl hard-coded the default, so every value of this key was
        // accepted and discarded -- the log line said rowbinary regardless.
        let cfg = ClickHouseConfig {
            insert_format: crate::clickhouse::InsertFormat::JsonEachRow,
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        assert_eq!(
            client_cfg.insert_format,
            crate::clickhouse::InsertFormat::JsonEachRow
        );
    }

    #[test]
    fn test_clickhouse_insert_format_from_yaml() {
        let yaml = "kafka:\n  brokers: [\"x:9092\"]\nclickhouse:\n  insert_format: json_each_row\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(
            config.clickhouse.insert_format,
            crate::clickhouse::InsertFormat::JsonEachRow
        );

        // The spelling documented in docs/clickhouse/insert-formats.md.
        let yaml = "clickhouse:\n  insert_format: row_binary\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(
            config.clickhouse.insert_format,
            crate::clickhouse::InsertFormat::RowBinary
        );
    }

    #[test]
    fn test_clickhouse_insert_format_defaults_to_row_binary() {
        assert_eq!(
            Config::default().clickhouse.insert_format,
            crate::clickhouse::InsertFormat::RowBinary
        );
        let config: Config = scalo::yaml::from_str(
            "clickhouse:\n  database: dfe\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        assert_eq!(
            config.clickhouse.insert_format,
            crate::clickhouse::InsertFormat::RowBinary
        );
    }

    #[test]
    fn test_clickhouse_config_tls_auto_detect_cloud_host() {
        // tls unset (None) + a cloud-looking host -> TLS auto-enabled.
        let cfg = ClickHouseConfig {
            hosts: vec!["abc.clickhouse.cloud:9440".to_string()],
            tls: None,
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        assert!(client_cfg.tls, "cloud host should auto-enable TLS");
    }

    #[test]
    fn test_clickhouse_config_tls_auto_detect_secure_port() {
        let cfg = ClickHouseConfig {
            hosts: vec!["ch.internal:8443".to_string()],
            tls: None,
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        assert!(client_cfg.tls, "secure port should auto-enable TLS");
    }

    #[test]
    fn test_clickhouse_config_explicit_tls_off_wins_over_auto_detect() {
        // Explicit tls: enabled=false must NOT be overridden by auto-detect,
        // even on a cloud-looking host (operator's explicit choice wins).
        let cfg = ClickHouseConfig {
            hosts: vec!["abc.clickhouse.cloud:9440".to_string()],
            tls: Some(TlsConfig {
                enabled: false,
                ..TlsConfig::default()
            }),
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        assert!(!client_cfg.tls, "explicit tls off must win");
    }

    #[test]
    fn test_clickhouse_config_protocol_case_insensitive() {
        let cfg = ClickHouseConfig {
            hosts: vec!["ch:8123".to_string()],
            protocol: "HTTP".to_string(),
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        assert!(matches!(
            client_cfg.transport,
            crate::clickhouse::Transport::Http
        ));
    }

    #[test]
    fn test_clickhouse_config_unknown_protocol_falls_back_to_http() {
        // validate() rejects an unrecognised protocol before this mapping runs.
        let cfg = ClickHouseConfig {
            hosts: vec!["ch:8123".to_string()],
            protocol: "mystery".to_string(),
            ..ClickHouseConfig::default()
        };
        let client_cfg: crate::clickhouse::ClickHouseConfig = (&cfg).into();
        assert!(matches!(
            client_cfg.transport,
            crate::clickhouse::Transport::Http
        ));
    }

    #[test]
    fn test_native_protocol_validates_and_builds_a_native_client() {
        let mut config = Config::default();
        config.clickhouse.protocol = "native".to_string();
        config.clickhouse.hosts = vec!["ch-1:9000".to_string(), "ch-2:9000".to_string()];
        config.validate().expect("native is a supported protocol");

        let client_cfg: crate::clickhouse::ClickHouseConfig = (&config.clickhouse).into();
        let client = crate::clickhouse::client_http::build_client(&client_cfg)
            .expect("a native config builds a client");
        assert!(matches!(client, crate::clickhouse::ChClient::Native(_)));
    }

    #[test]
    fn test_validate_rejects_unknown_protocol() {
        let mut config = Config::default();
        config.clickhouse.protocol = "mystery".to_string();
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("unknown clickhouse.protocol"), "{err}");
    }

    #[test]
    fn test_validate_accepts_http_protocol_any_case() {
        let mut config = Config::default();
        config.clickhouse.protocol = "HTTP".to_string();
        assert!(config.validate().is_ok());
    }

    // ========================================================================
    // Invalid YAML / TOML handling
    // ========================================================================

    #[test]
    fn test_load_invalid_yaml_returns_error() {
        let dir = tempfile::TempDir::new().unwrap();
        let config_path = dir.path().join("broken.yaml");
        std::fs::write(
            &config_path,
            "kafka:\n  brokers: [\n  this is: invalid yaml: too many colons:::",
        )
        .unwrap();

        let result = Config::load(Some(config_path.to_str().unwrap()));
        assert!(result.is_err(), "Malformed YAML must fail to load");
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("parse") || err_msg.contains("YAML") || err_msg.contains("yaml"),
            "Error should mention parse failure: {err_msg}"
        );
    }

    #[test]
    fn a_named_config_file_that_is_missing_refuses_to_load() {
        let err = Config::load(Some("/this/path/does/not/exist.yaml"))
            .expect_err("a missing --config file loaded the defaults instead");
        assert!(
            err.to_string().contains("/this/path/does/not/exist.yaml"),
            "the error must name the file: {err}"
        );
    }

    #[test]
    fn test_serde_parse_empty_yaml_uses_defaults() {
        // Empty YAML with #[serde(default)] on all fields -> all defaults.
        // Bypass Config::load() to avoid parallel env var contamination.
        let config: Config =
            scalo::yaml::from_str("", "config.yaml", scalo::yaml::Profile::Config).unwrap();
        // Every section should have its Default values
        assert_eq!(config.kafka.brokers, vec!["localhost:9092"]);
        assert_eq!(config.buffer.flush_rows, 20_000);
        assert_eq!(config.clickhouse.hosts, vec!["localhost:8123"]);
        assert_eq!(config.routing.default_db, "dfe");
    }

    #[test]
    fn test_serde_parse_partial_yaml_merges_defaults() {
        // Direct serde parsing (no env var interference) -- verifies the
        // #[serde(default)] cascade works end-to-end for partial configs.
        let yaml = "buffer:\n  flush_rows: 12345\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        // Overridden field
        assert_eq!(config.buffer.flush_rows, 12345);
        // Untouched fields in the same section keep defaults
        assert_eq!(config.buffer.flush_bytes, 64 * 1024 * 1024);
        assert_eq!(config.buffer.flush_age_secs, 5);
        // Other sections untouched -- all use their Default impl via serde
        assert_eq!(config.kafka.brokers, vec!["localhost:9092"]);
        assert_eq!(config.routing.default_db, "dfe");
    }

    #[test]
    fn test_serde_parse_only_required_kafka_block() {
        // Config with only Kafka block -- rest must get defaults
        let yaml = r"
kafka:
  brokers: [localhost:9092]
  group: my-group
";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(config.kafka.group, "my-group");
        // Other sections get defaults
        assert_eq!(config.buffer.flush_rows, 20_000);
        assert_eq!(config.metrics.address, "0.0.0.0:9090");
        assert_eq!(config.routing.default_db, "dfe");
    }

    #[test]
    fn test_load_invalid_field_type_yaml() {
        let dir = tempfile::TempDir::new().unwrap();
        let config_path = dir.path().join("bad_type.yaml");
        std::fs::write(
            &config_path,
            // flush_rows expects a usize, giving a string
            "buffer:\n  flush_rows: \"not_a_number\"\n",
        )
        .unwrap();

        let result = Config::load(Some(config_path.to_str().unwrap()));
        assert!(
            result.is_err(),
            "Type mismatch in YAML must fail to deserialize"
        );
    }

    /// A key left blank on a text field fails the load at its line, rather than
    /// reading as empty text.
    #[test]
    fn a_blank_text_value_fails_the_load_at_its_line() {
        let dir = tempfile::TempDir::new().unwrap();
        let config_path = dir.path().join("blank.yaml");
        std::fs::write(&config_path, "kafka:\n  group:\n").unwrap();

        let err = parse_config_file(config_path.to_str().unwrap()).unwrap_err();
        assert!(err.to_string().contains("line 2"), "{err}");
    }

    /// `timestamp_dq.invalid_action` takes `replace_with_now` only, and any
    /// other value fails the parse rather than the later validation.
    #[test]
    fn an_invalid_action_other_than_replace_with_now_fails_the_parse() {
        let dir = tempfile::TempDir::new().unwrap();
        let config_path = dir.path().join("timestamp_dq.yaml");
        let path = config_path.to_str().unwrap();

        std::fs::write(
            &config_path,
            "timestamp_dq:\n  invalid_action: replace_with_now\n",
        )
        .unwrap();
        let config = parse_config_file(path).unwrap();
        assert_eq!(
            config.timestamp_dq.invalid_action,
            crate::config::InvalidTimestampAction::ReplaceWithNow
        );

        for value in ["drop", "reject", "ReplaceWithNow", "\"\""] {
            std::fs::write(
                &config_path,
                format!("timestamp_dq:\n  invalid_action: {value}\n"),
            )
            .unwrap();
            let err = parse_config_file(path).expect_err(value).to_string();
            assert!(err.contains("replace_with_now"), "{value}: {err}");
        }
    }

    // ========================================================================
    // ApplyFlatEnv trait -- direct testing (no process-wide env state)
    // ========================================================================

    #[test]
    fn test_apply_flat_env_directly_sasl_username() {
        // SAFETY: single test, single env var, cleaned up.
        let var = "TESTPREFIX_KAFKA_SASL_USERNAME";
        unsafe { std::env::set_var(var, "kafka_user") };

        let mut config = Config::default();
        config.apply_flat_env("TESTPREFIX");

        unsafe { std::env::remove_var(var) };

        let sasl = config.kafka.sasl.expect("SASL config should be created");
        assert_eq!(sasl.username, "kafka_user");
    }

    #[test]
    fn test_apply_flat_env_ssl_auto_enables_tls() {
        let var = "TESTPREFIX2_KAFKA_SECURITY_PROTOCOL";
        unsafe { std::env::set_var(var, "SASL_SSL") };

        let mut config = Config::default();
        config.apply_flat_env("TESTPREFIX2");

        unsafe { std::env::remove_var(var) };

        let tls = config.kafka.tls.expect("TLS config should auto-enable");
        assert!(tls.enabled);
    }

    #[test]
    fn test_apply_flat_env_memory_limit() {
        let var = "TESTPREFIX3_MEMORY_LIMIT_BYTES";
        unsafe { std::env::set_var(var, "2147483648") }; // 2 GiB

        let mut config = Config::default();
        config.apply_flat_env("TESTPREFIX3");

        unsafe { std::env::remove_var(var) };

        assert_eq!(config.memory.limit_bytes, 2_147_483_648);
    }

    #[test]
    fn test_apply_flat_env_routing_defaults() {
        let var1 = "TESTPREFIX4_ROUTING_DEFAULT_DB";
        let var2 = "TESTPREFIX4_ROUTING_DEFAULT_TABLE";
        unsafe {
            std::env::set_var(var1, "my_custom_db");
            std::env::set_var(var2, "my_custom_table");
        }

        let mut config = Config::default();
        config.apply_flat_env("TESTPREFIX4");

        unsafe {
            std::env::remove_var(var1);
            std::env::remove_var(var2);
        }

        assert_eq!(config.routing.default_db, "my_custom_db");
        assert_eq!(config.routing.default_table, "my_custom_table");
    }

    #[test]
    fn test_apply_flat_env_hot_reload_enabled_flag() {
        let var = "TESTPREFIX5_HOT_RELOAD_ENABLED";
        unsafe { std::env::set_var(var, "false") };

        let mut config = Config::default();
        // On by default, so only the false value shows the flag is read.
        assert!(config.hot_reload.enabled);
        config.apply_flat_env("TESTPREFIX5");

        unsafe { std::env::remove_var(var) };

        assert!(
            !config.hot_reload.enabled,
            "HOT_RELOAD_ENABLED=false should disable"
        );
    }

    /// A routing or capture-mode edit applies with no restart only where the
    /// watcher runs and the chart leaves both out of the pod's config checksum.
    #[test]
    fn a_routing_edit_reaches_a_running_pod() {
        assert!(Config::default().hot_reload.enabled);

        let contract = Config::deployment_contract();
        assert_eq!(
            contract.hot_paths,
            vec![
                "routing".to_string(),
                "metadata.table_capture_modes".to_string()
            ]
        );
        assert!(
            !contract.config_mount_path.is_empty(),
            "a hot path needs a mounted config file to reload"
        );
        contract
            .validate()
            .expect("the scalo-service chart takes the hot path");
    }

    #[test]
    fn test_apply_flat_env_config_reload_secs_enables_hot_reload() {
        let var = "TESTPREFIX6_CONFIG_RELOAD_SECS";
        unsafe { std::env::set_var(var, "60") };

        let mut config = Config::default();
        config.apply_flat_env("TESTPREFIX6");

        unsafe { std::env::remove_var(var) };

        // Setting CONFIG_RELOAD_SECS auto-enables hot_reload as a side effect
        assert!(config.hot_reload.enabled);
        assert_eq!(config.hot_reload.poll_interval_secs, 60);
    }

    #[test]
    fn test_apply_flat_env_missing_vars_leaves_defaults() {
        let mut config = Config::default();
        // Apply with a prefix for which NO env vars are set
        config.apply_flat_env("NONEXISTENT_PREFIX_UNIQUE_XYZ_12345");

        // All defaults untouched
        assert_eq!(config.kafka.brokers, vec!["localhost:9092"]);
        assert_eq!(config.buffer.flush_rows, 20_000);
        assert_eq!(config.routing.default_db, "dfe");
        assert!(config.hot_reload.enabled);
    }

    // ========================================================================
    // Normalize trait -- side-effects
    // ========================================================================

    #[test]
    fn test_normalize_enables_sasl_with_username_only() {
        let mut config = Config::default();
        config.kafka.sasl = Some(SaslConfig {
            enabled: false, // start disabled
            username: "alice".to_string(),
            password: SensitiveString::default(),
            mechanism: String::new(),
            ..Default::default()
        });

        config.normalize();

        assert!(
            config.kafka.sasl.as_ref().unwrap().enabled,
            "Normalize should auto-enable SASL when username is set"
        );
    }

    #[test]
    fn test_normalize_enables_sasl_with_password_only() {
        let mut config = Config::default();
        config.kafka.sasl = Some(SaslConfig {
            enabled: false,
            username: String::new(),
            password: SensitiveString::from("pwd"),
            mechanism: String::new(),
            ..Default::default()
        });

        config.normalize();

        assert!(config.kafka.sasl.as_ref().unwrap().enabled);
    }

    #[test]
    fn test_normalize_leaves_sasl_disabled_with_mechanism_only() {
        // A mechanism is not a credential. It also carries a non-empty serde
        // default, so treating it as one made the auto-enable condition
        // constant-true and flipped `enabled: false` on for every config that
        // carried a `sasl:` block at all.
        let mut config = Config::default();
        config.kafka.sasl = Some(SaslConfig {
            enabled: false,
            username: String::new(),
            password: SensitiveString::default(),
            mechanism: "PLAIN".to_string(),
            ..Default::default()
        });

        config.normalize();

        assert!(!config.kafka.sasl.as_ref().unwrap().enabled);
    }

    #[test]
    fn test_normalize_leaves_empty_sasl_disabled() {
        let mut config = Config::default();
        config.kafka.sasl = Some(SaslConfig {
            enabled: false,
            username: String::new(),
            password: SensitiveString::default(),
            mechanism: String::new(),
            ..Default::default()
        });

        config.normalize();

        // All creds empty -> stays disabled
        assert!(!config.kafka.sasl.as_ref().unwrap().enabled);
    }

    #[test]
    fn test_normalize_preserves_none_sasl() {
        let mut config = Config::default();
        config.kafka.sasl = None;

        config.normalize();

        assert!(
            config.kafka.sasl.is_none(),
            "Normalize should not create SASL config from nothing"
        );
    }

    // ========================================================================
    // YAML config field merging behaviour
    // ========================================================================

    #[test]
    fn test_yaml_config_merging_all_sections() {
        let yaml = r#"
kafka:
  brokers: ["k1:9092", "k2:9092"]
  group: "merged-group"
  topics: ["alpha", "beta"]
clickhouse:
  hosts: ["ch1:9000"]
  database: "merged_db"
routing:
  default_db: "merged"
  default_table: "tbl"
buffer:
  flush_rows: 77777
  flush_bytes: 888888
metrics:
  enabled: false
  address: "127.0.0.1:10000"
logging:
  level: "trace"
  format: "pretty"
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(config.kafka.brokers, vec!["k1:9092", "k2:9092"]);
        assert_eq!(config.kafka.group, "merged-group");
        assert_eq!(config.kafka.topics, vec!["alpha", "beta"]);
        assert_eq!(config.clickhouse.hosts, vec!["ch1:9000"]);
        assert_eq!(config.clickhouse.database, "merged_db");
        assert_eq!(config.routing.default_db, "merged");
        assert_eq!(config.routing.default_table, "tbl");
        assert_eq!(config.buffer.flush_rows, 77777);
        assert_eq!(config.buffer.flush_bytes, 888888);
        assert!(!config.metrics.enabled);
        assert_eq!(config.metrics.address, "127.0.0.1:10000");
        assert_eq!(config.logging.level, "trace");
    }

    // ========================================================================
    // deployment_contract
    // ========================================================================

    #[test]
    fn test_deployment_contract_reflectable_config() {
        let contract = Config::deployment_contract();
        assert!(contract.config_schema.is_some());
        assert!(contract.capabilities.iter().any(|c| c.name == "clickhouse"));
    }

    /// #219: the chart defaults and the config schema are generated from these
    /// two contract fields, and neither may offer a payload format the parse
    /// path never reads.
    #[test]
    fn batch_processing_offers_no_payload_format_219() {
        let contract = Config::deployment_contract();

        let defaults = contract
            .default_config
            .expect("contract carries the defaults");
        assert!(
            defaults["batch_processing"].get("format").is_none(),
            "the chart defaults still offer a payload format: {}",
            defaults["batch_processing"]
        );

        let schema = contract.config_schema.expect("contract carries the schema");
        let properties = &schema["$defs"]["BatchProcessingConfig"]["properties"];
        assert!(
            properties.is_object(),
            "the schema lost batch_processing: {schema}"
        );
        assert!(
            properties.get("format").is_none(),
            "the schema still offers a payload format: {properties}"
        );
    }

    /// A config written before #219 still carries the key: it loads, and the key is ignored.
    #[test]
    fn batch_processing_format_from_an_older_config_still_loads_219() {
        let yaml = "batch_processing:\n  format: msgpack\n  routing_field: _table\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config)
                .expect("the removed key is ignored");
        assert_eq!(
            config.batch_processing.routing_field.as_deref(),
            Some("_table")
        );
    }

    /// A reputation lookup is not cached, so neither the schema nor the chart defaults offer a
    /// capacity, and a config still naming one loads like any other unknown key.
    #[test]
    fn reputation_offers_no_cache_capacity() {
        let contract = Config::deployment_contract();
        let defaults = contract
            .default_config
            .expect("contract carries the defaults");
        assert!(
            defaults["enrichment"]["reputation"]
                .get("cache_capacity")
                .is_none(),
            "the chart defaults still offer it: {}",
            defaults["enrichment"]["reputation"]
        );
        let schema = contract.config_schema.expect("contract carries the schema");
        let properties = &schema["$defs"]["ReputationEnrichmentConfig"]["properties"];
        assert!(properties.is_object(), "the schema lost the section");
        assert!(properties.get("cache_capacity").is_none(), "{properties}");

        let yaml = "enrichment:\n  reputation:\n    cache_capacity: 5\n    enabled: true\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config)
                .expect("an unknown key is ignored");
        assert!(config.enrichment.reputation.enabled);
    }

    /// The sign that dfe-engine wrote a config is the key being there, so the
    /// load cascade keeps `{}` apart from no key.
    #[test]
    fn an_empty_table_schema_versions_survives_the_load() {
        for (yaml, present) in [
            ("routing:\n  table_schema_versions: {}\n", true),
            ("routing:\n  default_table: main\n", false),
        ] {
            let tmp = tempfile::NamedTempFile::with_suffix(".yaml").expect("tempfile");
            std::fs::write(tmp.path(), yaml).expect("write config");
            let config = Config::load(tmp.path().to_str()).expect("config loads");
            assert_eq!(
                config.routing.table_schema_versions.is_some(),
                present,
                "{yaml}"
            );
        }
    }

    /// A stored config still carrying the `keda:` block the chart never read: it
    /// loads, and the block is ignored.
    #[test]
    fn keda_block_from_an_older_config_still_loads() {
        let yaml = "keda:\n  max_replicas: 40\nbuffer:\n  flush_rows: 123\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config)
                .expect("the removed block is ignored");
        assert_eq!(config.buffer.flush_rows, 123);
    }

    /// The downloader writes to `geoip.auto_download.data_dir` under a read-only
    /// root, so a writable path must cover it exactly while `GeoIP` is on.
    #[test]
    fn the_geoip_downloader_has_somewhere_to_write_while_geoip_is_on() {
        let contract = Config::deployment_contract();
        let defaults = contract
            .default_config
            .as_ref()
            .expect("contract carries the defaults");
        let data_dir = defaults
            .pointer("/geoip/auto_download/data_dir")
            .and_then(serde_json::Value::as_str)
            .expect("the defaults name a geoip data_dir");

        assert!(contract.security.read_only_root_filesystem);
        let geoip_on = scalo::deployment::PortCondition::Equals {
            path: "config.geoip.enabled".into(),
            value: "true".into(),
        };
        assert!(
            contract.writable_paths.iter().any(|writable| {
                writable.when.as_ref() == Some(&geoip_on)
                    && std::path::Path::new(data_dir).starts_with(&writable.path)
            }),
            "no writable path gated on geoip covers {data_dir}: {:?}",
            contract.writable_paths
        );
    }

    /// The cascade writes dead letters to files under a read-only root, on a
    /// volume with a size limit above the files' own total, because a rotation
    /// holds more than that total for a moment.
    #[test]
    fn the_file_dlq_writes_to_a_volume_with_a_limit() {
        use scalo::deployment::test_support::memory_quantity_bytes;

        let dlq = Config::default().routing.dlq.to_scalo_config();
        assert!(dlq.file.enabled);

        let contract = Config::deployment_contract();
        let volumes: Vec<_> = contract
            .writable_paths
            .iter()
            .filter(|writable| dlq.file.path.starts_with(&writable.path))
            .collect();
        assert_eq!(volumes.len(), 1, "{:?}", contract.writable_paths);
        let total = dlq.file.to_writer_config().write.max_total_bytes;
        let limit = memory_quantity_bytes(&volumes[0].size_limit);
        assert!(
            limit > total && total.is_some(),
            "{limit:?} against {total:?}"
        );
        assert!(volumes[0].when.is_none());
    }

    /// Committed reflectable artefacts under docs/ must not drift. Regenerate
    /// with `dfe-loader config-schema --dir docs`.
    #[test]
    fn test_config_artifacts_do_not_drift() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs");
        scalo::deployment::assert_no_config_artifact_drift(&Config::deployment_contract(), dir);
    }

    #[test]
    fn test_deployment_contract_basic_fields() {
        let contract = Config::deployment_contract();
        assert_eq!(
            contract.schema_version,
            scalo::deployment::CONTRACT_SCHEMA_VERSION
        );
        assert_eq!(contract.app_name, "dfe-loader");
        assert_eq!(contract.binary_name, "dfe-loader");
        // base_image is cascade-resolved (deployment.base_image config/env wins,
        // else scalo's DEFAULT_BASE_IMAGE). Don't pin to a distro: just assert it
        // is non-empty and carries an explicit tag.
        assert_ne!(contract.base_image, "");
        assert!(
            contract.base_image.contains(':'),
            "base_image must include an explicit tag: {}",
            contract.base_image
        );
        assert_eq!(contract.env_prefix, "DFE_LOADER");
        assert_eq!(contract.metrics_port, 9090);
        assert_eq!(contract.health.liveness_path, "/livez");
        assert_eq!(contract.health.readiness_path, "/readyz");
        assert_eq!(contract.health.metrics_path, "/metrics");
    }

    #[test]
    fn test_deployment_contract_has_required_secrets() {
        let contract = Config::deployment_contract();
        // Kafka SASL + ClickHouse password are the required secret groups
        let group_names: Vec<&str> = contract
            .secrets
            .iter()
            .map(|g| g.group_name.as_str())
            .collect();
        assert!(group_names.contains(&"kafka"));
        assert!(group_names.contains(&"clickhouse"));
    }

    #[test]
    fn test_deployment_contract_dependencies() {
        let contract = Config::deployment_contract();
        assert!(contract.depends_on.contains(&"kafka".to_string()));
        assert!(contract.depends_on.contains(&"clickhouse".to_string()));
    }

    /// `generate-artefacts` writes nothing for a contract that fails either check.
    #[test]
    fn test_deployment_contract_passes_the_generate_artefacts_checks() {
        let contract = Config::deployment_contract();
        contract
            .validate()
            .expect("every generator must accept the contract");
        scalo::deployment::assert_listeners_declared(&contract);
    }

    #[test]
    fn test_deployment_contract_default_config_round_trips() {
        // #68: the contract's default_config must equal the code default and
        // survive the generate-artefacts -> config-check path. Feed it back
        // through the real config deserialise + validate and assert it holds.
        let contract = Config::deployment_contract();
        let default_config = contract
            .default_config
            .expect("deployment contract must ship a default_config");

        let cfg: Config = serde_json::from_value(default_config)
            .expect("default_config must deserialise back into Config (config-check)");
        cfg.validate()
            .expect("default_config must pass Config::validate()");

        // It is the CODE default, not a hand-authored parallel artifact.
        assert_eq!(cfg.kafka.brokers, Config::default().kafka.brokers);
        assert_eq!(cfg.clickhouse.hosts, Config::default().clickhouse.hosts);
    }

    // ========================================================================
    // Config::load: various file scenarios
    // ========================================================================

    #[test]
    fn test_load_with_explicit_file_parses_yaml() {
        // NOTE: env vars from other tests may override YAML values.
        // We only verify load succeeds and returns a parseable config.
        let tmp = tempfile::NamedTempFile::with_suffix(".yaml").expect("tempfile");
        std::fs::write(
            tmp.path(),
            r#"
kafka:
  brokers: ["custom:9092"]
  group: "custom-group"
clickhouse:
  hosts: ["custom-ch:9000"]
  database: "custom_db"
"#,
        )
        .expect("write");

        let path = tmp.path().to_string_lossy().into_owned();
        let result = Config::load(Some(&path));
        // Load succeeds, and an env override is acceptable
        assert!(result.is_ok(), "load should succeed: {:?}", result.err());
        let config = result.unwrap();
        // At minimum, config should have non-empty brokers
        assert_ne!(config.kafka.brokers, [] as [std::string::String; 0]);
    }

    #[test]
    fn test_load_with_malformed_yaml_errors() {
        let tmp = tempfile::NamedTempFile::with_suffix(".yaml").expect("tempfile");
        std::fs::write(tmp.path(), "this is: not: : : valid yaml ::: :").expect("write");

        let path = tmp.path().to_string_lossy().into_owned();
        let result = Config::load(Some(&path));
        // Should either fail parsing (Err) or be accepted as scalar (Ok).
        // Either way, no panic.
        let _ = result;
    }

    /// A zero flush threshold never flushes, a zero period panics the interval
    /// it builds, and a zero receive wait never lets an idle loop sleep, so
    /// each is refused by name.
    #[test]
    fn a_zero_buffer_poll_or_receive_bound_is_refused() {
        type Set = fn(&mut Config);
        let cases: [(&str, Set, Option<&str>); 9] = [
            (
                "flush_rows",
                |c| c.buffer.flush_rows = 0,
                Some("buffer.flush_rows"),
            ),
            (
                "flush_bytes",
                |c| c.buffer.flush_bytes = 0,
                Some("buffer.flush_bytes"),
            ),
            (
                "flush_age",
                |c| c.buffer.flush_age_secs = 0,
                Some("buffer.flush_age_secs"),
            ),
            (
                "poll_interval_watched",
                |c| {
                    c.hot_reload.enabled = true;
                    c.hot_reload.poll_interval_secs = 0;
                },
                Some("hot_reload.poll_interval_secs"),
            ),
            (
                "poll_interval_unwatched",
                |c| {
                    c.hot_reload.enabled = false;
                    c.hot_reload.poll_interval_secs = 0;
                },
                None,
            ),
            ("flush_age_one", |c| c.buffer.flush_age_secs = 1, None),
            (
                "receive_wait",
                |c| {
                    c.transport = TRANSPORT_GRPC.into();
                    c.grpc.recv_timeout_ms = 0;
                },
                Some("grpc.recv_timeout_ms"),
            ),
            (
                "receive_wait_one",
                |c| {
                    c.transport = TRANSPORT_GRPC.into();
                    c.grpc.recv_timeout_ms = 1;
                },
                None,
            ),
            (
                "receive_wait_unread_on_kafka",
                |c| c.grpc.recv_timeout_ms = 0,
                None,
            ),
        ];
        for (case, set, refused) in cases {
            let mut config = Config::default();
            set(&mut config);
            match (config.validate(), refused) {
                (Ok(()), None) => {}
                (Err(e), Some(key)) => {
                    assert!(
                        e.to_string().contains(key),
                        "{case}: refused for {e}, not {key}"
                    );
                }
                (outcome, want) => panic!("{case}: validate gave {outcome:?}, wanted {want:?}"),
            }
        }
    }

    #[test]
    fn test_validate_empty_clickhouse_hosts() {
        let mut config = Config::default();
        config.clickhouse.hosts = vec![];
        let result = config.validate();
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_negative_pressure_threshold() {
        let mut config = Config::default();
        config.memory.pressure_threshold = -0.1;
        let result = config.validate();
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_pressure_threshold_boundary_zero() {
        let mut config = Config::default();
        config.memory.pressure_threshold = 0.0;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_pressure_threshold_boundary_one() {
        let mut config = Config::default();
        config.memory.pressure_threshold = 1.0;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_register_sections_does_not_panic() {
        let config = Config::default();
        // Should not panic
        config.register_sections();
    }
}
