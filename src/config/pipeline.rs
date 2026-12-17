// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Pipeline configuration: routing, enrichment, metadata, field mapping.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use scalo::config::sensitive::SensitiveString;
use serde::{Deserialize, Serialize};

fn default_true() -> bool {
    true
}

// ============================================================================
// Payload Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct PayloadConfig {
    /// Pipeline processing mode.
    ///
    /// - `"json_primary"` (default): Schema-guided SIMD extraction + zero-copy `_json` splice.
    ///   Only schema-matching columns are extracted; everything else is captured via `_json`.
    ///   Requires schema resolution before per-column extraction works; messages arriving
    ///   before schema is resolved fall back to the legacy path.
    ///
    /// - `"legacy_flatten"`: Existing full-flatten + transform path. All fields are promoted
    ///   to the top level; `_json` is injected as a UTF-8 string copy of the raw payload.
    pub pipeline_mode: String,
}

impl Default for PayloadConfig {
    fn default() -> Self {
        Self {
            pipeline_mode: "json_primary".to_string(),
        }
    }
}

// ============================================================================
// Routing Configuration
// ============================================================================

/// Explicit per-organisation database routing.
///
/// When an org is listed here, messages from that org are routed to the
/// specified database (or `org_id` if `database` is omitted). Orgs NOT
/// listed always go to `default_db`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct OrgRoute {
    /// Tenant the record resolves to: its `org_id_field` value, else `default_org_id`.
    pub org_id: String,

    /// Target database. If omitted, the `org_id` itself is used as the database name.
    #[serde(default)]
    pub database: Option<String>,
}

impl OrgRoute {
    /// Return the effective database name for this org route.
    pub fn effective_database(&self) -> &str {
        self.database.as_deref().unwrap_or(&self.org_id)
    }
}

/// Tenant policy for a topic an external pipeline writes straight to.
///
/// No dfe-receiver stands in front of such a topic, so the loader itself keeps
/// a record from claiming another tenant or table. A record's `_org_id` and
/// `_source` stay only when they are the source's own value or on the matching
/// allow-list, and are replaced with the source's own otherwise.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ExternalTopic {
    /// The Kafka topic the policy covers, for example `cisco-ios_land`.
    pub topic: String,

    /// The source's own tenant: the `_org_id` a record gets when it carries none
    /// or one outside the allow-list.
    pub org_id: String,

    /// Further tenants a record on this topic may carry. Empty allows only `org_id`.
    #[serde(default)]
    pub allowed_org_ids: Vec<String>,

    /// The source's own name: the `_source` a record gets when it carries none
    /// or one outside the allow-list.
    pub source: String,

    /// Further sources a record on this topic may carry. Empty allows only `source`.
    #[serde(default)]
    pub allowed_sources: Vec<String>,

    /// Detect each record's format and load a record a format takes as its
    /// fields, before the tenant policy and routing read it (off by default).
    /// `autowash` is the same key in a config file.
    #[serde(default, alias = "autowash")]
    pub autoparse: crate::config::AutoparseConfig,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct RoutingConfig {
    /// Fields to check for table name (first match wins, dot notation for nested).
    /// A null or empty value counts as absent. Default: ["_source"]
    pub table_fields: Vec<String>,

    /// Database for every org not listed in `org_routes`.
    /// Default: "dfe" (shared multi-tenant schema)
    pub default_db: String,

    /// Default table if no `table_field` carries a value
    /// Default: "main"
    pub default_table: String,

    /// Field the `_org_id` tenant column reads (dot notation for nested),
    /// the common-header `_org_id` unless set.
    pub org_id_field: Option<String>,

    /// Tenant for a record whose `org_id_field` is absent, null or empty: the
    /// deployment's default org, `default` unless set.
    pub default_org_id: String,

    /// Per-organisation database routing, keyed on the tenant `_org_id` resolves to.
    /// Only orgs listed here receive their own database, all others go to `default_db`.
    /// Example: [{`org_id`: "acme"}, {`org_id`: "bigcorp", database: "`bigcorp_dfe`"}]
    #[serde(default)]
    pub org_routes: Vec<OrgRoute>,

    /// Topics an external pipeline writes directly, each with the tenant policy
    /// that keeps its records in their own `_org_id` and `_source`. A topic not
    /// listed here is trusted as it arrives.
    #[serde(default)]
    pub external_topics: Vec<ExternalTopic>,

    /// Source value to table name mapping
    /// Maps extracted source values to destination table names
    pub source_to_table: HashMap<String, String>,

    /// Schema version of each table, keyed by table name. A reload that changes
    /// a table's version re-reads its columns and column directives.
    pub table_schema_versions: HashMap<String, String>,

    /// Each deployed table's columns as its deploy created them, keyed by table
    /// name. A listed table in `default_db` takes records from the first one, with
    /// no wait on a schema read. `ClickHouse`'s own answer, read beside it,
    /// replaces them.
    pub table_schemas: HashMap<String, Vec<TableColumn>>,

    /// Topic suffixes to strip when deriving _source from Kafka topic name
    /// Example: topic "`auth_land`" with suffix "_land" → _source = "auth"
    pub topic_suffixes: Vec<String>,

    /// DLQ configuration
    pub dlq: DlqConfig,
}

/// One column of a deployed table, as `system.columns` lists it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TableColumn {
    pub name: String,
    /// The `ClickHouse` type, for example `LowCardinality(String)`.
    #[serde(rename = "type")]
    pub ty: String,
    /// `DEFAULT`, `MATERIALIZED` or `ALIAS`, empty for a column with no default.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub default_kind: String,
    /// The column comment, which carries its directives.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub comment: String,
}

/// The tenant a record with no org of its own lands in, the same in every DFE component.
pub const DEFAULT_ORG_ID: &str = "default";

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            table_fields: vec!["_source".to_string()],
            default_db: "dfe".to_string(),
            default_table: "main".to_string(),
            // The common-header _org_id, never a payload field a sender chose
            org_id_field: Some("_org_id".to_string()),
            default_org_id: DEFAULT_ORG_ID.to_string(),
            // No per-org routing by default (shared schema)
            org_routes: vec![],
            external_topics: vec![],
            source_to_table: HashMap::new(),
            table_schema_versions: HashMap::new(),
            table_schemas: HashMap::new(),
            topic_suffixes: vec!["_land".to_string(), "_load".to_string()],
            dlq: DlqConfig::default(),
        }
    }
}

// ============================================================================
// Computed Columns Configuration
// ============================================================================

/// Config cascade overrides for computed columns.
///
/// CEL expressions that produce column values at insert time.
/// Expressions are also read from `ClickHouse` column comments (`@computed:` directive).
///
/// Precedence (highest wins):
/// 1. Config per-table override (`overrides."db.table".column`)
/// 2. Config global (`columns.column`)
/// 3. `ClickHouse` column COMMENT `@computed:` directive
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ComputedColumnsConfig {
    /// Global computed columns (applied to all tables).
    /// Key: destination column name, Value: CEL expression.
    pub columns: indexmap::IndexMap<String, String>,

    /// Per-table overrides. Key: "db.table", Value: column→expression map.
    pub overrides: indexmap::IndexMap<String, indexmap::IndexMap<String, String>>,
}

impl Default for ComputedColumnsConfig {
    fn default() -> Self {
        Self {
            columns: indexmap::IndexMap::new(),
            overrides: indexmap::IndexMap::new(),
        }
    }
}

// ============================================================================
// GeoIP Configuration
// ============================================================================

pub use scalo::geoip_download::GeoIpProvider;

/// Where the downloaded `GeoIP` databases go by default, and where the deployment
/// contract mounts a writable volume for them.
pub(crate) const GEOIP_DATA_DIR: &str = "/var/lib/dfe/geoip";

/// Auto-download settings for `GeoIP` databases: scalo's shape, with the loader's data directory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct AutoDownloadConfig {
    /// Download a database on startup when the local copy is missing or stale
    pub enabled: bool,

    /// Directory the downloaded MMDB files are written to
    pub data_dir: PathBuf,

    /// `MaxMind` account ID (required for `max_mind_geo_lite2` provider)
    pub maxmind_account_id: Option<SensitiveString>,

    /// `MaxMind` license key (required for `max_mind_geo_lite2` provider)
    pub maxmind_license_key: Option<SensitiveString>,

    /// `IPinfo` token (required for `ip_info_lite` provider)
    pub ipinfo_token: Option<SensitiveString>,

    /// Max age in days before re-downloading (default: 30)
    pub max_age_days: u32,

    /// Largest download, and largest database decompressed from it, in bytes.
    /// A transfer past it is abandoned and the local copy kept.
    pub max_database_bytes: u64,
}

impl Default for AutoDownloadConfig {
    fn default() -> Self {
        let upstream = scalo::geoip_download::AutoDownloadConfig::default();
        Self {
            enabled: upstream.enabled,
            data_dir: PathBuf::from(GEOIP_DATA_DIR),
            maxmind_account_id: None,
            maxmind_license_key: None,
            ipinfo_token: None,
            max_age_days: upstream.max_age_days,
            max_database_bytes: upstream.max_database_bytes,
        }
    }
}

/// `GeoIP` enrichment configuration
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GeoIpConfig {
    /// Enable `GeoIP` enrichment
    pub enabled: bool,

    /// `GeoIP` database provider
    pub provider: GeoIpProvider,

    /// Explicit path to city MMDB file (overrides auto-download)
    pub city_db_path: Option<PathBuf>,

    /// Explicit path to ASN MMDB file (overrides auto-download)
    pub asn_db_path: Option<PathBuf>,

    /// Auto-download settings
    pub auto_download: AutoDownloadConfig,

    /// LRU cache capacity for lookup results
    pub cache_capacity: usize,
}

impl From<&GeoIpConfig> for scalo::geoip_download::GeoIpConfig {
    fn from(config: &GeoIpConfig) -> Self {
        let auto = &config.auto_download;
        Self {
            enabled: config.enabled,
            provider: config.provider,
            city_db_path: config.city_db_path.clone(),
            asn_db_path: config.asn_db_path.clone(),
            auto_download: scalo::geoip_download::AutoDownloadConfig {
                enabled: auto.enabled,
                data_dir: auto.data_dir.clone(),
                maxmind_account_id: auto.maxmind_account_id.clone(),
                maxmind_license_key: auto.maxmind_license_key.clone(),
                ipinfo_token: auto.ipinfo_token.clone(),
                max_age_days: auto.max_age_days,
                max_database_bytes: auto.max_database_bytes,
            },
        }
    }
}

impl Default for GeoIpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            provider: GeoIpProvider::DbIpLite,
            city_db_path: None,
            asn_db_path: None,
            auto_download: AutoDownloadConfig::default(),
            cache_capacity: 100_000,
        }
    }
}

// ============================================================================
// Enrichment Configuration
// ============================================================================

/// IP enrichment pipeline configuration (`GeoIP` + reputation + risk scoring)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct EnrichmentConfig {
    /// Fields to check for IP addresses (first match wins, order matters)
    ///
    /// Common field names to try: ["`src_ip`", "`client_ip`", "ip", "`source_ip`"]
    pub ip_fields: Vec<String>,

    /// IP reputation enrichment (VPN, Tor, proxy, botnet detection)
    pub reputation: ReputationEnrichmentConfig,

    /// Risk scoring (weighted composite score from geo + reputation data)
    pub risk_scoring: RiskScoringConfig,
}

impl Default for EnrichmentConfig {
    fn default() -> Self {
        Self {
            ip_fields: vec![
                "src_ip".into(),
                "client_ip".into(),
                "ip".into(),
                "source_ip".into(),
            ],
            reputation: ReputationEnrichmentConfig::default(),
            risk_scoring: RiskScoringConfig::default(),
        }
    }
}

/// Reputation enrichment configuration
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ReputationEnrichmentConfig {
    /// Enable reputation lookups
    pub enabled: bool,

    /// LRU cache capacity for lookup results
    pub cache_capacity: usize,

    /// Load blocklists from local files (plain text, one IP or CIDR per line)
    pub blocklist_files: Vec<String>,
}

impl Default for ReputationEnrichmentConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            cache_capacity: 100_000,
            blocklist_files: Vec::new(),
        }
    }
}

/// Risk scoring configuration. Every country list, weight, score and level band
/// below is a default a deployment can override.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct RiskScoringConfig {
    /// Enable risk scoring (requires at least `GeoIP` or reputation to be useful)
    pub enabled: bool,

    /// The entry in `presets` whose country lists apply. A name `presets` does
    /// not hold is refused at load.
    pub preset: String,

    /// Country lists by preset name. The loader ships `global`,
    /// `us_enterprise`, `eu_enterprise`, `apac_enterprise` and `high_security`.
    /// An entry set in config replaces the shipped entry of that name, or adds
    /// a new preset, and leaves the others as shipped.
    #[serde(deserialize_with = "over_shipped_presets")]
    pub presets: BTreeMap<String, RiskCountries>,

    /// Weight of each component in the composite score.
    pub weights: RiskWeights,

    /// Score each signal gives its component, 0-100.
    pub scores: RiskScores,

    /// Lowest composite score of each level above `minimal`.
    pub levels: RiskLevelBands,
}

impl Default for RiskScoringConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            preset: "global".into(),
            presets: shipped_risk_presets(),
            weights: RiskWeights::default(),
            scores: RiskScores::default(),
            levels: RiskLevelBands::default(),
        }
    }
}

impl RiskScoringConfig {
    /// The country lists `preset` names.
    #[must_use]
    pub fn countries(&self) -> Option<&RiskCountries> {
        self.presets.get(&self.preset)
    }

    /// Refuse a preset `presets` does not hold, a score past 100, and level
    /// bands that do not rise strictly within 1-100.
    ///
    /// # Errors
    ///
    /// The offending key under `enrichment.risk_scoring`, and the valid preset
    /// names for an unknown preset.
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.countries().is_none() {
            let valid: Vec<&str> = self.presets.keys().map(String::as_str).collect();
            return Err(format!(
                "enrichment.risk_scoring.preset '{}' is not a preset -- valid: {}",
                self.preset,
                valid.join(", ")
            ));
        }
        if let Some((name, score)) = self.scores.named().into_iter().find(|(_, s)| *s > 100) {
            return Err(format!(
                "enrichment.risk_scoring.scores.{name} is {score} -- a score is 0-100"
            ));
        }
        let l = &self.levels;
        if !(0 < l.low && l.low < l.medium && l.medium < l.high && l.high < l.critical)
            || l.critical > 100
        {
            return Err(format!(
                "enrichment.risk_scoring.levels must rise strictly within 1-100 \
                 (low {}, medium {}, high {}, critical {})",
                l.low, l.medium, l.high, l.critical
            ));
        }
        Ok(())
    }
}

/// The high- and medium-risk country codes of one preset (ISO 3166-1 alpha-2).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct RiskCountries {
    /// Countries scored `scores.high_risk_country`.
    pub high: Vec<String>,
    /// Countries scored `scores.medium_risk_country`.
    pub medium: Vec<String>,
}

/// The presets the loader ships, as `(name, high-risk, medium-risk)`.
const SHIPPED_RISK_PRESETS: [(&str, &[&str], &[&str]); 5] = [
    // OFAC sanctions
    ("global", &["KP", "IR", "SY"], &["RU", "CN", "VE", "CU"]),
    (
        "us_enterprise",
        &["CN", "RU", "KP", "IR", "SY", "CU", "VE"],
        &["UA", "BY", "PK", "NG", "VN"],
    ),
    (
        "eu_enterprise",
        &["RU", "KP", "IR", "SY", "BY"],
        &["CN", "UA", "PK"],
    ),
    ("apac_enterprise", &["KP", "AF", "MM"], &["RU", "IR"]),
    (
        "high_security",
        &["CN", "RU", "KP", "IR", "SY", "CU", "VE", "BY", "MM"],
        &["UA", "PK", "NG", "VN", "BD", "NP"],
    ),
];

fn shipped_risk_presets() -> BTreeMap<String, RiskCountries> {
    let owned =
        |codes: &[&str]| -> Vec<String> { codes.iter().map(|c| (*c).to_string()).collect() };
    SHIPPED_RISK_PRESETS
        .iter()
        .map(|(name, high, medium)| {
            let countries = RiskCountries {
                high: owned(high),
                medium: owned(medium),
            };
            ((*name).to_string(), countries)
        })
        .collect()
}

/// Lay the configured presets over the shipped ones.
fn over_shipped_presets<'de, D>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, RiskCountries>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let mut presets = shipped_risk_presets();
    presets.extend(BTreeMap::<String, RiskCountries>::deserialize(
        deserializer,
    )?);
    Ok(presets)
}

/// Weight of each component in the composite score. All zero scores 0.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct RiskWeights {
    /// Geographic component.
    pub geo: u8,
    /// Reputation component.
    pub reputation: u8,
    /// Privacy (anonymiser) component.
    pub privacy: u8,
    /// Threat component.
    pub threat: u8,
}

impl Default for RiskWeights {
    fn default() -> Self {
        Self {
            geo: 15,
            reputation: 25,
            privacy: 25,
            threat: 35,
        }
    }
}

/// Score each signal gives its component. Reputation and threat signals add
/// up, capped at 100.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct RiskScores {
    /// Geo: a public IP with no country.
    pub unknown_country: u8,
    /// Geo: a country in the preset's `high` list.
    pub high_risk_country: u8,
    /// Geo: a country in the preset's `medium` list.
    pub medium_risk_country: u8,
    /// Geo: any other country.
    pub other_country: u8,
    /// Reputation: VPN exit.
    pub vpn: u8,
    /// Reputation: open proxy.
    pub proxy: u8,
    /// Reputation: Tor exit.
    pub tor: u8,
    /// Reputation: datacenter range.
    pub datacenter: u8,
    /// Reputation: private relay.
    pub relay: u8,
    /// Privacy: one anonymiser among VPN, proxy, Tor and relay.
    pub one_anonymiser: u8,
    /// Privacy: two anonymisers.
    pub two_anonymisers: u8,
    /// Privacy: three or more anonymisers.
    pub three_anonymisers: u8,
    /// Threat: botnet member.
    pub botnet: u8,
    /// Threat: known malicious.
    pub malicious: u8,
    /// Threat: spam source.
    pub spam: u8,
    /// Threat: scanner.
    pub scanner: u8,
    /// Threat: the external abuse score at or above which the row carries the
    /// `high_abuse_score` factor. The abuse score itself is added as given.
    pub high_abuse_score: u8,
}

impl Default for RiskScores {
    fn default() -> Self {
        Self {
            unknown_country: 35,
            high_risk_country: 90,
            medium_risk_country: 60,
            other_country: 15,
            vpn: 50,
            proxy: 60,
            tor: 80,
            datacenter: 40,
            relay: 45,
            one_anonymiser: 40,
            two_anonymisers: 70,
            three_anonymisers: 95,
            botnet: 95,
            malicious: 90,
            spam: 70,
            scanner: 60,
            high_abuse_score: 80,
        }
    }
}

impl RiskScores {
    /// Every score with its config key.
    fn named(&self) -> [(&'static str, u8); 17] {
        [
            ("unknown_country", self.unknown_country),
            ("high_risk_country", self.high_risk_country),
            ("medium_risk_country", self.medium_risk_country),
            ("other_country", self.other_country),
            ("vpn", self.vpn),
            ("proxy", self.proxy),
            ("tor", self.tor),
            ("datacenter", self.datacenter),
            ("relay", self.relay),
            ("one_anonymiser", self.one_anonymiser),
            ("two_anonymisers", self.two_anonymisers),
            ("three_anonymisers", self.three_anonymisers),
            ("botnet", self.botnet),
            ("malicious", self.malicious),
            ("spam", self.spam),
            ("scanner", self.scanner),
            ("high_abuse_score", self.high_abuse_score),
        ]
    }
}

/// Lowest composite score of each risk level. Below `low` is `minimal`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct RiskLevelBands {
    /// Lowest `low` score.
    pub low: u8,
    /// Lowest `medium` score.
    pub medium: u8,
    /// Lowest `high` score.
    pub high: u8,
    /// Lowest `critical` score.
    pub critical: u8,
}

impl Default for RiskLevelBands {
    fn default() -> Self {
        Self {
            low: 20,
            medium: 40,
            high: 60,
            critical: 80,
        }
    }
}

// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct DlqConfig {
    pub enabled: bool,
    /// Backend mode: cascade (default), `fan_out`, `file_only`, `kafka_only`
    pub mode: String,
    /// DLQ topic name: when non-empty, every Kafka DLQ write routes here
    /// (routing=common). Empty selects per-destination `{dest}{topic_suffix}`
    /// routing -- reachable via config file only (flat-env drops empty values).
    pub topic: String,
    pub topic_suffix: String,
    /// File backend settings
    pub file_enabled: bool,
    pub file_path: String,
    /// Kafka backend settings
    pub kafka_enabled: bool,
    /// How long a flush or shutdown waits for the broker to acknowledge Kafka
    /// DLQ writes, in milliseconds. Entries still unacknowledged are then
    /// counted lost. Unset keeps scalo's default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kafka_send_timeout_ms: Option<u64>,
}

impl Default for DlqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            mode: "cascade".to_string(),
            // The fleet DLQ standard's per-app topic, so a non-chart deploy
            // (compose, bare) dead-letters to the standard name by default.
            topic: "dfe_loader_dlq".to_string(),
            topic_suffix: ".dlq".to_string(),
            file_enabled: true,
            file_path: "/var/spool/dfe/dlq".to_string(),
            kafka_enabled: true,
            kafka_send_timeout_ms: None,
        }
    }
}

impl DlqConfig {
    /// Anchored regexes matching every Kafka topic this DLQ writes to.
    ///
    /// Kafka auto-discovery excludes these, so the loader never consumes its
    /// own dead letters -- a common topic named like a landing topic
    /// (`dlq_land`) would otherwise match the `_land` include. Built from the
    /// config whether or not the Kafka backend is on, because the topic is
    /// the loader's either way.
    #[must_use]
    pub fn topic_exclude_patterns(&self) -> Vec<String> {
        if !self.topic.is_empty() {
            return vec![format!("^{}$", regex::escape(&self.topic))];
        }
        // Per-destination routing writes `{db.table}{topic_suffix}`. An empty
        // suffix would anchor to nothing and exclude every topic.
        if self.topic_suffix.is_empty() {
            return Vec::new();
        }
        vec![format!("{}$", regex::escape(&self.topic_suffix))]
    }

    /// Convert to scalo `DlqConfig` for the unified DLQ module.
    pub fn to_scalo_config(&self) -> scalo::dlq::DlqConfig {
        use scalo::dlq::{DlqMode, FileDlqConfig};

        let (mode, enabled) = match self.mode.as_str() {
            "disabled" => (DlqMode::Cascade, false),
            "fan_out" => (DlqMode::FanOut, self.enabled),
            "file_only" => (DlqMode::FileOnly, self.enabled),
            "kafka_only" => (DlqMode::KafkaOnly, self.enabled),
            "cascade" | "" => (DlqMode::Cascade, self.enabled),
            other => {
                // A typo'd mode must not silently pick a backend -- cascade
                // includes the file backend, which is an EROFS no-op deployed.
                tracing::warn!(mode = %other, "unknown dlq.mode, using cascade");
                (DlqMode::Cascade, self.enabled)
            }
        };

        let mut kafka = scalo::dlq::KafkaDlqConfig {
            enabled: self.kafka_enabled,
            topic_suffix: self.topic_suffix.clone(),
            common_topic: Some(self.topic.clone()),
            routing: if self.topic.is_empty() {
                scalo::dlq::DlqRouting::PerTable
            } else {
                scalo::dlq::DlqRouting::Common
            },
            ..scalo::dlq::KafkaDlqConfig::default()
        };
        if let Some(ms) = self.kafka_send_timeout_ms {
            kafka.send_timeout_ms = ms;
        }

        scalo::dlq::DlqConfig {
            enabled,
            mode,
            file: FileDlqConfig {
                enabled: self.file_enabled,
                path: self.file_path.clone().into(),
                ..FileDlqConfig::default()
            },
            kafka,
            ..scalo::dlq::DlqConfig::default()
        }
    }
}

/// Kafka DLQ topics whose dead letters the loader loads into a table of their own.
///
/// A dead letter carries the routing fields of the record it wraps, so each
/// topic here routes to `table` whatever its records name. One that fails is
/// dropped and counted, never dead-lettered again. Empty `topics` loads none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct DlqLoadConfig {
    /// DLQ topics to consume, alongside the data topics.
    pub topics: Vec<String>,
    /// Table every record from `topics` lands in, in the database `routing`
    /// picks for its tenant.
    pub table: String,
}

impl Default for DlqLoadConfig {
    fn default() -> Self {
        Self {
            // The fleet DLQ standard's per-app topics, which a DFE bootstrap creates.
            topics: [
                "dfe_receiver_dlq",
                "dfe_loader_dlq",
                "dfe_archiver_dlq",
                "dfe_fetcher_dlq",
                "dfe_transform_dlq",
            ]
            .map(String::from)
            .to_vec(),
            table: "dlq".to_string(),
        }
    }
}

impl DlqLoadConfig {
    /// Whether records read from `topic` are dead letters to load.
    #[must_use]
    pub fn loads(&self, topic: &str) -> bool {
        self.topics.iter().any(|t| t == topic)
    }

    /// Whether `db_table` is the table dead letters load into, in any database.
    #[must_use]
    pub fn loads_into(&self, db_table: &str) -> bool {
        !self.topics.is_empty()
            && db_table
                .split_once('.')
                .is_some_and(|(_, table)| table == self.table)
    }
}

// ============================================================================
// Batch Processing Configuration
// ============================================================================

/// The `batch_processing` keys the loader offers.
///
/// scalo's runtime reads the same key to build the batch engine. JSON is the
/// only payload format, so there is no `format` key. One left in a config is
/// ignored.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct BatchProcessingConfig {
    /// Maximum number of messages per rayon chunk.
    pub max_chunk_size: usize,
    /// JSON field the pre-route reads before the full parse. Unset skips the pre-route.
    pub routing_field: Option<String>,
    /// Pre-route filters, evaluated in order. The first match wins.
    pub pre_route_filters: Vec<scalo::worker::PreRouteFilterConfig>,
    /// Action to take when a message fails JSON parsing.
    pub parse_error_action: scalo::worker::engine::ParseErrorAction,
    /// Fields to pre-extract at parse time for routing lookups.
    pub known_fields: Vec<String>,
}

impl Default for BatchProcessingConfig {
    fn default() -> Self {
        // scalo owns these defaults, and `..` drops its payload format.
        let scalo::worker::BatchProcessingConfig {
            max_chunk_size,
            routing_field,
            pre_route_filters,
            parse_error_action,
            known_fields,
            ..
        } = scalo::worker::BatchProcessingConfig::default();
        Self {
            max_chunk_size,
            routing_field,
            pre_route_filters,
            parse_error_action,
            known_fields,
        }
    }
}

// ============================================================================
// Buffer Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct BufferConfig {
    /// Flush a table's buffer once its rows' input bytes reach this. A row
    /// counts the bytes of the message it came from.
    pub flush_bytes: usize,
    /// Flush a table's buffer once it holds this many rows.
    pub flush_rows: usize,
    /// Flush a table's buffer once this many seconds have passed since it last flushed.
    pub flush_age_secs: u64,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            // 64 MiB: 20000 rows of 1-2 KB trigger first, so this only caps oversized rows.
            flush_bytes: 64 * 1024 * 1024,
            flush_rows: 20_000,
            flush_age_secs: 5,
        }
    }
}

// ============================================================================
// Memory Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct MemoryConfig {
    /// Maximum memory for buffers in bytes. 0 = auto-detect (67% of available)
    pub limit_bytes: usize,
    /// Pressure threshold (0.0-1.0) - pause consumption above this
    pub pressure_threshold: f64,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            limit_bytes: 0, // Auto-detect
            pressure_threshold: 0.8,
        }
    }
}

// ============================================================================
// Metrics Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct MetricsConfig {
    pub enabled: bool,
    pub address: String,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            address: "0.0.0.0:9090".to_string(),
        }
    }
}

// ============================================================================
// Logging Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
    pub format: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            format: "json".to_string(),
        }
    }
}

// ============================================================================
// Timestamp Data Quality Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct TimestampDqConfig {
    pub enabled: bool,
    pub max_future_seconds: i64,
    pub max_past_seconds: i64,
    pub invalid_action: InvalidTimestampAction,
    pub correct_known_bad: bool,
}

impl Default for TimestampDqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_future_seconds: 600,
            max_past_seconds: 0, // 0 = no limit
            invalid_action: InvalidTimestampAction::default(),
            correct_known_bad: true,
        }
    }
}

/// What the loader does with a timestamp that fails the data-quality checks.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum InvalidTimestampAction {
    /// Replace the timestamp with the ingest time.
    #[default]
    ReplaceWithNow,
}

// ============================================================================
// Field Sanitization Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct FieldSanitizationConfig {
    pub strip_at_prefix: bool,
    pub handle_numeric_prefix: bool,
    pub numeric_prefix: String,
    pub collapse_underscores: bool,
    pub trim_underscores: bool,
    pub collision_strategy: String,
}

impl Default for FieldSanitizationConfig {
    fn default() -> Self {
        Self {
            strip_at_prefix: true,
            handle_numeric_prefix: true,
            numeric_prefix: "col_".to_string(),
            collapse_underscores: true,
            trim_underscores: true,
            collision_strategy: "last_wins".to_string(),
        }
    }
}

// ============================================================================
// Metadata Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct MetadataConfig {
    /// Master switch for common header field injection (default: true)
    /// When false, no common header fields (_timestamp, _`org_id`, _raw, _json, _tags, _source)
    /// are injected. Flattening and sanitization still apply.
    pub enabled: bool,

    pub inject_timestamp_load: bool,
    pub extract_timestamp_collector: bool,
    pub collector_timestamp_path: String,

    // Tags handling (Common Header v2)
    /// Fields to check for tags (first match wins, dot notation for nested)
    pub tags_fields: Vec<String>,
    /// Output field name for tags (underscore prefix avoids collision)
    pub tags_output: String,
    /// Drop tags entirely after routing extraction (saves storage)
    pub drop_tags: bool,

    // Capture mode (Common Header v2.1)
    /// Controls how _json and _raw columns are populated.
    /// All modes extract promoted fields to schema columns.
    #[serde(default)]
    pub capture_mode: CaptureMode,

    /// Per-table capture mode overrides (table name → mode)
    #[serde(default)]
    pub table_capture_modes: HashMap<String, CaptureMode>,

    // _json capture (Common Header v2)
    /// Not read: `capture_mode` decides whether `_json` is written.
    #[serde(alias = "capture_logjson", default = "default_true")]
    pub capture_json: bool,
    /// Output field name for _json
    #[serde(alias = "logjson_output")]
    pub json_output: String,

    // _raw field injection (Common Header v2)
    // Implements @renamed: first(source_fields...) → raw_output
    // Silent no-op if destination already present in data
    /// Enable _raw field injection from source (zero-copy rename)
    #[serde(default = "default_true")]
    pub capture_raw: bool,
    /// Fields renamed to `_raw` when the record has no `_raw` of its own, first
    /// match wins. Default: none, because `_json` already stores the field's
    /// text.
    pub raw_source_fields: Vec<String>,
    /// Output field name for raw log line
    pub raw_output: String,

    // _source field (Common Header v2)
    /// Enable _source field injection (destination table identifier)
    pub capture_source: bool,
    /// Fields to check for _source value in message data (first match wins)
    pub source_fields: Vec<String>,
    /// Output field name for _source
    pub source_output: String,

    // Routing field removal (Common Header v2)
    /// Remove routing fields from output after extraction
    pub remove_routing_fields: bool,
}

impl Default for MetadataConfig {
    fn default() -> Self {
        Self {
            enabled: true,

            inject_timestamp_load: true,
            extract_timestamp_collector: true,
            collector_timestamp_path: "tags.collector.timestamp".to_string(),

            // Tags handling defaults
            tags_fields: vec![
                "tags".to_string(),
                "_tags".to_string(),
                "meta".to_string(),
                "metadata.tags".to_string(),
            ],
            tags_output: "_tags".to_string(),
            drop_tags: false,

            // Capture mode (v2.1)
            capture_mode: CaptureMode::Full,
            table_capture_modes: HashMap::new(),

            // _json capture defaults
            capture_json: true,
            json_output: "_json".to_string(),

            // _raw capture defaults
            capture_raw: true,
            raw_source_fields: Vec::new(),
            raw_output: "_raw".to_string(),

            // _source capture defaults
            capture_source: true,
            source_fields: vec!["_source".to_string()],
            source_output: "_source".to_string(),

            // Routing field removal defaults
            remove_routing_fields: true,
        }
    }
}

// ============================================================================
// Profile Configuration
// ============================================================================

// ============================================================================
// KEDA Autoscaling Configuration
// ============================================================================

/// KEDA autoscaling thresholds the deployment contract publishes.
///
/// Not part of [`Config`](crate::config::Config): KEDA scales the deployment
/// from the `ScaledObject` the chart renders, so the value that moves a
/// threshold is the chart's `keda.*`, and a `keda:` block in the pod's own
/// config file changes nothing. The runtime scaling signal those thresholds
/// read is [`ScalingConfig`], which the pod does load.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct KedaConfig {
    pub enabled: bool,
    pub min_replicas: u32,
    pub max_replicas: u32,
    /// Seconds between KEDA polling the scaler
    pub polling_interval: u32,
    /// Seconds before scale-down after load drops
    pub cooldown_period: u32,
    /// Scale when consumer group lag exceeds this per partition
    pub kafka_lag_threshold: u64,
    /// Wake from zero replicas when lag exceeds this
    pub activation_lag_threshold: u64,
    /// Enable CPU-based scaling trigger
    pub cpu_enabled: bool,
    /// CPU utilisation percentage threshold
    pub cpu_threshold: u32,
}

impl Default for KedaConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_replicas: 1,
            max_replicas: 10,
            polling_interval: 15,
            cooldown_period: 300,
            kafka_lag_threshold: 1000,
            activation_lag_threshold: 0,
            cpu_enabled: true,
            cpu_threshold: 80,
        }
    }
}

// ============================================================================
// Scaling Pressure Configuration
// ============================================================================

/// Scaling pressure configuration for KEDA autoscaling.
///
/// Produces a 0-100 composite metric (`loader_scaling_pressure`) based on
/// weighted application signals with two hard gates (circuit breaker, memory).
///
/// Override weights at runtime via env vars:
///   `DFE_LOADER__SCALING__WEIGHT_KAFKA_LAG=0.45`
///   `DFE_LOADER__SCALING__SATURATION_BUFFER_DEPTH=20000`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ScalingConfig {
    /// Enable scaling pressure calculation.
    pub enabled: bool,
    /// Memory usage ratio (0.0-1.0) that forces `scaling_pressure` to 100.
    pub memory_gate_threshold: f64,
    // Component weights (should sum to ~1.0)
    pub weight_kafka_lag: f64,
    pub weight_buffer_depth: f64,
    pub weight_insert_latency: f64,
    pub weight_memory: f64,
    pub weight_errors: f64,
    // Component saturation points
    pub saturation_kafka_lag: f64,
    pub saturation_buffer_depth: f64,
    pub saturation_insert_latency: f64,
    pub saturation_errors: f64,
}

impl Default for ScalingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            memory_gate_threshold: 0.8,
            weight_kafka_lag: 0.35,
            weight_buffer_depth: 0.25,
            weight_insert_latency: 0.15,
            weight_memory: 0.15,
            weight_errors: 0.10,
            saturation_kafka_lag: 100_000.0,
            saturation_buffer_depth: 10_000.0,
            saturation_insert_latency: 5.0,
            saturation_errors: 100.0,
        }
    }
}

impl ScalingConfig {
    /// The scalo `ScalingPressureConfig` (gate thresholds) from this config.
    pub fn pressure_config(&self) -> scalo::ScalingPressureConfig {
        scalo::ScalingPressureConfig {
            enabled: self.enabled,
            memory_gate_threshold: self.memory_gate_threshold,
        }
    }

    /// The weighted KEDA components for this loader's scaling pressure.
    ///
    /// Shared between [`build_pressure`](Self::build_pressure) and the
    /// `ServiceApp::scaling_components` hook so the runtime's single
    /// `ScalingPressure` engine (the one `/scaling/pressure` serves to KEDA)
    /// and any standalone fallback engine register the SAME components.
    pub fn components(&self) -> Vec<scalo::ScalingComponent> {
        use scalo::ScalingComponent;
        vec![
            ScalingComponent::new(
                "kafka_lag",
                self.weight_kafka_lag,
                self.saturation_kafka_lag,
            ),
            ScalingComponent::new(
                "buffer_depth",
                self.weight_buffer_depth,
                self.saturation_buffer_depth,
            ),
            ScalingComponent::new(
                "insert_latency",
                self.weight_insert_latency,
                self.saturation_insert_latency,
            ),
            ScalingComponent::new("memory", self.weight_memory, 1.0),
            ScalingComponent::new("errors", self.weight_errors, self.saturation_errors),
        ]
    }

    /// Build a standalone `ScalingPressure` engine from this config.
    ///
    /// Used as a fallback when the scaling feature/section is off and the
    /// runtime hands back no shared engine (registered via
    /// `ServiceApp::scaling_components`).
    pub fn build_pressure(&self) -> scalo::ScalingPressure {
        scalo::ScalingPressure::new(self.pressure_config(), self.components())
    }
}

// ============================================================================
// Per-Table Capture Override Configuration
// ============================================================================

/// Per-table capture override configuration.
///
/// Controls how `_json` and `_raw` columns are populated.
///
/// All modes extract promoted fields to schema columns. The only difference
/// is where (or whether) the full payload is preserved.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum CaptureMode {
    /// `_json` = full payload (JSON type); `_raw` = a raw field the record
    /// carries itself (a receiver's raw capture, or an `@renamed` source), else
    /// NULL, so a JSON payload is never stored twice.
    #[default]
    Full,
    /// `_json` = NULL, `_raw` = entire Kafka payload as UTF-8 String
    RawOnly,
    /// `_json` = full payload (JSON type), `_raw` = NULL
    JsonOnly,
    /// `_json` = NULL, `_raw` = NULL -- only promoted schema fields
    ExtractedOnly,
}

/// Per-table capture configuration.
///
/// Resolved from three sources (highest priority first):
/// 1. DDL: `@capture_mode: raw_only` in table COMMENT
/// 2. Config: `table_capture_modes` map
/// 3. Config: global `capture_mode`
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableCaptureConfig {
    pub mode: CaptureMode,
}

// ============================================================================
// Schema Configuration
// ============================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SchemaConfig {
    /// TTL for cached schemas before background refresh marks them stale.
    pub cache_ttl_secs: u64,
    /// Whether to refresh the schema cache on insert errors.
    pub refresh_on_error: bool,
    /// How long, from startup, a failed schema fetch for a table the config
    /// names is retried in the background. Intake never waits on it. `0`
    /// fetches each table once.
    pub pre_warm_retry_secs: u64,
    /// Max messages buffered per table while waiting for schema resolution.
    /// On Kafka, the cap starts once the table's first schema fetch answers,
    /// and past it messages route to DLQ with a security event. Until then
    /// they use free space under `pending_max_total`. On gRPC, a table at this cap stops
    /// intake until its schema resolves.
    pub pending_max_per_table: usize,
    /// Max messages buffered across all tables.
    /// On Kafka, hitting this cap evicts the oldest entry FIFO across tables.
    /// On gRPC it stops intake until the buffer drains.
    pub pending_max_total: usize,
    /// Max age of a pending message before it is routed to DLQ. On gRPC with
    /// no working DLQ, messages keep waiting for their schema instead.
    pub pending_max_age_secs: u64,
}

impl Default for SchemaConfig {
    fn default() -> Self {
        Self {
            cache_ttl_secs: 300, // 5 minutes
            refresh_on_error: true,
            pre_warm_retry_secs: 60,
            pending_max_per_table: 1000,
            pending_max_total: 10_000,
            pending_max_age_secs: 30,
        }
    }
}

// ============================================================================
// Auto-Initialization Configuration
// ============================================================================

/// Hot-reload configuration
///
/// Controls whether the config file is watched for changes at runtime.
/// When enabled, the config cascade is re-evaluated on file change and
/// safe-to-reload settings are applied without process restart.
///
/// **Safe to hot-reload:** buffer thresholds, routing, metadata, field
/// sanitisation, timestamp DQ.
///
/// **Requires restart:** Kafka brokers/topics/auth, `ClickHouse` hosts/auth,
/// payload pipeline mode, transport type, `routing.dlq`, field mapping,
/// enrichment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct HotReloadConfig {
    /// Watch the config file and apply a reloadable change without a restart.
    /// On unless set false, because the deployment contract's `hot_paths`
    /// keeps a `routing` edit from rolling the pods.
    pub enabled: bool,

    /// Polling interval in seconds for checking file changes
    pub poll_interval_secs: u64,

    /// Debounce duration in milliseconds — minimum time between reloads
    pub debounce_ms: u64,
}

impl Default for HotReloadConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            poll_interval_secs: 5,
            debounce_ms: 500,
        }
    }
}

// ============================================================================
// Field Mapping Configuration
// ============================================================================

/// Field mapping configuration for normalising source field names.
///
/// Supports renaming or copying fields from source to destination names.
/// Rules come from two sources with clear precedence:
/// 1. `ClickHouse` column comments (`@renamed` directives) — highest priority
/// 2. External remap files (CSV/YAML/JSON) and built-in presets — lower priority
///
/// CSV files are compatible with the elastic/ecs-mapper format:
/// `source_field,destination_field,copy_action`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct FieldMappingConfig {
    /// Master switch (default: false — no impact on existing pipelines)
    pub enabled: bool,

    /// Default action when not specified per-field: "rename" or "copy"
    /// - rename: source field removed, value moved to destination (zero-copy)
    /// - copy: source field retained, value cloned to destination
    pub default_action: String,

    /// Built-in mapping preset: "ecs", "cim", "beats", or "none"
    pub builtin: String,

    /// External remap file paths (CSV/YAML/JSON, loaded in order)
    /// Later files override earlier ones for the same destination field.
    pub files: Vec<String>,

    /// Per-destination field action overrides
    pub overrides: HashMap<String, FieldMappingOverride>,
}

/// Per-field override for mapping action
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FieldMappingOverride {
    /// Action for this field: "rename" or "copy"
    pub action: String,
}

impl Default for FieldMappingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            default_action: "rename".to_string(),
            builtin: "none".to_string(),
            files: vec![],
            overrides: HashMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========================================================================
    // DlqConfig::to_scalo_config — mode parsing
    // ========================================================================

    #[test]
    fn dlq_config_mode_cascade() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "cascade".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert!(rc.enabled);
        // Cascade is the default variant
    }

    #[test]
    fn dlq_config_mode_disabled_forces_off() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "disabled".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        // "disabled" mode overrides enabled flag to false
        assert!(!rc.enabled);
    }

    #[test]
    fn dlq_config_mode_fan_out() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "fan_out".to_string(),
            file_enabled: false,
            kafka_enabled: false,
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert!(rc.enabled);
    }

    #[test]
    fn dlq_config_mode_file_only() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "file_only".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert!(rc.enabled);
        assert!(rc.file.enabled);
    }

    #[test]
    fn dlq_config_mode_kafka_only() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "kafka_only".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert!(rc.enabled);
    }

    #[test]
    fn dlq_config_mode_unknown_defaults_to_cascade() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "bogus_mode".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert!(rc.enabled);
        // Unknown mode falls through to Cascade + enabled stays
    }

    #[test]
    fn dlq_config_disabled_flag_respected() {
        let cfg = DlqConfig {
            enabled: false,
            mode: "cascade".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert!(!rc.enabled);
    }

    #[test]
    fn dlq_config_topic_suffix_propagated() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "kafka_only".to_string(),
            topic_suffix: ".custom_dlq".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert_eq!(rc.kafka.topic_suffix, ".custom_dlq");
    }

    #[test]
    fn dlq_kafka_send_timeout_reaches_scalo_and_unset_keeps_its_default() {
        let set = DlqConfig {
            kafka_send_timeout_ms: Some(30_000),
            ..default_dlq_base()
        };
        assert_eq!(set.to_scalo_config().kafka.send_timeout_ms, 30_000);

        let unset = default_dlq_base();
        assert_eq!(
            unset.to_scalo_config().kafka.send_timeout_ms,
            scalo::dlq::KafkaDlqConfig::default().send_timeout_ms
        );
    }

    #[test]
    fn dlq_kafka_send_timeout_parses_from_yaml() {
        let cfg: DlqConfig = scalo::yaml::from_str(
            "kafka_send_timeout_ms: 12000",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("parse dlq yaml");
        assert_eq!(cfg.kafka_send_timeout_ms, Some(12_000));
    }

    #[test]
    fn dlq_config_topic_propagated_as_common_topic() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "kafka_only".to_string(),
            topic: "dfe_loader_dlq".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert_eq!(rc.kafka.common_topic.as_deref(), Some("dfe_loader_dlq"));
        assert_eq!(rc.kafka.routing, scalo::dlq::DlqRouting::Common);
    }

    #[test]
    fn dlq_config_empty_topic_keeps_per_table_routing() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "kafka_only".to_string(),
            topic: String::new(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert_eq!(rc.kafka.routing, scalo::dlq::DlqRouting::PerTable);
        // An empty topic stays set, so scalo does not swap in its `<service>.dlq` default.
        assert_eq!(rc.kafka.common_topic.as_deref(), Some(""));
    }

    #[test]
    fn dlq_config_unknown_mode_falls_back_to_cascade() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "kafka-only".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert_eq!(rc.mode, scalo::dlq::DlqMode::Cascade);
        assert!(rc.enabled);
    }

    #[test]
    fn dlq_config_file_path_propagated() {
        let cfg = DlqConfig {
            enabled: true,
            mode: "file_only".to_string(),
            file_path: "/custom/dlq/path".to_string(),
            ..default_dlq_base()
        };
        let rc = cfg.to_scalo_config();
        assert_eq!(rc.file.path.to_string_lossy(), "/custom/dlq/path");
    }

    #[test]
    fn dlq_common_topic_is_excluded_literally() {
        let cfg = DlqConfig {
            topic: "dfe.dlq".to_string(),
            ..default_dlq_base()
        };
        let patterns = cfg.topic_exclude_patterns();
        assert_eq!(patterns, [r"^dfe\.dlq$"]);

        // The dot is escaped: a topic differing only there is not the DLQ.
        let re = regex::Regex::new(&patterns[0]).expect("pattern compiles");
        assert!(re.is_match("dfe.dlq"));
        assert!(!re.is_match("dfeXdlq"));
        assert!(!re.is_match("dfe.dlq_land"), "anchored at both ends");
    }

    #[test]
    fn dlq_per_destination_routing_excludes_its_suffix() {
        let cfg = DlqConfig {
            topic: String::new(),
            topic_suffix: ".dlq".to_string(),
            ..default_dlq_base()
        };
        let patterns = cfg.topic_exclude_patterns();
        assert_eq!(patterns, [r"\.dlq$"]);

        let re = regex::Regex::new(&patterns[0]).expect("pattern compiles");
        assert!(re.is_match("dfe.events.dlq"));
        assert!(!re.is_match("events_land"));
    }

    #[test]
    fn dlq_with_no_topic_and_no_suffix_excludes_nothing() {
        let cfg = DlqConfig {
            topic: String::new(),
            topic_suffix: String::new(),
            ..default_dlq_base()
        };
        assert!(
            cfg.topic_exclude_patterns().is_empty(),
            "an empty suffix must not become a `$` that excludes every topic"
        );
    }

    fn default_dlq_base() -> DlqConfig {
        DlqConfig {
            enabled: true,
            mode: "cascade".to_string(),
            topic: "dfe.dlq".to_string(),
            topic_suffix: ".dlq".to_string(),
            file_enabled: true,
            file_path: "/var/spool".to_string(),
            kafka_enabled: true,
            kafka_send_timeout_ms: None,
        }
    }

    // ========================================================================
    // ScalingConfig::build_pressure
    // ========================================================================

    #[test]
    fn scaling_config_build_pressure_default() {
        let cfg = ScalingConfig::default();
        let _pressure = cfg.build_pressure();
        // Construction succeeds — no panic
    }

    #[test]
    fn scaling_config_build_pressure_with_custom_values() {
        let mut cfg = ScalingConfig::default();
        cfg.enabled = true;
        cfg.memory_gate_threshold = 0.8;
        cfg.weight_kafka_lag = 0.5;
        cfg.saturation_kafka_lag = 50_000.0;
        let _pressure = cfg.build_pressure();
        // Should construct without panic
    }

    #[test]
    fn scaling_config_build_pressure_disabled() {
        let mut cfg = ScalingConfig::default();
        cfg.enabled = false;
        let _pressure = cfg.build_pressure();
        // Disabled is valid construction
    }

    // ========================================================================
    // Default configs sanity
    // ========================================================================

    #[test]
    fn dlq_config_default_values() {
        let cfg = DlqConfig::default();
        assert!(cfg.enabled);
        assert_eq!(cfg.mode, "cascade");
        assert_eq!(cfg.topic, "dfe_loader_dlq");
        assert!(cfg.file_enabled);
        assert!(cfg.kafka_enabled);
    }

    #[test]
    fn payload_config_default_values() {
        let cfg = PayloadConfig::default();
        assert_eq!(cfg.pipeline_mode, "json_primary");
    }

    #[test]
    fn payload_config_from_an_older_render_still_loads() {
        // An engine render from before JSON-only still carries the format keys.
        let cfg: PayloadConfig = serde_json::from_str(
            r#"{"format": "auto", "mismatch_threshold": 10, "pipeline_mode": "legacy_flatten"}"#,
        )
        .expect("removed keys are ignored, not refused");
        assert_eq!(cfg.pipeline_mode, "legacy_flatten");
    }

    #[test]
    fn field_mapping_config_default_values() {
        let cfg = FieldMappingConfig::default();
        assert!(!cfg.enabled);
        assert_eq!(cfg.default_action, "rename");
        assert_eq!(cfg.builtin, "none");
        assert_eq!(cfg.files, [] as [std::string::String; 0]);
        assert!(cfg.overrides.is_empty());
    }

    #[test]
    fn schema_config_default_has_new_fields() {
        let c = SchemaConfig::default();
        assert_eq!(c.cache_ttl_secs, 300);
        assert_eq!(c.pre_warm_retry_secs, 60);
        assert_eq!(c.pending_max_per_table, 1000);
        assert_eq!(c.pending_max_total, 10_000);
        assert_eq!(c.pending_max_age_secs, 30);
    }

    #[test]
    fn capture_mode_json_only_round_trips() {
        let parsed: CaptureMode =
            scalo::yaml::from_str("json_only", "config.yaml", scalo::yaml::Profile::Config)
                .unwrap();
        assert_eq!(parsed, CaptureMode::JsonOnly);

        let rendered = serde_json::to_string(&CaptureMode::JsonOnly).unwrap();
        assert_eq!(rendered, "\"json_only\"");
    }

    #[test]
    fn schema_config_deserialises_partial_yaml() {
        // Only overriding cache_ttl_secs — new fields stay at defaults.
        let yaml = "cache_ttl_secs: 600\n";
        let c: SchemaConfig =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(c.cache_ttl_secs, 600);
        assert_eq!(c.pre_warm_retry_secs, 60);
        assert_eq!(c.pending_max_per_table, 1000);
    }
}
