// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Configuration loading and hot-reload
//!
//! ## Hot-Reload Support
//!
//! The config module supports hot-reloading via file polling and SIGHUP,
//! using the generic `SharedConfig<T>` and `ConfigReloader<T>` from
//! `scalo`. File polling works reliably on all filesystem types
//! including S3, NFS, and FUSE mounts.
//!
//! ```ignore
//! use dfe_loader::config::{Config, SharedConfig, config_reloader};
//!
//! let config = Config::load(Some("config.yaml"))?;
//! let shared = SharedConfig::new(config);
//!
//! // Start watching for changes (file polling + SIGHUP)
//! let _handle = config_reloader(
//!     Path::new("config.yaml"),
//!     Duration::from_secs(5),
//!     Duration::from_millis(500),
//!     shared.clone(),
//! )
//! .start();
//!
//! // Components can subscribe to changes
//! let mut rx = shared.subscribe();
//! ```

pub mod autoparse;
pub mod credentials;
pub mod kafka;
pub mod loader;
pub mod pipeline;
pub mod shared;
pub mod watcher;

// Re-export all config types — callers use `config::KafkaConfig` etc.
pub use autoparse::AutoparseConfig;
pub use kafka::{GrpcConfig, KafkaConfig, SaslConfig, SaslMechanism, TlsConfig};
pub use loader::{
    BufferConfig, ClickHouseConfig, Config, HotReloadConfig, LoggingConfig, MemoryConfig,
    MetricsConfig, ScalingConfig,
};
pub use pipeline::{
    AutoDownloadConfig, CaptureMode, ComputedColumnsConfig, DEFAULT_ORG_ID, DlqConfig,
    DlqLoadConfig, EnrichmentConfig, ExternalTopic, FieldMappingConfig, FieldMappingOverride,
    FieldSanitizationConfig, GeoIpConfig, GeoIpProvider, InvalidTimestampAction, MetadataConfig,
    OrgRoute, PayloadConfig, ReputationEnrichmentConfig, RiskCountries, RiskLevelBands, RiskScores,
    RiskScoringConfig, RiskWeights, RoutingConfig, SchemaConfig, TableCaptureConfig, TableColumn,
    TimestampDqConfig,
};
pub use shared::SharedConfig;
pub use watcher::config_reloader;
