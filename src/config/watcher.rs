// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Configuration hot-reload on scalo's `ConfigReloader<T>`.
//!
//! The reloader polls the file's mtime (which works on S3, NFS and FUSE
//! mounts), reloads on SIGHUP, and debounces rapid changes. This module adds
//! the loader's own rules: a reload loads with [`Config::load`] and applies
//! only a config that passes [`validate_config`].
//!
//! ```ignore
//! use dfe_loader::config::{Config, SharedConfig, config_reloader};
//!
//! let shared = SharedConfig::new(Config::load(Some("config.yaml"))?);
//! let _handle = config_reloader(
//!     Path::new("config.yaml"),
//!     Duration::from_secs(5),
//!     Duration::from_millis(500),
//!     shared.clone(),
//! )
//! .start();
//! ```

use std::path::Path;
use std::time::Duration;

use scalo::config::reloader::{ConfigReloader, ReloaderConfig};

use super::shared::SharedConfig;
use super::{Config, DlqLoadConfig};
use crate::Result;

/// A reloader for the config file at `path`, started with `.start()`.
///
/// Rereads the file every `poll_interval` and on SIGHUP, waiting `debounce`
/// between reloads, and applies a config only once [`validate_config`] accepts it.
pub fn config_reloader(
    path: &Path,
    poll_interval: Duration,
    debounce: Duration,
    shared_config: SharedConfig,
) -> ConfigReloader<Config> {
    let path_text = path.to_string_lossy().to_string();
    let live_dlq_load = shared_config.read().dlq_load.clone();

    let reloader_config = ReloaderConfig {
        config_path: Some(path.to_path_buf()),
        poll_interval,
        // File polling is enough, so the periodic reload stays off.
        periodic_interval: Duration::ZERO,
        debounce,
        enable_sighup: true,
    };

    ConfigReloader::new(
        reloader_config,
        shared_config,
        move || {
            Config::load(Some(&path_text))
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        },
        move |cfg| {
            validate_config(cfg, &live_dlq_load)
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        },
    )
}

/// Validate a config before applying.
///
/// Delegates to [`Config::validate`]: a reload judged by its own rule set
/// refuses a config startup accepted, and the loader then runs on the stale
/// one with only a log line to say so. `live` is the `dlq_load` the process
/// started with, which a reload does not change.
fn validate_config(config: &Config, live: &DlqLoadConfig) -> Result<()> {
    config.validate()?;
    config.refuse_dead_letter_default(live)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Validate `config` as a reload does, in a process started on the shipped
    /// `dlq_load`.
    fn reload(config: &Config) -> Result<()> {
        validate_config(config, &DlqLoadConfig::default())
    }

    #[test]
    fn a_reload_never_makes_the_dlq_table_the_default() {
        // (default table, dlq_load.table in the reloaded file, loading at
        //  startup, refused)
        let cases = [
            ("main", "dlq", true, false),
            ("dlq", "dlq", true, true),
            // dlq_load changes on restart, so the process still loads into dlq.
            ("dlq", "dead", true, true),
            ("main", "main", true, true),
            ("dlq", "dead", false, false),
        ];
        for (default_table, file_table, loading, refused) in cases {
            let mut config = Config::default();
            config.routing.default_table = default_table.into();
            config.dlq_load.table = file_table.into();
            let mut live = DlqLoadConfig::default();
            if !loading {
                live.topics.clear();
            }
            let label = format!("default {default_table}, file {file_table}, loading {loading}");
            match (validate_config(&config, &live), refused) {
                (Ok(()), false) => {}
                (Err(e), true) => assert!(
                    e.to_string().contains("routing.default_table"),
                    "{label}: {e}"
                ),
                (other, _) => panic!("{label}: unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn test_validate_config_valid() {
        let config = Config::default();
        assert!(reload(&config).is_ok());
    }

    #[test]
    fn test_validate_config_empty_brokers() {
        let mut config = Config::default();
        config.kafka.brokers = vec![];
        assert!(reload(&config).is_err());
    }

    #[test]
    fn test_validate_config_empty_clickhouse_hosts() {
        let mut config = Config::default();
        config.clickhouse.hosts = vec![];
        assert!(reload(&config).is_err());
    }

    #[test]
    fn test_validate_config_zero_flush_rows() {
        let mut config = Config::default();
        config.buffer.flush_rows = 0;
        assert!(reload(&config).is_err());
    }

    /// A brokerless profile gives the loader no broker address, and a reload
    /// must accept that as readily as startup does: rejected, the loader keeps
    /// serving the config it booted with.
    #[test]
    fn test_validate_config_grpc_transport_needs_no_broker() {
        let mut config = Config::default();
        config.transport = crate::config::loader::TRANSPORT_GRPC.to_string();
        config.kafka.brokers = vec![];
        config.grpc.listen = Some("0.0.0.0:6000".to_string());
        assert!(config.is_direct());
        reload(&config).expect("a reload on the direct transport reaches no broker");
    }
}
