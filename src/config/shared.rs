// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Shared configuration with hot-reload support
//!
//! Re-exports `scalo::config::shared::SharedConfig<Config>` as
//! `SharedConfig` for backward compatibility. All DFE components share
//! the same generic abstraction from scalo.

use super::Config;

/// Thread-safe shared configuration with hot-reload support.
///
/// This is a type alias for the generic `SharedConfig<T>` from scalo,
/// specialised to dfe-loader's `Config` struct.
///
/// ## Usage
///
/// ```ignore
/// use dfe_loader::config::{Config, SharedConfig};
///
/// let shared = SharedConfig::new(config);
///
/// // Read config (zero-copy via read guard)
/// let cfg = shared.read();
/// println!("Buffer size: {}", cfg.buffer.flush_rows);
///
/// // Subscribe to changes
/// let mut rx = shared.subscribe();
/// tokio::spawn(async move {
///     while rx.changed().await.is_ok() {
///         println!("Config reloaded! Version: {}", *rx.borrow());
///     }
/// });
///
/// // Update config (from reloader)
/// shared.update(new_config);
/// ```
pub type SharedConfig = scalo::config::shared::SharedConfig<Config>;
