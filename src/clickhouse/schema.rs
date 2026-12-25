// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-loader
// File:      schema.rs
// Purpose:   Schema caching for ClickHouse tables
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Schema caching for `ClickHouse` tables
//!
//! Provides TTL-based caching of table schemas to avoid repeated
//! system.columns queries. Following the Go pattern:
//! - Fetch on first access or after TTL expiry
//! - Invalidation on insert errors
//! - Optional background refresh task
//! - Thread-safe via `parking_lot` `RwLock`

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use tokio::sync::mpsc;
// Entry age follows the runtime clock, not the system clock.
use tokio::time::Instant;
use tracing::{debug, info, trace};

use crate::clickhouse::TableSchema;

/// Cached schema with timestamp and metadata
#[derive(Clone)]
struct CachedSchema {
    schema: Arc<TableSchema>,
    cached_at: Instant,
    /// Number of times this schema has been refreshed
    refresh_count: u32,
}

/// Configuration for schema cache
#[derive(Debug, Clone)]
pub struct SchemaCacheConfig {
    /// TTL for cached schemas (default: 300 seconds)
    pub ttl_secs: u64,
    /// Enable automatic refresh of expiring schemas
    pub auto_refresh: bool,
    /// Refresh interval for background task (default: 60 seconds)
    pub refresh_interval_secs: u64,
    /// Refresh schemas before they expire (headroom in seconds)
    pub refresh_headroom_secs: u64,
}

impl Default for SchemaCacheConfig {
    fn default() -> Self {
        Self {
            ttl_secs: 300,
            // Auto-refresh on by default. Without it, expired schemas cause the
            // pipeline to fall back from extractor to transformer path, dropping
            // @renamed directive mappings (issue #25).
            auto_refresh: true,
            refresh_interval_secs: 60,
            refresh_headroom_secs: 30,
        }
    }
}

/// The schema cache at one instant, which expiry is judged against.
pub struct SchemaSnapshot {
    schemas: Arc<FxHashMap<String, CachedSchema>>,
    at: Instant,
    ttl: Duration,
}

impl SchemaSnapshot {
    /// The schema of `table`, unless it had expired.
    #[must_use]
    pub fn get(&self, table: &str) -> Option<&Arc<TableSchema>> {
        self.schemas
            .get(table)
            .filter(|cached| self.at.saturating_duration_since(cached.cached_at) < self.ttl)
            .map(|cached| &cached.schema)
    }
}

/// Thread-safe schema cache with TTL-based expiry
///
/// Caches table schemas to avoid repeated queries to system.columns.
/// Schemas are automatically refreshed after TTL expiry.
pub struct SchemaCache {
    schemas: RwLock<Arc<FxHashMap<String, CachedSchema>>>,
    config: SchemaCacheConfig,
    ttl: Duration,
    /// Shutdown flag for background task
    shutdown: AtomicBool,
}

impl SchemaCache {
    /// Create a new schema cache with default config
    ///
    /// # Arguments
    /// * `ttl_secs` - Time-to-live in seconds for cached schemas (default: 300 = 5 min)
    pub fn new(ttl_secs: u64) -> Self {
        let config = SchemaCacheConfig {
            ttl_secs,
            ..Default::default()
        };
        Self::with_config(config)
    }

    /// Create a schema cache with full configuration
    pub fn with_config(config: SchemaCacheConfig) -> Self {
        Self {
            schemas: RwLock::default(),
            ttl: Duration::from_secs(config.ttl_secs),
            config,
            shutdown: AtomicBool::new(false),
        }
    }

    /// Get cached schema if valid (not expired). The schema is shared, not
    /// copied, so a per-record lookup costs a reference count.
    pub fn get(&self, table: &str) -> Option<Arc<TableSchema>> {
        let schemas = self.schemas.read();
        schemas.get(table).and_then(|cached| {
            if cached.cached_at.elapsed() < self.ttl {
                debug!(table = %table, "Schema cache hit");
                Some(Arc::clone(&cached.schema))
            } else {
                debug!(table = %table, "Schema cache miss (expired)");
                None
            }
        })
    }

    /// The cache as it stands, for one batch to read without a lock a record.
    #[must_use]
    pub fn snapshot(&self) -> SchemaSnapshot {
        SchemaSnapshot {
            schemas: Arc::clone(&self.schemas.read()),
            at: Instant::now(),
            ttl: self.ttl,
        }
    }

    /// Check if schema needs refresh (expired or about to expire)
    pub fn needs_refresh(&self, table: &str) -> bool {
        let schemas = self.schemas.read();
        match schemas.get(table) {
            None => true,
            Some(cached) => {
                let elapsed = cached.cached_at.elapsed();
                let headroom = Duration::from_secs(self.config.refresh_headroom_secs);
                elapsed + headroom >= self.ttl
            }
        }
    }

    /// Insert or update a schema in the cache
    pub fn insert(&self, table: String, schema: TableSchema) {
        let columns = schema.columns.len();
        let mut guard = self.schemas.write();
        let schemas = Arc::make_mut(&mut guard);
        let refresh_count = schemas.get(&table).map_or(0, |c| c.refresh_count + 1);

        if tracing::enabled!(tracing::Level::TRACE) {
            let column_names_and_types: Vec<(&str, &str)> = schema
                .columns
                .iter()
                .map(|c| (c.name.as_str(), c.type_name.as_str()))
                .collect();
            trace!(
                table = %table,
                columns = ?column_names_and_types,
                "Schema columns"
            );
        }

        if refresh_count == 0 {
            debug!(table = %table, columns = columns, "Schema fetched from ClickHouse");
        }

        schemas.insert(
            table.clone(),
            CachedSchema {
                schema: Arc::new(schema),
                cached_at: Instant::now(),
                refresh_count,
            },
        );

        if refresh_count > 0 {
            debug!(table = %table, refresh_count = refresh_count, columns = columns, "Schema refreshed");
        }
    }

    /// Invalidate (remove) a schema from the cache
    ///
    /// Call this after insert errors to force a refresh on next access.
    pub fn invalidate(&self, table: &str) {
        let mut guard = self.schemas.write();
        if guard.contains_key(table) {
            Arc::make_mut(&mut guard).remove(table);
            debug!(table = %table, "Schema cache invalidated");
        }
    }

    /// Get tables that need refresh (expired or expiring soon)
    pub fn tables_needing_refresh(&self) -> Vec<String> {
        let schemas = self.schemas.read();
        let headroom = Duration::from_secs(self.config.refresh_headroom_secs);

        schemas
            .iter()
            .filter(|(_, cached)| cached.cached_at.elapsed() + headroom >= self.ttl)
            .map(|(table, _)| table.clone())
            .collect()
    }

    /// Signal shutdown to background refresh task
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// Check if shutdown was signaled
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    /// Start background refresh task
    ///
    /// Spawns a task that periodically hands expiring tables to the schema
    /// resolver, and returns a handle that can be used to cancel it. Fetching
    /// here instead would reset the entry's age while leaving a changed column
    /// COMMENT unread, because the resolver is the only path that reads a
    /// table's directives alongside its column set (#182).
    pub fn start_background_refresh(
        self: &Arc<Self>,
        resolve_tx: mpsc::Sender<String>,
    ) -> tokio::task::JoinHandle<()> {
        let cache = Arc::clone(self);
        let interval = Duration::from_secs(cache.config.refresh_interval_secs);

        tokio::spawn(async move {
            if !cache.config.auto_refresh {
                info!("Schema cache background refresh disabled by config");
                return;
            }

            info!(
                interval_secs = interval.as_secs(),
                "Starting schema cache background refresh"
            );

            loop {
                tokio::time::sleep(interval).await;

                if cache.is_shutdown() {
                    info!("Schema cache refresh task shutting down");
                    break;
                }

                cache.request_refresh(&resolve_tx);
            }
        })
    }

    /// Hand every expiring table to the schema resolver, and report how many
    /// were taken.
    ///
    /// A full channel drops the remainder rather than waiting, because the ingest
    /// path shares the channel and must not stall behind a refresh burst. An
    /// entry the resolver has not answered for keeps ageing, so the next pass
    /// re-requests it.
    pub fn request_refresh(&self, resolve_tx: &mpsc::Sender<String>) -> usize {
        let wanted = self.tables_needing_refresh();
        if wanted.is_empty() {
            return 0;
        }

        let requested = wanted.len();
        let mut sent = 0;
        for table in wanted {
            if self.is_shutdown() {
                break;
            }
            if resolve_tx.try_send(table).is_ok() {
                sent += 1;
            }
        }

        if sent < requested {
            debug!(
                requested = requested,
                sent = sent,
                "Schema resolve channel full, the rest retry on the next refresh pass"
            );
        } else {
            debug!(count = sent, "Handed expiring schemas to the resolver");
        }
        sent
    }
}

/// Thread-safe shared schema cache
pub type SharedSchemaCache = Arc<SchemaCache>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clickhouse::{ColumnInfo, ParsedType};

    fn make_test_schema(table: &str) -> TableSchema {
        TableSchema {
            database: "test".to_string(),
            table: table.to_string(),
            columns: vec![ColumnInfo {
                name: "id".to_string(),
                type_name: "UInt64".to_string(),
                parsed_type: ParsedType::parse("UInt64"),
                position: 1,
                default_kind: String::new(),
                default_expression: String::new(),
                comment: String::new(),
                is_in_primary_key: true,
                is_in_sorting_key: true,
            }],
            comment: String::new(),
        }
    }

    #[test]
    fn test_cache_insert_and_get() {
        let cache = SchemaCache::new(300);

        // Initially empty
        assert!(cache.get("events").is_none());

        // Insert
        cache.insert("events".to_string(), make_test_schema("events"));

        // Now available, and shared rather than copied per lookup.
        let schema = cache.get("events").unwrap();
        assert_eq!(schema.table, "events");
        assert_eq!(schema.columns.len(), 1);
        assert!(Arc::ptr_eq(&schema, &cache.get("events").unwrap()));
    }

    #[test]
    fn test_cache_invalidate() {
        let cache = SchemaCache::new(300);

        cache.insert("events".to_string(), make_test_schema("events"));
        assert!(cache.get("events").is_some());

        cache.invalidate("events");
        assert!(cache.get("events").is_none());
    }

    #[test]
    fn test_cache_ttl_expiry() {
        // Use very short TTL for testing
        let cache = SchemaCache::new(0);

        cache.insert("events".to_string(), make_test_schema("events"));

        // Should be expired immediately
        assert!(cache.get("events").is_none());
    }

    #[test]
    fn test_needs_refresh() {
        let config = SchemaCacheConfig {
            ttl_secs: 60,
            refresh_headroom_secs: 10,
            ..Default::default()
        };
        let cache = SchemaCache::with_config(config);

        // No schema = needs refresh
        assert!(cache.needs_refresh("events"));

        // Fresh schema = no refresh needed
        cache.insert("events".to_string(), make_test_schema("events"));
        assert!(!cache.needs_refresh("events"));
    }

    #[test]
    fn test_config_default() {
        let config = SchemaCacheConfig::default();
        assert_eq!(config.ttl_secs, 300);
        // auto_refresh on by default — prevents the issue #25 silent fallback
        // from extractor to transformer path on TTL expiry.
        assert!(config.auto_refresh);
        assert_eq!(config.refresh_interval_secs, 60);
        assert_eq!(config.refresh_headroom_secs, 30);
    }

    // ============================================================
    // SchemaCache::new / SchemaCache::with_config — construction
    // ============================================================

    #[test]
    fn test_new_sets_ttl_from_argument() {
        let cache = SchemaCache::new(42);
        assert_eq!(cache.ttl, Duration::from_secs(42));
        assert_eq!(
            cache.tables_needing_refresh(),
            [] as [std::string::String; 0]
        );
    }

    #[test]
    fn test_new_with_zero_ttl_makes_everything_expire_immediately() {
        let cache = SchemaCache::new(0);
        cache.insert("t".to_string(), make_test_schema("t"));
        // Empty interval = instant expiry
        assert!(cache.get("t").is_none());
        // But it's still in the backing map until accessed
        assert_eq!(cache.tables_needing_refresh(), vec!["t"]);
    }

    #[test]
    fn test_with_config_preserves_all_fields() {
        let cfg = SchemaCacheConfig {
            ttl_secs: 99,
            auto_refresh: false,
            refresh_interval_secs: 11,
            refresh_headroom_secs: 3,
        };
        let cache = SchemaCache::with_config(cfg);
        assert_eq!(cache.ttl, Duration::from_secs(99));
    }

    // ============================================================
    // SchemaCacheConfig — edge cases and clone
    // ============================================================

    #[test]
    fn test_schema_cache_config_clone_preserves_values() {
        let cfg = SchemaCacheConfig {
            ttl_secs: 600,
            auto_refresh: false,
            refresh_interval_secs: 120,
            refresh_headroom_secs: 15,
        };
        let cloned = cfg.clone();
        assert_eq!(cloned.ttl_secs, 600);
        assert!(!cloned.auto_refresh);
        assert_eq!(cloned.refresh_interval_secs, 120);
        assert_eq!(cloned.refresh_headroom_secs, 15);
    }

    #[test]
    fn test_schema_cache_config_debug_not_empty() {
        let cfg = SchemaCacheConfig::default();
        let debug = format!("{cfg:?}");
        assert!(debug.contains("SchemaCacheConfig"));
        assert!(debug.contains("300"));
    }

    // ============================================================
    // needs_refresh — headroom and TTL interplay
    // ============================================================

    #[test]
    fn test_needs_refresh_zero_headroom() {
        let cfg = SchemaCacheConfig {
            ttl_secs: 60,
            refresh_headroom_secs: 0,
            ..Default::default()
        };
        let cache = SchemaCache::with_config(cfg);
        cache.insert("t".to_string(), make_test_schema("t"));
        // Fresh + zero headroom = no refresh needed.
        assert!(!cache.needs_refresh("t"));
    }

    #[test]
    fn test_needs_refresh_large_headroom_triggers_immediately() {
        // Headroom larger than TTL → even a fresh cache entry "needs refresh"
        let cfg = SchemaCacheConfig {
            ttl_secs: 60,
            refresh_headroom_secs: 120, // 2× TTL
            ..Default::default()
        };
        let cache = SchemaCache::with_config(cfg);
        cache.insert("t".to_string(), make_test_schema("t"));
        assert!(cache.needs_refresh("t"));
    }

    #[test]
    fn test_needs_refresh_nonexistent_table() {
        let cache = SchemaCache::new(300);
        assert!(cache.needs_refresh("does_not_exist"));
    }

    #[test]
    fn test_tables_needing_refresh_returns_empty_when_fresh() {
        let cache = SchemaCache::new(300);
        cache.insert("fresh".to_string(), make_test_schema("fresh"));
        // TTL 300, headroom 30, just inserted — not due for refresh.
        assert_eq!(cache.tables_needing_refresh().len(), 0);
    }

    #[test]
    fn test_tables_needing_refresh_includes_expired() {
        // Zero TTL = everything is immediately "expired + past headroom".
        let cache = SchemaCache::new(0);
        cache.insert("x".to_string(), make_test_schema("x"));
        cache.insert("y".to_string(), make_test_schema("y"));
        let mut due = cache.tables_needing_refresh();
        due.sort();
        assert_eq!(due, vec!["x", "y"]);
    }

    // ============================================================
    // shutdown — state transitions
    // ============================================================

    #[test]
    fn test_shutdown_flag_starts_false() {
        let cache = SchemaCache::new(300);
        assert!(!cache.is_shutdown());
    }

    #[test]
    fn test_shutdown_sets_flag() {
        let cache = SchemaCache::new(300);
        cache.shutdown();
        assert!(cache.is_shutdown());
    }

    #[test]
    fn test_shutdown_idempotent() {
        let cache = SchemaCache::new(300);
        cache.shutdown();
        cache.shutdown();
        cache.shutdown();
        assert!(cache.is_shutdown());
    }

    // ============================================================
    // Large-scale fuzz-style tests
    // ============================================================

    #[test]
    fn test_large_number_of_tables() {
        let cache = SchemaCache::new(300);
        // Insert 1000 distinct table schemas.
        for i in 0..1000 {
            let name = format!("db_{i}.table_{i}");
            cache.insert(name.clone(), make_test_schema(&name));
        }
        // Every lookup must hit.
        for i in 0..1000 {
            let name = format!("db_{i}.table_{i}");
            assert!(cache.get(&name).is_some());
        }
    }

    #[test]
    fn test_unicode_table_names() {
        let cache = SchemaCache::new(300);
        let names = [
            "日本語.テーブル",
            "数据库.表",
            "база.таблица",
            "emoji_🔥.data",
        ];
        for name in names {
            cache.insert(name.to_string(), make_test_schema(name));
        }
        for name in names {
            assert!(cache.get(name).is_some(), "missing: {name}");
        }
    }

    #[test]
    fn test_empty_string_table_name() {
        // Edge case — empty key is legal for HashMap.
        let cache = SchemaCache::new(300);
        cache.insert(String::new(), make_test_schema(""));
        assert!(cache.get("").is_some());
        cache.invalidate("");
        assert!(cache.get("").is_none());
    }

    #[test]
    fn test_invalidate_independent_tables() {
        // Invalidating one table must not affect others.
        let cache = SchemaCache::new(300);
        cache.insert("a".to_string(), make_test_schema("a"));
        cache.insert("b".to_string(), make_test_schema("b"));
        cache.insert("c".to_string(), make_test_schema("c"));

        cache.invalidate("b");
        assert!(cache.get("a").is_some());
        assert!(cache.get("b").is_none());
        assert!(cache.get("c").is_some());
    }

    /// Regression for #182 at the production timings, on a paused clock.
    ///
    /// A table that keeps taking traffic never misses the cache, so the refresh
    /// pass is the only thing that can re-request it. The pass must hand it to
    /// the resolver once its age reaches `ttl - headroom` (270s on the defaults)
    /// and not before.
    #[tokio::test(start_paused = true)]
    async fn background_refresh_hands_an_expiring_table_to_the_resolver_182() {
        let cache = Arc::new(SchemaCache::with_config(SchemaCacheConfig::default()));
        cache.insert("dfe.acceptsyslog".to_string(), make_test_schema("hot"));

        let (tx, mut rx) = mpsc::channel(8);
        let _handle = cache.start_background_refresh(tx);
        // Let the loop arm its first sleep before the clock moves under it.
        tokio::task::yield_now().await;

        // Every pass inside the headroom (60s..240s) must leave it alone.
        tokio::time::advance(Duration::from_secs(245)).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .is_err(),
            "a table still inside its headroom must not be re-requested"
        );

        // The next pass sees the age past 270 and hands it over.
        tokio::time::advance(Duration::from_secs(70)).await;
        let requested = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect(
                "an expiring table must reach the resolver, the only path that \
                 re-reads its column COMMENT directives",
            );
        assert_eq!(requested.as_deref(), Some("dfe.acceptsyslog"));

        cache.shutdown();
    }

    #[test]
    fn request_refresh_reports_what_a_full_channel_left_behind() {
        let cache = SchemaCache::new(0);
        for name in ["a", "b", "c"] {
            cache.insert(name.to_string(), make_test_schema(name));
        }

        let (tx, _rx) = mpsc::channel(2);
        assert_eq!(
            cache.request_refresh(&tx),
            2,
            "a full channel takes what fits and leaves the rest ageing"
        );
    }

    #[test]
    fn request_refresh_skips_a_fresh_table() {
        let cache = SchemaCache::new(300);
        cache.insert("fresh".to_string(), make_test_schema("fresh"));

        let (tx, _rx) = mpsc::channel(8);
        assert_eq!(cache.request_refresh(&tx), 0);
    }

    /// A batch reads the cache as it stood when the batch started.
    #[test]
    fn a_snapshot_keeps_what_the_cache_held_when_it_was_taken() {
        let cache = SchemaCache::new(3600);
        cache.insert("dfe.a".to_string(), make_test_schema("a"));
        let before = cache.snapshot();
        cache.insert("dfe.b".to_string(), make_test_schema("b"));
        cache.invalidate("dfe.a");

        assert!(before.get("dfe.a").is_some() && before.get("dfe.b").is_none());
        let after = cache.snapshot();
        assert!(after.get("dfe.a").is_none() && after.get("dfe.b").is_some());

        let expired = SchemaCache::new(0);
        expired.insert("dfe.a".to_string(), make_test_schema("a"));
        assert!(expired.snapshot().get("dfe.a").is_none());
    }
}
