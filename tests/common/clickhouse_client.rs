// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Test-only reads and writes on [`ClickHouseQueryClient`].
//!
//! The loader never counts rows, lists tables or inserts a hand-built
//! `JSONEachRow` body, so these live with the tests that need them.

use std::future::Future;
use std::time::Duration;

use dfe_loader::clickhouse::client_http::Result;
use dfe_loader::clickhouse::error::{error_text, native_error_text};
use dfe_loader::clickhouse::{ChClient, ClickHouseError, ClickHouseQueryClient};
use serde::Deserialize;
use serde_json::{Map, Value};

/// Longest a test insert waits to hand over a chunk or hear the server's answer.
const INSERT_BOUND: Duration = Duration::from_secs(60);

/// Longest `WHERE` fragment [`ClickHouseTestExt::query_count`] takes.
const MAX_WHERE_BYTES: usize = 256;

#[derive(Debug, Deserialize, clickhouse::Row)]
struct CountRow {
    // Aliased `_dfe_count` so a user column named `count` in the WHERE does not
    // collide with the aggregate (code 184).
    #[serde(rename = "_dfe_count")]
    count: u64,
}

#[derive(Debug, Deserialize, clickhouse::Row)]
struct TableName {
    name: String,
}

/// Backtick-quote an identifier.
fn quote(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

/// Split `db.table`, a bare table taking the configured database.
fn split_table<'a>(table: &'a str, database: &'a str) -> (&'a str, &'a str) {
    table.split_once('.').unwrap_or((database, table))
}

/// Refuse a `WHERE` fragment holding anything a test count has no use for:
/// statement separators, comment markers, escapes and anything over 256 bytes.
fn check_where(fragment: &str) -> Result<()> {
    let allowed = |c: char| {
        c.is_ascii_alphanumeric()
            || matches!(
                c,
                '_' | '.' | ',' | '=' | ' ' | '<' | '>' | '!' | '\'' | '%' | '-'
            )
    };
    if fragment.len() > MAX_WHERE_BYTES || fragment.contains("--") || !fragment.chars().all(allowed)
    {
        return Err(ClickHouseError::Query(format!(
            "WHERE clause refused: up to {MAX_WHERE_BYTES} bytes of [A-Za-z0-9_.,= <>!'%-], no `--`"
        )));
    }
    Ok(())
}

/// `ClickHouseQueryClient` calls the tests make beside the loader's own.
pub trait ClickHouseTestExt {
    /// `SELECT 1`, failing with a connection error naming the cause.
    fn health_check(&self) -> impl Future<Output = Result<()>> + Send;

    /// Whether `table` exists. Only a missing table answers "no": a failed
    /// query leaves the answer unknown and propagates.
    fn table_exists(&self, table: &str) -> impl Future<Output = Result<bool>> + Send;

    /// Every table in the client's database.
    fn list_tables(&self) -> impl Future<Output = Result<Vec<String>>> + Send;

    /// `SELECT COUNT(*)` over `table`, optionally under a short `WHERE` fragment.
    fn query_count(
        &self,
        table: &str,
        where_clause: Option<&str>,
    ) -> impl Future<Output = Result<usize>> + Send;

    /// Insert `rows` as `JSONEachRow` over HTTP.
    fn insert_json_rows(
        &self,
        table: &str,
        rows: &[Map<String, Value>],
    ) -> impl Future<Output = Result<usize>> + Send;
}

impl ClickHouseTestExt for ClickHouseQueryClient {
    async fn health_check(&self) -> Result<()> {
        self.execute("SELECT 1")
            .await
            .map_err(|e| ClickHouseError::Connection(format!("Health check failed: {e}")))
    }

    async fn table_exists(&self, table: &str) -> Result<bool> {
        match self.fetch_table_schema(table).await {
            Ok(_) => Ok(true),
            Err(ClickHouseError::TableNotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn list_tables(&self) -> Result<Vec<String>> {
        let sql = format!(
            "SELECT name AS name FROM system.tables WHERE database = '{}'",
            self.database().replace('\'', "\\'")
        );
        let listed = match self.client() {
            ChClient::Http(client) => client
                .query(&sql)
                .fetch_all::<TableName>()
                .await
                .map(|rows| rows.into_iter().map(|r| r.name).collect())
                .map_err(|e| error_text(&e)),
            ChClient::Native(client) => client
                .query(&sql)
                .fetch_blocks()
                .await
                .map_err(|e| native_error_text(&e))
                .and_then(|blocks| {
                    let mut names = Vec::new();
                    for block in &blocks {
                        names.extend(
                            block
                                .column_as::<String>("name")
                                .map_err(|e| e.to_string())?,
                        );
                    }
                    Ok(names)
                }),
        };
        listed.map_err(|e| ClickHouseError::Schema(format!("Failed to list tables: {e}")))
    }

    async fn query_count(&self, table: &str, where_clause: Option<&str>) -> Result<usize> {
        let (db, tbl) = split_table(table, self.database());
        let mut sql = format!(
            "SELECT COUNT(*) AS _dfe_count FROM {}.{}",
            quote(db),
            quote(tbl)
        );
        if let Some(fragment) = where_clause {
            check_where(fragment)?;
            sql.push_str(" WHERE ");
            sql.push_str(fragment);
        }
        let count = match self.client() {
            ChClient::Http(client) => client
                .query(&sql)
                .fetch_one::<CountRow>()
                .await
                .map(|row| row.count)
                .map_err(|e| error_text(&e)),
            ChClient::Native(client) => client
                .query(&sql)
                .fetch_blocks()
                .await
                .map_err(|e| native_error_text(&e))
                .and_then(|blocks| {
                    blocks
                        .iter()
                        .find_map(|block| {
                            block
                                .column_as::<u64>("_dfe_count")
                                .ok()
                                .and_then(|counts| counts.first().copied())
                        })
                        .ok_or_else(|| "a count query returned no row".to_string())
                }),
        };
        Ok(usize::try_from(count.map_err(ClickHouseError::Query)?).unwrap_or(usize::MAX))
    }

    async fn insert_json_rows(&self, table: &str, rows: &[Map<String, Value>]) -> Result<usize> {
        if rows.is_empty() {
            return Ok(0);
        }
        let ChClient::Http(client) = self.client() else {
            return Err(ClickHouseError::Insert(
                "JSONEachRow is sent over HTTP: this client speaks the native protocol".into(),
            ));
        };

        let mut body = Vec::with_capacity(rows.len() * 256);
        for row in rows {
            serde_json::to_writer(&mut body, row)
                .map_err(|e| ClickHouseError::Query(format!("JSON serialise: {e}")))?;
            body.push(b'\n');
        }

        let (db, tbl) = split_table(table, self.database());
        let sql = format!(
            "INSERT INTO {}.{} FORMAT JSONEachRow",
            quote(db),
            quote(tbl)
        );
        let mut insert = client
            .insert_formatted_with(sql)
            .with_timeouts(Some(INSERT_BOUND), Some(INSERT_BOUND))
            .buffered();
        insert.write_buffered(&body);
        insert
            .end()
            .await
            .map_err(|e| ClickHouseError::Insert(error_text(&e)))?;
        Ok(rows.len())
    }
}
