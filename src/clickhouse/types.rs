// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-loader
// File:      src/clickhouse/types.rs
// Purpose:   ClickHouse type parsing (runtime, not compiled)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `ClickHouse` type system - runtime parsed, not compiled.
//!
//! `ParsedType` is `dfe_clickhouse`'s runtime type parser, re-exported here
//! beside the DFE-specific `ColumnInfo` and `TableSchema` types.

pub use dfe_clickhouse::dynamic::ParsedType;
use rustc_hash::FxHashMap;

/// Column information from `ClickHouse` system.columns.
#[derive(Debug, Clone)]
pub struct ColumnInfo {
    /// Column name.
    pub name: String,
    /// Raw type string from `ClickHouse`.
    pub type_name: String,
    /// Parsed type information.
    pub parsed_type: ParsedType,
    /// Column position (1-based).
    pub position: u64,
    /// Default kind (empty, DEFAULT, MATERIALIZED, ALIAS, EPHEMERAL).
    pub default_kind: String,
    /// Default expression.
    pub default_expression: String,
    /// Column comment (may contain metadata directives).
    pub comment: String,
    /// Whether column is part of primary key.
    pub is_in_primary_key: bool,
    /// Whether column is part of sorting key.
    pub is_in_sorting_key: bool,
}

/// Table schema with all column information.
#[derive(Debug, Clone)]
pub struct TableSchema {
    /// Database name.
    pub database: String,
    /// Table name.
    pub table: String,
    /// Columns in order.
    pub columns: Vec<ColumnInfo>,
    /// Table comment (may contain directives like logjson=force).
    pub comment: String,
}

impl TableSchema {
    /// Each column's COMMENT, for the columns that have one.
    #[must_use]
    pub fn column_comments(&self) -> FxHashMap<String, String> {
        self.columns
            .iter()
            .filter(|column| !column.comment.is_empty())
            .map(|column| (column.name.clone(), column.comment.clone()))
            .collect()
    }

    /// Get column by name.
    #[must_use]
    pub fn column(&self, name: &str) -> Option<&ColumnInfo> {
        self.columns.iter().find(|c| c.name == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- Helper to build a ColumnInfo for testing ----

    fn make_column(name: &str, type_str: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            type_name: type_str.to_string(),
            parsed_type: ParsedType::parse(type_str),
            position: 1,
            default_kind: String::new(),
            default_expression: String::new(),
            comment: String::new(),
            is_in_primary_key: false,
            is_in_sorting_key: false,
        }
    }

    fn make_schema(columns: Vec<ColumnInfo>) -> TableSchema {
        TableSchema {
            database: "dfe".to_string(),
            table: "events".to_string(),
            columns,
            comment: String::new(),
        }
    }

    // ---- NEW: TableSchema tests ----

    #[test]
    fn table_schema_column_by_name_found() {
        let schema = make_schema(vec![
            make_column("_timestamp", "DateTime64(3)"),
            make_column("_org_id", "LowCardinality(String)"),
            make_column("_raw", "Nullable(String)"),
        ]);

        let col = schema.column("_org_id");
        assert!(col.is_some());
        assert_eq!(col.unwrap().name, "_org_id");
        assert_eq!(col.unwrap().type_name, "LowCardinality(String)");
    }

    #[test]
    fn table_schema_column_by_name_not_found() {
        let schema = make_schema(vec![make_column("_timestamp", "DateTime64(3)")]);
        assert!(schema.column("nonexistent").is_none());
    }

    #[test]
    fn table_schema_column_empty_schema() {
        let schema = make_schema(vec![]);
        assert!(schema.column("anything").is_none());
    }

    // ---- NEW: ColumnInfo tests ----

    #[test]
    fn column_info_with_default_kind() {
        let mut col = make_column("_uuid", "UUID");
        col.default_kind = "DEFAULT".to_string();
        col.default_expression = "generateUUIDv7()".to_string();
        assert_eq!(col.default_kind, "DEFAULT");
        assert_eq!(col.default_expression, "generateUUIDv7()");
    }

    #[test]
    fn column_info_primary_and_sorting_key() {
        let mut col = make_column("_timestamp", "DateTime64(3)");
        col.is_in_primary_key = true;
        col.is_in_sorting_key = true;
        assert!(col.is_in_primary_key);
        assert!(col.is_in_sorting_key);
    }
}
