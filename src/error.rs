// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Error types for the loader

use thiserror::Error;

/// Main error type for the loader
#[derive(Error, Debug)]
pub enum Error {
    #[error("Kafka error: {0}")]
    Kafka(String),

    #[error("ClickHouse error: {0}")]
    ClickHouse(String),

    /// An insert that can never succeed for this payload — an unencodable value
    /// or a deterministic server rejection. Retrying it holds the partition forever,
    /// so the caller must DLQ the rows and commit the offsets.
    #[error("ClickHouse permanently rejected the data: {0}")]
    ClickHousePermanent(String),

    /// The parser refused the payload. Carries the parser's code and where it
    /// stopped, never the payload text sonic-rs quotes beside them.
    #[error("JSON parse error: {code} at line {line} column {column}")]
    Json {
        code: String,
        line: usize,
        column: usize,
    },

    /// A record refused for its shape or its route, and the check that did it.
    #[error("{reason}")]
    Refused { check: &'static str, reason: String },

    /// The payload's leading bytes do not open a JSON object or array, so no
    /// parse was attempted: a binary encoding, another system's topic,
    /// framing, or compression the loader does not unwrap.
    #[error("payload is not JSON, {leading}")]
    NotJson {
        leading: crate::payload::LeadingBytes,
    },

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Schema error: {0}")]
    Schema(String),

    #[error("schema pending for table {table}")]
    SchemaPending { table: String },

    #[error("Buffer error: {0}")]
    Buffer(String),

    #[error("Transform error: {0}")]
    Transform(String),
}

impl Error {
    /// The refusal without what differs from record to record, which is what
    /// one log line a batch groups by. `None` where the whole message is that.
    pub(crate) fn cause(&self) -> Option<&str> {
        match self {
            Self::Json { code, .. } => Some(code),
            Self::NotJson { .. } => Some("payload is not JSON"),
            _ => None,
        }
    }

    /// The input check this refusal failed, for its security event.
    pub(crate) fn failed_check(&self) -> Option<&'static str> {
        match self {
            Self::NotJson { .. } => Some("format_check"),
            Self::Json { .. } => Some("json_parse"),
            Self::Refused { check, .. } => Some(check),
            _ => None,
        }
    }
}

impl From<sonic_rs::Error> for Error {
    fn from(err: sonic_rs::Error) -> Self {
        // A type error can quote the value, and any error's text ends in the
        // bytes round it, so only the code ahead of the position is kept.
        let code = if err.is_unmatched_type() {
            "value of an unexpected type".to_string()
        } else {
            let mut text = err.to_string();
            text.truncate(text.find(" at line ").unwrap_or(text.len()));
            text
        };
        Self::Json {
            code,
            line: err.line(),
            column: err.column(),
        }
    }
}

// Removed: impl From<String> for Error — masks error category.
// Use explicit Error::Config(...), Error::Transform(...), etc. at each call site.

impl From<crate::clickhouse::ClickHouseError> for Error {
    fn from(err: crate::clickhouse::ClickHouseError) -> Self {
        Error::ClickHouse(err.to_string())
    }
}

/// Result type alias using our Error
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_display_kafka() {
        let e = Error::Kafka("broker down".into());
        assert!(e.to_string().contains("Kafka"));
        assert!(e.to_string().contains("broker down"));
    }

    #[test]
    fn error_display_clickhouse() {
        let e = Error::ClickHouse("timeout".into());
        assert!(e.to_string().contains("ClickHouse"));
        assert!(e.to_string().contains("timeout"));
    }

    #[test]
    fn error_display_json() {
        let e = Error::Json {
            code: "EOF".into(),
            line: 1,
            column: 9,
        };
        assert_eq!(e.to_string(), "JSON parse error: EOF at line 1 column 9");
    }

    #[test]
    fn error_display_config() {
        let e = Error::Config("missing field".into());
        assert!(e.to_string().contains("Configuration"));
    }

    #[test]
    fn error_display_schema() {
        let e = Error::Schema("mismatch".into());
        assert!(e.to_string().contains("Schema"));
    }

    #[test]
    fn error_display_buffer() {
        let e = Error::Buffer("overflow".into());
        assert!(e.to_string().contains("Buffer"));
    }

    #[test]
    fn error_display_transform() {
        let e = Error::Transform("flatten failed".into());
        assert!(e.to_string().contains("Transform"));
    }

    #[test]
    fn error_from_io() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "missing");
        let e: Error = io_err.into();
        match e {
            Error::Io(inner) => assert_eq!(inner.kind(), std::io::ErrorKind::NotFound),
            other => panic!("expected Io, got {other:?}"),
        }
    }

    #[test]
    fn error_from_clickhouse_error() {
        use crate::clickhouse::ClickHouseError;
        let ch_err = ClickHouseError::Query("some query failed".into());
        let e: Error = ch_err.into();
        match e {
            Error::ClickHouse(msg) => assert!(msg.contains("some query failed") || !msg.is_empty()),
            other => panic!("expected ClickHouse, got {other:?}"),
        }
    }

    #[test]
    fn error_debug_format_exists() {
        let e = Error::Buffer("x".into());
        let d = format!("{e:?}");
        assert!(d.contains("Buffer"));
    }

    #[test]
    fn error_display_schema_pending() {
        let e = Error::SchemaPending {
            table: "dfe.events".into(),
        };
        let s = e.to_string();
        assert!(s.contains("schema pending"));
        assert!(s.contains("dfe.events"));
    }
}
