// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-loader
// File:      src/clickhouse/error.rs
// Purpose:   ClickHouse error types with severity classification
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! ClickHouse-specific error types with severity classification.
//!
//! ## Error Classification
//!
//! Errors are classified by severity to determine retry strategy:
//!
//! - **Transient** (Server/Protocol): Backoff and retry, never DLQ
//!   - Server overloaded, memory limits, network timeouts
//! - **Data**: Salvage to isolate bad rows, DLQ those rows only
//!   - Type mismatches, corrupt data, value out of range
//! - **Fatal**: Don't retry, hand the batch back to be held
//!   - A column type the client cannot represent

use std::borrow::Cow;

use dfe_clickhouse::ServerException;
use dfe_clickhouse::dynamic::DynamicError;
use thiserror::Error;

/// Errors from `ClickHouse` operations.
#[derive(Error, Debug)]
pub enum ClickHouseError {
    /// Connection error.
    #[error("connection error: {0}")]
    Connection(String),

    /// Query execution error.
    #[error("query error: {0}")]
    Query(String),

    /// Insert operation error.
    #[error("insert error: {0}")]
    Insert(String),

    /// Schema introspection error — the query itself failed, so whether the
    /// table exists is unknown.
    #[error("schema error: {0}")]
    Schema(String),

    /// The table is genuinely absent: the introspection query succeeded and
    /// returned no columns. Callers must not conflate this with `Schema`, which
    /// a transient outage also produces.
    #[error("table not found: {0}")]
    TableNotFound(String),
}

/// Error category for retry/DLQ decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCategory {
    /// Transient server/network error - backoff and retry, never DLQ.
    Transient,

    /// Data error - salvage to isolate bad rows, DLQ those rows.
    Data,

    /// Fatal error - don't retry, fail immediately.
    Fatal,
}

/// Returns true if the error message suggests the RowBinary schema may be stale.
///
/// These are errors where ClickHouse rejected data because the encoding
/// doesn't match the current table schema, beyond what
/// `DynamicError::SchemaMismatch` already carries.
pub fn is_schema_drift_error(err: &str) -> bool {
    let lower = err.to_lowercase();
    lower.contains("cannot parse")
        || lower.contains("type mismatch")
        || lower.contains("incorrect_data")
        || lower.contains("incorrect data")
        || lower.contains("unknown column")
        || lower.contains("no such column")
}

/// Returns true if the error indicates ClickHouse JSON column hit `max_dynamic_paths` limit.
///
/// Data is NOT lost — paths exceeding the limit are stored in shared data (slower queries).
/// The warning should be debounced (5 min) since this fires on every affected row.
pub fn is_max_dynamic_paths_error(err: &str) -> bool {
    err.contains("max_dynamic_paths")
        || err.contains("Cannot add new dynamic path")
        || (err.contains("LOGICAL_ERROR") && err.contains("dynamic path"))
}

/// Classify a dynamic-insert (`RowBinary` encode) failure by its variant, never
/// its words.
///
/// Permanent means one thing only: this payload can never encode. Of the
/// variants, only [`EncodingError`](DynamicError::EncodingError) is a
/// payload verdict -- the encoder held a schema, read the value against it,
/// and could not represent it, which the next delivery repeats exactly. Every
/// other variant clears without the payload changing:
///
/// - `SchemaFetch` -- the `system.columns` query never landed. A ClickHouse
///   blip during the first flush after a restart hits this on a cold cache.
/// - `UnsupportedType` -- THIS BUILD has no encoder for the column type. A
///   new `Variant` or nested `Tuple` column is a loader gap, not bad data.
/// - `EmptySchema` -- the table has no columns yet, i.e. it is mid-creation.
/// - `SchemaMismatch` -- the cached schema is stale. A re-fetch fixes it.
/// - `Transport` -- a timeout, a dropped connection or a server code worth
///   retrying. Nothing is wrong with the rows.
///
/// A schema read the client cannot represent (`Error::Unsupported`) is fatal:
/// every retry of that request fails the same way.
#[must_use]
pub fn classify_dynamic_error(err: &DynamicError) -> ErrorCategory {
    match err {
        DynamicError::SchemaFetch { source, .. }
            if matches!(**source, dfe_clickhouse::Error::Unsupported(_)) =>
        {
            ErrorCategory::Fatal
        }
        DynamicError::EncodingError { .. } => ErrorCategory::Data,
        _ => ErrorCategory::Transient,
    }
}

/// Whether a dynamic-insert error is the server refusing the rows rather than
/// the encoder: the crate reports both as `EncodingError`, and only an
/// encoder refusal names the column.
#[must_use]
pub fn is_server_refusal(err: &DynamicError) -> bool {
    matches!(err, DynamicError::EncodingError { column, .. } if column.is_empty())
}

/// Server codes that hold a batch for another attempt, beyond the driver's own
/// [`is_retriable_code`](dfe_clickhouse::Error::is_retriable_code) less
/// [`ROW_CODES`].
///
/// A code is listed only where no value in a row can raise it, through the
/// insert itself or a view, because a hold stops the table and a dead letter
/// keeps the row. A code that could be either is off the list, and so is a limit
/// on the batch's size, which salvage clears by splitting.
///
/// The exception is a server short of time or memory (159, 173 and 241): every
/// batch raises those while it lasts, though one very large row can too.
///
/// Names and throw sites are from the source of the server the tests pin. A
/// code its source never throws is listed only where it is ClickHouse Cloud's.
const RETRY_CODES: &[i32] = &[
    // Stopped on purpose, or cut short by a restart, and the insert is still wanted.
    394,  // QUERY_WAS_CANCELLED
    667,  // NOT_INITIALIZED
    668,  // INVALID_STATE
    694,  // ASYNC_LOAD_CYCLE
    695,  // ASYNC_LOAD_FAILED
    696,  // ASYNC_LOAD_CANCELED
    722,  // ASYNC_LOAD_WAIT_FAILED
    735,  // QUERY_WAS_CANCELLED_BY_CLIENT
    1004, // STARTUP_SCRIPTS_ERROR
    // A server fault that names no row. `LOGICAL_ERROR` and the catch-alls for an
    // exception the server did not wrap are off the list, since one row can trip a bug.
    263, // CANNOT_COMPILE_CODE
    710, // FAULT_INJECTED
    734, // CANNOT_WRITE_AFTER_BUFFER_CANCELED
    // The OS, or the disk under the table. `file()` in a view opens a path a row
    // names, and an executable function a row crashes breaks its pipe, so the codes
    // for opening, reading and writing a file are off the list.
    23,  // CANNOT_READ_FROM_ISTREAM
    24,  // CANNOT_WRITE_TO_OSTREAM
    77,  // CANNOT_CLOSE_FILE
    83,  // DIRECTORY_DOESNT_EXIST
    84,  // DIRECTORY_ALREADY_EXISTS
    87,  // CANNOT_SEEK_THROUGH_FILE
    88,  // CANNOT_TRUNCATE_FILE
    109, // CANNOT_BLOCK_SIGNAL
    110, // CANNOT_UNBLOCK_SIGNAL
    111, // CANNOT_MANIPULATE_SIGSET
    112, // CANNOT_WAIT_FOR_SIGNAL
    114, // CANNOT_CLOCK_GETTIME
    172, // CANNOT_CREATE_DIRECTORY
    204, // CANNOT_FSYNC
    214, // CANNOT_STATVFS
    239, // CANNOT_MUNMAP
    240, // CANNOT_MREMAP
    243, // NOT_ENOUGH_SPACE
    272, // CANNOT_IO_SUBMIT
    273, // CANNOT_IO_GETEVENTS
    274, // AIO_READ_ERROR
    275, // AIO_WRITE_ERROR
    294, // CANNOT_WRITE_TO_FILE
    298, // CANNOT_PIPE
    299, // CANNOT_FORK
    300, // CANNOT_DLSYM
    301, // CANNOT_CREATE_CHILD_PROCESS
    303, // CANNOT_SELECT
    304, // CANNOT_WAITPID
    361, // SEEK_POSITION_OUT_OF_BOUND
    363, // CANNOT_CREATE_IO_BUFFER
    380, // CANNOT_KILL
    400, // CANNOT_STAT
    402, // CANNOT_IOSETUP
    411, // PTHREAD_ERROR
    412, // NETLINK_ERROR
    413, // CANNOT_SET_SIGNAL_HANDLER
    423, // CANNOT_GETTIMEOFDAY
    424, // CANNOT_LINK
    425, // SYSTEM_ERROR -- an OS resource such as open files
    429, // FAILED_TO_GETPWUID
    430, // MISMATCHING_USERS_FOR_PROCESS_AND_DATA
    445, // CANNOT_MPROTECT
    458, // CANNOT_UNLINK
    459, // CANNOT_SET_THREAD_PRIORITY
    460, // CANNOT_CREATE_TIMER
    461, // CANNOT_SET_TIMER_PERIOD
    463, // CANNOT_FCNTL
    466, // INSECURE_PATH
    468, // CANNOT_PTHREAD_ATTR
    481, // PATH_ACCESS_DENIED
    502, // CANNOT_SIGQUEUE
    504, // FILE_ALREADY_EXISTS
    521, // ATOMIC_RENAME_FAIL
    531, // CANNOT_FSTAT
    555, // ROCKSDB_ERROR
    566, // CANNOT_RMDIR
    573, // EPOLL_ERROR
    586, // CANNOT_CREATE_FILE
    590, // CANNOT_SYSCONF
    615, // CANNOT_ADVISE
    625, // IO_SETUP_ERROR
    631, // UNKNOWN_FILE_SIZE
    635, // CANNOT_POLL
    641, // CANNOT_APPEND_TO_FILE
    661, // CANNOT_SEND_SIGNAL
    662, // FS_METADATA_ERROR
    678, // IO_URING_INIT_FAILED
    679, // IO_URING_SUBMIT_ERROR
    757, // CANNOT_GET_THREAD_PRIORITY
    // Bytes damaged on the disk or in transit. No function decompresses a value
    // or decrypts one as a file.
    40,  // CHECKSUM_DOESNT_MATCH
    271, // CANNOT_DECOMPRESS
    592, // DATA_ENCRYPTION_ERROR
    // A part, a replica or a Distributed table's shard.
    91,   // SIZES_OF_MARKS_FILES_ARE_INCONSISTENT
    218,  // TABLE_IS_DROPPED
    221,  // NO_SUCH_INTERSERVER_IO_ENDPOINT
    224,  // REPLICA_IS_ALREADY_ACTIVE
    226,  // NO_FILE_IN_DATA_PART
    227,  // UNEXPECTED_FILE_IN_DATA_PART
    228,  // BAD_SIZE_OF_FILE_IN_DATA_PART
    230,  // NOT_FOUND_EXPECTED_DATA_PART
    231,  // TOO_MANY_UNEXPECTED_DATA_PARTS
    232,  // NO_SUCH_DATA_PART
    234,  // NO_REPLICA_HAS_PART
    235,  // DUPLICATE_DATA_PART
    251,  // NO_SUCH_REPLICA
    255,  // TOO_MANY_RETRIES_TO_FETCH_PARTS
    265,  // NO_AVAILABLE_REPLICA
    266,  // MISMATCH_REPLICAS_DATA_SOURCES
    297,  // SHARD_HAS_NO_CONNECTIONS
    308,  // UNEXPECTED_NODE_IN_ZOOKEEPER
    341,  // UNFINISHED
    342,  // METADATA_MISMATCH
    345,  // TABLE_DIFFERS_TOO_MUCH
    371,  // INCONSISTENT_CLUSTER_DEFINITION
    415,  // ALL_REPLICAS_LOST
    519,  // NO_REMOTE_SHARD_AVAILABLE
    564,  // INTERSERVER_SCHEME_DOESNT_MATCH
    568,  // RAFT_ERROR
    571,  // DATABASE_REPLICATION_FAILED
    587,  // CONCURRENT_ACCESS_NOT_SUPPORTED
    588,  // DISTRIBUTED_BROKEN_BATCH_INFO
    589,  // DISTRIBUTED_BROKEN_BATCH_FILES
    593,  // ZERO_COPY_REPLICATION_ERROR
    692,  // TOO_MANY_MUTATIONS
    701,  // CLUSTER_DOESNT_EXIST
    709,  // CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT
    713,  // BROKEN_PROJECTION
    714,  // UNEXPECTED_CLUSTER
    740,  // POTENTIALLY_BROKEN_DATA_PART
    741,  // TABLE_UUID_MISMATCH
    774,  // TABLE_IS_PERMANENTLY_READ_ONLY
    775,  // STATELESS_WORKER_DISCOVERY_ERROR
    780,  // SW_SERVER_NO_WORKERS_AVAILABLE
    1010, // UNIQUE_KEY_DENSE_INDEX_UNREADABLE
    // The network, a session, or a peer server that answered badly.
    99,   // UNKNOWN_PACKET_FROM_CLIENT
    100,  // UNKNOWN_PACKET_FROM_SERVER
    101,  // UNEXPECTED_PACKET_FROM_CLIENT
    102,  // UNEXPECTED_PACKET_FROM_SERVER
    113,  // THERE_IS_NO_SESSION
    216,  // QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING
    217,  // CLIENT_HAS_CONNECTED_TO_WRONG_PORT
    295,  // RECEIVED_EMPTY_DATA
    372,  // SESSION_NOT_FOUND
    373,  // SESSION_IS_LOCKED
    410,  // EXTERNAL_SERVER_IS_NOT_RESPONDING
    483,  // TOO_MANY_REDIRECTS
    530,  // CANNOT_CONNECT_RABBITMQ
    614,  // POSTGRESQL_CONNECTION_FAILURE
    665,  // CANNOT_CONNECT_NATS
    706,  // LIBSSH_ERROR
    751,  // ARROWFLIGHT_CONNECTION_FAILURE
    902,  // PROTOCOL_VERSION_MISMATCH
    1003, // SSH_EXCEPTION
    // Object storage and its caches. S3_ERROR and AZURE_BLOB_STORAGE_ERROR also
    // cover a rejected credential.
    499,  // S3_ERROR
    500,  // AZURE_BLOB_STORAGE_ERROR
    629,  // HTTP_RANGE_NOT_SATISFIABLE
    660,  // HDFS_ERROR
    693,  // AWS_ERROR
    707,  // GCP_ERROR
    711,  // FILECACHE_ACCESS_DENIED
    736,  // DATALAKE_DATABASE_ERROR
    747,  // FILECACHE_CANNOT_WRITE_THROUGH_CACHE_WITH_CONCURRENT_READS
    771,  // CACHE_CANNOT_WRITE_TO_CACHE_DISK
    900,  // DISTRIBUTED_CACHE_ERROR
    901,  // CANNOT_USE_DISTRIBUTED_CACHE
    903,  // DISTRIBUTED_CACHE_REGISTRY_SHUTDOWN
    905,  // DISTRIBUTED_CACHE_SERVER_IN_BACKOFF
    1008, // TEMPORARY_DATA_NOT_IN_CACHE
    1009, // S3_OBJECT_CHANGED_DURING_READ
    1015, // FILE_CHANGED_DURING_READ
    1021, // AZURE_OBJECT_CHANGED_DURING_READ
    // A quota or a workload limit.
    199, // UNKNOWN_QUOTA
    496, // QUOTA_REQUIRES_CLIENT_KEY
    674, // RESOURCE_NOT_FOUND
    776, // RESOURCE_LIMIT_EXCEEDED
    777, // MEMORY_RESERVATION_KILLED
    778, // MEMORY_RESERVATION_FAILED
    // A dictionary or an external store a materialized view or a default reads.
    156, // DICTIONARIES_WAS_NOT_LOADED
    281, // DICTIONARY_IS_EMPTY
    484, // INTERNAL_REDIS_ERROR
    // An operator fix: true of every row, and the same rows land once fixed.
    60,  // UNKNOWN_TABLE
    81,  // UNKNOWN_DATABASE
    115, // UNKNOWN_SETTING
    137, // UNKNOWN_ELEMENT_IN_CONFIG
    138, // EXCESSIVE_ELEMENT_IN_CONFIG
    139, // NO_ELEMENTS_IN_CONFIG
    164, // READONLY
    180, // THERE_IS_NO_PROFILE
    192, // UNKNOWN_USER
    193, // WRONG_PASSWORD
    194, // REQUIRED_PASSWORD
    195, // IP_ADDRESS_NOT_ALLOWED
    318, // INVALID_CONFIG_PARAMETER
    344, // SUPPORT_IS_DISABLED
    347, // CANNOT_LOAD_CONFIG
    392, // QUERY_IS_PROHIBITED
    452, // SETTING_CONSTRAINT_VIOLATION
    471, // INVALID_SETTING_VALUE
    472, // READONLY_SETTING
    478, // UNKNOWN_POLICY
    482, // DICTIONARY_ACCESS_DENIED
    492, // ACCESS_ENTITY_NOT_FOUND
    495, // ACCESS_STORAGE_READONLY
    497, // ACCESS_DENIED
    511, // UNKNOWN_ROLE
    512, // SET_NON_GRANTED_ROLE
    516, // AUTHENTICATION_FAILED
    523, // UNKNOWN_ROW_POLICY
    525, // INCORRECT_DISK_INDEX
    532, // LDAP_ERROR
    548, // UNKNOWN_VOLUME
    576, // KERBEROS_ERROR
    581, // TOO_LARGE_DISTRIBUTED_DEPTH
    620, // QUERY_NOT_ALLOWED
    669, // NAMED_COLLECTION_DOESNT_EXIST
    673, // RESOURCE_ACCESS_DENIED
    702, // CLIENT_INFO_DOES_NOT_MATCH
    720, // USER_EXPIRED
    763, // SESSION_REFUSED
    764, // DEDUPLICATION_IS_NOT_POSSIBLE
    767, // REQUIRED_SECOND_FACTOR
];

/// `UNKNOWN_TABLE` and `UNKNOWN_DATABASE`: the server has no such table.
#[must_use]
pub fn is_missing_table_code(code: i32) -> bool {
    matches!(code, 60 | 81)
}

/// Codes the driver retries and one row can raise, so its batch is salvaged.
const ROW_CODES: &[i32] = &[
    160, // TOO_SLOW -- a sequence match over its iteration limit
    290, // LIMIT_EXCEEDED -- a function's limit on what one value expands to
];

/// Whether a failure with the server code `code` leaves the rows retryable.
#[must_use]
pub fn is_retry_code(code: i32) -> bool {
    RETRY_CODES.contains(&code)
        || (dfe_clickhouse::Error::is_retriable_code(code) && !ROW_CODES.contains(&code))
}

/// `TOO_MANY_PARTS`, which the server also raises for one INSERT spanning more
/// partitions than `max_partitions_per_insert_block`.
const TOO_MANY_PARTS: i32 = 252;

/// Whether a failure carrying the server code `code` and the server's own
/// `message` leaves the rows retryable.
///
/// A batch over the partition limit is refused again on every retry and lands
/// once salvage splits it, so that one `TOO_MANY_PARTS` is a refusal. Its
/// wording is the server's fixed text and echoes no row.
#[must_use]
pub fn retries(code: i32, message: &str) -> bool {
    is_retry_code(code)
        && !(code == TOO_MANY_PARTS && message.contains("partitions for single INSERT block"))
}

/// Classify a `JSONEachRow` insert failure from the client's own error type.
///
/// This path reads the server's STATUS, never the words it chose, because on
/// this format the words are not ours to trust:
///
/// 1. **A parse rejection echoes the offending row back.** The server answers
///    ``Cannot parse input: expected ',' before: '{"nested":"bad"},"name":
///    "connection reset by peer",...'``. Sniffing that hands the
///    classification to customer data: a payload holding "connection",
///    "timeout" or "socket" reads as a transport fault under transient-first
///    and comes back forever, holding the partition on one poison row.
/// 2. **`JSONEachRow` is matched by column NAME, so no schema was held.** The
///    `RowBinary` path re-reads the schema before taking a refusal as the
///    rows' own, because a positional encode against a stale schema really
///    is refused and a re-fetch really does fix it. Here the loader encoded
///    against nothing, so a re-fetch changes not one byte.
///
/// Unknown columns need no gate on this path: the server accepts and ignores
/// them (`input_format_skip_unknown_fields` defaults on), so the window
/// between promoting a JSON path and its `ALTER` landing never surfaces as an
/// insert failure at all.
///
/// A server code decides: one that [`retries`] retries, any other is the
/// server's refusal of the rows. A failure with no code -- a transport fault, a
/// proxy's page, an unreadable body -- decided nothing about them, so it retries.
#[must_use]
pub fn classify_json_insert_error(err: &clickhouse::error::Error) -> ErrorCategory {
    match ServerException::parse(err) {
        Some(exception) if !retries(exception.code, &exception.message) => ErrorCategory::Data,
        _ => ErrorCategory::Transient,
    }
}

/// Longest error text the loader keeps. A proxy page or a server rejection that
/// quotes a record would otherwise ride whole into every log line and dead-letter
/// reason.
pub(crate) const ERROR_TEXT_CAP: usize = 1024;

/// `text`, or where it is longer than `max` bytes its head and its full length.
///
/// The cut falls on the last white space, so no part of a longer value is left
/// for the log scrubber to miss.
pub(crate) fn cut_text(text: &str, max: usize) -> Cow<'_, str> {
    if text.len() <= max {
        return Cow::Borrowed(text);
    }
    let head = &text[..text.floor_char_boundary(max)];
    let kept = head.rfind(char::is_whitespace).unwrap_or(0);
    Cow::Owned(format!("{}... ({} bytes)", &head[..kept], text.len()))
}

/// The text a client error is classified, logged and dead-lettered by, cut to
/// `ERROR_TEXT_CAP`. A server rejection reads
/// `server error code {code}: {message}`, which [`server_code`] reads back.
#[must_use]
pub fn error_text(err: &clickhouse::error::Error) -> String {
    capped(match ServerException::parse(err) {
        Some(exception) => server_text(exception.code, &exception.message),
        None => with_causes(err),
    })
}

/// `err` and each cause beneath it, joined by `: `. The client wraps a failed
/// connect as `network error: client error (Connect)` and keeps what the
/// transport said -- a failed lookup, a refusal, a certificate fault -- only
/// as the error's source, so `to_string()` alone drops it.
fn with_causes(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut cause = err.source();
    while let Some(next) = cause {
        let part = next.to_string();
        // An error that spells its source into its own message (`{0}` beside
        // `#[source]`) must not print it twice.
        if !text.contains(&part) {
            text.push_str(": ");
            text.push_str(&part);
        }
        cause = next.source();
    }
    text
}

/// [`error_text`] for an error off the native protocol, which carries the
/// server's code structurally.
#[must_use]
pub fn native_error_text(err: &dfe_clickhouse::Error) -> String {
    capped(match err {
        dfe_clickhouse::Error::ServerException { code, message, .. } => server_text(*code, message),
        dfe_clickhouse::Error::BadResponse(body) => {
            return error_text(&clickhouse::error::Error::BadResponse(body.clone()));
        }
        other => with_causes(other),
    })
}

fn server_text(code: i32, message: &str) -> String {
    format!("server error code {code}: {message}")
}

/// `text` cut to `ERROR_TEXT_CAP`.
fn capped(text: String) -> String {
    match cut_text(&text, ERROR_TEXT_CAP) {
        Cow::Borrowed(_) => text,
        Cow::Owned(cut) => cut,
    }
}

/// The server's exception code in error text, wherever it is nested: the
/// `server error code N` [`error_text`] and the native client write, or the
/// `Code: N.` head of an HTTP exception body. The code precedes the message,
/// so the first marker is the server's and not one a row echoed back.
#[must_use]
pub fn server_code(msg: &str) -> Option<i32> {
    let after = ["server error code ", "Code: "]
        .iter()
        .filter_map(|marker| msg.find(marker).map(|at| at + marker.len()))
        .min()
        .map(|at| &msg[at..])?;
    let end = after
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(after.len());
    after[..end].parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_text_keeps_a_cause_the_message_leaves_out_and_prints_one_it_repeats() {
        // `Network` spells its source into its own message, so the chain
        // must not print it twice.
        let repeated = clickhouse::error::Error::Network("socket closed".into());
        assert_eq!(error_text(&repeated), "network error: socket closed");

        let layered = clickhouse::error::Error::Network(Box::new(std::io::Error::other("outer")));
        assert_eq!(error_text(&layered), "network error: outer");

        #[derive(Debug)]
        struct Wrapper(std::io::Error);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("client error (Connect)")
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let hidden = clickhouse::error::Error::Network(Box::new(Wrapper(std::io::Error::other(
            "tcp connect error",
        ))));
        assert_eq!(
            error_text(&hidden),
            "network error: client error (Connect): tcp connect error"
        );
    }

    #[test]
    fn test_table_not_found_is_distinct_from_schema() {
        // The two must never collapse: a failed query says nothing about
        // whether the table exists.
        let absent = ClickHouseError::TableNotFound("dfe.acme_widgets".into());
        let failed = ClickHouseError::Schema("Failed to fetch schema: connection reset".into());

        assert!(matches!(absent, ClickHouseError::TableNotFound(_)));
        assert!(!matches!(failed, ClickHouseError::TableNotFound(_)));
        assert!(absent.to_string().contains("dfe.acme_widgets"));
    }

    #[test]
    fn test_is_schema_drift_error() {
        assert!(super::is_schema_drift_error(
            "Cannot parse JSON object here"
        ));
        assert!(super::is_schema_drift_error(
            "DB::Exception: INCORRECT_DATA"
        ));
        assert!(super::is_schema_drift_error(
            "Type mismatch for column 'foo'"
        ));
        assert!(super::is_schema_drift_error("Unknown column 'bar'"));
        assert!(super::is_schema_drift_error("No such column 'baz'"));
        assert!(!super::is_schema_drift_error("Network timeout"));
        assert!(!super::is_schema_drift_error("Authentication failed"));
        assert!(!super::is_schema_drift_error("Server overloaded"));
    }

    // ========================================================================
    // Transient-first classification -- nothing reaches a permanent verdict
    // without passing through here.
    // ========================================================================

    fn fetch_failure(message: &str) -> DynamicError {
        DynamicError::SchemaFetch {
            table: "dfe.filebeat".to_string(),
            source: Box::new(dfe_clickhouse::Error::Custom(message.to_string())),
        }
    }

    #[test]
    fn schema_fetch_failure_is_transient_not_permanent() {
        // A cold cache issues a live system.columns query on the first flush
        // after a restart. A ClickHouse blip there must not destroy the batch.
        assert_eq!(
            classify_dynamic_error(&fetch_failure("connection reset by peer")),
            ErrorCategory::Transient
        );
        // Even with no transient keyword in the message, the VARIANT decides.
        assert_eq!(
            classify_dynamic_error(&fetch_failure("boom")),
            ErrorCategory::Transient
        );
    }

    #[test]
    fn unsupported_type_is_transient_not_permanent() {
        // This says the LOADER cannot encode the type, not that the payload is
        // bad -- a new Variant or nested Tuple column must not turn its table
        // into a permanent shredder.
        let err = DynamicError::UnsupportedType {
            column: "attributes".to_string(),
            type_str: "Variant(String, UInt64)".to_string(),
        };
        assert_eq!(classify_dynamic_error(&err), ErrorCategory::Transient);
    }

    #[test]
    fn a_column_the_client_cannot_represent_is_fatal_whatever_its_wording() {
        let err = DynamicError::SchemaFetch {
            table: "dfe.filebeat".to_string(),
            source: Box::new(dfe_clickhouse::Error::Unsupported(
                "column 'connection_timeout': JSON typed paths".to_string(),
            )),
        };
        assert_eq!(classify_dynamic_error(&err), ErrorCategory::Fatal);
    }

    #[test]
    fn empty_and_mismatched_schema_are_transient() {
        assert_eq!(
            classify_dynamic_error(&DynamicError::EmptySchema {
                table: "dfe.brand_new".to_string(),
            }),
            ErrorCategory::Transient
        );
        assert_eq!(
            classify_dynamic_error(&DynamicError::SchemaMismatch {
                code: None,
                table: "dfe.filebeat".to_string(),
                message: "column count changed".to_string(),
            }),
            ErrorCategory::Transient
        );
    }

    #[test]
    fn only_an_encoding_failure_is_a_payload_verdict() {
        let err = DynamicError::EncodingError {
            code: None,
            column: "source_ip".to_string(),
            message: "expected an IPv4 string, got an object".to_string(),
        };
        assert_eq!(classify_dynamic_error(&err), ErrorCategory::Data);
    }

    #[test]
    fn a_column_named_like_a_network_fault_does_not_hold_its_bad_rows() {
        for column in ["timeout_ms", "connection_id", "socket_state"] {
            let err = DynamicError::EncodingError {
                code: None,
                column: column.to_string(),
                message: "enum value is not one of the column's members".to_string(),
            };
            assert_eq!(
                classify_dynamic_error(&err),
                ErrorCategory::Data,
                "{column}"
            );
        }
    }

    #[test]
    fn a_row_binary_failure_is_read_by_its_code_wherever_it_is_nested() {
        // What the RowBinary end() hands back for the overflow in a JSON
        // column: the server names no exception, and the body echoes the row,
        // including a marker of its own.
        let refusal = format!(
            "RowBinary insert: encoding error for column '': {}",
            error_text(&server_exception(
                117,
                "Cannot parse JSON object here: {\"reason\":\"server error code 241\",\"big\":1}"
            ))
        );
        assert_eq!(server_code(&refusal), Some(117));
        assert_eq!(
            server_code("bad response: Cannot parse input: INCORRECT_DATA"),
            None
        );
        assert_eq!(server_code("server error code : empty"), None);
        // An HTTP exception body as the crate reports it, with a row that
        // echoes a code of its own after the server's.
        assert_eq!(
            server_code("bad response: Code: 469. DB::Exception: row {\"Code: 5\"}"),
            Some(469)
        );
        assert!(is_server_refusal(&DynamicError::EncodingError {
            code: None,
            column: String::new(),
            message: "bad response: Code: 469. DB::Exception".into(),
        }));
        assert!(!is_server_refusal(&DynamicError::EncodingError {
            code: None,
            column: "v".into(),
            message: "UInt8 value out of range".into(),
        }));
    }

    /// Every code that holds a batch, the driver's among them. Each was checked
    /// against where the server throws it: no value in a row can raise it, or it is
    /// a server short of time or memory.
    #[rustfmt::skip]
    const HELD: &[i32] = &[
            23, 24, 40, 60, 77, 81, 83, 84, 87, 88, 91, 95, 96, 99, 100, 101, 102, 109, 110, 111,
            112, 113, 114, 115, 137, 138, 139, 156, 159, 164, 172, 173, 180, 192, 193, 194, 195,
            198, 199, 201, 202, 203, 204, 209, 210, 214, 216, 217, 218, 221, 224, 225, 226, 227,
            228, 230, 231, 232, 234, 235, 236, 239, 240, 241, 242, 243, 244, 251, 252, 254, 255,
            263, 265, 266, 271, 272, 273, 274, 275, 279, 281, 285, 286, 289, 294, 295, 297, 298,
            299, 300, 301, 303, 304, 308, 318, 319, 341, 342, 344, 345, 347, 361, 363, 364, 369,
            371, 372, 373, 380, 384, 392, 394, 400, 402, 410, 411, 412, 413, 415, 416, 423, 424,
            425, 429, 430, 439, 445, 452, 458, 459, 460, 461, 463, 466, 468, 471, 472, 473, 478,
            481, 482, 483, 484, 492, 495, 496, 497, 499, 500, 502, 504, 511, 512, 516, 519, 521,
            523, 525, 529, 530, 531, 532, 548, 555, 564, 566, 568, 571, 573, 574, 576, 581, 586,
            587, 588, 589, 590, 592, 593, 614, 615, 620, 625, 629, 631, 635, 641, 659, 660, 661,
            662, 665, 667, 668, 669, 673, 674, 678, 679, 692, 693, 694, 695, 696, 700, 701, 702,
            706, 707, 709, 710, 711, 713, 714, 720, 722, 733, 734, 735, 736, 738, 740, 741, 745,
            747, 749, 751, 757, 762, 763, 764, 767, 771, 774, 775, 776, 777, 778, 780, 900, 901,
            902, 903, 904, 905, 999, 1003, 1004, 1008, 1009, 1010, 1015, 1021,
    ];

    #[test]
    fn only_a_named_code_holds_the_batch_on_both_formats() {
        // Worded like a payload fault, so only the code can keep the rows.
        let message = "Cannot parse input: incorrect data";
        for code in 0..=2000 {
            let holds = HELD.contains(&code);
            let row_binary = format!(
                "RowBinary insert: {}",
                error_text(&server_exception(code, message))
            );
            assert_eq!(server_code(&row_binary), Some(code));
            assert_eq!(
                retries(code, &row_binary),
                holds,
                "code {code} on RowBinary"
            );
            assert_eq!(
                classify_json_insert_error(&server_exception(code, message))
                    == ErrorCategory::Transient,
                holds,
                "code {code} on JSONEachRow"
            );
        }
    }

    // ========================================================================
    // JSONEachRow classification -- the server's STATUS decides, never the
    // words it chose, because a parse rejection quotes the row back at us.
    // ========================================================================

    /// A rejection as the HTTP client hands it over: the server's body, verbatim.
    fn server_exception(code: i32, message: &str) -> clickhouse::error::Error {
        clickhouse::error::Error::BadResponse(format!(
            "Code: {code}. DB::Exception: {message} (version 26.3.42.3 (official build))"
        ))
    }

    // Bodies a ClickHouse server returned over HTTP, captured by
    // scripts/capture-clickhouse-fixtures.py, except 319, which needs a lost
    // Keeper session to produce and is written in the same shape.
    const BODY_117: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/incorrect_data_117.txt");
    const BODY_60: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/unknown_table_60.txt");
    const BODY_192: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/unknown_user_192.txt");
    const BODY_241: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/memory_limit_exceeded_241.txt");
    const BODY_252_PARTS: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/too_many_parts_252.txt");
    const BODY_252_PARTITIONS: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/too_many_partitions_252.txt");
    const BODY_319: &str =
        include_str!("../../tests/fixtures/clickhouse/errors/unknown_status_of_insert_319.txt");

    /// Each body reaches the verdict by its code on both insert paths:
    /// `JSONEachRow` reads the client error, `RowBinary` the text it was kept as.
    #[test_case::test_case(BODY_117, 117, ErrorCategory::Data ; "incorrect_data")]
    #[test_case::test_case(BODY_60, 60, ErrorCategory::Transient ; "unknown_table")]
    #[test_case::test_case(BODY_192, 192, ErrorCategory::Transient ; "unknown_user")]
    #[test_case::test_case(BODY_241, 241, ErrorCategory::Transient ; "memory_limit_exceeded")]
    #[test_case::test_case(BODY_252_PARTS, 252, ErrorCategory::Transient ; "too_many_parts")]
    #[test_case::test_case(BODY_252_PARTITIONS, 252, ErrorCategory::Data ; "too_many_partitions")]
    #[test_case::test_case(BODY_319, 319, ErrorCategory::Transient ; "unknown_status_of_insert")]
    #[test_case::test_case("Code: 117", 117, ErrorCategory::Data ; "code_only_incorrect_data")]
    #[test_case::test_case(" Code: 241 ", 241, ErrorCategory::Transient ; "code_only_memory_limit")]
    fn a_server_body_is_classified_by_its_code(body: &str, code: i32, expected: ErrorCategory) {
        let err = clickhouse::error::Error::BadResponse(body.to_string());
        assert_eq!(classify_json_insert_error(&err), expected, "JSONEachRow");

        let row_binary = format!(
            "RowBinary insert: encoding error for column '': {}",
            error_text(&err)
        );
        assert_eq!(server_code(&row_binary), Some(code), "{row_binary}");
        assert_eq!(
            retries(code, &row_binary),
            expected == ErrorCategory::Transient,
            "RowBinary"
        );
    }

    #[test]
    fn cut_text_keeps_whole_words_and_names_the_length() {
        for (text, max, expected) in [
            ("short", 5, "short"),
            ("", 0, ""),
            ("path a.b.c twice", 10, "path... (16 bytes)"),
            ("onelongtoken", 4, "... (12 bytes)"),
            ("a \u{e9}\u{e9}\u{e9}", 5, "a... (8 bytes)"),
        ] {
            assert_eq!(cut_text(text, max), expected, "{text:?} at {max}");
        }
    }

    #[test]
    fn a_rejection_that_quotes_a_record_keeps_its_code_and_verdict() {
        let path = "\u{e9}k".repeat(1 << 18);
        let err = clickhouse::error::Error::BadResponse(format!(
            "Code: 117. DB::Exception: Cannot insert data into JSON column: Duplicate path \
             found during parsing JSON object: {path}. (INCORRECT_DATA)"
        ));
        let text = error_text(&err);
        assert!(text.len() < ERROR_TEXT_CAP + 32, "{}", text.len());
        assert!(!text.contains('\u{e9}'), "part of the path is left: {text}");
        assert_eq!(server_code(&text), Some(117));
        assert_eq!(classify_json_insert_error(&err), ErrorCategory::Data);
    }

    #[test]
    fn an_observed_json_parse_rejection_is_a_payload_verdict() {
        // Verbatim from a live ClickHouse against a UInt64 column fed an
        // object. Same bytes, same rejection, every redelivery.
        assert_eq!(
            classify_json_insert_error(&server_exception(
                27,
                "Cannot parse input: expected ',' before: \
                 '{\"nested\":\"bad\"},\"name\":\"bad\",\"value\":3.0}': (at row 4)"
            )),
            ErrorCategory::Data
        );
        // A negative into an unsigned column, and a truncated row.
        assert_eq!(
            classify_json_insert_error(&server_exception(
                72,
                "Unsigned type must not contain '-' symbol"
            )),
            ErrorCategory::Data
        );
        assert_eq!(
            classify_json_insert_error(&server_exception(
                33,
                "Unexpected end of stream while parsing JSONEachRow format"
            )),
            ErrorCategory::Data
        );
    }

    #[test]
    fn too_many_partitions_in_one_insert_is_a_refusal_and_too_many_parts_is_not() {
        assert!(retries(
            252,
            "Too many parts (300 with average size of 1.00 KiB)"
        ));
        assert!(!retries(
            252,
            "Too many partitions for single INSERT block (more than 100)."
        ));
        assert!(!retries(691, "Unknown element 'timeout' for enum"));
    }

    #[test]
    fn an_unlisted_code_refuses_the_rows_whatever_the_words() {
        // Codes a per-row data fault raises beyond the parse errors, one of
        // them worded like a transport fault.
        for err in [
            server_exception(70, "Cannot convert type"),
            server_exception(
                349,
                "Cannot insert NULL value into a column of type 'String' at: {\"detail\":\"timeout\"}",
            ),
            server_exception(691, "Unknown element 'z' for enum"),
        ] {
            assert_eq!(
                classify_json_insert_error(&err),
                ErrorCategory::Data,
                "{err} would be retried for ever"
            );
        }
    }

    #[test]
    fn an_echoed_payload_cannot_talk_its_way_out_of_a_rejection() {
        // ClickHouse quotes the offending row into its message, and a payload
        // carrying a transport keyword read as retryable would come back for
        // ever. The code is 27 either way.
        let err = server_exception(
            27,
            "Cannot parse input: expected ',' before: \
             '{\"bad\":1},\"name\":\"connection reset by peer\",\"value\":1.0}': (at row 1)",
        );
        assert_eq!(classify_json_insert_error(&err), ErrorCategory::Data);
    }

    #[test]
    fn a_transient_server_code_wins_over_data_wording() {
        // The mirror case: the code says the server was struggling, so the
        // wording must not promote it to a payload verdict.
        assert_eq!(
            classify_json_insert_error(&server_exception(
                210,
                "Cannot parse input from the replica: incorrect data"
            )),
            ErrorCategory::Transient
        );
        for code in [159, 209, 241, 252, 319, 999] {
            assert_eq!(
                classify_json_insert_error(&server_exception(code, "boom")),
                ErrorCategory::Transient,
                "code {code} is in the client's retriable table"
            );
        }
    }

    #[test]
    fn an_operator_fix_withholds_instead_of_shredding_the_table() {
        // A missing table or a missing GRANT is true of every row, and those
        // same rows land once it is fixed, so neither may reach the DLQ.
        for err in [
            server_exception(
                60,
                "Table default.events does not exist. Maybe you meant default.event?",
            ),
            server_exception(497, "Not enough privileges"),
            server_exception(516, "authentication failed"),
        ] {
            assert_ne!(
                classify_json_insert_error(&err),
                ErrorCategory::Data,
                "an operator fix must never DLQ the rows: {err}"
            );
        }
    }

    #[test]
    fn a_transport_fault_is_never_a_verdict_on_the_payload() {
        let network = clickhouse::error::Error::Network("connection reset by peer".into());
        assert_eq!(
            classify_json_insert_error(&network),
            ErrorCategory::Transient
        );
        assert_eq!(
            classify_json_insert_error(&clickhouse::error::Error::TimedOut),
            ErrorCategory::Transient
        );
    }

    #[test]
    fn an_unparseable_response_never_reaches_a_payload_verdict() {
        // A proxy mangled the body, or the server predates the structured
        // exception. Nothing was decided about the rows, so none may be DLQ'd.
        assert_eq!(
            classify_json_insert_error(&clickhouse::error::Error::BadResponse(
                "500 Internal Server Error: cannot parse input".to_string()
            )),
            ErrorCategory::Transient
        );
        assert_eq!(
            classify_json_insert_error(&clickhouse::error::Error::BadResponse(
                "403 Forbidden: authentication failed".to_string()
            )),
            ErrorCategory::Transient
        );
        // A bare number is a proxy or status body, not the server's code.
        let bare = clickhouse::error::Error::BadResponse("117".to_string());
        assert_ne!(classify_json_insert_error(&bare), ErrorCategory::Data);
        assert_eq!(server_code(&error_text(&bare)), None);
        // A server code no release has used yet is still the server's verdict:
        // only the listed codes retry.
        assert_eq!(
            classify_json_insert_error(&server_exception(9999, "something new")),
            ErrorCategory::Data
        );
    }
}
