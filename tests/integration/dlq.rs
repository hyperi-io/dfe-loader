// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! DLQ (Dead Letter Queue) integration tests
//!
//! Tests unified DLQ from scalo with file and Kafka backends.

use dfe_loader::config::DlqConfig;

// ============================================================================
// DLQ Config Tests
// ============================================================================

#[test]
fn test_dlq_config_default() {
    let config = DlqConfig::default();
    assert!(config.enabled);
    assert_eq!(config.topic_suffix, ".dlq");
    assert_eq!(config.mode, "cascade");
    assert!(config.file_enabled);
    assert!(config.kafka_enabled);
}

#[test]
fn test_dlq_config_custom_suffix() {
    let config = DlqConfig {
        enabled: true,
        topic_suffix: "_errors".to_string(),
        ..DlqConfig::default()
    };
    assert_eq!(config.topic_suffix, "_errors");
}

#[test]
fn test_dlq_config_to_scalo() {
    let config = DlqConfig::default();
    let scalo_config = config.to_scalo_config();
    assert!(scalo_config.enabled);
    assert_eq!(scalo_config.mode, scalo::dlq::DlqMode::Cascade);
    assert!(scalo_config.file.enabled);
}

#[test]
fn test_dlq_config_file_only_mode() {
    let config = DlqConfig {
        mode: "file_only".to_string(),
        kafka_enabled: false,
        ..DlqConfig::default()
    };
    let scalo_config = config.to_scalo_config();
    assert_eq!(scalo_config.mode, scalo::dlq::DlqMode::FileOnly);
}

#[test]
fn test_dlq_file_backend_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = DlqConfig {
        mode: "file_only".to_string(),
        file_path: dir.path().to_str().unwrap().to_string(),
        kafka_enabled: false,
        ..DlqConfig::default()
    };

    let scalo_config = config.to_scalo_config();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let dlq = scalo::dlq::Dlq::spawn(&scalo_config, "loader", None, shutdown.clone())
            .expect("create file-only DLQ");

        let entry = scalo::dlq::DlqEntry::new("loader", "parse_error", b"bad data".to_vec())
            .with_destination("acme.auth")
            .with_source(scalo::dlq::DlqSource::kafka("events", 1, 42));

        dlq.send(entry).await.expect("DLQ send");
        dlq.flush().await.expect("DLQ flush");
    });

    #[cfg(unix)]
    for (path, want) in [("loader", 0o700), ("loader/dlq.ndjson", 0o600)] {
        use std::os::unix::fs::PermissionsExt;
        let file = std::fs::metadata(dir.path().join(path)).expect("stat");
        let mode = file.permissions().mode() & 0o777;
        assert_eq!(mode, want, "{path} is {mode:o}");
    }

    // Verify NDJSON file was created
    let content =
        std::fs::read_to_string(dir.path().join("loader/dlq.ndjson")).expect("read DLQ file");
    assert_ne!(content, "");
    let parsed: serde_json::Value = serde_json::from_str(content.trim()).expect("parse JSON");
    assert_eq!(parsed["service"], "loader");
    assert_eq!(parsed["reason"], "parse_error");
}
