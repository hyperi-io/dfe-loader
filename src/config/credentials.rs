// Project:   dfe-loader
// File:      src/config/credentials.rs
// Purpose:   Resolve credential specs in the ClickHouse and Kafka SASL config
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Post-load credential resolution for the loader's ClickHouse and Kafka SASL
//! credentials.
//!
//! Run once at startup, after `Config::load()` and before either client is
//! built from the config.

use scalo::config::sensitive::SensitiveString;
use scalo::secrets::{CredentialError, resolve};

use crate::Error;
use crate::config::KafkaConfig;
use crate::config::loader::ClickHouseConfig;

/// Resolve `username` and `password` spec strings into their plaintext values.
///
/// `env:VAR_NAME` reads `$VAR_NAME` (hard error if unset). `vault:path:key`
/// fetches from OpenBao (returns `VaultUnsupported` because the loader enables
/// scalo's `secrets` feature but NOT `secrets-vault`). Any other string is used
/// literally.
pub async fn resolve_clickhouse_credentials(
    cfg: &mut ClickHouseConfig,
) -> Result<(), CredentialError> {
    cfg.username = resolve(&cfg.username).await?;
    let pwd = resolve(cfg.password.expose()).await?;
    cfg.password = SensitiveString::from(pwd);
    Ok(())
}

/// Resolve the Kafka SASL `username` and `password` specs, in the syntax
/// [`resolve_clickhouse_credentials`] takes, before the consumer and the DLQ
/// producer are built from them.
///
/// SASL off sends no credential, so its specs are not read.
///
/// # Errors
///
/// A config error naming the field and why its spec did not resolve. scalo's
/// reason names an unset variable or an unreadable path, never a value.
pub async fn resolve_kafka_credentials(cfg: &mut KafkaConfig) -> Result<(), Error> {
    let Some(sasl) = cfg.sasl.as_mut().filter(|sasl| sasl.enabled) else {
        return Ok(());
    };
    sasl.username = resolve(&sasl.username)
        .await
        .map_err(|e| Error::Config(format!("kafka.sasl.username: {e}")))?;
    let password = resolve(sasl.password.expose())
        .await
        .map_err(|e| Error::Config(format!("kafka.sasl.password: {e}")))?;
    sasl.password = SensitiveString::from(password);
    Ok(())
}

#[cfg(test)]
#[allow(unsafe_code, clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn base_cfg() -> ClickHouseConfig {
        let mut c = ClickHouseConfig::default();
        c.username = "default".to_string();
        c.password = SensitiveString::default();
        c
    }

    #[tokio::test]
    async fn literal_values_pass_through_unchanged() {
        let mut c = base_cfg();
        c.username = "alice".to_string();
        c.password = SensitiveString::from("plain-text".to_string());
        resolve_clickhouse_credentials(&mut c).await.unwrap();
        assert_eq!(c.username, "alice");
        assert_eq!(c.password.expose(), "plain-text");
    }

    #[tokio::test]
    async fn env_specs_get_resolved() {
        // SAFETY: test-only; uses unique var names to avoid interference with parallel tests
        unsafe { std::env::set_var("DFE_LOADER_TEST_CH_USER", "carol") };
        unsafe { std::env::set_var("DFE_LOADER_TEST_CH_PASS", "s3cret!") };

        let mut c = base_cfg();
        c.username = "env:DFE_LOADER_TEST_CH_USER".to_string();
        c.password = SensitiveString::from("env:DFE_LOADER_TEST_CH_PASS".to_string());

        resolve_clickhouse_credentials(&mut c).await.unwrap();
        assert_eq!(c.username, "carol");
        assert_eq!(c.password.expose(), "s3cret!");

        unsafe { std::env::remove_var("DFE_LOADER_TEST_CH_USER") };
        unsafe { std::env::remove_var("DFE_LOADER_TEST_CH_PASS") };
    }

    #[tokio::test]
    async fn missing_env_returns_clear_error() {
        let mut c = base_cfg();
        c.password = SensitiveString::from("env:DFE_LOADER_NONEXISTENT_VAR_XYZ".to_string());
        let err = resolve_clickhouse_credentials(&mut c).await.unwrap_err();
        match err {
            CredentialError::MissingEnvVar { name } => {
                assert_eq!(name, "DFE_LOADER_NONEXISTENT_VAR_XYZ");
            }
            other => panic!("expected MissingEnvVar, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn vault_spec_without_secrets_feature_errors_cleanly() {
        let mut c = base_cfg();
        c.password = SensitiveString::from("vault:secret/ch:password".to_string());
        let err = resolve_clickhouse_credentials(&mut c).await.unwrap_err();
        assert!(matches!(err, CredentialError::VaultUnsupported));
    }

    fn kafka_with_sasl(username: &str, password: &str) -> KafkaConfig {
        KafkaConfig {
            sasl: Some(crate::config::SaslConfig {
                enabled: true,
                mechanism: "scram_sha_512".to_string(),
                username: username.to_string(),
                password: SensitiveString::from(password.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// What the Kafka client is handed, read through the same conversion the
    /// consumer and the DLQ producer use.
    fn client_credentials(kafka: &KafkaConfig) -> (Option<String>, Option<String>) {
        let client = crate::kafka::TransportAdapter::convert_config(
            kafka,
            &crate::config::RoutingConfig::default(),
            &[],
        );
        (
            client.sasl_username,
            client.sasl_password.map(|p| p.expose().to_string()),
        )
    }

    /// The assertions never print a credential, only which field was wrong.
    #[tokio::test]
    async fn kafka_sasl_specs_reach_the_client_as_their_values() {
        // SAFETY: test-only. Unique var names, and nextest runs each test in its own process.
        unsafe { std::env::set_var("DFE_LOADER_TEST_SASL_USER", "sasl-user-from-env") };
        unsafe { std::env::set_var("DFE_LOADER_TEST_SASL_PASS", "sasl-pass-from-env") };

        let cases = [
            (
                "env:DFE_LOADER_TEST_SASL_USER",
                "env:DFE_LOADER_TEST_SASL_PASS",
                "sasl-user-from-env",
                "sasl-pass-from-env",
            ),
            ("plain-user", "plain-pass", "plain-user", "plain-pass"),
        ];
        for (case, (username, password, want_username, want_password)) in
            cases.into_iter().enumerate()
        {
            let mut kafka = kafka_with_sasl(username, password);
            resolve_kafka_credentials(&mut kafka).await.unwrap();
            let (got_username, got_password) = client_credentials(&kafka);
            assert!(
                got_username.as_deref() == Some(want_username),
                "case {case}: kafka.sasl.username did not reach the client resolved"
            );
            assert!(
                got_password.as_deref() == Some(want_password),
                "case {case}: kafka.sasl.password did not reach the client resolved"
            );
        }

        unsafe { std::env::remove_var("DFE_LOADER_TEST_SASL_USER") };
        unsafe { std::env::remove_var("DFE_LOADER_TEST_SASL_PASS") };
    }

    #[tokio::test]
    async fn unset_kafka_sasl_env_spec_names_the_field_and_variable() {
        let mut kafka = kafka_with_sasl("user", "env:DFE_LOADER_TEST_SASL_UNSET_XYZ");
        let err = resolve_kafka_credentials(&mut kafka)
            .await
            .expect_err("an unset env: spec must stop startup")
            .to_string();
        assert!(err.contains("kafka.sasl.password"), "names no field: {err}");
        assert!(
            err.contains("DFE_LOADER_TEST_SASL_UNSET_XYZ"),
            "names no variable: {err}"
        );
    }

    /// SASL off sends no credential, so its spec is never read.
    #[tokio::test]
    async fn disabled_kafka_sasl_is_not_resolved() {
        let mut kafka = kafka_with_sasl("user", "env:DFE_LOADER_TEST_SASL_UNSET_XYZ");
        if let Some(sasl) = kafka.sasl.as_mut() {
            sasl.enabled = false;
        }
        resolve_kafka_credentials(&mut kafka).await.unwrap();
    }
}
