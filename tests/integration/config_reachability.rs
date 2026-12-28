// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Config reachability: a setting a deployment can write must reach something.
//!
//! Every test here guards a knob that once parsed cleanly and then did nothing --
//! no error, no warning. The class is worth its own file because the failures
//! look identical from outside: the process starts, logs a healthy line, and
//! runs on a value the operator did not set.
//!
//! The generic one ([`every_declared_secret_env_var_reaches_the_config`]) walks
//! the deployment contract rather than a hand-written list, so a secret added to
//! the contract later is checked without touching this file.

use dfe_loader::config::{Config, SaslConfig, TlsConfig};
use scalo::config::sensitive::expose_during;
use serde_json::Value;

/// Walk a dotted path through a JSON object.
fn at<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.').try_fold(root, |node, key| node.get(key))
}

/// The config key an env var names, by the cascade's own rules: drop the
/// `DFE_LOADER` prefix and either separator that follows it, then `__` nests.
fn config_key_for(env_var: &str, env_prefix: &str) -> String {
    env_var
        .strip_prefix(env_prefix)
        .unwrap_or(env_var)
        .trim_start_matches('_')
        .to_lowercase()
        .replace("__", ".")
}

/// Held by every test here that loads the config or starts a child process, because the env cascade reads
/// process-global variables that `every_declared_secret_env_var_reaches_the_config`
/// and `env_cascade_forms_reach_the_config` set. Under plain `cargo test` the tests
/// share a process, and an unlocked reader sees another test's variable.
static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn write_config(dir: &tempfile::TempDir, body: &str) -> String {
    let path = dir.path().join("loader.yaml");
    std::fs::write(&path, body).expect("write config");
    path.to_str().expect("utf-8 path").to_string()
}

// ============================================================================
// Deployment contract <-> config reader
// ============================================================================

/// Every secret the deployment contract declares must land on the config key
/// its name spells out.
///
/// The chart injects the Kafka SASL credentials and the `ClickHouse` password as
/// `DFE_LOADER__SECTION__FIELD`. figment strips exactly `DFE_LOADER_`, which
/// alone gives the key `_kafka.sasl.username`: it matches no field and serde
/// drops it without a word, so the pod would run with no SASL and an empty
/// `ClickHouse` password while the chart says otherwise.
///
/// Env vars are process-global, so the whole sweep is one test with set/remove
/// around each case.
#[test]
#[allow(unsafe_code)]
fn every_declared_secret_env_var_reaches_the_config() {
    let _env = env_lock();
    let contract = Config::deployment_contract();
    let prefix = contract.env_prefix.clone();

    // A MaxMind account ID is always numeric and reaches the config the same way.
    let maxmind = (
        format!("{prefix}__GEOIP__AUTO_DOWNLOAD__MAXMIND_ACCOUNT_ID"),
        "geoip".to_string(),
    );
    let declared = contract.secrets.iter().flat_map(|g| {
        g.env_vars
            .iter()
            .map(|s| (s.env_var.clone(), g.group_name.clone()))
    });

    let mut checked = 0;
    for (env_var, group_name) in declared.chain(std::iter::once(maxmind)) {
        let key = config_key_for(&env_var, &prefix);
        // An env value figment would parse: a number, a quoted string and an
        // array must each arrive as the exact bytes the Secret holds.
        for sentinel in [
            format!("reachability-{}", key.replace('.', "-")),
            "0012345678".to_string(),
            "\"quoted\"".to_string(),
            "[a, b]".to_string(),
        ] {
            // SAFETY: test-only, set and removed inside this one sequential test.
            unsafe { std::env::set_var(&env_var, &sentinel) };
            let loaded = Config::load(None);
            unsafe { std::env::remove_var(&env_var) };

            // The messages carry the env var and group names only, never a value.
            let loaded = loaded.unwrap_or_else(|_| {
                panic!("{env_var} ({group_name}) holding a secret-shaped value refused the config")
            });
            let json = expose_during(|| serde_json::to_value(&loaded)).expect("config serialises");
            let reached = at(&json, &key).and_then(Value::as_str) == Some(sentinel.as_str());
            assert!(
                reached,
                "{env_var} ({group_name}) was set and the config key its name spells did not read it verbatim"
            );
            checked += 1;
        }
    }

    assert!(
        checked >= 16,
        "expected the kafka + clickhouse secrets and the MaxMind ID, 4 values each, checked {checked}"
    );

    // A whole section set as one env var is parsed, so a numeric secret in it is
    // refused, and the refusal names the key without the value.
    unsafe { std::env::set_var(format!("{prefix}_CLICKHOUSE"), "{password=48151623}") };
    let refused = Config::load(None);
    unsafe { std::env::remove_var(format!("{prefix}_CLICKHOUSE")) };
    let message = match refused {
        Ok(_) => panic!("a numeric password in a section env var loaded as a string"),
        Err(e) => e.to_string(),
    };
    assert!(
        message.contains("clickhouse.password") && !message.contains("48151623"),
        "the refusal must name the key and leave the value out: {message}"
    );
}

/// The KEDA numbers the chart renders into its ScaledObject.
#[test]
fn keda_contract_carries_the_scaling_numbers() {
    let contract = Config::deployment_contract()
        .keda
        .expect("contract carries a KEDA section");

    assert!(contract.enabled);
    assert_eq!(contract.min_replicas, 1);
    assert_eq!(contract.max_replicas, 10);
    assert_eq!(contract.polling_interval, 15);
    assert_eq!(contract.cooldown_period, 300);
    assert_eq!(contract.kafka_lag_threshold, 1000);
    assert_eq!(contract.activation_lag_threshold, 0);
    assert!(contract.cpu_enabled);
    assert_eq!(contract.cpu_threshold, 80);
}

/// Raw consumer-group lag rises when a downstream stage breaks, so the contract
/// must never scale the loader on it.
#[test]
fn keda_scales_on_cpu_and_never_on_kafka_lag() {
    let contract = Config::deployment_contract()
        .keda
        .expect("contract carries a KEDA section");
    assert!(
        !contract.kafka_trigger.enabled,
        "the deployment contract turned the Kafka lag trigger back on"
    );
    assert!(
        contract.cpu_enabled,
        "the deployment contract lost its CPU trigger"
    );
}

// ============================================================================
// Kafka SASL
// ============================================================================

/// `enabled: false` must survive `normalize()`.
///
/// The auto-enable test included `!mechanism.is_empty()`, and `mechanism` carries
/// a non-empty serde default, so the condition was constant-true: every config
/// with a `sasl:` block at all came out enabled.
#[test]
fn sasl_enabled_false_stays_false() {
    let _env = env_lock();
    let dir = tempfile::TempDir::new().expect("tempdir");
    let path = write_config(
        &dir,
        "kafka:\n  brokers: [broker:9092]\n  sasl:\n    enabled: false\n",
    );
    let config = Config::load(Some(&path)).expect("config loads");
    assert_eq!(
        config.kafka.sasl.map(|s| s.enabled),
        Some(false),
        "an explicit kafka.sasl.enabled: false must not be flipped on"
    );
}

/// Credentials with no explicit `enabled` still turn SASL on -- that side-effect
/// is what makes the chart's two secret env vars sufficient on their own.
#[test]
fn sasl_credentials_alone_enable_it() {
    let _env = env_lock();
    let dir = tempfile::TempDir::new().expect("tempdir");
    let path = write_config(
        &dir,
        "kafka:\n  brokers: [broker:9092]\n  sasl:\n    username: u\n    password: pw\n",
    );
    let config = Config::load(Some(&path)).expect("config loads");
    assert_eq!(config.kafka.sasl.map(|s| s.enabled), Some(true));
}

/// `Config::validate()` must run the SASL checks. They existed with no caller
/// outside their own unit tests, so a SCRAM config with no username started
/// cleanly and failed at the broker.
#[test]
fn scram_without_credentials_fails_startup_validation() {
    let mut config = Config::default();
    config.kafka.sasl = Some(SaslConfig {
        enabled: true,
        mechanism: "scram_sha_512".into(),
        ..SaslConfig::default()
    });
    let err = config.validate().expect_err("must fail").to_string();
    assert!(
        err.contains("requires username"),
        "expected the SASL username check to reach startup, got: {err}"
    );
}

/// An unrecognised mechanism string must be an error, not a quiet fall back.
/// `mechanism: gssapi` must not connect as SCRAM-SHA-512.
#[test]
fn unknown_sasl_mechanism_is_rejected_not_defaulted() {
    let mut config = Config::default();
    config.kafka.sasl = Some(SaslConfig {
        enabled: true,
        mechanism: "gssapi".into(),
        username: "u".into(),
        password: "pw".into(),
        ..SaslConfig::default()
    });
    let err = config.validate().expect_err("must fail").to_string();
    assert!(
        err.contains("unknown kafka.sasl.mechanism 'gssapi'"),
        "expected a named rejection, got: {err}"
    );
}

/// The `oauth_*` and `aws_*` blocks reach no client, so the mechanisms that
/// need them must be refused rather than connecting as OAUTHBEARER with an
/// empty username.
#[test]
fn mechanisms_with_no_wiring_are_rejected() {
    for (mechanism, needle) in [
        ("oauthbearer", "oauth_token_endpoint"),
        ("aws_msk_iam", "aws_region"),
    ] {
        let mut config = Config::default();
        config.kafka.sasl = Some(SaslConfig {
            enabled: true,
            mechanism: mechanism.into(),
            oauth_token_endpoint: Some("https://auth.example.com/token".into()),
            oauth_client_id: Some("client".into()),
            aws_region: Some("ap-southeast-2".into()),
            ..SaslConfig::default()
        });
        let err = config.validate().expect_err("must fail").to_string();
        assert!(
            err.contains("not supported by this build") && err.contains(needle),
            "expected '{mechanism}' to be refused by name, got: {err}"
        );
    }
}

// ============================================================================
// ClickHouse TLS
// ============================================================================

/// Every key of scalo's client `tls` section reaches the client. `skip_verify`
/// and `server_name` have no reader, and settings with TLS off would run
/// without it, so all three fail the load naming the key.
#[test]
fn clickhouse_tls_reaches_the_client_and_refuses_what_it_cannot_apply() {
    let client = |client: scalo::tls_config::ClientTlsConfig| TlsConfig {
        enabled: true,
        client,
        ..TlsConfig::default()
    };
    for (label, tls, refused) in [
        ("enabled", client(Default::default()), None),
        (
            "ca_paths",
            client(scalo::tls_config::ClientTlsConfig {
                trust: scalo::tls_config::TrustChoice::Bundle,
                ca_paths: vec!["/certs/ca.pem".into()],
                ..Default::default()
            }),
            None,
        ),
        (
            "profile",
            client(scalo::tls_config::ClientTlsConfig {
                profile: scalo::tls::CryptoProfile::Cnsa2Strict,
                ..Default::default()
            }),
            None,
        ),
        (
            "exception",
            client(scalo::tls_config::ClientTlsConfig {
                exception: Some(
                    scalo::tls::TlsException::new(
                        "operator-ca",
                        "the operator's CA signs with RSA",
                    )
                    .signatures(["public_pki"]),
                ),
                ..Default::default()
            }),
            None,
        ),
        (
            "client_cert_path",
            client(scalo::tls_config::ClientTlsConfig {
                client_cert_path: Some("/certs/client.pem".into()),
                client_key_path: Some("/certs/client.key".into()),
                ..Default::default()
            }),
            None,
        ),
        (
            "skip_verify",
            TlsConfig {
                enabled: true,
                skip_verify: true,
                ..TlsConfig::default()
            },
            Some("clickhouse.tls.skip_verify"),
        ),
        (
            "server_name",
            client(scalo::tls_config::ClientTlsConfig {
                server_name: Some("ch.internal".into()),
                ..Default::default()
            }),
            Some("clickhouse.tls.server_name"),
        ),
        (
            "profile with TLS off",
            TlsConfig {
                client: scalo::tls_config::ClientTlsConfig {
                    profile: scalo::tls::CryptoProfile::Cnsa2Strict,
                    ..Default::default()
                },
                ..TlsConfig::default()
            },
            Some("clickhouse.tls.enabled off"),
        ),
    ] {
        let mut config = Config::default();
        config.clickhouse.tls = Some(tls);
        match (config.validate(), refused) {
            (Ok(()), None) => {}
            (Err(e), Some(needle)) => {
                let err = e.to_string();
                assert!(
                    err.contains(needle),
                    "{label}: expected {needle}, got: {err}"
                );
            }
            (result, _) => panic!("{label}: {result:?}, expected refused: {refused:?}"),
        }
    }
}

/// A host off loopback without TLS is refused in production and allowed in
/// development, on either protocol, unless `allow_insecure_transport` opts in.
#[test]
fn clickhouse_without_tls_is_refused_off_loopback_in_production() {
    let with = |hosts: &[&str], tls: bool, opted_in: bool| {
        let mut config = Config::default();
        config.clickhouse.hosts = hosts.iter().map(ToString::to_string).collect();
        config.clickhouse.tls = Some(TlsConfig {
            enabled: tls,
            ..TlsConfig::default()
        });
        config.clickhouse.allow_insecure_transport = opted_in;
        config.clickhouse
    };
    let refused = |clickhouse: dfe_loader::config::ClickHouseConfig, production| {
        let result = clickhouse.check_transport(production);
        if let Err(e) = &result {
            let err = e.to_string();
            assert!(err.contains("not permitted in production"), "{err}");
            assert!(err.contains("allow_insecure_transport"), "{err}");
        }
        result.is_err()
    };
    let remote = ["ch.internal:8123"];

    assert!(refused(with(&remote, false, false), true));
    assert!(!refused(with(&remote, false, false), false));
    assert!(!refused(with(&["ch.internal:8443"], true, false), true));
    assert!(!refused(with(&remote, false, true), true));
    for loopback in ["localhost:8123", "127.0.0.1:9000", "[::1]:8123"] {
        assert!(
            !refused(with(&[loopback], false, false), true),
            "{loopback}"
        );
    }
    let mixed = ["127.0.0.1:9000", "ch-2.internal:9000"];
    assert!(refused(with(&mixed, false, false), true));
}

/// Every TLS key the `tls` section replaced fails the load, naming the key to
/// set, on Kafka and ClickHouse alike, so an old config never runs with its CA
/// or client certificate dropped.
#[test]
fn a_removed_tls_key_fails_the_load_naming_its_replacement() {
    for (yaml, replacement) in [
        (
            "kafka:\n  tls:\n    ca_cert_file: /ca.pem\n",
            "ca_paths with trust: bundle",
        ),
        (
            "kafka:\n  tls:\n    cert_file: /c.pem\n",
            "client_cert_path",
        ),
        ("kafka:\n  tls:\n    key_file: /k.pem\n", "client_key_path"),
        (
            "kafka:\n  tls:\n    ca_cert_file: null\n",
            "ca_paths with trust: bundle",
        ),
        (
            "clickhouse:\n  tls:\n    ca_cert_file: /ca.pem\n",
            "ca_paths with trust: bundle",
        ),
        ("kafka:\n  tls:\n    ca_path: /ca.pem\n", "ca_paths"),
    ] {
        let error =
            scalo::yaml::from_str::<Config>(yaml, "config.yaml", scalo::yaml::Profile::Config)
                .err()
                .unwrap_or_else(|| panic!("loaded without error: {yaml}"))
                .to_string();
        assert!(error.contains(replacement), "{yaml}: {error}");
    }
}

// ============================================================================
// Env-var cascade
// ============================================================================

/// Both separator forms after the prefix must reach the same key.
///
/// One test because env vars are process-global.
#[test]
#[allow(unsafe_code)]
fn env_cascade_forms_reach_the_config() {
    let _env = env_lock();
    // Chart / deployment-contract form: DFE_LOADER__SECTION__FIELD.
    {
        // SAFETY: test-only, removed at the end of the block.
        unsafe { std::env::set_var("DFE_LOADER__ROUTING__DEFAULT_TABLE", "double_sep") };
        let config = Config::load(None).expect("config loads");
        unsafe { std::env::remove_var("DFE_LOADER__ROUTING__DEFAULT_TABLE") };
        assert_eq!(config.routing.default_table, "double_sep");
    }

    // Documented single-separator form: DFE_LOADER_SECTION__FIELD.
    {
        unsafe { std::env::set_var("DFE_LOADER_ROUTING__DEFAULT_TABLE", "single_sep") };
        let config = Config::load(None).expect("config loads");
        unsafe { std::env::remove_var("DFE_LOADER_ROUTING__DEFAULT_TABLE") };
        assert_eq!(config.routing.default_table, "single_sep");
    }

    // The scaling weights the generated config-schema docs advertise as
    // DFE_LOADER__SCALING__* -- these do feed a runtime signal.
    {
        unsafe { std::env::set_var("DFE_LOADER__SCALING__WEIGHT_KAFKA_LAG", "0.45") };
        let config = Config::load(None).expect("config loads");
        unsafe { std::env::remove_var("DFE_LOADER__SCALING__WEIGHT_KAFKA_LAG") };
        assert!((config.scaling.weight_kafka_lag - 0.45).abs() < f64::EPSILON);
    }

    // The plaintext Push listener's production opt-in, in DFE_LOADER_GRPC__LISTEN's form.
    {
        unsafe { std::env::set_var("DFE_LOADER_GRPC__ALLOW_INSECURE_TRANSPORT", "true") };
        let config = Config::load(None).expect("config loads");
        unsafe { std::env::remove_var("DFE_LOADER_GRPC__ALLOW_INSECURE_TRANSPORT") };
        assert!(config.grpc.allow_insecure_transport);
        assert!(!Config::default().grpc.allow_insecure_transport);
    }
}

/// `config-check` run by the binary from `dir`, returning what it printed.
fn config_check_in(dir: &std::path::Path) -> String {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-loader"))
        .arg("config-check")
        .current_dir(dir)
        .env_remove("DFE_LOADER_CONFIG")
        .env_remove("DFE_LOADER_ROUTING_DEFAULT_DB")
        .env_remove("DFE_LOADER_ROUTING_DEFAULT_TABLE")
        .output()
        .expect("the binary runs");
    let printed = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "config-check failed:\n{printed}");
    printed
}

/// `config-check` run by the binary from `dir` with `args` and `config_env` as
/// `DFE_LOADER_CONFIG` (unset when `None`).
fn config_check_with(
    dir: &std::path::Path,
    args: &[&str],
    config_env: Option<&str>,
) -> std::process::Output {
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-loader"));
    cmd.args(args)
        .arg("config-check")
        .current_dir(dir)
        .env_remove("DFE_LOADER_ROUTING_DEFAULT_DB")
        .env_remove("DFE_LOADER_ROUTING_DEFAULT_TABLE");
    match config_env {
        Some(value) => cmd.env("DFE_LOADER_CONFIG", value),
        None => cmd.env_remove("DFE_LOADER_CONFIG"),
    };
    cmd.output().expect("the binary runs")
}

/// `DFE_LOADER_CONFIG` names the config file when `--config` is absent, a
/// missing file it names is refused, `--config` wins over it and a blank value
/// is ignored. Runs the binary, because scalo's `run_app` resolves the path.
#[test]
fn the_config_env_var_names_the_config_file() {
    let _env = env_lock();
    let work = tempfile::TempDir::new().expect("tempdir");
    let env_dir = tempfile::TempDir::new().expect("tempdir");
    let env_path = write_config(&env_dir, "routing:\n  default_table: from_env_named_file\n");
    let flag_dir = tempfile::TempDir::new().expect("tempdir");
    let flag_path = write_config(&flag_dir, "routing:\n  default_table: from_flag\n");
    let printed = |out: &std::process::Output| String::from_utf8_lossy(&out.stderr).into_owned();

    let out = config_check_with(work.path(), &[], Some(&env_path));
    assert!(
        out.status.success(),
        "config-check failed:\n{}",
        printed(&out)
    );
    assert!(printed(&out).contains("from_env_named_file"));

    let missing = env_dir.path().join("absent.yaml");
    let out = config_check_with(
        work.path(),
        &[],
        Some(missing.to_str().expect("utf-8 path")),
    );
    assert!(
        !out.status.success(),
        "DFE_LOADER_CONFIG named a missing file and the loader ran on defaults"
    );

    let out = config_check_with(work.path(), &["--config", &flag_path], Some(&env_path));
    assert!(
        out.status.success(),
        "config-check failed:\n{}",
        printed(&out)
    );
    assert!(printed(&out).contains("from_flag"));
    assert!(!printed(&out).contains("from_env_named_file"));

    let out = config_check_with(work.path(), &[], Some(""));
    assert!(
        out.status.success(),
        "a blank value must be ignored:\n{}",
        printed(&out)
    );
}

/// `DFE_LOADER_METRICS_ADDRESS` moves the listener, with a file named or not, and
/// `--metrics-addr` and `METRICS_ADDR` still win over it. `config-check` prints the
/// address `run` binds.
#[test]
fn the_flat_metrics_address_reaches_the_listener() {
    const FLAT: &str = "DFE_LOADER_METRICS_ADDRESS";
    let _env = env_lock();
    let work = tempfile::TempDir::new().expect("tempdir");
    let file_dir = tempfile::TempDir::new().expect("tempdir");
    let path = write_config(&file_dir, "metrics:\n  address: 127.0.0.1:9391\n");
    let named = ["--config", path.as_str()];
    let flag = [
        "--config",
        path.as_str(),
        "--metrics-addr",
        "127.0.0.1:9393",
    ];

    // (args, DFE_LOADER_CONFIG, extra env, bound address)
    let flat = (FLAT, "127.0.0.1:9392");
    let cases: [(&[&str], Option<&str>, &[(&str, &str)], &str); 8] = [
        (&named, None, &[], "127.0.0.1:9391"),
        (&named, None, &[flat], "127.0.0.1:9392"),
        (&[], Some(path.as_str()), &[], "127.0.0.1:9391"),
        (&[], Some(path.as_str()), &[flat], "127.0.0.1:9392"),
        (&[], None, &[], "0.0.0.0:9090"),
        (&[], None, &[flat], "127.0.0.1:9392"),
        (&flag, None, &[flat], "127.0.0.1:9393"),
        (
            &named,
            None,
            &[flat, ("METRICS_ADDR", "127.0.0.1:9394")],
            "127.0.0.1:9394",
        ),
    ];
    for (args, config_env, env, expected) in cases {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-loader"));
        command
            .args(args)
            .arg("config-check")
            .current_dir(work.path())
            .env_remove("DFE_LOADER_CONFIG")
            .env_remove("METRICS_ADDR")
            .env_remove(FLAT)
            .envs(env.iter().copied());
        if let Some(value) = config_env {
            command.env("DFE_LOADER_CONFIG", value);
        }
        let out = command.output().expect("the binary runs");
        let report = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "config-check failed:\n{report}");
        // The reported line: the parsed struct the report also dumps holds the
        // address whether or not the listener takes it.
        let bound = report
            .lines()
            .find_map(|line| line.trim_start().strip_prefix("metrics_addr"))
            .unwrap_or_else(|| panic!("config-check reported no metrics_addr:\n{report}"));
        assert_eq!(
            bound.trim(),
            expected,
            "args {args:?}, config env {config_env:?}, env {env:?}"
        );
    }
}

/// The binary reads the `.env` in its working directory and no other.
///
/// A `.env` in a parent directory belongs to whatever project sits above, so a
/// search up the tree loads another project's settings and credentials.
#[test]
fn a_dotenv_in_a_parent_directory_is_not_loaded() {
    let _env = env_lock();
    let root = tempfile::TempDir::new().expect("tempdir");
    let project = root.path().join("project");
    std::fs::create_dir(&project).expect("project dir");
    std::fs::write(
        root.path().join(".env"),
        "DFE_LOADER_ROUTING_DEFAULT_DB=from_parent_dotenv\n",
    )
    .expect("parent .env");

    let printed = config_check_in(&project);
    assert!(
        !printed.contains("from_parent_dotenv"),
        "a .env in the parent directory reached the config"
    );

    // The project's own .env still loads.
    std::fs::write(
        project.join(".env"),
        "DFE_LOADER_ROUTING_DEFAULT_TABLE=from_project_dotenv\n",
    )
    .expect("project .env");
    let printed = config_check_in(&project);
    assert!(
        printed.contains("from_project_dotenv"),
        "the project's own .env did not reach the config"
    );
    assert!(
        !printed.contains("from_parent_dotenv"),
        "a .env in the parent directory reached the config"
    );
}
