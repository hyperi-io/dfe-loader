<!--
  Project:      dfe-loader
  File:         docs/feature-flags.md
  Purpose:      Cargo feature flags and the ClickHouse client crates
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Feature flags

dfe-loader ships as a binary, its library target serving that binary, the tests and the benches so it has far fewer features than scalo. The defaults are empty: everything the running loader needs is always compiled and the flags exist for the allocator, test scaffolding, the PGO build and the `instr` and `contention` benches.

| Feature | Default | Pulls in | Purpose |
| --- | --- | --- | --- |
| `jemalloc` | off | `tikv-jemallocator`, `tikv-jemalloc-ctl`, `tikv-jemalloc-sys` | jemalloc allocator (DFE policy: jemalloc at every channel, no mimalloc) |
| `testcontainers` | off | -- | enable the integration tests that run against ClickHouse and Kafka containers, see `tests/TESTING.md` |
| `pgo-driver` | off | `rdkafka` | build the PGO workload producer binary, leaving the main loader binary unaffected |
| `bench-internals` | off | -- | expose the crate-private hot paths the `instr` and `contention` benches run, as `#[doc(hidden)]` items. The shipped build never enables it |

`default = []`. hyperi-ci adds `jemalloc` to every release-track build. Its Quality job compiles each feature set `.hyperi-ci.yaml` lists under `quality.rust.features` and its Test job runs with every feature on. See [performance/overview.md](performance/overview.md) for what each channel builds.

The loader doesn't feature-gate its ClickHouse client. It always builds the official `clickhouse` crate from crates.io, with the `lz4`, `rustls-tls` and `rustls-tls-native-roots` features (the tests add `time` and `inserter`), plus `dfe-clickhouse` with `ext` (the server-exception parser), `tls` (the native-protocol client) and `dynamic` (the dynamic RowBinary insert). Neither is patched or taken from git. See [clickhouse/clickhouse-ext.md](clickhouse/clickhouse-ext.md).

The bulk of the loader's capability surface comes from scalo (config
cascade, logging, metrics, health, shutdown, transports, memory guard, CLI,
top). Those are selected in the `scalo` dependency entry, pinned to a
crates.io release (never a path or patch override). For the scalo feature tree
see the scalo docs, and for how the loader wires them at startup see
[architecture.md](architecture.md).
