<!--
  Project:      dfe-loader
  File:         docs/performance.md
  Purpose:      Instruction counts for the loader's per-batch path, the techniques that won and the ones that lost
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Performance counts

The `instr` bench counts the instructions an operation of the loader's per-batch path costs, on fixed fixtures and one quiet host. What the shipped binary is built with, the dials that change throughput at run time and how to profile are in [performance/overview.md](performance/overview.md). Every count table shares this provenance:

- CPU: x86_64, a 12th-generation Intel Core mobile CPU with performance and efficiency cores, the run pinned to one logical CPU on each of two performance cores, their SMT siblings idle. DFE's default nodes are arm64 and there is no arm64 bench host, so there are no arm64 counts.
- Host for the current rows: a build VM on an AMD EPYC 7302 (Zen 2, one thread a vCPU), unpinned. They are provisional, instruction counts only, and stay out of the TSV until the bench host counts them. Each is one read of one build, with no noise floor or build floor measured.
- Build: the `bench` profile, which is the release profile's opt-level 3 and one codegen unit with thin LTO, plus debug info and unwinding panics, built for `x86-64-v3` by `.cargo/config.toml`. The shipped release build adds fat LTO, PGO and BOLT, aborts on panic and strips, so a count here is not the shipped binary's.
- Allocator: jemalloc, through the `jemalloc` feature, as shipped.
- Runner: Gungraun and `gungraun-runner` at the version `Cargo.lock` resolves, recorded with each row.
- Backend and event: Gungraun's perf backend in direct mode, counting `instructions:u`. That is every userspace instruction any thread of the process runs between the start and the end of an arm's iterations.

## Running the instruction counts

On the quiet bench mule, in this order:

1. Take the lease, `hyperi-ai coord lease take bench-<mule> --mode exclusive`, and read `hyperi-ai coord lease show`.
2. Check the 1-minute load average is under 0.1.
3. Build unpinned: `cargo bench --bench instr --features jemalloc,bench-internals --no-run`.
4. Pick one logical CPU on each of two physical performance cores (`/sys/devices/cpu_core/cpus`, cores from the `lscpu -e` CORE column) and leave their SMT siblings idle.
5. Warm both together for 45 s, one `taskset -c <cpu> timeout 45 sh -c 'while :; do :; done'` on each.
6. Run pinned to both, with `perf` on `PATH` and the `gungraun-runner` `Cargo.lock` resolves (`hyperi-ci bench install-runner`).
7. Read `hyperi-ai remote who --host <mule>` each minute of the run and `coord lease show` after it, then release the lease.

An agent sends steps 2 to 6 as one `hyperi-ai remote run --quiet -- <cmd>` job. The `bench:` block in `.hyperi-ci.yaml` names the target and its features for the `hyperi-ci bench` verbs. `hyperi-ci bench table --before <rev> --after <rev> --build-only --out <dir>` builds both revisions into one bundle, `--wait-load <dir> --cpus <a>,<b>` waits for a quiet host and warms the CPUs, and `--reuse <dir> --cpus <a>,<b>` reads both sides in three ABBA blocks and writes `table.tsv`. A repo with no baseline adds `--first-baseline` to the build and the read. Without the verbs:

```bash
taskset -c <a>,<b> cargo bench -p dfe-loader --bench instr --features jemalloc,bench-internals -- --default-tool=perf --nocapture
```

perf's `cpu_core` and `cpu_atom` lines are summed. The harness is `bench-harness`, a dev-dependency on bench-harness-rs at the rev `Cargo.toml` pins. Fixtures come from `BENCH_FIXTURES`, else `corpus` beside the executable, else `benches/instr/fixtures` when cargo started the bench.

Each arm's setup warms one step and checks its bytes and digest against the fixture's `expected.json`. The arm's digest for the harness, the bytes of one step, is committed in its workload's `ARMS` table because the harness reads it before any fixture is open. A unit test holds each to `expected.json`, so a fixture change fails `cargo nextest run --features jemalloc,bench-internals` with the new value. Teardown checks the count is N x B, the bytes the steps made and the thread set, then appends one `BENCH_ROW` JSON line, record `observed`, to the file `BENCH_ROWS_FILE` names. The row's `cpus` has the pinned CPU, its SMT sibling and their `/proc/stat` ticks across the counted run.

With `BENCH_ROWS_FILE` set, a run not pinned to one CPU stops in setup. With it unset, the checks still run, no row is written and stderr says so. The run writes an `inventory` row an arm to `instr-inventory.jsonl` in Gungraun's home, `target/gungraun` under cargo. Rows the bench host counts under a confirmed lease go in [performance.tsv](performance.tsv), one row an arm a revision. The fixtures and how their expected files are made are in [benches/instr/fixtures/README.md](../benches/instr/fixtures/README.md).

`bench-internals` exposes the batched-message intake and the per-message processor to the bench as `#[doc(hidden)]` items. The shipped build never enables it.

## Techniques

Techniques that won on a W bench, carried to the rest of the code. None yet: a row needs a conclusive win against a baseline.

| Technique | What it does | Where it won | Gain | Code it needs |
|---|---|---|---|---|

## Tried and lost

None yet.

| Technique | Where | What it cost |
|---|---|---|

## Workloads

W1 is a Kafka batch of B = 100 messages, one record each, cycled from 8 records (`benches/instr/fixtures/w1/events.ndjson`) that route to `dfe.cisco_ios`, `dfe.cylance` and `dfe.main`. Each table has the 10 columns in `columns.tsv`, with `_json` holding the raw payload. Each arm goes one stage further, in the order the event loop runs them.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each payload, the drift check no loader change touches | control | 10,000 | 100 | batch | 15,975 | - | daae38c | 6806735485406819615 | provisional (#1613) | no | none |
| `fan_out_batch_b100` | The owned batch the transport hands over, then the intake's split, depth guard, memory bound and header-key check | intake, plain records | 10,000 | 100 | batch | 218,968 | - | daae38c | 6806735485406819615 | provisional (#1613) | no | none |
| `process_batch_b100` | Parse, the external-tenant check, routing and the header extraction, with the payload kept for `_json` | json_primary, full capture | 10,000 | 100 | batch | 3,635,598 | - | daae38c | 6806735485406819615 | provisional (#1613) | no | none |
| `encode_batch_b100` | Each processed message encoded as a RowBinary row | json_primary, full capture, rowbinary | 10,000 | 100 | batch | 4,174,171 | - | daae38c | 6806735485406819615 | provisional (#1613) | no | none |
| `sink_batch_b100` | Each encoded row folded into the sink's digest, then dropped | json_primary, full capture, rowbinary, sink | 10,000 | 100 | batch | 4,348,880 whole arm, 4,174,077 net | - | daae38c | 6806735485406819615 | provisional (#1613) | no | none |
| `sink_only_batch_b100` | The same encoded rows into the sink alone | sink | 10,000 | 100 | batch | 174,803 | - | daae38c | 6806735485406819615 | provisional (#1613) | no | none |

The sink stands where the ClickHouse client writes a row to the insert body. It folds each row's length and bytes into a 64-bit digest, allocates nothing and is never inlined. At the end of every step it checks the digest and the call schedule (call count and each length) against the rows setup captured, and fails the run naming the step. `sink_only_batch_b100` replays the rows `encode` made, captured once at setup into one buffer at the same lengths and offsets mod 64. `sink_batch_b100` is judged on its count less the sink-only arm's, with the whole-arm row beside it. The `process` arm runs the per-message stages one message after another on one thread, where the event loop runs them across a worker pool. Outside every arm: the Kafka consume and commit, the per-table buffer, the worker pool's dispatch, the schema read, and the ClickHouse client's network write and the server's reply.

W1 path files: `src/pipeline/orchestrator.rs` (`fan_out_batched_records` and `split_batched_records`), `src/payload/`, `src/pipeline/processor.rs`, `src/pipeline/capture.rs`, `src/routing/`, `src/transform/extractor.rs`, `src/transform/timestamp.rs`, `src/column_meta/`, `src/datetime.rs` and the `dfe-clickhouse` crate's dynamic RowBinary encoder.

W2 is a batch of messages that each carry several records: 20 messages of 5 records, cycled from 4 (two JSON arrays and two newline-separated, `benches/instr/fixtures/w2/`), which split into B = 100 records. The arms are cumulative.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each record, the drift check no loader change touches | control | 10,000 | 100 | batch | 16,098 | - | daae38c | 15478622964130329498 | provisional (#1613) | no | none |
| `split_batch_b100` | The owned batch the transport hands over, then the split of each array and newline-separated message into records | intake, array and ndjson | 10,000 | 100 | batch | 485,116 | - | daae38c | 15478622964130329498 | provisional (#1613) | no | none |
| `fan_out_batch_b100` | The depth guard, the memory bound and the header-key check on each record | intake, array and ndjson | 10,000 | 100 | batch | 680,165 | - | daae38c | 15478622964130329498 | provisional (#1613) | no | none |

None of W2's arms drops its output, so none needs a sink row. Outside every arm: the same as W1.

W2 path files: `src/pipeline/orchestrator.rs` (`fan_out_batched_records` and `split_batched_records`) and `src/payload/`.
