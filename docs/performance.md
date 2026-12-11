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

- CPU: x86_64, a 12th-generation Intel Core mobile CPU with performance and efficiency cores, the run pinned to one thread on each of two performance cores. DFE's default nodes are arm64 and there is no arm64 bench host, so there are no arm64 counts.
- Build: the `bench` profile, which is the release profile's opt-level 3 and one codegen unit with thin LTO, plus debug info and unwinding panics, built for `x86-64-v3` by `.cargo/config.toml`. The shipped release build adds fat LTO, PGO and BOLT, aborts on panic and strips, so a count here is not the shipped binary's.
- Allocator: jemalloc, through the `jemalloc` feature, as shipped.
- Runner: Gungraun and `gungraun-runner` at the version `Cargo.lock` resolves, recorded with each row.
- Backend and event: Gungraun's perf backend in direct mode, counting `instructions:u`. That is every userspace instruction any thread of the process runs between the start and the end of an arm's iterations.

## Running the instruction counts

On the quiet bench host, in this order:

1. Take the lease by hand: `hyperi-ai coord lease take bench-<mule> --mode exclusive`, then read `hyperi-ai coord lease show`.
2. Check the 1-minute load average is under 0.1.
3. Build unpinned: `hyperi-ai remote run --quiet -- cargo bench --bench instr --features jemalloc,bench-internals --no-run`.
4. Warm CPUs 0 and 2 for 45 s, one `taskset -c <cpu> timeout 45 sh -c 'while :; do :; done'` on each, run together.
5. Run pinned to CPUs 0 and 2, with `perf` on `PATH` and `gungraun-runner` at the version `Cargo.lock` resolves. `hyperi-ci bench install-runner` installs it.
6. Read `hyperi-ai coord lease show` again, which must show the same holder, then release the lease.

The command in step 5, which is also the plain form on any idle Linux host:

```bash
taskset -c 0,2 cargo bench --bench instr --features jemalloc,bench-internals -- --default-tool=perf --nocapture
```

On a hybrid CPU perf reports `cpu_core` and `cpu_atom` lines, and the two are summed. `BENCH_CORPUS` points the bench at another fixture root, else it reads `benches/instr/fixtures` from the package root. Each arm's teardown prints one JSON line prefixed `BENCH_ROW`, record `observed`, and fails the run when the count, the bytes, the result digest or the thread set is wrong. The run writes one `inventory` row an arm, with its N, B, unit, path and declared threads, to `instr-inventory.jsonl` under `target/gungraun/dfe-loader/instr/`. The fixtures and how their expected files are made are in [benches/instr/fixtures/README.md](../benches/instr/fixtures/README.md).

`bench-internals` exposes the batched-message intake and the per-message processor to the bench as `#[doc(hidden)]` items. The shipped build never enables it.

## Techniques

Techniques that won on a W bench, carried to the rest of the code. None yet: a row needs a conclusive win against a baseline.

| Technique | What it does | Where it won | Gain | Code it needs |
|---|---|---|---|---|

Tried and lost, none yet:

| Technique | Where | What it cost |
|---|---|---|

## Workloads

W1 is a Kafka batch of B = 100 messages, one record each, cycled from 8 records (`benches/instr/fixtures/w1/events.ndjson`) that route to `dfe.cisco_ios`, `dfe.cylance` and `dfe.main`. Each table has the 10 columns in `columns.tsv`, with `_json` holding the raw payload. Each arm goes one stage further, in the order the event loop runs them.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint |
|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each payload, the drift check no loader change touches | control | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |
| `fan_out_batch_b100` | The owned batch the transport hands over, then the intake's split, depth guard and header-key check | intake, plain records | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |
| `process_batch_b100` | Parse, the external-tenant check, routing and the header extraction, with the payload kept for `_json` | json_primary, full capture | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |
| `encode_batch_b100` | Each processed message encoded as a RowBinary row | json_primary, full capture, rowbinary | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |
| `sink_batch_b100` | Each encoded row folded into the sink's digest, then dropped | json_primary, full capture, rowbinary, sink | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |
| `sink_only_batch_b100` | The same encoded rows into the sink alone | sink | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |

The sink stands where the ClickHouse client writes a row to the insert body. It folds each row into a 64-bit digest, allocates nothing and is never inlined, so the row that ends there is judged on its count less `sink_only_batch_b100`'s. The `process` arm runs the per-message stages one message after another on one thread, where the event loop runs them across a worker pool. Outside every arm: the Kafka consume and commit, the per-table buffer, the worker pool's dispatch, the schema read, and the ClickHouse client's network write and the server's reply.

W1 path files: `src/pipeline/orchestrator.rs` (`fan_out_batched_records` and `split_batched_records`), `src/payload/`, `src/pipeline/processor.rs`, `src/pipeline/capture.rs`, `src/routing/`, `src/transform/extractor.rs`, `src/transform/timestamp.rs`, `src/column_meta/`, `src/datetime.rs` and the `dfe-clickhouse` crate's dynamic RowBinary encoder.

W2 is a batch of messages that each carry several records: 20 messages of 5 records, cycled from 4 (two JSON arrays and two newline-separated, `benches/instr/fixtures/w2/`), which split into B = 100 records. The arms are cumulative.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint |
|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each record, the drift check no loader change touches | control | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |
| `split_batch_b100` | The owned batch the transport hands over, then the split of each array and newline-separated message into records | intake, array and ndjson | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |
| `fan_out_batch_b100` | The depth guard and the header-key check on each record | intake, array and ndjson | 10,000 | 100 | batch | baseline pending `hyperi-ci bench table` | - | - | - |

None of W2's arms drops its output, so none needs a sink row. Outside every arm: the same as W1.

W2 path files: `src/pipeline/orchestrator.rs` (`fan_out_batched_records` and `split_batched_records`) and `src/payload/`.
