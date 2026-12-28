# Benchmarks

The criterion benches in `benches/` measure the hot path's CPU cost. Run them on the machine you are comparing, since a figure from another host or an older build says nothing about this one.

| Bench | Measures |
|---|---|
| `json_parsing` | sonic-rs parsing and field lookups |
| `pipeline` | every per-message stage from parse to transform, with no ClickHouse |
| `bakeoff` | hot-path throughput on flat 10-field and 30-field events and a two-level nested event |
| `extractor` | `HeaderExtractor::extract` per row |
| `transform` | the legacy flatten and transform path |
| `enrichment` | GeoIP, reputation and risk scoring lookups |
| `json_depth` | the nesting-depth guard on the payloads `JSON_DEPTH_CORPUS` names |
| `insert_bakeoff` | JSONEachRow against RowBinary inserts, against the ClickHouse its header's variables name |
| `contention` | the per-record stages at 1, 4 and 12 threads, skipping a count over the host's CPUs. Linux only, with the features and `BENCH_FIXTURES` in the command below |
| `grippo_rows` | the intake and date-time parsing calls. To compare two builds by instruction count, run it under `perf stat` as [its header](benches/grippo_rows.rs) shows |
| `instr` | Instructions an operation of the Kafka batch and batched-message paths, through Gungraun. Not a Criterion bench: see [docs/performance.md](docs/performance.md) |

```bash
cargo bench --bench pipeline
cargo bench --bench json_parsing -- --noplot   # skip the gnuplot step
env BENCH_FIXTURES=benches/instr/fixtures cargo bench --bench contention --features jemalloc,bench-internals
```

Reports land under `target/criterion/`. The parser and insert-encoding bake-offs behind the loader's design, with their figures, are in [docs/performance/history.md](docs/performance/history.md).
