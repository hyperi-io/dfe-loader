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
| `contention` | the per-record stages at 1, 4 and 12 threads, as far as the host has them. Linux only, and [it needs `BENCH_FIXTURES`](benches/contention.rs) |
| `grippo_rows` | the intake and date-time parsing calls, one bench each, to compare two builds by instruction count |
| `instr` | Instructions an operation of the Kafka batch and batched-message paths, through Gungraun. Not a Criterion bench: see [docs/performance.md](docs/performance.md) |

```bash
cargo bench --bench pipeline
cargo bench --bench json_parsing -- --noplot   # skip the gnuplot step
```

Reports land under `target/criterion/`. The parser and insert-encoding bake-offs behind the loader's design, with their figures, are in [docs/performance/history.md](docs/performance/history.md).
