// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! One batch through the per-record stages on a worker pool at 1, 4 and 12
//! threads, as far as the host has them. A lock or counter every record takes
//! shows as lost scaling.
//!
//! ```text
//! env BENCH_FIXTURES=benches/instr/fixtures cargo bench --bench contention --features jemalloc,bench-internals
//! ```

#![allow(
    clippy::missing_panics_doc,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[allow(
    dead_code,
    reason = "shared with the instr bench, which reads the rest"
)]
#[path = "instr/sinks.rs"]
mod sinks;

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use dfe_loader::bench_internals::Processor;
use scalo::worker::{AdaptiveWorkerPool, WorkerPoolConfig};

/// The records in one batch.
const BATCH: usize = 10_000;

fn bench_contention(c: &mut Criterion) {
    let processor = Processor::new(sinks::config(), sinks::schemas());
    let batch = sinks::messages(&sinks::records("w1/events.ndjson", BATCH));
    let mut group = c.benchmark_group("process_batch");
    group.throughput(Throughput::Elements(BATCH as u64));
    // The pool refuses more threads than the host has.
    let cpus = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    for threads in [1, 4, 12].into_iter().filter(|&threads| threads <= cpus) {
        let pool = AdaptiveWorkerPool::new(WorkerPoolConfig {
            min_threads: threads,
            max_threads: threads,
            ..WorkerPoolConfig::default()
        });
        group.bench_with_input(BenchmarkId::from_parameter(threads), &batch, |b, batch| {
            b.iter(|| {
                let out = processor.process_batch(&pool, black_box(batch));
                assert!(out.iter().all(Result::is_ok), "a record failed");
                out
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_contention);
criterion_main!(benches);
