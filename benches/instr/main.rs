// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Instruction counts for the loader's per-batch path, one workload a way in:
//! W1 is a Kafka batch of one record a message, and W2 a batch of messages that
//! each carry several records. Each arm goes one stage further, from the
//! intake to the sink that drops the encoded row. Gungraun counts each arm's N
//! iterations in perf direct mode, and bench-harness keeps setup and
//! teardown outside the count:
//!
//! ```text
//! cargo bench --bench instr --features jemalloc,bench-internals -- --default-tool=perf --nocapture
//! ```

#![allow(
    clippy::missing_panics_doc,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
mod sinks;
#[cfg(target_os = "linux")]
mod w1;
#[cfg(target_os = "linux")]
mod w2;

#[cfg(target_os = "linux")]
mod linux {
    use std::hint::black_box;
    use std::path::Path;

    use bench_harness::{Allocator, Case, Done, case, gungraun, run, teardown};
    use gungraun::{LibraryBenchmarkConfig, library_benchmark, library_benchmark_group};

    use crate::{w1, w2};

    /// The allocator this bench links, as the release build links it.
    const ALLOCATOR: Allocator = if cfg!(feature = "jemalloc") {
        Allocator::Named("jemalloc")
    } else {
        Allocator::glibc()
    };

    /// The bench target and its group as Gungraun prints them, the front of every bench key.
    const MODULE: &str = "instr::instr";

    /// The fixtures a `cargo bench` in this checkout reads.
    const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");

    /// The harness's config, with each workload's label, bench function and arms.
    pub fn config() -> LibraryBenchmarkConfig {
        let workloads = [
            ("W1", "w1_kafka_batch", w1::arms()),
            ("W2", "w2_batched_messages", w2::arms()),
        ];
        let mut config = bench_harness::config(ALLOCATOR, MODULE, &workloads, Path::new(CHECKOUT));
        // The harness fails a run with a thread no arm started, such as jemalloc's own.
        config.env("_RJEM_MALLOC_CONF", "background_thread:false");
        config
    }

    fn setup_w1(name: &str) -> Case {
        case("W1", &w1::arms(), name)
    }

    fn setup_w2(name: &str) -> Case {
        case("W2", &w2::arms(), name)
    }

    #[library_benchmark(setup = setup_w1, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::fan_out_batch_b100("fan_out_batch_b100")]
    #[bench::process_batch_b100("process_batch_b100")]
    #[bench::encode_batch_b100("encode_batch_b100")]
    #[bench::sink_batch_b100("sink_batch_b100")]
    #[bench::sink_only_batch_b100("sink_only_batch_b100")]
    fn w1_kafka_batch(arm: Case) -> Done {
        black_box(run(arm))
    }

    #[library_benchmark(setup = setup_w2, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::split_batch_b100("split_batch_b100")]
    #[bench::fan_out_batch_b100("fan_out_batch_b100")]
    fn w2_batched_messages(arm: Case) -> Done {
        black_box(run(arm))
    }

    library_benchmark_group!(
        name = instr,
        benchmarks = [w1_kafka_batch, w2_batched_messages]
    );
}

#[cfg(target_os = "linux")]
use bench_harness::gungraun::main;
#[cfg(target_os = "linux")]
use linux::instr;

#[cfg(target_os = "linux")]
main!(config = linux::config(), library_benchmark_groups = instr);

#[cfg(not(target_os = "linux"))]
fn main() {}
