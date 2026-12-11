// SHORTCUT: until grippo-bench-harness lands, then take it as a git-rev dev-dependency.
// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! What every workload shares: arms, the run loop, teardown's checks and the
//! inventory.
//!
//! A case's setup reads its fixtures and builds its state outside the counted
//! region, and returns an [`Iteration`] the bench steps N times. [`run`] hands
//! the case back, so neither building nor freeing the setup reaches the count,
//! and [`finish`], the Gungraun teardown, checks the result after counting stops.
//!
//! An arm's expected bytes and digest come from its workload's `expected.json`,
//! written by `fixtures/expected.py` from the fixtures alone. An arm that keeps
//! its output returns it from [`Iteration::last`] and teardown digests it. An arm
//! whose output is dropped ends in a sink that folds each record into a digest
//! inside the window, and [`Iteration::sink_digest`] reads it.

#![allow(
    dead_code,
    reason = "the harness API every repo shares, of which this repo's arms use part"
)]

use std::hint::black_box;
use std::io::Write;
use std::path::PathBuf;

use gungraun::LibraryBenchmarkConfig;
use serde_json::{Map, Value, json};

/// glibc's malloc cache raised to 4,096 entries, as every published A/B ran with it.
pub const TCACHE: &str = "glibc.malloc.tcache_count=4096";

/// The fixture root a run names, passed through Gungraun's cleared environment.
pub const CORPUS_ENV: &str = "BENCH_CORPUS";

/// Rounds of known work teardown runs first, to show teardown sits outside the count.
pub const TEARDOWN_WORK_ENV: &str = "BENCH_TEARDOWN_WORK";

/// The prefix of every row line, inventory and observed alike, so one reader finds them all.
pub const ROW_PREFIX: &str = "BENCH_ROW ";

/// Written to /dev/null as `case` returns, just before Gungraun enables counting.
const MARK_ENABLE: &[u8] = b"BENCH_MARK enable\n";

/// Written to /dev/null as `finish` starts, just after Gungraun disables counting.
const MARK_DISABLE: &[u8] = b"BENCH_MARK disable\n";

/// The bench kind, tool and build class every row names.
const KIND: &str = "w";
const TOOL: &str = "gungraun";
const BUILD_CLASS: &str = "bench";

/// The global allocator the bench links, as the repo ships it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Allocator {
    /// glibc malloc, run with [`TCACHE`].
    Glibc,
    /// jemalloc through tikv-jemallocator.
    Jemalloc,
}

impl Allocator {
    /// The name rows and the inventory carry.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Glibc => "glibc",
            Self::Jemalloc => "jemalloc",
        }
    }
}

/// What one counted operation is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit {
    /// One record, B = 1.
    Record,
    /// One batch of B records.
    Batch,
    /// One compile, load or build.
    Prepare,
}

impl Unit {
    /// The name rows and the inventory carry.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Record => "record",
            Self::Batch => "batch",
            Self::Prepare => "prepare",
        }
    }

    /// The operations N iterations of B records make: a row's count divides by it.
    pub const fn divisor(self, n: u64, batch: u64) -> u64 {
        match self {
            Self::Record => n * batch,
            Self::Batch | Self::Prepare => n,
        }
    }
}

/// What one step completed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Done {
    /// Records past the arm's completion boundary.
    pub records: u64,
    /// The bytes those records made there.
    pub bytes: u64,
}

/// What `out` holds, as a step reports it.
pub fn made<T: AsRef<[u8]>>(out: &[T]) -> Done {
    Done {
        records: out.len() as u64,
        bytes: out.iter().map(|record| record.as_ref().len() as u64).sum(),
    }
}

/// One arm's work, built by its setup.
pub trait Iteration {
    /// One batch through the arm's work, drained to its completion boundary.
    fn step(&mut self) -> Done;

    /// The records the last step made, for teardown to digest. Empty where the
    /// arm's output went to a sink.
    fn last(&self) -> Vec<Vec<u8>>;

    /// The digest the arm's sink folded the last step's records into, where the
    /// arm ends in one.
    fn sink_digest(&self) -> Option<u64> {
        None
    }
}

/// An arm as its setup builds it.
pub struct Built {
    /// The work the bench steps.
    pub iteration: Box<dyn Iteration>,
    /// A digest of the records setup selected, in order.
    pub fingerprint: u64,
}

/// What one step must make, from the workload's committed `expected.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expected {
    /// Bytes across the step's records.
    pub bytes: u64,
    /// The digest of the step's records in order, each as its length then its bytes.
    pub digest: u64,
}

/// One arm of a workload.
pub struct Arm {
    /// The bench id: a Rust identifier, stable across revisions.
    pub name: &'static str,
    /// What the count divides by.
    pub unit: Unit,
    /// B: records an iteration, 1 for a record or prepare arm.
    pub batch: u64,
    /// The workload's drift check, which the change under test never touches.
    pub control: bool,
    /// What the arm adds to the one before it.
    pub adds: &'static str,
    /// The path (tier or branch) the arm runs.
    pub path: &'static str,
    /// Where each step's work is drained to.
    pub boundary: &'static str,
    /// The threads besides main its setup makes, by name.
    pub threads: &'static [&'static str],
    /// Reads the fixtures and builds the arm.
    pub setup: fn() -> Built,
}

/// A workload: its arms, every one run for the same N.
pub struct Workload {
    /// The name its bench function and rows carry.
    pub name: &'static str,
    /// Iterations a run counts, sized so the cheapest arm counts at least 1e8 instructions.
    pub n: usize,
    /// The `expected.json` under the corpus root, one entry an arm.
    pub expected: &'static str,
    /// Its arms, the control first.
    pub arms: &'static [Arm],
}

/// An arm ready to count: built, warmed, and its threads recorded.
pub struct Case {
    group: &'static str,
    workload: &'static Workload,
    arm: &'static Arm,
    allocator: Allocator,
    built: Built,
    expected: Expected,
    threads: Vec<String>,
}

/// A case after its N iterations, with what they completed.
pub struct Ran {
    case: Case,
    total: Done,
}

/// The config every workload's `main!` takes, and the static inventory.
///
/// [`TCACHE`] applies under glibc alone. [`CORPUS_ENV`] and
/// [`TEARDOWN_WORK_ENV`] pass through Gungraun's cleared environment. Gungraun's
/// `--list` runs no harness code, so this, the one harness code the runner's
/// parent process runs, writes one `inventory` row an arm to
/// `<target>-inventory.jsonl` in the run's output directory. `group` is the
/// `library_benchmark_group!` name the workloads run under.
///
/// # Panics
///
/// When the inventory can't be written.
pub fn config(
    allocator: Allocator,
    group: &str,
    workloads: &[&Workload],
) -> LibraryBenchmarkConfig {
    let mut config = LibraryBenchmarkConfig::default();
    if allocator == Allocator::Glibc {
        config.env("GLIBC_TUNABLES", TCACHE);
    }
    config.pass_through_env(CORPUS_ENV);
    config.pass_through_env(TEARDOWN_WORK_ENV);
    let path = write_inventory(allocator, group, workloads);
    eprintln!(
        "{}: allocator {}, inventory {}",
        env!("CARGO_CRATE_NAME"),
        allocator.name(),
        path.display()
    );
    config
}

/// The fields every row of `record`'s kind carries for `arm` of `workload`,
/// with no metric: the metric rows are the verb's. `id` matches Gungraun's
/// summary id, `<bench>::<group>::<function>::<bench id>`, the key rows join on.
fn row(record: &str, group: &str, workload: &Workload, arm: &Arm) -> Map<String, Value> {
    let n = workload.n as u64;
    let mut row = Map::new();
    row.insert("record".into(), record.into());
    let id = format!(
        "{}::{group}::{}::{}",
        env!("CARGO_CRATE_NAME"),
        workload.name,
        arm.name
    );
    row.insert("id".into(), id.into());
    row.insert("kind".into(), KIND.into());
    row.insert("tool".into(), TOOL.into());
    row.insert("build_class".into(), BUILD_CLASS.into());
    row.insert("n".into(), n.into());
    row.insert("b".into(), arm.batch.into());
    row.insert("unit".into(), arm.unit.name().into());
    row.insert("path_label".into(), arm.path.into());
    row.insert("metric".into(), Value::Null);
    row.insert("value".into(), Value::Null);
    row.insert("workload".into(), workload.name.into());
    row.insert("arm".into(), arm.name.into());
    row.insert("divisor".into(), arm.unit.divisor(n, arm.batch).into());
    row
}

/// Write the inventory and return where it went.
fn write_inventory(allocator: Allocator, group: &str, workloads: &[&Workload]) -> PathBuf {
    let mut lines = String::new();
    for workload in workloads {
        for arm in workload.arms {
            let mut row = row("inventory", group, workload, arm);
            row.insert("required".into(), true.into());
            row.insert("control".into(), arm.control.into());
            row.insert("threads".into(), json!(arm.threads));
            row.insert("adds".into(), arm.adds.into());
            row.insert("boundary".into(), arm.boundary.into());
            row.insert("allocator".into(), allocator.name().into());
            lines.push_str(ROW_PREFIX);
            lines.push_str(&Value::Object(row).to_string());
            lines.push('\n');
        }
    }
    let dir = gungraun_home()
        .join(env!("CARGO_PKG_NAME"))
        .join(env!("CARGO_CRATE_NAME"));
    let path = dir.join(concat!(env!("CARGO_CRATE_NAME"), "-inventory.jsonl"));
    let written = std::fs::create_dir_all(&dir).and_then(|()| std::fs::write(&path, lines));
    if let Err(e) = written {
        panic!("inventory {}: {e}", path.display());
    }
    path
}

/// Gungraun's output root, found as the runner finds it: `--home`, then
/// `GUNGRAUN_HOME`, then `CARGO_TARGET_DIR`, then the target directory this
/// executable was built in.
fn gungraun_home() -> PathBuf {
    let mut args = std::env::args();
    while let Some(arg) = args.next() {
        if let Some(home) = arg.strip_prefix("--home=") {
            return PathBuf::from(home);
        }
        if arg == "--home"
            && let Some(home) = args.next()
        {
            return PathBuf::from(home);
        }
    }
    if let Some(home) = std::env::var_os("GUNGRAUN_HOME") {
        return PathBuf::from(home);
    }
    if let Some(target) = std::env::var_os("CARGO_TARGET_DIR") {
        return PathBuf::from(target).join("gungraun");
    }
    // The executable sits in <target>/<profile>/deps.
    let exe = std::env::current_exe().unwrap_or_default();
    let target = exe
        .ancestors()
        .nth(3)
        .map(PathBuf::from)
        .unwrap_or_default();
    target.join("gungraun")
}

/// Build arm `name` of `workload`, which runs under `group`, warm it with one
/// step, and check its threads.
///
/// # Panics
///
/// When `workload` has no arm `name`, the run's `GLIBC_TUNABLES` lacks
/// [`TCACHE`] under glibc, the arm's `expected.json` entry is missing or names
/// another B, or setup made threads its arm does not declare.
pub fn case(
    allocator: Allocator,
    group: &'static str,
    workload: &'static Workload,
    name: &str,
) -> Case {
    if allocator == Allocator::Glibc {
        let tunables = std::env::var("GLIBC_TUNABLES").unwrap_or_default();
        assert!(
            tunables.contains(TCACHE),
            "GLIBC_TUNABLES lacks {TCACHE}: {tunables:?}"
        );
    }
    let Some(arm) = workload.arms.iter().find(|arm| arm.name == name) else {
        panic!("{} has no arm {name}", workload.name);
    };
    let expected = expected(workload.expected, arm);
    let mut built = (arm.setup)();
    // perf direct mode counts one cold call, so lazy statics and first-call work warm here.
    black_box(built.iteration.step());
    let threads = threads();
    let mut declared: Vec<String> = arm.threads.iter().map(ToString::to_string).collect();
    declared.sort();
    assert_eq!(
        threads, declared,
        "{}/{name}: setup made threads {threads:?}, the arm declares {declared:?}",
        workload.name
    );
    mark(MARK_ENABLE);
    Case {
        group,
        workload,
        arm,
        allocator,
        built,
        expected,
        threads,
    }
}

/// Write `text` to /dev/null, so `strace -e trace=write` shows where the
/// counted window opens and closes. A thread made between the two marks is
/// work the count includes.
fn mark(text: &[u8]) {
    if let Ok(mut null) = std::fs::OpenOptions::new().write(true).open("/dev/null") {
        let _ = null.write_all(text);
    }
}

/// Step `case` N times and hand it back with the total, so nothing is
/// optimised away and its setup data is freed after the count stops.
pub fn run(mut case: Case) -> Ran {
    let mut total = Done::default();
    for _ in 0..case.workload.n {
        let done = black_box(case.built.iteration.step());
        total.records = total.records.wrapping_add(done.records);
        total.bytes = total.bytes.wrapping_add(done.bytes);
    }
    Ran { case, total }
}

/// The teardown: check the count, the bytes, the result digest and the
/// threads, print one `observed` row, and fail the run on any failed check.
///
/// # Panics
///
/// On any failed check, so a different result is never read as a win.
pub fn finish(ran: Ran) {
    mark(MARK_DISABLE);
    teardown_work();
    let Ran { case, total } = ran;
    let Case {
        group,
        workload,
        arm,
        allocator,
        built,
        expected,
        threads: before,
    } = case;
    let n = workload.n as u64;
    let want = Done {
        records: arm.batch * n,
        bytes: expected.bytes * n,
    };
    let sunk = built.iteration.sink_digest();
    let last = built.iteration.last();
    let got = sunk.unwrap_or_else(|| fingerprint(&last));
    let after = threads();

    let mut failures = Vec::new();
    if after != before {
        failures.push(format!(
            "threads {after:?} at teardown, {before:?} at setup"
        ));
    }
    if total.records != want.records {
        failures.push(format!(
            "count {} is not N x B = {}",
            total.records, want.records
        ));
    }
    if total.bytes != want.bytes {
        failures.push(format!(
            "bytes {} where {} were expected",
            total.bytes, want.bytes
        ));
    }
    if got != expected.digest {
        let from = if sunk.is_some() { "sink" } else { "last step" };
        failures.push(format!(
            "{from} digest {got:016x} where {:016x} was expected",
            expected.digest
        ));
    }
    let mut row = row("observed", group, workload, arm);
    row.insert(
        "fingerprint".into(),
        format!("{:016x}", built.fingerprint).into(),
    );
    row.insert("count".into(), total.records.into());
    row.insert("bytes".into(), total.bytes.into());
    row.insert("digest".into(), format!("{got:016x}").into());
    row.insert(
        "expected_digest".into(),
        format!("{:016x}", expected.digest).into(),
    );
    row.insert("allocator".into(), allocator.name().into());
    row.insert("threads".into(), json!(before));
    row.insert("ok".into(), failures.is_empty().into());
    println!("{ROW_PREFIX}{}", Value::Object(row));
    assert!(
        failures.is_empty(),
        "{}/{}: {}",
        workload.name,
        arm.name,
        failures.join("; ")
    );
}

/// Teardown's own known work, run when [`TEARDOWN_WORK_ENV`] names a count.
fn teardown_work() {
    let Some(rounds) = std::env::var(TEARDOWN_WORK_ENV)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
    else {
        return;
    };
    let mut sum = 0_u64;
    for i in 0..rounds {
        sum = black_box(sum.wrapping_add(i));
    }
    eprintln!("teardown ran {rounds} rounds of known work ({sum})");
}

/// The entry `arm` has in the `expected.json` at `relative` under the corpus root.
///
/// # Panics
///
/// When the file or the arm's entry is missing, or the entry is malformed or
/// names another B than the arm.
fn expected(relative: &str, arm: &Arm) -> Expected {
    let document: Value = match serde_json::from_slice(&read(relative)) {
        Ok(document) => document,
        Err(e) => panic!("{relative}: {e}"),
    };
    let Some(entry) = document.get(arm.name) else {
        panic!("{relative} has no entry for {}", arm.name);
    };
    let number = |key: &str| entry.get(key).and_then(Value::as_u64);
    let digest = entry
        .get("digest")
        .and_then(Value::as_str)
        .and_then(|hex| u64::from_str_radix(hex, 16).ok());
    let (Some(records), Some(bytes), Some(digest)) = (number("records"), number("bytes"), digest)
    else {
        panic!("{relative}: the entry for {} is malformed", arm.name);
    };
    assert_eq!(
        records, arm.batch,
        "{relative}: {} expects {records} records a step, the arm's B is {}",
        arm.name, arm.batch
    );
    Expected { bytes, digest }
}

/// FNV-1a 64's offset basis, the state of an empty digest.
pub const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// `state` after FNV-1a 64 folds in `bytes`.
#[inline]
pub fn fold(mut state: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        state = (state ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    state
}

/// `state` after `record` folds in as its length (8 bytes, little endian) then its bytes.
#[inline]
pub fn fold_record(state: u64, record: &[u8]) -> u64 {
    fold(fold(state, &(record.len() as u64).to_le_bytes()), record)
}

/// A digest of `records` in order, each as its length then its bytes. It is
/// both the fingerprint of a selection and the digest an arm's output is
/// checked against.
pub fn fingerprint<T: AsRef<[u8]>>(records: &[T]) -> u64 {
    records.iter().fold(FNV_OFFSET, |state, record| {
        fold_record(state, record.as_ref())
    })
}

/// The names of this process's threads besides main, sorted.
fn threads() -> Vec<String> {
    let main = std::process::id().to_string();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return vec!["<no /proc/self/task>".to_string()];
    };
    let mut names: Vec<String> = tasks
        .filter_map(Result::ok)
        .filter(|task| task.file_name().to_string_lossy() != main)
        .map(|task| {
            std::fs::read_to_string(task.path().join("comm"))
                .map(|comm| comm.trim_end().to_string())
                .unwrap_or_default()
        })
        .collect();
    names.sort();
    names
}

/// Where the fixtures live: [`CORPUS_ENV`] when the run sets it, else the
/// `fixtures` bundle beside the executable, else `benches/instr/fixtures` under
/// the working directory, never the manifest directory.
///
/// # Panics
///
/// When none of the three exists, so a run never counts without its fixtures.
pub fn corpus_root() -> PathBuf {
    if let Some(root) = std::env::var_os(CORPUS_ENV) {
        return PathBuf::from(root);
    }
    let beside = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join("fixtures")))
        .filter(|dir| dir.is_dir());
    if let Some(dir) = beside {
        return dir;
    }
    let local = PathBuf::from("benches/instr/fixtures");
    if local.is_dir() {
        return local;
    }
    panic!("no fixtures: set {CORPUS_ENV}, or run from the package root");
}

/// The fixture at `relative` under [`corpus_root`].
///
/// # Panics
///
/// When it can't be read.
pub fn read(relative: &str) -> Vec<u8> {
    let path = corpus_root().join(relative);
    match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) => panic!("fixture {}: {e}", path.display()),
    }
}

/// The non-empty lines of `bytes`, each without its LF.
pub fn lines(bytes: &[u8]) -> Vec<Vec<u8>> {
    bytes
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect()
}

/// `count` records taken from `records` in order, cycling.
pub fn cycle(records: &[Vec<u8>], count: u64) -> Vec<Vec<u8>> {
    records
        .iter()
        .cycle()
        .take(usize::try_from(count).unwrap_or(usize::MAX))
        .cloned()
        .collect()
}
