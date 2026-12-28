// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! How much the Kafka consumer fetches at a time.
//!
//! A run fetches [`USUAL_BYTES`]. The run after one that did not stop cleanly
//! fetches what the pod's memory is sure to hold, which is slower on small
//! batches, and so does a run that cannot tell how the last one ended.

use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use scalo::transport::KafkaConfig as TransportKafkaConfig;
use tracing::warn;

use crate::config::Config;
use crate::metrics::names;
use crate::pipeline::orchestrator::value_share;

const FETCH: &str = "fetch.max.bytes";
const MESSAGE: &str = "message.max.bytes";

/// The most bytes one fetch asks for.
const USUAL_BYTES: u32 = 64 * 1024;

/// The least `message.max.bytes` librdkafka takes, and so the least fetch.
const LEAST_BYTES: u64 = 1_000;

/// The memory allowed for each byte of a fetch sized to the pod.
const MEMORY_PER_BYTE: u64 = 32 * 1024;

/// librdkafka's queue of fetched records, in KiB (`queued.max.messages.kbytes`).
///
/// It is read before each fetch, so one fetch can take the queue past it.
const QUEUE_KBYTES: u64 = 16 * 1024;

/// How long librdkafka waits before it tries again to fetch into a full queue
/// (`fetch.queue.backoff.ms`). Its default of 1 s leaves the loader idle.
const QUEUE_BACKOFF_MS: &str = "50";

/// The file a running consumer keeps in `routing.dlq.file_path` and a clean
/// stop removes. It is empty, hidden and outside the directory the dead letters
/// are written to, so nothing reads or counts it as one.
const RUNNING: &str = ".kafka-consumer-running";

/// [`RUNNING`] before the consumer is built.
const STARTING: &str = ".kafka-consumer-starting";

/// What one run of the Kafka consumer fetches, and the marker that tells the
/// next run how it ended.
pub struct Fetch {
    /// `None` when `kafka.librdkafka_overrides` sets the fetch.
    bytes: Option<u32>,
    /// `None` when `routing.dlq.file_path` takes no file.
    marker_dir: Option<PathBuf>,
}

impl Fetch {
    /// The fetch for a memory guard of `limit_bytes`, or `None` where `config`
    /// reads no Kafka.
    ///
    /// Call it once a run: it warns when the run fetches less than usual.
    #[must_use]
    pub fn choose(config: &Config, limit_bytes: u64) -> Option<Self> {
        if config.is_direct() {
            return None;
        }
        let own = config.kafka.librdkafka_overrides.get(FETCH);
        let dir = Path::new(&config.routing.dlq.file_path);
        let last_run_was_clean = last_run_was_clean(dir);
        let reduced = bytes_within(limit_bytes);
        let bytes = match &last_run_was_clean {
            Ok(true) => USUAL_BYTES,
            Ok(false) | Err(_) => reduced,
        };
        match &last_run_was_clean {
            _ if own.is_some() => {}
            Ok(true) => {}
            Ok(false) => warn!(
                fetch_bytes = reduced,
                usual_fetch_bytes = USUAL_BYTES,
                "The last run did not stop cleanly, so Kafka fetches are smaller until one does"
            ),
            Err(e) => warn!(
                fetch_bytes = reduced,
                usual_fetch_bytes = USUAL_BYTES,
                path = %dir.display(),
                error = %e,
                "Nowhere to record how a run ends, so Kafka fetches stay smaller. Set routing.dlq.file_path to a directory the loader can write"
            ),
        }
        let runs = own.map_or(f64::from(bytes), |own| own.trim().parse().unwrap_or(0.0));
        metrics::gauge!(names::KAFKA_FETCH_MAX_BYTES).set(runs);
        Some(Self {
            bytes: own.is_none().then_some(bytes),
            marker_dir: last_run_was_clean.is_ok().then(|| dir.to_path_buf()),
        })
    }

    /// Set the fetch and the queue behind it on `consumer`.
    ///
    /// Only the consumer's config takes these, never the DLQ producer's, whose
    /// `message.max.bytes` is the largest dead letter it sends. A key in
    /// `librdkafka_overrides` wins over each of them.
    pub(super) fn apply(&self, consumer: &mut TransportKafkaConfig) {
        let raw = &mut consumer.sizing.consumer_librdkafka;
        raw.insert(
            "queued.max.messages.kbytes".into(),
            QUEUE_KBYTES.to_string(),
        );
        raw.insert("fetch.queue.backoff.ms".into(), QUEUE_BACKOFF_MS.into());
        if let Some(bytes) = self.bytes {
            // librdkafka refuses a fetch below `message.max.bytes`, which
            // nothing else about a consumer reads as a limit.
            raw.insert(MESSAGE.into(), bytes.to_string());
            consumer.librdkafka_overrides.remove(MESSAGE);
            consumer.sizing.consumer.fetch_max_bytes = i32::try_from(bytes).ok();
        }
    }

    /// Record that the consumer is running.
    pub fn started(&self) {
        let Some(dir) = &self.marker_dir else { return };
        if let Err(e) = fs::rename(dir.join(STARTING), dir.join(RUNNING)) {
            warn!(error = %e, path = %dir.display(), "Could not record that this run started");
        }
    }

    /// Record that the run went through its whole shutdown.
    pub fn stopped_cleanly(&self) {
        let Some(dir) = &self.marker_dir else { return };
        if let Err(e) = fs::remove_file(dir.join(RUNNING)) {
            warn!(error = %e, path = %dir.display(), "Could not record that this run stopped cleanly");
        }
    }
}

/// Whether the last run on `dir` removed its marker. An error means `dir` takes
/// no file, so this run's end can't be recorded either.
fn last_run_was_clean(dir: &Path) -> io::Result<bool> {
    fs::create_dir_all(dir)?;
    let starting = dir.join(STARTING);
    OpenOptions::new()
        .append(true)
        .create(true)
        .open(starting)?;
    Ok(!dir.join(RUNNING).try_exists()?)
}

/// The bytes a fetch may ask for so that it and the queue ahead of it fit the
/// memory guard's share for payloads.
fn bytes_within(limit_bytes: u64) -> u32 {
    let share = value_share(limit_bytes).saturating_sub(QUEUE_KBYTES * 1024);
    let bytes = (share / MEMORY_PER_BYTE).max(LEAST_BYTES);
    u32::try_from(bytes).map_or(USUAL_BYTES, |bytes| bytes.min(USUAL_BYTES))
}

#[cfg(test)]
mod tests {
    use scalo::transport::kafka::producer_client_config;

    use super::*;
    use crate::kafka::TransportAdapter;

    const QUEUE: &str = "queued.max.messages.kbytes";
    const BACKOFF: &str = "fetch.queue.backoff.ms";
    const MIB: u64 = 1 << 20;

    /// How the last run on the directory ended.
    #[derive(Clone, Copy, Debug)]
    enum Last {
        /// There was none.
        First,
        Clean,
        Killed,
        KilledAsItStarted,
        /// A file is where the directory should be.
        NoDirectory,
    }
    use Last::{Clean, First, Killed, KilledAsItStarted, NoDirectory};

    fn config(dir: &Path, overrides: &[(&str, &str)]) -> Config {
        let mut config = Config::default();
        config.routing.dlq.file_path = dir.display().to_string();
        config.kafka.librdkafka_overrides = overrides
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect();
        config
    }

    /// The fetch follows how the last run ended and the pod's memory, an
    /// operator's own key wins, and the DLQ producer sees none of it.
    #[test]
    fn a_fetch_follows_how_the_last_run_ended() {
        const USUAL: [&str; 4] = ["65536", "65536", "16384", "50"];
        const REDUCED: [&str; 4] = ["4130", "4130", "16384", "50"];
        const OWN: [&str; 4] = ["1048576", "", "16384", "50"];
        const OWN_FETCH: &[(&str, &str)] = &[(FETCH, "1048576")];
        // The operator's largest dead letter, not a floor under the fetch.
        const OWN_MESSAGE: &[(&str, &str)] = &[(MESSAGE, "2097152")];
        // How the last run ended, the pod's memory in MiB, the overrides, and
        // the fetch, message, queue and back-off this run has.
        type Case = (
            Last,
            u64,
            &'static [(&'static str, &'static str)],
            [&'static str; 4],
        );
        let cases: [Case; 16] = [
            (First, 512, &[], USUAL),
            (Clean, 512, &[], USUAL),
            (KilledAsItStarted, 512, &[], USUAL),
            (Killed, 512, &[], REDUCED),
            (NoDirectory, 512, &[], REDUCED),
            (Clean, 512, OWN_FETCH, OWN),
            (Killed, 512, OWN_FETCH, OWN),
            (NoDirectory, 512, OWN_FETCH, OWN),
            (Killed, 128, &[], ["1000", "1000", "16384", "50"]),
            (Killed, 1_024, &[], ["8772", "8772", "16384", "50"]),
            (Killed, 4_096, &[], ["36625", "36625", "16384", "50"]),
            (Killed, u64::MAX / MIB, &[], USUAL),
            (Clean, 512, OWN_MESSAGE, USUAL),
            (Killed, 512, OWN_MESSAGE, REDUCED),
            (
                Clean,
                512,
                &[(QUEUE, "65536")],
                ["65536", "65536", "65536", "50"],
            ),
            (
                Killed,
                512,
                &[(BACKOFF, "1000")],
                ["4130", "4130", "16384", "1000"],
            ),
        ];
        for (last, pod, overrides, want) in cases {
            let case = format!("{last:?}, {pod} MiB, {overrides:?}");
            let temp = tempfile::tempdir().expect("directory");
            let dir = temp.path().join("dlq");
            let config = config(&dir, overrides);
            let choose = || Fetch::choose(&config, pod * MIB / 100 * 85).expect("a Kafka config");
            match last {
                First => {}
                Clean => {
                    let run = choose();
                    run.started();
                    run.stopped_cleanly();
                }
                Killed => choose().started(),
                KilledAsItStarted => drop(choose()),
                NoDirectory => fs::write(&dir, "").expect("a file in its place"),
            }

            let plain = TransportAdapter::convert_config(&config.kafka, &config.routing, &[]);
            let mut consumer = plain.clone();
            choose().apply(&mut consumer);
            let mut runs = consumer.sizing.resolved_consumer_map();
            runs.extend(consumer.librdkafka_overrides.clone());
            let runs = [FETCH, MESSAGE, QUEUE, BACKOFF]
                .map(|key| runs.get(key).map_or("", String::as_str));
            assert_eq!(runs, want, "{case}");

            let producer = producer_client_config(&plain, &[]).expect("producer");
            let largest = overrides.iter().find(|(key, _)| *key == MESSAGE);
            assert_eq!(
                producer.get(MESSAGE),
                Some(largest.map_or("16777216", |(_, bytes)| *bytes)),
                "{case}: the largest dead letter"
            );
        }
    }

    /// The smaller fetch lasts until a run stops cleanly, however many don't.
    #[test]
    fn a_clean_stop_ends_the_smaller_fetch() {
        let dir = tempfile::tempdir().expect("directory");
        let config = config(dir.path(), &[]);
        let mut bytes = Vec::new();
        for clean in [false, false, true, true] {
            let run = Fetch::choose(&config, 512 * MIB / 100 * 85).expect("a Kafka config");
            run.started();
            bytes.push(run.bytes);
            if clean {
                run.stopped_cleanly();
            }
        }
        assert_eq!(bytes, [65_536, 4_130, 4_130, 65_536].map(Some));
        assert_eq!(fs::read_dir(dir.path()).expect("listing").count(), 0);
    }

    #[test]
    fn a_loader_that_reads_no_kafka_leaves_no_marker() {
        let dir = tempfile::tempdir().expect("directory");
        let mut config = config(dir.path(), &[]);
        config.transport = "grpc".to_string();
        assert!(Fetch::choose(&config, 512 * MIB).is_none());
        assert_eq!(fs::read_dir(dir.path()).expect("listing").count(), 0);
    }
}
