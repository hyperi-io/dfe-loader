// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Autoparse configuration for an external-pipeline topic.
//!
//! A topic with autoparse on runs grippo's format detection over each record
//! and, when a candidate format takes it, loads the fields it holds as JSON in
//! place of the record as sent. A record no candidate takes loads as it would
//! with autoparse off.
//!
//! ```yaml
//! routing:
//!   external_topics:
//!     - topic: fw_land
//!       org_id: acme
//!       source: fw
//!       autoparse:
//!         enabled: true
//!         candidates: [syslog, cef, leef, xml, gelf]
//! ```
//!
//! `autowash` reads as `autoparse` in a config file. A block that sets both
//! fails to load. `routing` is reloaded live, so a change applies to the next
//! batch.

use scalo::grippo::format::Formats;
use scalo::grippo::parse::{ParseConfig, ParsePlan, Resolve};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// The formats tried when `candidates` is unset.
pub const DEFAULT_CANDIDATES: &[&str] = &["syslog", "cef", "leef", "xml", "gelf"];

/// The candidates that read a JSON record. A JSON record skips detection on a
/// topic whose candidates hold none of these.
pub const JSON_FORMATS: &[&str] = &["gelf"];

/// One external topic's `autoparse` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct AutoparseConfig {
    /// Detect each record's format and load the fields it holds. Off by default.
    pub enabled: bool,

    /// The grippo formats tried, in order. Unset takes `[syslog, cef, leef,
    /// xml, gelf]`. `ndjson` is never a default: it would re-write every JSON
    /// record with its nested keys flattened.
    pub candidates: Option<Vec<String>>,
}

impl AutoparseConfig {
    /// The formats this block tries.
    #[must_use]
    pub fn candidates(&self) -> Vec<String> {
        self.candidates
            .clone()
            .unwrap_or_else(|| DEFAULT_CANDIDATES.iter().map(ToString::to_string).collect())
    }

    /// Whether a candidate reads a JSON record.
    #[must_use]
    pub fn reads_json(&self) -> bool {
        match &self.candidates {
            Some(names) => names
                .iter()
                .any(|name| JSON_FORMATS.contains(&name.as_str())),
            None => DEFAULT_CANDIDATES
                .iter()
                .any(|name| JSON_FORMATS.contains(name)),
        }
    }

    /// The plan for this block on `topic`, `None` when it is off. `key` is the
    /// block's config path, for errors.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for an empty `candidates`, a name this build does not
    /// detect, or one grippo can't detect.
    pub fn plan(&self, key: &str, topic: &str) -> Result<Option<ParsePlan>> {
        if !self.enabled {
            return Ok(None);
        }
        if self.candidates.as_ref().is_some_and(Vec::is_empty) {
            return Err(Error::Config(format!(
                "{key}.candidates is empty: list the formats to detect, or leave it unset"
            )));
        }
        let formats = Formats::stock();
        let mut config =
            ParseConfig::from_chain("auto").map_err(|e| Error::Config(format!("{key}: {e}")))?;
        config.name = Some(format!("loader.{topic}"));
        config.candidates = Some(self.candidates());
        ParsePlan::compile(&config, &formats)
            .map(Some)
            .map_err(|e| {
                let known: Vec<String> = formats
                    .candidates()
                    .iter()
                    .map(|p| p.name().to_owned())
                    .collect();
                Error::Config(format!(
                    "{key}.candidates: {e} (this build has: {})",
                    known.join(", ")
                ))
            })
    }
}

/// `message` from a config load, with a line naming both spellings when the
/// load failed on `autoparse` set twice.
pub(crate) fn explain_duplicate(message: String) -> String {
    if message.contains("duplicate field `autoparse`") {
        format!("{message} (`autowash` is `autoparse` spelt for the config file: set one of them)")
    } else {
        message
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(enabled: bool, candidates: Option<&[&str]>) -> AutoparseConfig {
        AutoparseConfig {
            enabled,
            candidates: candidates.map(|names| names.iter().map(ToString::to_string).collect()),
        }
    }

    /// Off builds no plan, the defaults and a named list build one, and every
    /// list that can't detect fails with the key and the formats on offer.
    #[test]
    fn a_block_builds_its_plan_or_names_what_is_wrong() {
        const KEY: &str = "routing.external_topics[0].autoparse";
        // (block, text the error holds, or None for a plan)
        let cases: [(AutoparseConfig, Option<&str>); 7] = [
            (block(true, None), None),
            (block(true, Some(&["cef"])), None),
            (block(true, Some(&["gelf", "syslog"])), None),
            (
                block(true, Some(&[])),
                Some("routing.external_topics[0].autoparse.candidates is empty"),
            ),
            (
                block(true, Some(&["cef", "nope"])),
                Some("routing.external_topics[0].autoparse.candidates: "),
            ),
            (
                block(true, Some(&["kv"])),
                Some("routing.external_topics[0].autoparse.candidates: "),
            ),
            (
                block(true, Some(&["CEF"])),
                Some("routing.external_topics[0].autoparse.candidates: "),
            ),
        ];
        for (config, want) in cases {
            match (config.plan(KEY, "fw_land"), want) {
                (Ok(Some(_)), None) => {}
                (Err(e), Some(text)) => {
                    let message = e.to_string();
                    assert!(message.contains(text), "{config:?}: {message}");
                    if text.ends_with(": ") {
                        assert!(message.contains("this build has: "), "{message}");
                    }
                }
                (got, want) => panic!("{config:?}: got {got:?}, want {want:?}"),
            }
        }
        assert!(
            block(false, Some(&[]))
                .plan(KEY, "fw_land")
                .unwrap()
                .is_none(),
            "off builds nothing and checks nothing"
        );
        assert!(block(true, None).reads_json(), "gelf is a default");
        assert!(block(true, Some(&["syslog", "gelf"])).reads_json());
        assert!(!block(true, Some(&["cef", "syslog"])).reads_json());
    }

    #[test]
    fn a_duplicate_autoparse_error_names_both_spellings() {
        let explained = explain_duplicate("routing: duplicate field `autoparse`".to_string());
        assert!(explained.contains("`autowash`"), "{explained}");
        assert_eq!(explain_duplicate("other".to_string()), "other");
    }
}
