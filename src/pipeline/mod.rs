// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Pipeline orchestration with parallel message processing.
//!
//! Architecture:
//! - `processor::MessageProcessor` — pure, parallel-safe computation (rayon)
//! - `coordinator::BatchCoordinator` — sequential state mutation (buffer, DLQ)
//! - [`orchestrator::Orchestrator`] — thin event loop coordinator

pub(crate) mod acks;
pub(crate) mod ahead;
pub(crate) mod autoparse;
pub mod capture;
pub mod coordinator;
pub mod enrichment;
pub(crate) mod leases;
pub mod orchestrator;
pub(crate) mod pending_schema;
pub mod processor;
pub(crate) mod startup;
pub mod types;
pub(crate) mod unsettled;

pub use orchestrator::{Orchestrator, PipelineStats};
