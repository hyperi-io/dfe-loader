// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Unit tests
//!
//! These tests don't require external infrastructure (Kafka, ClickHouse).
//! They run pipeline components in isolation over records built in memory.

mod transport;

mod parallel_test;

mod batch_split_equivalence;
