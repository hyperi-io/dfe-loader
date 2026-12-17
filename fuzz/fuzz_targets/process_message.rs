// Project:   dfe-loader
// File:      fuzz/fuzz_targets/process_message.rs
// Purpose:   Fuzz target for the per-message processor
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::process_message(data));
