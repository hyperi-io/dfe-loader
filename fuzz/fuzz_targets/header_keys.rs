// Project:   dfe-loader
// File:      fuzz/fuzz_targets/header_keys.rs
// Purpose:   Fuzz target for the repeated header key check
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::header_keys(data));
