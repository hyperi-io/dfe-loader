// Project:   dfe-loader
// File:      fuzz/fuzz_targets/datetime_parse.rs
// Purpose:   Fuzz target for the date-time text parser
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::datetime_parse(data));
