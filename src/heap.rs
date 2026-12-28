// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Memory the allocator keeps after a free.

/// Give the pages freed values left behind back to the kernel, which charges
/// them to the pod until then.
///
/// jemalloc gives them back over seconds, and records parsed meanwhile on
/// another thread take new pages beside them.
pub(crate) fn give_back_freed_pages() {
    #[cfg(feature = "jemalloc")]
    if let Err(code) = purge() {
        tracing::debug!(code, "jemalloc kept its freed pages");
    }
}

/// Purge every jemalloc arena, or return the error it answered.
#[cfg(feature = "jemalloc")]
#[allow(
    unsafe_code,
    reason = "tikv-jemalloc-ctl has no call for a control that takes no value"
)]
fn purge() -> Result<(), i32> {
    use std::ptr::null_mut;

    /// The purge control of `MALLCTL_ARENAS_ALL`, every arena.
    const PURGE_ALL: &std::ffi::CStr = c"arena.4096.purge";
    // SAFETY: the name is NUL-terminated and lives for the program, and the
    // control reads and writes no value, so the other pointers are null.
    let code = unsafe {
        tikv_jemalloc_sys::mallctl(PURGE_ALL.as_ptr(), null_mut(), null_mut(), null_mut(), 0)
    };
    if code == 0 { Ok(()) } else { Err(code) }
}

#[cfg(all(test, feature = "jemalloc"))]
mod tests {
    #[test]
    fn jemalloc_takes_the_purge() {
        assert_eq!(super::purge(), Ok(()));
    }
}
