//! Keeping what glibc's allocator holds close to what the gateway uses.
//!
//! The upload budget counts live memory. glibc gives each thread an arena (up to 8 per
//! core) and memory freed in one is not reused by the others nor given back, so parsing
//! JSON on many threads took over twice what was live.

/// Let glibc make at most two arenas, unless `MALLOC_ARENA_MAX` says otherwise. Call it
/// before any thread starts. Does nothing with another allocator.
pub fn limit_arenas() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if std::env::var_os("MALLOC_ARENA_MAX").is_none() {
        /// `M_ARENA_MAX` of glibc's `<malloc.h>`.
        const M_ARENA_MAX: std::ffi::c_int = -8;
        unsafe extern "C" {
            fn mallopt(param: std::ffi::c_int, value: std::ffi::c_int) -> std::ffi::c_int;
        }
        // SAFETY: glibc's own signature; it takes two integers and only sets a tunable.
        if unsafe { mallopt(M_ARENA_MAX, 2) } == 0 {
            eprintln!("could not limit the allocator's arenas; set MALLOC_ARENA_MAX=2");
        }
    }
}
