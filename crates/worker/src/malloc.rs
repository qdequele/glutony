//! Keeping what glibc's allocator holds close to what the steps use.
//!
//! The step memory budget counts live memory. glibc keeps what a step frees: in the arena
//! of the thread that allocated it, and there below whatever is still in use. A worker
//! within its budget could then hold a large step's memory twice, once freed and once
//! live, and be killed. Other allocators are left alone.

/// Let glibc make at most two arenas, unless `MALLOC_ARENA_MAX` says otherwise: by default
/// it makes up to eight per core, and none reuses what was freed in another. Call it
/// before any thread starts.
pub fn limit_arenas() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if std::env::var_os("MALLOC_ARENA_MAX").is_none() {
        use std::ffi::c_int;
        /// `M_ARENA_MAX` of glibc's `malloc.h`.
        const M_ARENA_MAX: c_int = -8;
        unsafe extern "C" {
            fn mallopt(param: c_int, value: c_int) -> c_int;
        }
        // SAFETY: the signature is glibc's, both arguments are plain integers, and no
        // other thread exists yet. A refusal (0) leaves malloc as it was.
        unsafe { mallopt(M_ARENA_MAX, 2) };
    }
}

/// Give the freed pages of every arena back to the system. Takes time in proportion to
/// what is freed (tens of milliseconds for a gigabyte), so call it from a blocking thread.
pub fn trim() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        unsafe extern "C" {
            fn malloc_trim(pad: usize) -> std::ffi::c_int;
        }
        // SAFETY: the signature is glibc's; it is thread-safe and touches only free memory.
        unsafe { malloc_trim(0) };
    }
}

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
mod tests {
    fn resident() -> usize {
        let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
        statm.split(' ').nth(1).unwrap().parse::<usize>().unwrap() * 4096
    }

    #[test]
    fn what_was_freed_below_a_live_allocation_goes_back_to_the_system() {
        let mut blocks: Vec<Box<[u8; 1000]>> = (0..100_000).map(|_| Box::new([1; 1000])).collect();
        let last = blocks.pop();
        drop(blocks);
        let kept = resident();
        super::trim();
        let after = resident();
        assert!(after + 50_000_000 < kept, "{after} vs {kept}");
        drop(last);
    }
}
