//! What a script really takes of the worker's memory.
//!
//! Rhai caps the size of one string, one array and one map, not how many of them a
//! script keeps: in variables, call frames, temporaries or nested containers. Its only hook is `on_progress`, which sees an operation count. So
//! the heap is measured instead: [`Metered`] counts what each thread allocates, one step
//! runs all its scripts on one thread, and [`Meter::tick`] compares the count with what
//! the document may use after every operation. One operation can add little more than a
//! copy of the document (see [`crate::bounded`]), so the overshoot is small.
//!
//! The same number grows the step's share of the worker's memory
//! ([`meili_ingest_plugin_sdk::MemoryLease`]) as it rises.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use meili_ingest_plugin_sdk::{DecodeLimits, MemoryLease, PluginError};

use crate::NAME;
use crate::cells::Cells;
use crate::clock::Clock;
use crate::depth::Gauge;

const MIB: i64 = 1024 * 1024;

/// Memory one document's script may take next to the document itself. A script that
/// reshapes a document needs a fraction of it: the largest string and array it may build
/// are 512 KiB and 10,000 elements.
pub(crate) const DOCUMENT_HEADROOM: i64 = 64 * MIB;

/// Copies of the document a script may hold on top of [`DOCUMENT_HEADROOM`], the bound
/// one included. Reading a field copies it, and so does assigning `doc` to a variable.
const DOCUMENT_COPIES: i64 = 4;

/// Memory leased ahead of what is measured: one operation's worth.
const LEASE_AHEAD: i64 = MIB;

/// The lease grows by at least this much at a time, so it is not touched per operation.
const LEASE_STEP: i64 = 4 * MIB;

/// Operations between two looks at the clock. One operation can take as long as going
/// through the whole document, a few milliseconds per MB.
const CLOCK_EVERY: u32 = 16;

/// Operations between two looks at how deep the values are, which takes longer. A script
/// adds a few thousand levels in between: a small part of what the stack has room for.
const DEPTH_EVERY: u32 = 16 * CLOCK_EVERY;

thread_local! {
    /// Bytes this thread allocated minus bytes it freed. Negative on a thread that frees
    /// what others allocated, so only differences on one thread mean something.
    static HEAP: Cell<i64> = const { Cell::new(0) };
}

/// The system allocator, counting per thread. Two thread-local additions per call.
struct Metered;

#[global_allocator]
static ALLOCATOR: Metered = Metered;

fn count(bytes: i64) {
    // Fails only while the thread is being torn down, when nobody measures it.
    let _ = HEAP.try_with(|heap| heap.set(heap.get().wrapping_add(bytes)));
}

// SAFETY: every call is forwarded unchanged to `System`; counting touches a
// const-initialised thread-local without a destructor, so it never allocates.
unsafe impl GlobalAlloc for Metered {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            count(layout.size() as i64);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            count(layout.size() as i64);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        count(-(layout.size() as i64));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            count(new_size as i64 - layout.size() as i64);
        }
        new
    }
}

/// Bytes the current thread holds, up to a constant.
pub(crate) fn heap() -> i64 {
    HEAP.with(Cell::get)
}

/// Payload of [`Meter::abort`].
struct Aborted;

/// Why a script was stopped.
#[derive(Debug)]
pub(crate) enum Stop {
    /// Its document took too much: `on_error` decides what happens to it.
    Document(String),
    /// The step cannot go on, whatever `on_error` says.
    Step(PluginError),
}

/// Measures one step. Built and used on the thread that runs its scripts.
#[derive(Debug)]
pub(crate) struct Meter {
    /// When the running script must stop.
    pub(crate) clock: Clock,
    /// The variables its anonymous functions read.
    pub(crate) cells: Cells,
    /// How deep its values are nested, on a thread with the stack for it.
    depth: OnceLock<Gauge>,
    memory: MemoryLease,
    /// Most memory the documents of the step may gain.
    max_growth: i64,
    /// Heap when the step started.
    start: i64,
    /// Heap past which the current document is stopped.
    limit: AtomicI64,
    /// What `limit` allows the document, for the error.
    allowance: AtomicI64,
    /// Bytes past `start` already leased.
    leased: AtomicI64,
    /// Growth kept by finished documents. Leased twice: once serialized, the output of
    /// the step takes as much again.
    kept: AtomicI64,
    /// Operations left before the depth is looked at again.
    unclocked: AtomicU32,
    /// Whether `stop` is set, readable on every operation.
    stopped: AtomicBool,
    stop: Mutex<Option<Stop>>,
}

impl Meter {
    /// Start measuring a step on this thread.
    pub(crate) fn new(clock: Clock, limits: DecodeLimits, memory: MemoryLease) -> Self {
        Self {
            clock,
            cells: Cells::default(),
            depth: OnceLock::new(),
            memory,
            max_growth: i64::try_from(limits.max_decoded_bytes).unwrap_or(i64::MAX),
            start: heap(),
            limit: AtomicI64::new(i64::MAX),
            allowance: AtomicI64::new(i64::MAX),
            leased: AtomicI64::new(0),
            kept: AtomicI64::new(0),
            unclocked: AtomicU32::new(0),
            stopped: AtomicBool::new(false),
            stop: Mutex::new(None),
        }
    }

    /// Stop the scripts whose values are nested too deep for the stack.
    pub(crate) fn watch_depth(&self, gauge: Gauge) {
        self.depth.get_or_init(|| gauge);
    }

    fn stop_slot(&self) -> MutexGuard<'_, Option<Stop>> {
        self.stop.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stop the running script at its next operation. The first reason wins.
    pub(crate) fn stop(&self, why: Stop) {
        self.stop_slot().get_or_insert(why);
        self.stopped.store(true, Ordering::Relaxed);
    }

    /// Leave the running script at once, from inside a native function whose error rhai
    /// would not pass on. [`Meter::guard`] catches it; no panic hook runs.
    pub(crate) fn abort(&self) -> ! {
        std::panic::resume_unwind(Box::new(Aborted))
    }

    /// Run a script, returning `None` if it was left through [`Meter::abort`].
    pub(crate) fn guard<T>(run: impl FnOnce() -> T) -> Option<T> {
        match std::panic::catch_unwind(AssertUnwindSafe(run)) {
            Ok(out) => Some(out),
            Err(payload) if payload.is::<Aborted>() => None,
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    /// Leave the running script if it is out of time, from inside a native function that
    /// takes long.
    pub(crate) fn check_clock(&self) {
        if self.clock.is_over() {
            self.stop(Stop::Document(
                "Script terminated: it ran out of time".into(),
            ));
            self.abort();
        }
    }

    /// Stop the document for taking more than it may.
    pub(crate) fn stop_document(&self) {
        let mib = self.allowance.load(Ordering::Relaxed) / MIB;
        self.stop(Stop::Document(format!(
            "the script uses more than {mib} MiB of memory on this document, the most it may \
             take; keep fewer or smaller values in its variables"
        )));
    }

    /// Why the script was stopped, if it was. Clears it.
    pub(crate) fn take_stop(&self) -> Option<Stop> {
        self.stopped.store(false, Ordering::Relaxed);
        self.stop_slot().take()
    }

    /// Lease room for a document of about `size` bytes, before it is bound.
    pub(crate) fn open_document(&self, size: u64) -> Result<(), PluginError> {
        let size = i64::try_from(size).unwrap_or(i64::MAX);
        let allowance = DOCUMENT_HEADROOM.saturating_add(size.saturating_mul(DOCUMENT_COPIES));
        self.allowance.store(allowance, Ordering::Relaxed);
        if let Some(depth) = self.depth.get() {
            depth.reset();
        }
        self.limit
            .store(heap().saturating_add(allowance), Ordering::Relaxed);
        // The JSON copy it is converted from, the bound values, the converted result.
        self.cover(size.saturating_mul(3)).map(|_| ())
    }

    /// Lease room for a result of about `size` bytes, before it is built. Strings are
    /// shared while the script runs and copied out here, so the heap says nothing of it.
    pub(crate) fn check_result(&self, size: u64) -> Result<(), Stop> {
        let size = i64::try_from(size).unwrap_or(i64::MAX);
        if size > self.allowance.load(Ordering::Relaxed) {
            self.stop_document();
            return Err(self
                .take_stop()
                .unwrap_or_else(|| Stop::Document("the result is too large".into())));
        }
        self.cover(size).map(|_| ()).map_err(Stop::Step)
    }

    /// Most memory the current document may take, in bytes.
    pub(crate) fn allowance(&self) -> u64 {
        self.allowance.load(Ordering::Relaxed).unsigned_abs()
    }

    /// Whether the document may still take `more` bytes.
    pub(crate) fn has_room_for(&self, more: usize) -> bool {
        let more = i64::try_from(more).unwrap_or(i64::MAX);
        let fits = || heap().saturating_add(more) <= self.limit.load(Ordering::Relaxed);
        fits() || {
            self.cells.sweep();
            fits()
        }
    }

    /// Count what the finished document left behind.
    pub(crate) fn close_document(&self) -> Result<(), PluginError> {
        let kept = (heap() - self.start).max(0);
        if kept > self.max_growth {
            return Err(PluginError::InvalidInput(format!(
                "{NAME}: the script makes the documents grow by more than {} MiB, the most this \
                 worker decodes in one step (PARSER_MAX_DECODED_MB); nothing was indexed. Write \
                 less into each document, split the file, or ask the operator to raise the limit",
                self.max_growth / MIB
            )));
        }
        self.kept.store(kept, Ordering::Relaxed);
        self.cover(0).map(|_| ())
    }

    /// Check the memory after an operation, and the time and the stack after a few.
    /// `false` stops the script. The time spent waiting for other steps is not the script's.
    pub(crate) fn tick(&self) -> bool {
        if self.stopped.load(Ordering::Relaxed) {
            return false;
        }
        if !self.has_room_for(0) {
            self.stop_document();
            return false;
        }
        match self.cover(0) {
            Ok(None) => {}
            Ok(Some(waited)) => self.clock.pause(waited),
            Err(e) => {
                self.stop(Stop::Step(e));
                return false;
            }
        }
        let left = self.unclocked.load(Ordering::Relaxed);
        self.unclocked.store(
            left.checked_sub(1).unwrap_or(DEPTH_EVERY - 1),
            Ordering::Relaxed,
        );
        if !left.is_multiple_of(CLOCK_EVERY) {
            return true;
        }
        if left == 0 && self.depth.get().is_some_and(Gauge::is_passed) {
            self.stop(Stop::Document(
                "the script nests arrays or maps inside each other too deep".into(),
            ));
            return false;
        }
        !self.clock.is_over()
    }

    /// Grow the lease to what the step holds plus `more`, if it does not cover that yet.
    /// Returns how long that took.
    fn cover(&self, more: i64) -> Result<Option<Duration>, PluginError> {
        let wanted = || {
            (heap() - self.start)
                .saturating_add(self.kept.load(Ordering::Relaxed))
                .saturating_add(more)
                .saturating_add(LEASE_AHEAD)
        };
        let leased = self.leased.load(Ordering::Relaxed);
        if wanted() <= leased {
            return Ok(None);
        }
        self.cells.sweep();
        let wanted = wanted();
        if wanted <= leased {
            return Ok(None);
        }
        let grow = (wanted - leased).max(LEASE_STEP);
        let since = Instant::now();
        self.memory.grow_blocking(grow.unsigned_abs())?;
        self.leased
            .store(leased.saturating_add(grow), Ordering::Relaxed);
        Ok(Some(since.elapsed()))
    }
}
