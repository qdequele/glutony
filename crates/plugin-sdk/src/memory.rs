//! A memory budget shared by every step a worker runs at once.
//!
//! Per-step limits ([`crate::limits::DecodeLimits`]) bound one step, but a worker runs
//! many steps in one process: a few that are each within their limit can still add up to
//! more memory than the process has, and the kernel then kills all of them.
//! [`MemoryPool`] is the process-wide tally. The worker gives each step a
//! [`MemoryLease`] ([`crate::ActivityContext::memory`]); whatever loads or builds
//! something large grows the lease first, and waits while the pool is full. The bytes
//! are given back when the last clone of the lease is dropped.
//!
//! The numbers are estimates, not allocator truth: size the pool below the process limit.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use crate::PluginError;

/// How long a step waits for room before it fails as retryable. Long enough for a
/// neighbour to finish, short enough that steps waiting on each other all let go.
pub const DEFAULT_WAIT: Duration = Duration::from_secs(60);

/// How often a waiter looks at its cancellation flag.
const POLL: Duration = Duration::from_millis(250);

#[derive(Debug)]
struct Shared {
    capacity: u64,
    wait: Duration,
    used: Mutex<u64>,
    freed_blocking: Condvar,
    freed_async: Notify,
}

impl Shared {
    fn used(&self) -> MutexGuard<'_, u64> {
        // The guarded value is a plain counter, valid even after a panic elsewhere.
        self.used.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The memory all steps of a worker may hold together. Cheap to clone.
#[derive(Debug, Clone)]
pub struct MemoryPool {
    shared: Arc<Shared>,
}

impl MemoryPool {
    /// A pool of `capacity` bytes whose waiters give up after [`DEFAULT_WAIT`].
    pub fn new(capacity: u64) -> Self {
        Self::with_wait(capacity, DEFAULT_WAIT)
    }

    /// A pool whose waiters give up after `wait`.
    pub fn with_wait(capacity: u64, wait: Duration) -> Self {
        Self {
            shared: Arc::new(Shared {
                capacity,
                wait,
                used: Mutex::new(0),
                freed_blocking: Condvar::new(),
                freed_async: Notify::new(),
            }),
        }
    }

    /// Size of the pool, in bytes.
    pub fn capacity(&self) -> u64 {
        self.shared.capacity
    }

    /// Bytes currently leased.
    pub fn used(&self) -> u64 {
        *self.shared.used()
    }

    /// An empty lease on this pool. Waits stop early once `cancelled` is set.
    pub fn lease(&self, cancelled: Arc<AtomicBool>) -> MemoryLease {
        MemoryLease {
            inner: Some(Arc::new(Lease {
                shared: self.shared.clone(),
                held: Mutex::new(0),
                cancelled,
            })),
        }
    }
}

#[derive(Debug)]
struct Lease {
    shared: Arc<Shared>,
    held: Mutex<u64>,
    cancelled: Arc<AtomicBool>,
}

impl Lease {
    fn held(&self) -> MutexGuard<'_, u64> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take `bytes` if they fit. A step that is alone in the pool always gets them: its
    /// own limits bound it, and waiting for nobody would never end.
    ///
    /// Locks `used`, then `held`; every other path does the same.
    fn take(&self, used: &mut u64, bytes: u64) -> bool {
        let mut held = self.held();
        let fits = used.saturating_add(bytes) <= self.shared.capacity;
        if !fits && *used != *held {
            return false;
        }
        *used = used.saturating_add(bytes);
        *held = held.saturating_add(bytes);
        true
    }

    fn check_cancelled(&self) -> Result<(), PluginError> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(PluginError::Cancelled);
        }
        Ok(())
    }

    fn busy(&self) -> PluginError {
        PluginError::Retryable(format!(
            "the worker's step memory ({} MiB, WORKER_MEMORY_BUDGET_MB) stayed full for {} s; \
             the step will be retried",
            self.shared.capacity / (1024 * 1024),
            self.shared.wait.as_secs()
        ))
    }

    fn give_back(&self, bytes: u64) {
        {
            let mut used = self.shared.used();
            let mut held = self.held();
            let bytes = bytes.min(*held);
            *held -= bytes;
            *used = used.saturating_sub(bytes);
        }
        self.shared.freed_blocking.notify_all();
        self.shared.freed_async.notify_waiters();
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.give_back(u64::MAX);
    }
}

/// What one step holds of the worker's [`MemoryPool`]. Clones share the same lease.
#[derive(Debug, Clone, Default)]
pub struct MemoryLease {
    /// `None` outside a worker (tests, WASM guests): nothing is counted.
    inner: Option<Arc<Lease>>,
}

impl MemoryLease {
    /// A lease that counts nothing and never waits.
    pub fn unlimited() -> Self {
        Self::default()
    }

    /// Bytes this lease holds.
    pub fn held(&self) -> u64 {
        self.inner.as_ref().map_or(0, |l| *l.held())
    }

    /// Add `bytes`, waiting for room without blocking the async runtime.
    ///
    /// Fails with [`PluginError::Retryable`] when the pool stays full, and with
    /// [`PluginError::Cancelled`] when the step is cancelled while waiting.
    pub async fn grow(&self, bytes: u64) -> Result<(), PluginError> {
        let Some(lease) = &self.inner else {
            return Ok(());
        };
        let deadline = Instant::now() + lease.shared.wait;
        loop {
            // Registered before the check, so a release in between is not missed.
            let freed = lease.shared.freed_async.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if lease.take(&mut lease.shared.used(), bytes) {
                return Ok(());
            }
            lease.check_cancelled()?;
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(lease.busy());
            }
            let _ = tokio::time::timeout(left.min(POLL), freed).await;
        }
    }

    /// [`MemoryLease::grow`] for synchronous code. Blocks the thread while the pool is
    /// full, so call it only from [`crate::run_blocking`].
    pub fn grow_blocking(&self, bytes: u64) -> Result<(), PluginError> {
        let Some(lease) = &self.inner else {
            return Ok(());
        };
        let deadline = Instant::now() + lease.shared.wait;
        let mut used = lease.shared.used();
        loop {
            if lease.take(&mut used, bytes) {
                return Ok(());
            }
            lease.check_cancelled()?;
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(lease.busy());
            }
            used = lease
                .shared
                .freed_blocking
                .wait_timeout(used, left.min(POLL))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Give back `bytes` (at most what is held) before the step ends.
    pub fn shrink(&self, bytes: u64) {
        if let Some(lease) = &self.inner {
            lease.give_back(bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flag() -> Arc<AtomicBool> {
        Arc::new(AtomicBool::new(false))
    }

    #[test]
    fn a_full_pool_refuses_after_the_wait_and_frees_on_drop() {
        let pool = MemoryPool::with_wait(100, Duration::from_millis(20));
        let a = pool.lease(flag());
        let b = pool.lease(flag());
        a.grow_blocking(80).unwrap();
        b.grow_blocking(20).unwrap();
        let err = b.grow_blocking(1).unwrap_err();
        assert!(matches!(&err, PluginError::Retryable(m) if m.contains("WORKER_MEMORY_BUDGET_MB")));
        assert_eq!(b.held(), 20, "a refused growth is not counted");
        let a2 = a.clone();
        drop(a);
        assert_eq!(pool.used(), 100, "a clone keeps the lease");
        drop(a2);
        assert_eq!(pool.used(), 20);
        b.grow_blocking(80).unwrap();
        b.shrink(1_000);
        assert_eq!((pool.used(), b.held()), (0, 0));
    }

    #[test]
    fn a_step_alone_in_the_pool_is_never_stuck() {
        let pool = MemoryPool::with_wait(10, Duration::from_millis(5));
        let only = pool.lease(flag());
        only.grow_blocking(50).unwrap();
        only.grow_blocking(50).unwrap();
        let other = pool.lease(flag());
        assert!(other.grow_blocking(1).is_err());
        drop(only);
        other.grow_blocking(1).unwrap();
    }

    #[test]
    fn a_blocking_waiter_wakes_when_memory_is_freed() {
        let pool = MemoryPool::with_wait(10, Duration::from_secs(10));
        let a = pool.lease(flag());
        a.grow_blocking(10).unwrap();
        let b = pool.lease(flag());
        let waiter = std::thread::spawn(move || b.grow_blocking(10));
        std::thread::sleep(Duration::from_millis(30));
        drop(a);
        waiter.join().unwrap().unwrap();
    }

    #[test]
    fn an_async_waiter_wakes_and_a_cancelled_one_stops() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let pool = MemoryPool::with_wait(10, Duration::from_secs(10));
            let a = pool.lease(flag());
            a.grow(10).await.unwrap();
            let b = pool.lease(flag());
            let (grown, ()) = tokio::join!(b.grow(10), async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                drop(a);
            });
            grown.unwrap();

            let cancelled = flag();
            let c = pool.lease(cancelled.clone());
            cancelled.store(true, Ordering::Relaxed);
            assert!(matches!(c.grow(1).await, Err(PluginError::Cancelled)));
        });
    }

    #[test]
    fn an_unlimited_lease_counts_nothing() {
        let lease = MemoryLease::unlimited();
        lease.grow_blocking(u64::MAX).unwrap();
        assert_eq!(lease.held(), 0);
    }
}
