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
//! Steps take memory piece by piece and keep what they have while they wait for more, so
//! first come first served alone would let a few large steps each take a part and wait
//! for each other forever. A growth is therefore granted from one of three places:
//!
//! 1. **The small share.** Up to [`MemoryPool::small_share`] bytes, always, at once. All
//!    small shares together are an eighth of the pool.
//! 2. **The common part.** A quarter of the pool, for what steps hold beyond their small
//!    share, while there is room in it and in the pool.
//! 3. **The large seat.** One step at a time, first come first served, may grow with no
//!    limit but its own. It keeps the seat until it is back to its small share, or until
//!    another step needs the seat and what the holder has fits in the common part.
//!
//! What follows from it:
//!
//! - *Somebody always finishes.* The step in the seat never waits. Whoever waits has a
//!   turn for the seat, and the seat is passed on when its holder ends.
//! - *Small steps never wait*, whatever the others hold.
//! - *The total is bounded.* What the other steps hold never passes three eighths of the
//!   pool, so the most there can be is that plus one step at its own limits, which the
//!   worker must have room for anyway.
//!
//! The numbers are estimates, not allocator truth: size the pool below the process limit.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use crate::PluginError;

/// How long one growth waits for room before it fails as retryable, unless the lease
/// says otherwise ([`MemoryPool::lease_waiting`]).
pub const DEFAULT_WAIT: Duration = Duration::from_secs(60);

/// How often a waiter looks at its cancellation flag.
const POLL: Duration = Duration::from_millis(250);

/// Largest small share, however large the pool.
const MAX_SMALL_SHARE: u64 = 16 * 1024 * 1024;

/// Steps the small shares are sized for ([`MemoryPool::with_concurrency`]).
const DEFAULT_CONCURRENCY: u64 = 20;

/// The step that may grow with no limit but its own.
#[derive(Debug)]
struct Seat {
    lease: u64,
    held: u64,
}

/// A growth that found no room, in the queue for the seat.
#[derive(Debug)]
struct Turn {
    ticket: u64,
    lease: u64,
}

#[derive(Debug, Default)]
struct State {
    /// Bytes leased, by everyone.
    used: u64,
    /// Bytes held beyond the small shares by the leases without the seat.
    common: u64,
    seat: Option<Seat>,
    queue: VecDeque<Turn>,
    /// Next lease id or ticket.
    next_id: u64,
}

impl State {
    fn next_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }
}

#[derive(Debug)]
struct Shared {
    capacity: u64,
    small_share: u64,
    wait: Duration,
    state: Mutex<State>,
    freed_blocking: Condvar,
    freed_async: Notify,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        // Nothing panics while holding it, and the state is whole at every step.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Size of the common part.
    fn common_size(&self) -> u64 {
        self.capacity / 4
    }

    /// What a lease holding `held` has beyond its small share.
    fn beyond_share(&self, held: u64) -> u64 {
        held.saturating_sub(self.small_share)
    }

    fn wake_waiters(&self) {
        self.freed_blocking.notify_all();
        self.freed_async.notify_waiters();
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
        Self::build(capacity, wait, DEFAULT_CONCURRENCY)
    }

    /// An empty pool like this one, for a worker that runs up to `steps` steps at once:
    /// it sets the small share. Call it before the pool is used.
    pub fn with_concurrency(self, steps: usize) -> Self {
        Self::build(self.shared.capacity, self.shared.wait, steps as u64)
    }

    fn build(capacity: u64, wait: Duration, steps: u64) -> Self {
        let small_share = capacity / 8 / steps.max(1);
        Self {
            shared: Arc::new(Shared {
                capacity,
                small_share: small_share.min(MAX_SMALL_SHARE),
                wait,
                state: Mutex::default(),
                freed_blocking: Condvar::new(),
                freed_async: Notify::new(),
            }),
        }
    }

    /// Size of the pool, in bytes.
    pub fn capacity(&self) -> u64 {
        self.shared.capacity
    }

    /// What every lease may hold without ever waiting, in bytes.
    pub fn small_share(&self) -> u64 {
        self.shared.small_share
    }

    /// Bytes currently leased.
    pub fn used(&self) -> u64 {
        self.shared.state().used
    }

    /// An empty lease on this pool. Waits stop early once `cancelled` is set.
    pub fn lease(&self, cancelled: Arc<AtomicBool>) -> MemoryLease {
        self.lease_waiting(cancelled, self.shared.wait)
    }

    /// [`MemoryPool::lease`] whose growths wait up to `wait` each.
    pub fn lease_waiting(&self, cancelled: Arc<AtomicBool>, wait: Duration) -> MemoryLease {
        let id = self.shared.state().next_id();
        MemoryLease {
            inner: Some(Arc::new(Lease {
                id,
                shared: self.shared.clone(),
                held: Mutex::new(0),
                peak: AtomicU64::new(0),
                cancelled,
                wait,
                refused: AtomicBool::new(false),
            })),
        }
    }
}

#[derive(Debug)]
struct Lease {
    id: u64,
    shared: Arc<Shared>,
    held: Mutex<u64>,
    /// The most it held at once.
    peak: AtomicU64,
    cancelled: Arc<AtomicBool>,
    wait: Duration,
    /// A growth gave up waiting.
    refused: AtomicBool,
}

impl Lease {
    fn held(&self) -> MutexGuard<'_, u64> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take `bytes` if they can be granted now (see the [module docs](self)).
    ///
    /// Locks `state`, then `held`; every other path does the same.
    fn take(&self, state: &mut State, bytes: u64) -> bool {
        let shared = &self.shared;
        let mut held = self.held();
        let after = held.saturating_add(bytes);
        let used = state.used.saturating_add(bytes);
        let seated = state.seat.as_ref().is_some_and(|s| s.lease == self.id);
        if !seated {
            let had = shared.beyond_share(*held);
            let common = state.common - had + shared.beyond_share(after);
            let in_common = common <= shared.common_size() && used <= shared.capacity;
            if after <= shared.small_share || in_common || bytes == 0 {
                state.common = common;
            } else if self.take_seat(state, had) {
                state.seat = Some(Seat {
                    lease: self.id,
                    held: *held,
                });
            } else {
                return false;
            }
        }
        if let Some(seat) = state.seat.as_mut().filter(|s| s.lease == self.id) {
            seat.held = after;
        }
        state.used = used;
        *held = after;
        self.peak.fetch_max(after, Ordering::Relaxed);
        true
    }

    /// Free the seat for this lease, which leaves the common part with the `had` bytes it
    /// has there. Refused while another lease is ahead, or while the seat's holder has
    /// more than fits in the common part.
    fn take_seat(&self, state: &mut State, had: u64) -> bool {
        if state.queue.front().is_some_and(|t| t.lease != self.id) {
            return false;
        }
        let holder = state.seat.as_ref().map_or(0, |s| s.held);
        let common = state.common - had + self.shared.beyond_share(holder);
        if common > self.shared.common_size() {
            return false;
        }
        state.common = common;
        true
    }

    fn check_cancelled(&self) -> Result<(), PluginError> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(PluginError::Cancelled);
        }
        Ok(())
    }

    /// How much longer a growth that found no room may wait.
    fn time_left(&self, deadline: Instant) -> Result<Duration, PluginError> {
        self.check_cancelled()?;
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            self.refused.store(true, Ordering::Relaxed);
            return Err(PluginError::Retryable(format!(
                "the worker's step memory ({} MiB, WORKER_MEMORY_BUDGET_MB) stayed full for \
                 {} s; the step will be retried",
                self.shared.capacity / (1024 * 1024),
                self.wait.as_secs()
            )));
        }
        Ok(left.min(POLL))
    }

    fn give_back(&self, bytes: u64) {
        {
            let mut state = self.shared.state();
            let mut held = self.held();
            let before = *held;
            *held = before.saturating_sub(bytes);
            state.used -= before - *held;
            match state.seat.as_mut().filter(|s| s.lease == self.id) {
                Some(seat) => {
                    seat.held = *held;
                    if *held <= self.shared.small_share {
                        state.seat = None;
                    }
                }
                None => {
                    state.common -=
                        self.shared.beyond_share(before) - self.shared.beyond_share(*held);
                }
            }
        }
        self.shared.wake_waiters();
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.give_back(u64::MAX);
    }
}

/// A place in the queue for the seat, left when dropped: granted, given up, cancelled,
/// or its future dropped.
struct Waiting<'a> {
    lease: &'a Lease,
    ticket: u64,
}

impl<'a> Waiting<'a> {
    fn join(lease: &'a Lease, state: &mut State) -> Self {
        let ticket = state.next_id();
        state.queue.push_back(Turn {
            ticket,
            lease: lease.id,
        });
        Self { lease, ticket }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let shared = &self.lease.shared;
        shared.state().queue.retain(|t| t.ticket != self.ticket);
        // The next in line may be able to go.
        shared.wake_waiters();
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

    /// The most bytes this lease held at once.
    pub fn peak(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |l| l.peak.load(Ordering::Relaxed))
    }

    /// Whether a growth of this lease gave up because the pool stayed full.
    pub fn was_refused(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|l| l.refused.load(Ordering::Relaxed))
    }

    /// Add `bytes`, waiting for room without blocking the async runtime.
    ///
    /// Fails with [`PluginError::Retryable`] when the pool stays full, and with
    /// [`PluginError::Cancelled`] when the step is cancelled while waiting.
    pub async fn grow(&self, bytes: u64) -> Result<(), PluginError> {
        let Some(lease) = &self.inner else {
            return Ok(());
        };
        let deadline = Instant::now() + lease.wait;
        let mut waiting = None;
        loop {
            // Registered before the check, so a release in between is not missed.
            let freed = lease.shared.freed_async.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            {
                let mut state = lease.shared.state();
                if lease.take(&mut state, bytes) {
                    return Ok(());
                }
                waiting.get_or_insert_with(|| Waiting::join(lease, &mut state));
            }
            let left = lease.time_left(deadline)?;
            let _ = tokio::time::timeout(left, freed).await;
        }
    }

    /// [`MemoryLease::grow`] for synchronous code. Blocks the thread while the pool is
    /// full, so call it only from [`crate::run_blocking`].
    pub fn grow_blocking(&self, bytes: u64) -> Result<(), PluginError> {
        let Some(lease) = &self.inner else {
            return Ok(());
        };
        let deadline = Instant::now() + lease.wait;
        // Declared before the guard, which must be let go first: leaving the queue locks.
        let mut waiting = None;
        let mut state = lease.shared.state();
        loop {
            if lease.take(&mut state, bytes) {
                return Ok(());
            }
            waiting.get_or_insert_with(|| Waiting::join(lease, &mut state));
            let left = lease.time_left(deadline)?;
            state = lease
                .shared
                .freed_blocking
                .wait_timeout(state, left)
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
        assert_eq!(b.peak(), 100, "what was given back still counts");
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

    const MIB: u64 = 1024 * 1024;

    /// The state of an idle pool.
    fn assert_empty(pool: &MemoryPool) {
        let state = pool.shared.state();
        assert_eq!((state.used, state.common), (0, 0));
        assert!(state.seat.is_none() && state.queue.is_empty(), "{state:?}");
    }

    /// `n` steps started together, each growing to `need` a MiB at a time and holding
    /// all of it, like a decode. Returns the most the pool ever held.
    fn run_together(pool: &MemoryPool, n: usize, need: u64) -> u64 {
        let start = std::sync::Barrier::new(n);
        std::thread::scope(|s| {
            let steps: Vec<_> = (0..n)
                .map(|_| {
                    s.spawn(|| {
                        let lease = pool.lease(flag());
                        start.wait();
                        let mut most = 0;
                        for _ in 0..need / MIB {
                            lease.grow_blocking(MIB).expect("every step finishes");
                            most = most.max(pool.used());
                            std::thread::sleep(Duration::from_micros(50));
                        }
                        most
                    })
                })
                .collect();
            steps.into_iter().map(|t| t.join().unwrap()).max().unwrap()
        })
    }

    #[test]
    fn equal_large_steps_started_together_all_finish() {
        // Shares of the pool measured for 2 x 60 MiB, 5 x 25 MiB and 3 x 40 MiB CSVs.
        for (n, percent) in [(2, 88), (5, 37), (3, 60), (8, 150)] {
            let pool = MemoryPool::with_wait(64 * MIB, Duration::from_secs(30));
            let need = 64 * MIB * percent / 100;
            let most = run_together(&pool, n, need);
            let bound = 64 * MIB * 3 / 8 + need;
            assert!(most <= bound, "{n} x {percent} %: {most} over {bound}");
            assert_empty(&pool);
        }
    }

    #[test]
    fn a_small_step_never_waits() {
        let pool = MemoryPool::with_wait(64 * MIB, Duration::ZERO).with_concurrency(4);
        assert_eq!(pool.small_share(), 2 * MIB);
        let large = pool.lease(flag());
        large.grow_blocking(100 * MIB).unwrap();
        let small: Vec<_> = (0..4).map(|_| pool.lease(flag())).collect();
        for lease in &small {
            lease.grow_blocking(MIB).unwrap();
            lease.grow_blocking(MIB).unwrap();
            assert!(lease.grow_blocking(1).is_err(), "past the small share");
            assert!(lease.was_refused());
        }
        assert!(!large.was_refused());
        drop((large, small));
        assert_empty(&pool);
    }

    #[test]
    fn the_small_share_follows_the_concurrency_and_is_capped() {
        let share = |mib: u64, steps| {
            MemoryPool::new(mib * MIB)
                .with_concurrency(steps)
                .small_share()
        };
        assert_eq!(share(1024, 8), 16 * MIB);
        assert_eq!(share(1024, 64), 2 * MIB);
        assert_eq!(share(1024, 0), 16 * MIB, "no division by zero");
        assert_eq!(share(64 * 1024, 8), 16 * MIB);
    }

    #[test]
    fn a_long_step_that_fits_the_common_part_does_not_keep_the_seat() {
        let pool = MemoryPool::with_wait(64 * MIB, Duration::ZERO);
        let short = pool.lease(flag());
        short.grow_blocking(12 * MIB).unwrap();
        // No room left for it in the common part: it takes the seat.
        let long = pool.lease(flag());
        long.grow_blocking(10 * MIB).unwrap();
        let large = pool.lease(flag());
        assert!(large.grow_blocking(40 * MIB).is_err());
        drop(short);
        large.grow_blocking(40 * MIB).unwrap();
        // The long step still grows within the common part, and not past it.
        long.grow_blocking(5 * MIB).unwrap();
        assert!(long.grow_blocking(10 * MIB).is_err());
        drop(large);
        long.grow_blocking(10 * MIB).unwrap();
        drop(long);
        assert_empty(&pool);
    }

    #[test]
    fn the_seat_is_handed_out_first_come_first_served() {
        let pool = MemoryPool::with_wait(64 * MIB, Duration::from_secs(30));
        let holder = pool.lease(flag());
        holder.grow_blocking(60 * MIB).unwrap();
        let order = Mutex::new(Vec::new());
        std::thread::scope(|s| {
            for i in 0..4 {
                let (pool, order) = (&pool, &order);
                s.spawn(move || {
                    let lease = pool.lease(flag());
                    lease.grow_blocking(60 * MIB).unwrap();
                    order.lock().unwrap().push(i);
                });
                while pool.shared.state().queue.len() <= i {
                    std::thread::yield_now();
                }
            }
            drop(holder);
        });
        assert_eq!(*order.lock().unwrap(), [0, 1, 2, 3]);
        assert_empty(&pool);
    }

    #[test]
    fn clones_on_several_threads_share_the_seat() {
        let pool = MemoryPool::with_wait(64 * MIB, Duration::from_secs(30));
        let holder = pool.lease(flag());
        holder.grow_blocking(60 * MIB).unwrap();
        let lease = pool.lease(flag());
        std::thread::scope(|s| {
            for _ in 0..4 {
                let clone = lease.clone();
                s.spawn(move || {
                    for _ in 0..30 {
                        clone.grow_blocking(MIB).unwrap();
                    }
                    clone.shrink(10 * MIB);
                });
            }
            std::thread::sleep(Duration::from_millis(20));
            drop(holder);
        });
        assert_eq!((lease.held(), pool.used()), (80 * MIB, 80 * MIB));
        drop(lease);
        assert_empty(&pool);
    }

    #[tokio::test]
    async fn a_waiter_that_goes_away_leaves_the_queue() {
        let pool = MemoryPool::with_wait(64 * MIB, Duration::from_secs(30));
        let holder = pool.lease(flag());
        holder.grow(60 * MIB).await.unwrap();
        // One whose future is dropped, one cancelled while it waits.
        let gone = pool.lease(flag());
        let wait = tokio::time::timeout(Duration::from_millis(20), gone.grow(60 * MIB));
        assert!(wait.await.is_err());
        let cancelled = flag();
        let stopped = pool.lease(cancelled.clone());
        let blocked = std::thread::spawn(move || stopped.grow_blocking(60 * MIB));
        while pool.shared.state().queue.is_empty() {
            tokio::task::yield_now().await;
        }
        let next = pool.lease(flag());
        let (grown, ()) = tokio::join!(next.grow(60 * MIB), async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cancelled.store(true, Ordering::Relaxed);
            drop(holder);
        });
        grown.unwrap();
        // It was first in line, so it may have had the seat before it saw the flag.
        let _ = blocked.join().unwrap();
        drop((next, gone));
        assert_empty(&pool);
    }

    #[test]
    fn any_mix_of_growths_and_releases_keeps_the_tally_and_ends() {
        let pool = MemoryPool::with_wait(1000, Duration::from_secs(30));
        std::thread::scope(|s| {
            for seed in 1..=8u64 {
                let pool = &pool;
                s.spawn(move || {
                    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
                    let mut next = move |n: u64| {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        x % n
                    };
                    for _ in 0..200 {
                        let lease = pool.lease(flag());
                        for _ in 0..next(10) {
                            lease.grow_blocking(next(300)).unwrap();
                            lease.shrink(next(200));
                        }
                    }
                });
            }
        });
        assert_empty(&pool);
    }
}
