//! A memory budget shared by every step a worker runs at once.
//!
//! Per-step limits ([`crate::limits::DecodeLimits`]) bound one step, but a worker runs
//! many steps in one process: a few that are each within their limit can still add up to
//! more memory than the process has, and the kernel then kills all of them.
//! [`MemoryPool`] is the process-wide tally. The worker gives each step a
//! [`MemoryLease`] ([`crate::ActivityContext::memory`]); whatever loads or builds
//! something large grows the lease first. The bytes are given back when the last clone of
//! the lease is dropped.
//!
//! # A step that finds no room gives up everything
//!
//! Steps take memory piece by piece. If they kept what they have while they wait for
//! more, a few of them would wait for each other forever, and one waiting for a step that
//! lasts an hour would keep its part from everyone for an hour. So a refused growth fails
//! the step ([`MemoryLease::was_refused`]): the worker drops all it holds, gives its slot
//! back and runs it again later. Only the first in line waits in place, for a moment
//! ([`MemoryPool::lease_waiting`]): of two steps that grow into each other, one then goes
//! on when the other gives up, instead of both starting over.
//!
//! # Who gets what
//!
//! By what a step holds:
//!
//! - **Small**, up to [`MemoryPool::small_share`]: granted at once, always. All small
//!   shares together are an eighth of the pool.
//! - **Medium**, up to an eighth of the pool: a quarter of the pool is kept for them, so
//!   that large steps, however long they last, never stop them. They also use what the
//!   large ones leave.
//! - **Large**: together, up to the size of the pool. A step that is the only large one
//!   has no limit but its own.
//!
//! What all of them hold together stays under a ceiling of five thirds of the pool, the
//! small shares included. The pool is meant to be half of what the process may use, so the
//! ceiling is five sixths of that: 1.7 GiB for a pool of 1 GiB in a process of 2 GiB. It
//! only matters next to a lone large step that outgrows the pool: the medium ones then
//! wait for what it leaves under the ceiling. One that needs more than the ceiling runs
//! next to small steps only.
//!
//! # Turns
//!
//! A refused step gets a place in line, kept while it is away
//! ([`MemoryPool::lease_with_turn`]). A stream of later steps could take every bit of
//! memory as it is freed, so the first in line gets a turn: for that time, a step may only
//! start if it leaves the first what it needs. That must not keep a worker with free
//! memory idle:
//!
//! - Memory held for longer than a turn is taken to be held for good. A step that would not
//!   fit next to it gets no turn: keeping the others out would not help it.
//! - A turn is short. After one in vain, nobody gets another for five times as long.
//!
//! Steps of a minute or two that overlap look the same as memory held for good, and could
//! keep a step out for hours. So one that has waited for ten minutes gets a long turn, of up
//! to four, for which only memory held for twice as long when it starts is taken to be held
//! for good.
//! After one in vain, nobody gets another long turn for five times as long.
//!
//! The numbers are estimates, not allocator truth.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use uuid::Uuid;

use crate::PluginError;

/// How long the first in line waits in place for one growth, unless the lease says
/// otherwise ([`MemoryPool::lease_waiting`]).
pub const DEFAULT_WAIT: Duration = Duration::from_secs(60);

/// How often a waiter looks at its cancellation flag.
const POLL: Duration = Duration::from_millis(250);

/// Largest small share, however large the pool.
const MAX_SMALL_SHARE: u64 = 16 * 1024 * 1024;

/// Steps the small shares are sized for ([`MemoryPool::with_concurrency`]).
const DEFAULT_CONCURRENCY: u64 = 20;

/// Longest time the first in line keeps the others out. Most steps end within it.
const TURN: Duration = Duration::from_secs(30);

/// After a turn in vain, how many times as long the line has none.
const REST: u32 = 5;

/// After how many turns' time in line a step gets a long turn: ten minutes.
const PATIENCE: u32 = 20;

/// How many turns a long one lasts at most: four minutes.
const LONG: u32 = 8;

/// How much later than announced a step may come back and keep its turn: its attempt also
/// waits for a slot, and another worker may get it first.
const TURN_GRACE: Duration = Duration::from_secs(10);

/// Room is only kept for a step that is back this soon: the others need not wait for one
/// that is away for minutes.
const SOON: Duration = Duration::from_secs(2);

/// What a lease is, by the bytes it counts for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Small,
    Medium,
    Large,
}

/// A step that was refused, in line.
#[derive(Debug)]
struct Turn {
    key: Uuid,
    /// Bytes it needs in all, as far as it is known.
    need: u64,
    /// When it is expected back, and until when; `None` while its step is running.
    away: Option<(Instant, Instant)>,
}

impl Turn {
    fn is_near(&self, now: Instant) -> bool {
        self.away.is_none_or(|(back, _)| back <= now + SOON)
    }
}

/// Whose turn it is.
#[derive(Debug, Clone, Copy)]
struct Current {
    key: Uuid,
    since: Instant,
    /// It is a long one.
    long: bool,
}

/// When a step was refused.
#[derive(Debug, Clone, Copy)]
struct Refused {
    first: Instant,
    last: Instant,
}

/// A medium or large lease.
#[derive(Debug, Clone, Copy)]
struct Held {
    /// Of the lease: two attempts of a step can have one key.
    id: Uuid,
    key: Uuid,
    bytes: u64,
    since: Instant,
}

/// What some leases count for together, beyond their small shares.
#[derive(Debug, Clone, Copy, Default)]
struct Sum {
    medium: u64,
    large: u64,
    /// Number of large leases.
    larges: usize,
}

#[derive(Debug, Default)]
struct State {
    /// Bytes held, by everyone.
    used: u64,
    held: Vec<Held>,
    line: VecDeque<Turn>,
    /// The steps that wait, by key. Kept longer than their place in line, which they lose
    /// while another worker has them or they queue for a slot.
    refused: HashMap<Uuid, Refused>,
    turn: Option<Current>,
    /// No turns before.
    rest: Option<Instant>,
    /// No long turns before.
    long_rest: Option<Instant>,
}

impl State {
    /// Forget that `key` waits.
    fn leave(&mut self, key: Uuid) {
        self.line.retain(|t| t.key != key);
        self.refused.remove(&key);
    }
}

#[derive(Debug)]
struct Shared {
    capacity: u64,
    small_share: u64,
    wait: Duration,
    turn: Duration,
    state: Mutex<State>,
    freed_blocking: Condvar,
    freed_async: Notify,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        // Nothing panics while holding it, and the state is whole at every step.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The part of the pool large leases never take.
    fn kept_for_medium(&self) -> u64 {
        self.capacity / 4
    }

    /// Largest medium lease.
    fn medium_share(&self) -> u64 {
        (self.capacity / 8).max(self.small_share)
    }

    fn class(&self, bytes: u64) -> Class {
        if bytes <= self.small_share {
            Class::Small
        } else if bytes <= self.medium_share() {
            Class::Medium
        } else {
            Class::Large
        }
    }

    fn beyond_share(&self, bytes: u64) -> u64 {
        bytes.saturating_sub(self.small_share)
    }

    /// The most medium and large leases count for together: the ceiling less the small
    /// shares.
    fn most(&self) -> u64 {
        self.capacity / 3 * 5 - self.capacity / 8
    }

    /// What to set aside for a step refused at `bytes`, if there is room: half more, since
    /// steps grow piece by piece, but not so much that it would need another class, or be
    /// alone, for a guess.
    fn expected(&self, bytes: u64) -> u64 {
        let guess = bytes.saturating_add(bytes / 2);
        [self.medium_share(), self.capacity, self.most()]
            .into_iter()
            .find(|limit| bytes <= *limit)
            .map_or(bytes, |limit| guess.min(limit))
    }

    fn sum<'a>(&self, held: impl Iterator<Item = &'a Held>) -> Sum {
        held.fold(Sum::default(), |sum, h| self.add(sum, h.bytes))
    }

    fn add(&self, mut sum: Sum, bytes: u64) -> Sum {
        match self.class(bytes) {
            Class::Small => {}
            Class::Medium => sum.medium += self.beyond_share(bytes),
            Class::Large => {
                sum.large = sum.large.saturating_add(self.beyond_share(bytes));
                sum.larges += 1;
            }
        }
        sum
    }

    /// Whether a lease may count for `bytes` next to `others`.
    fn has_room(&self, bytes: u64, others: Sum) -> bool {
        let more = self.beyond_share(bytes);
        let large = others.large.saturating_add(others.medium);
        let total = large.saturating_add(more);
        match self.class(bytes) {
            Class::Small => true,
            Class::Medium => {
                total <= self.capacity
                    || (others.medium + more <= self.kept_for_medium() && total <= self.most())
            }
            Class::Large => {
                let alone = others.larges == 0;
                (alone && others.medium == 0)
                    || (total <= self.most() && (alone || total - others.medium <= self.capacity))
            }
        }
    }

    /// How long a turn may last.
    fn length(&self, long: bool) -> Duration {
        if long { self.turn * LONG } else { self.turn }
    }

    /// From what age a lease is taken to last, in a `long` turn or not.
    fn lasting(&self, long: bool) -> Duration {
        if long {
            self.turn * LONG * 2
        } else {
            self.turn
        }
    }

    /// Whether `turn` would find room, in a `long` turn or not, once the steps that do not
    /// last are over. For a long one, `now` is when it starts: what it waits for gets old
    /// meanwhile.
    fn has_hope(&self, state: &State, turn: &Turn, long: bool, now: Instant) -> bool {
        let lasts = |h: &&Held| h.key != turn.key && now >= h.since + self.lasting(long);
        let lasting = self.sum(state.held.iter().filter(lasts));
        self.has_room(turn.need, lasting)
    }

    /// Forget the steps that did not come back, and see whose turn it is.
    fn pass_turns(&self, state: &mut State, now: Instant) {
        let gone = |t: &Turn| t.away.is_some_and(|(_, until)| until <= now);
        state.line.retain(|t| !gone(t));
        let patience = self.turn * PATIENCE;
        state.refused.retain(|_, r| now < r.last + patience);
        if let Some(Current { key, since, long }) = state.turn {
            let place = state.line.iter().position(|t| t.key == key);
            let Some(place) = place else {
                // It was served, or gave up.
                state.turn = None;
                return self.next_turn(state, now);
            };
            let first = &state.line[place];
            let lasted = now.saturating_duration_since(since);
            let over = lasted >= self.length(long);
            let judged = if long { since } else { now };
            if !over && first.is_near(now) && self.has_hope(state, first, long, judged) {
                return;
            }
            state.turn = None;
            state.rest = Some(now + lasted.min(self.turn) * REST);
            if long {
                state.long_rest = Some(now + lasted * REST);
            }
            if over && let Some(first) = state.line.remove(place) {
                state.line.push_back(first);
            }
        }
        self.next_turn(state, now);
    }

    fn next_turn(&self, state: &mut State, now: Instant) {
        if state.rest.is_some_and(|until| now < until) {
            return;
        }
        let rested = state.long_rest.is_none_or(|until| until <= now);
        let long = |t: &Turn| {
            let refused = state.refused.get(&t.key);
            rested && refused.is_some_and(|r| r.first + self.turn * PATIENCE <= now)
        };
        let mut line = state.line.iter();
        let next = line.find(|t| t.is_near(now) && self.has_hope(state, t, long(t), now));
        state.turn = next.map(|t| Current {
            key: t.key,
            since: now,
            long: long(t),
        });
    }

    /// Whether `lease` leaves what it needs to the one whose turn it is when it counts for
    /// `bytes`. One that ran before the turn may go on.
    fn respects_turn(&self, state: &State, lease: &Lease, bytes: u64, now: Instant) -> bool {
        let Some(current) = state.turn.filter(|t| t.key != lease.key) else {
            return true;
        };
        let began = current.since;
        let Some(turn) = state.line.iter().find(|t| t.key == current.key) else {
            return true;
        };
        let own = |h: &&Held| h.id == lease.id;
        if state.held.iter().find(own).is_some_and(|h| h.since < began) {
            return true;
        }
        // Those that run since before are waited for, unless they last.
        let stays = |h: &&Held| {
            let judged = if current.long { began } else { now };
            let ends = h.since < began && judged < h.since + self.lasting(current.long);
            !(ends || own(h) || h.key == current.key)
        };
        let others = self.sum(state.held.iter().filter(stays));
        self.has_room(turn.need, self.add(others, bytes))
    }

    /// Whether `lease` may count for `bytes`, more than it does.
    fn fits(&self, state: &State, lease: &Lease, bytes: u64, now: Instant) -> bool {
        let others = self.sum(state.held.iter().filter(|h| h.id != lease.id));
        self.class(bytes) == Class::Small
            || (self.has_room(bytes, others) && self.respects_turn(state, lease, bytes, now))
    }

    /// Count `lease` for `bytes`.
    fn recount(&self, state: &mut State, lease: &Lease, bytes: u64) {
        let place = state.held.iter().position(|h| h.id == lease.id);
        match (place, self.class(bytes)) {
            (None, Class::Small) => {}
            (Some(place), Class::Small) => {
                state.held.swap_remove(place);
            }
            (Some(place), _) => state.held[place].bytes = bytes,
            (None, _) => state.held.push(Held {
                id: lease.id,
                key: lease.key,
                bytes,
                since: Instant::now(),
            }),
        }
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
    /// A pool of `capacity` bytes whose first in line gives up after [`DEFAULT_WAIT`].
    pub fn new(capacity: u64) -> Self {
        Self::with_wait(capacity, DEFAULT_WAIT)
    }

    /// A pool whose first in line gives up after `wait`.
    pub fn with_wait(capacity: u64, wait: Duration) -> Self {
        Self::build(capacity, wait, DEFAULT_CONCURRENCY, TURN)
    }

    /// An empty pool like this one, for a worker that runs up to `steps` steps at once:
    /// it sets the small share. Call it before the pool is used.
    pub fn with_concurrency(self, steps: usize) -> Self {
        let shared = &self.shared;
        Self::build(shared.capacity, shared.wait, steps as u64, shared.turn)
    }

    fn build(capacity: u64, wait: Duration, steps: u64, turn: Duration) -> Self {
        let small_share = capacity / 8 / steps.max(1);
        Self {
            shared: Arc::new(Shared {
                capacity,
                small_share: small_share.min(MAX_SMALL_SHARE),
                wait,
                turn,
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

    /// What every lease may hold without ever being refused, in bytes.
    pub fn small_share(&self) -> u64 {
        self.shared.small_share
    }

    /// Bytes currently leased.
    pub fn used(&self) -> u64 {
        self.shared.state().used
    }

    /// Steps that were refused and are waiting for their turn.
    pub fn waiting(&self) -> usize {
        self.shared.state().line.len()
    }

    /// An empty lease on this pool. Waits stop early once `cancelled` is set.
    pub fn lease(&self, cancelled: Arc<AtomicBool>) -> MemoryLease {
        self.lease_waiting(cancelled, self.shared.wait)
    }

    /// [`MemoryPool::lease`] whose growths wait up to `wait` each when it is the first in
    /// line. The others are refused at once.
    pub fn lease_waiting(&self, cancelled: Arc<AtomicBool>, wait: Duration) -> MemoryLease {
        self.lease_with_turn(Uuid::new_v4(), 0, cancelled, wait)
    }

    /// [`MemoryPool::lease_waiting`] for a step that comes back when it is refused: `key`
    /// names it, and its turn is kept for it ([`MemoryLease::comes_back_in`]). `need` is
    /// what the refused lease said it needs ([`MemoryLease::need`]), 0 when it is not known:
    /// a step in line is then taken at what it was refused here.
    pub fn lease_with_turn(
        &self,
        key: Uuid,
        need: u64,
        cancelled: Arc<AtomicBool>,
        wait: Duration,
    ) -> MemoryLease {
        let state = self.shared.state();
        let turn = state.line.iter().find(|t| t.key == key);
        let need = turn.map_or(need, |t| need.max(t.need));
        drop(state);
        MemoryLease {
            inner: Some(Arc::new(Lease {
                id: Uuid::new_v4(),
                key,
                shared: self.shared.clone(),
                count: Mutex::default(),
                peak: AtomicU64::new(0),
                need: AtomicU64::new(need),
                cancelled,
                wait,
                refused: AtomicBool::new(false),
                comes_back: AtomicBool::new(false),
            })),
        }
    }
}

/// What a lease counts for.
#[derive(Debug, Default)]
struct Count {
    held: u64,
    /// Bytes set aside up front, of which `held` is a part.
    booked: u64,
}

impl Count {
    fn bytes(&self) -> u64 {
        self.held.max(self.booked)
    }
}

#[derive(Debug)]
struct Lease {
    id: Uuid,
    key: Uuid,
    shared: Arc<Shared>,
    count: Mutex<Count>,
    /// The most it held at once.
    peak: AtomicU64,
    /// What it was refused at, so what it needs at least; 0 while it never was.
    need: AtomicU64,
    cancelled: Arc<AtomicBool>,
    wait: Duration,
    /// A growth was given up.
    refused: AtomicBool,
    /// Its turn outlives it.
    comes_back: AtomicBool,
}

/// What a lease asks for.
#[derive(Debug, Clone, Copy)]
enum Ask {
    /// These many bytes more.
    Grow(u64),
    /// To set aside what it needs.
    Book,
}

impl Lease {
    fn count(&self) -> MutexGuard<'_, Count> {
        self.count.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take what is asked if it can be granted now (see the [module docs](self)), else get
    /// a place in line.
    ///
    /// Locks `state`, then `count`; every other path does the same.
    fn take(&self, state: &mut State, ask: Ask) -> bool {
        let shared = &self.shared;
        let need = self.need.load(Ordering::Relaxed);
        let mut count = self.count();
        let before = count.bytes();
        let (held, booked) = match ask {
            Ask::Grow(bytes) => (count.held.saturating_add(bytes), count.booked),
            Ask::Book => (count.held, need),
        };
        let after = held.max(booked);
        let now = Instant::now();
        shared.pass_turns(state, now);
        let fits = |bytes| bytes <= before || shared.fits(state, self, bytes, now);
        // Never held back for more than what it is known to need.
        let (booked, after) = match ask {
            Ask::Book if fits(shared.expected(need)) => {
                (shared.expected(need), before.max(shared.expected(need)))
            }
            _ => (booked, after),
        };
        if !fits(after) {
            let need = need.max(after);
            self.need.store(need, Ordering::Relaxed);
            let refused = state.refused.entry(self.key);
            let first = Refused {
                first: now,
                last: now,
            };
            refused.or_insert(first).last = now;
            match state.line.iter_mut().find(|t| t.key == self.key) {
                Some(turn) => {
                    turn.need = need;
                    turn.away = None;
                }
                None => state.line.push_back(Turn {
                    key: self.key,
                    need,
                    away: None,
                }),
            }
            return false;
        }
        shared.recount(state, self, after);
        state.used += held - count.held;
        *count = Count { held, booked };
        self.peak.fetch_max(held, Ordering::Relaxed);
        // It has what it stood in line for.
        if after >= need {
            state.leave(self.key);
        }
        true
    }

    /// Whether this lease is the first in the line of its class, not counting the steps that
    /// have no hope.
    fn is_first(&self, state: &State) -> bool {
        let (shared, now) = (&self.shared, Instant::now());
        let class = shared.class(self.need.load(Ordering::Relaxed));
        let mut ahead = state.line.iter().take_while(|t| t.key != self.key);
        !ahead.any(|t| {
            shared.class(t.need) == class && t.is_near(now) && shared.has_hope(state, t, false, now)
        })
    }

    fn check_cancelled(&self) -> Result<(), PluginError> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(PluginError::Cancelled);
        }
        Ok(())
    }

    /// How much longer a growth that found no room may wait, when it is the `first` in
    /// line.
    fn time_left(&self, first: bool, deadline: Instant) -> Result<Duration, PluginError> {
        self.check_cancelled()?;
        let left = deadline.saturating_duration_since(Instant::now());
        if !first || left.is_zero() {
            self.refused.store(true, Ordering::Relaxed);
            const MIB: u64 = 1024 * 1024;
            return Err(PluginError::Retryable(format!(
                "the worker's step memory ({} MiB, WORKER_MEMORY_BUDGET_MB) is taken by other \
                 steps, this one needs at least {} MiB; it will be run again when there is room",
                self.shared.capacity / MIB,
                self.need.load(Ordering::Relaxed).div_ceil(MIB),
            )));
        }
        Ok(left.min(POLL))
    }

    fn give_back(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        {
            let mut state = self.shared.state();
            let mut count = self.count();
            let held = count.held.saturating_sub(bytes);
            state.used -= count.held - held;
            // Past its peak: from here on it counts for what it holds.
            *count = Count { held, booked: 0 };
            self.shared.recount(&mut state, self, held);
        }
        self.shared.wake_waiters();
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if !self.comes_back.load(Ordering::Relaxed) {
            self.shared.state().leave(self.key);
        }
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
        self.inner.as_ref().map_or(0, |l| l.count().held)
    }

    /// The most bytes this lease held at once.
    pub fn peak(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |l| l.peak.load(Ordering::Relaxed))
    }

    /// Whether a growth of this lease was given up because there was no room.
    pub fn was_refused(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|l| l.refused.load(Ordering::Relaxed))
    }

    /// Bytes the step needs at least, for [`MemoryPool::lease_with_turn`] when it comes back;
    /// 0 when it was never refused any.
    pub fn need(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |l| l.need.load(Ordering::Relaxed))
    }

    /// How many refused steps are before this one in the line of its class.
    pub fn ahead(&self) -> usize {
        let Some(lease) = &self.inner else { return 0 };
        let class = lease.shared.class(self.need());
        let state = lease.shared.state();
        let mut line = state.line.iter();
        line.by_ref()
            .take_while(|t| t.key != lease.key)
            .filter(|t| lease.shared.class(t.need) == class)
            .count()
    }

    /// Keep the turn of this refused lease: its step comes back after `delay`.
    pub fn comes_back_in(&self, delay: Duration) {
        let Some(lease) = &self.inner else { return };
        let mut state = lease.shared.state();
        if let Some(turn) = state.line.iter_mut().find(|t| t.key == lease.key) {
            let back = Instant::now() + delay;
            turn.away = Some((back, back + 2 * delay + TURN_GRACE));
            lease.comes_back.store(true, Ordering::Relaxed);
        }
    }

    /// Set aside what the step is known to need ([`MemoryPool::lease_with_turn`]) before it
    /// does any work: what it then holds is drawn from it, up to its first
    /// [`MemoryLease::shrink`]. Never waits: a step that holds nothing yet loses nothing by
    /// coming back.
    pub fn book(&self) -> Result<(), PluginError> {
        let Some(lease) = &self.inner else {
            return Ok(());
        };
        if lease.take(&mut lease.shared.state(), Ask::Book) {
            return Ok(());
        }
        lease.time_left(false, Instant::now()).map(|_| ())
    }

    /// Add `bytes`, without blocking the async runtime if it has to wait.
    ///
    /// Fails with [`PluginError::Retryable`] when there is no room: the step must then end,
    /// so that what it holds is given back. Fails with [`PluginError::Cancelled`] when the
    /// step is cancelled while waiting.
    pub async fn grow(&self, bytes: u64) -> Result<(), PluginError> {
        let Some(lease) = &self.inner else {
            return Ok(());
        };
        let deadline = Instant::now() + lease.wait;
        loop {
            // Registered before the check, so a release in between is not missed.
            let freed = lease.shared.freed_async.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            let first = {
                let mut state = lease.shared.state();
                if lease.take(&mut state, Ask::Grow(bytes)) {
                    return Ok(());
                }
                lease.is_first(&state)
            };
            let left = lease.time_left(first, deadline)?;
            let _ = tokio::time::timeout(left, freed).await;
        }
    }

    /// [`MemoryLease::grow`] for synchronous code. It may block the thread, so call it only
    /// from [`crate::run_blocking`].
    pub fn grow_blocking(&self, bytes: u64) -> Result<(), PluginError> {
        let Some(lease) = &self.inner else {
            return Ok(());
        };
        let deadline = Instant::now() + lease.wait;
        let mut state = lease.shared.state();
        loop {
            if lease.take(&mut state, Ask::Grow(bytes)) {
                return Ok(());
            }
            let left = lease.time_left(lease.is_first(&state), deadline)?;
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
        assert!(other.grow_blocking(5).is_err());
        drop(only);
        other.grow_blocking(5).unwrap();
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
            assert!(matches!(c.grow(10).await, Err(PluginError::Cancelled)));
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
        assert_eq!((state.used, state.held.len()), (0, 0));
        assert!(state.line.is_empty(), "{state:?}");
        assert!(state.refused.is_empty(), "{state:?}");
    }

    /// A 1 GiB pool for 8 steps, as in production, but a thousand times faster.
    fn production(turn: Duration) -> MemoryPool {
        MemoryPool::build(1024 * MIB, Duration::from_millis(2), 8, turn)
    }

    /// Run a step the way the worker does: it takes `need` a piece at a time and holds all
    /// of it for `work`; refused, it drops everything and comes back. Returns its tries.
    fn run_step(pool: &MemoryPool, need: u64, work: Duration) -> u32 {
        let key = Uuid::new_v4();
        let mut expected = 0;
        for tries in 1.. {
            let lease = pool.lease_with_turn(key, expected, flag(), Duration::from_millis(2));
            let pieces = need.div_ceil(16);
            let grown = lease.book().and_then(|()| {
                (0..16).try_for_each(|_| {
                    std::thread::sleep(Duration::from_micros(50));
                    lease.grow_blocking(pieces)
                })
            });
            if grown.is_ok() {
                std::thread::sleep(work);
                return tries;
            }
            assert!(lease.was_refused());
            expected = lease.need();
            let delay = Duration::from_millis(1 + u64::from(key.as_bytes()[0]) % 4);
            lease.comes_back_in(delay);
            drop(lease);
            std::thread::sleep(delay);
        }
        unreachable!()
    }

    fn random(seed: u64) -> impl FnMut(u64) -> u64 {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        move |n| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        }
    }

    #[test]
    fn equal_large_steps_started_together_all_finish() {
        // Pool drawn by 2 x 60 MiB, 5 x 25 MiB, 3 x 40 MiB and 8 x 100 MiB CSVs.
        for (n, need) in [(2, 936), (5, 391), (3, 625), (8, 1500)] {
            let pool = production(Duration::from_millis(30));
            std::thread::scope(|s| {
                for _ in 0..n {
                    s.spawn(|| run_step(&pool, need * MIB, Duration::from_millis(5)));
                }
            });
            assert_empty(&pool);
        }
    }

    #[test]
    fn a_large_step_that_lasts_leaves_room_for_an_equal_one() {
        // One 30 MiB CSV being enriched for an hour, another being parsed (measured).
        let pool = production(TURN);
        let enriching = pool.lease(flag());
        enriching.grow_blocking(330 * MIB).unwrap();
        assert_eq!(run_step(&pool, 469 * MIB, Duration::ZERO), 1);
    }

    #[test]
    fn steps_that_never_end_do_not_stop_small_and_medium_ones() {
        let pool = production(TURN);
        // Large leases fill their part, and one that needs more stands in line.
        let holders: Vec<_> = (0..3)
            .map(|_| pool.lease_waiting(flag(), Duration::ZERO))
            .collect();
        for lease in &holders {
            lease.grow_blocking(330 * MIB).unwrap();
            let _ = lease.grow_blocking(30 * MIB);
        }
        assert!(pool.waiting() > 0);
        let started = Instant::now();
        std::thread::scope(|s| {
            for seed in 1..=5 {
                let pool = &pool;
                s.spawn(move || {
                    let mut next = random(seed);
                    for _ in 0..40 {
                        run_step(pool, (1 + next(125)) * MIB, Duration::from_micros(200));
                    }
                });
            }
        });
        assert!(started.elapsed() < Duration::from_secs(20));
        drop(holders);
        assert_empty(&pool);
    }

    #[test]
    fn a_refused_step_keeps_nothing_from_the_others() {
        let pool = production(TURN);
        let holder = pool.lease(flag());
        holder.grow_blocking(900 * MIB).unwrap();
        let key = Uuid::new_v4();
        let large = pool.lease_with_turn(key, 0, flag(), Duration::ZERO);
        large.grow_blocking(100 * MIB).unwrap();
        large.grow_blocking(200 * MIB).unwrap_err();
        assert_eq!(large.need(), 300 * MIB);
        large.comes_back_in(Duration::from_secs(5));
        drop(large);
        assert_eq!((pool.used(), pool.waiting()), (900 * MIB, 1));
        // Three files of 5 MiB at once.
        let medium: Vec<_> = (0..3)
            .map(|_| pool.lease_waiting(flag(), Duration::ZERO))
            .collect();
        for lease in &medium {
            lease.grow_blocking(79 * MIB).unwrap();
        }
    }

    #[test]
    fn a_stream_of_steps_does_not_starve_one_that_needs_the_whole_pool() {
        let pool = production(Duration::from_millis(20));
        let done = AtomicBool::new(false);
        std::thread::scope(|s| {
            for seed in 1..=6 {
                let (pool, done) = (&pool, &done);
                s.spawn(move || {
                    let mut next = random(seed);
                    while !done.load(Ordering::Relaxed) {
                        let need = if next(2) == 0 {
                            40 + next(80)
                        } else {
                            130 + next(300)
                        };
                        run_step(pool, need * MIB, Duration::from_millis(3));
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(20));
            let started = Instant::now();
            run_step(&pool, 1300 * MIB, Duration::ZERO);
            done.store(true, Ordering::Relaxed);
            assert!(started.elapsed() < Duration::from_secs(20));
        });
        assert_empty(&pool);
    }

    #[test]
    fn one_that_waits_in_vain_lets_the_others_pass() {
        let pool = production(Duration::from_millis(10));
        let holder = pool.lease(flag());
        holder.grow_blocking(300 * MIB).unwrap();
        // It needs more than what is left, for as long as the holder is there.
        let hopeless = Uuid::new_v4();
        let mut need = 800 * MIB;
        let mut come_back = || {
            let lease = pool.lease_with_turn(hopeless, need, flag(), Duration::ZERO);
            lease.book().unwrap_err();
            need = lease.need();
            lease.comes_back_in(Duration::ZERO);
        };
        come_back();
        std::thread::scope(|s| {
            let others = s.spawn(|| run_step(&pool, 400 * MIB, Duration::ZERO));
            while !others.is_finished() {
                come_back();
                std::thread::sleep(Duration::from_millis(2));
            }
            assert!(others.join().unwrap() > 1, "it had to wait for its turn");
        });
    }

    #[test]
    fn a_turn_nobody_comes_back_for_is_forgotten() {
        let pool = production(TURN);
        let holder = pool.lease(flag());
        holder.grow_blocking(900 * MIB).unwrap();
        let gone = pool.lease_waiting(flag(), Duration::ZERO);
        gone.grow_blocking(500 * MIB).unwrap_err();
        assert_eq!(pool.waiting(), 1);
        drop(gone);
        assert_eq!(pool.waiting(), 0, "it did not say it comes back");
        let away = pool.lease_waiting(flag(), Duration::ZERO);
        away.grow_blocking(500 * MIB).unwrap_err();
        away.comes_back_in(Duration::ZERO);
        drop((away, holder));
        let mut state = pool.shared.state();
        let later = Instant::now() + TURN_GRACE;
        pool.shared.pass_turns(&mut state, later);
        assert!(state.line.is_empty());
    }

    #[test]
    fn only_the_first_in_line_waits_in_place() {
        let pool = production(TURN);
        let holder = pool.lease(flag());
        holder.grow_blocking(1000 * MIB).unwrap();
        std::thread::scope(|s| {
            let first = s.spawn(|| {
                let lease = pool.lease_waiting(flag(), Duration::from_secs(30));
                lease.grow_blocking(500 * MIB).unwrap();
                lease
            });
            while pool.waiting() == 0 {
                std::thread::yield_now();
            }
            let started = Instant::now();
            let second = pool.lease_waiting(flag(), Duration::from_secs(30));
            second.grow_blocking(500 * MIB).unwrap_err();
            assert!(started.elapsed() < Duration::from_secs(5));
            assert_eq!((second.ahead(), pool.waiting()), (1, 2));
            // Gone too: the first gets all the room there is.
            drop((second, holder));
            assert_eq!(first.join().unwrap().held(), 500 * MIB);
        });
        assert_empty(&pool);
    }

    #[test]
    fn what_is_booked_counts_until_the_step_gives_something_back() {
        let pool = production(TURN);
        let a = pool.lease_with_turn(Uuid::new_v4(), 600 * MIB, flag(), Duration::ZERO);
        a.book().unwrap();
        a.grow_blocking(500 * MIB).unwrap();
        assert_eq!((a.held(), pool.used()), (500 * MIB, 500 * MIB));
        let b = pool.lease_waiting(flag(), Duration::ZERO);
        b.grow_blocking(500 * MIB).unwrap_err();
        // It loaded its input, and holds less than while it did.
        a.shrink(100 * MIB);
        b.grow_blocking(500 * MIB).unwrap();
    }

    #[test]
    fn the_total_is_bounded() {
        let pool = production(Duration::from_millis(5));
        let most = AtomicU64::new(0);
        std::thread::scope(|s| {
            for seed in 1..=8 {
                let (pool, most) = (&pool, &most);
                s.spawn(move || {
                    let mut next = random(seed);
                    for _ in 0..60 {
                        run_step(pool, (1 + next(700)) * MIB, Duration::from_micros(300));
                        most.fetch_max(pool.used(), Ordering::Relaxed);
                    }
                });
            }
        });
        let bound = (1024 + 256 + 128) * MIB;
        assert!(most.into_inner() <= bound);
        assert_empty(&pool);
    }

    /// Refused at once, a step that needs `need` leaves and comes back.
    fn come_back(pool: &MemoryPool, key: Uuid, need: u64) {
        let lease = pool.lease_with_turn(key, need, flag(), Duration::ZERO);
        lease.book().unwrap_err();
        lease.comes_back_in(Duration::ZERO);
    }

    #[test]
    fn a_step_that_cannot_fit_next_to_a_lasting_one_keeps_nobody_out() {
        // A 30 MiB CSV being enriched, a 60 MiB one that waits for its end, and other
        // files one after the other.
        let turn = Duration::from_millis(30);
        let pool = production(turn);
        let holder = pool.lease(flag());
        holder.grow_blocking(330 * MIB).unwrap();
        std::thread::sleep(turn);
        let stuck = Uuid::new_v4();
        let mut next = random(7);
        for _ in 0..200 {
            come_back(&pool, stuck, 727 * MIB);
            let need = (100 + next(151)) * MIB;
            assert_eq!(run_step(&pool, need, Duration::from_micros(100)), 1);
        }
        come_back(&pool, stuck, 727 * MIB);
        drop(holder);
        assert_eq!(run_step(&pool, 250 * MIB, Duration::ZERO), 1);
        let lease = pool.lease_with_turn(stuck, 0, flag(), Duration::ZERO);
        lease.book().unwrap();
    }

    #[test]
    fn a_turn_only_keeps_what_the_first_needs() {
        let pool = production(TURN);
        let ending = pool.lease(flag());
        ending.grow_blocking(330 * MIB).unwrap();
        let first = Uuid::new_v4();
        come_back(&pool, first, 727 * MIB);
        // Next to it there is room for one of these once the running step ended.
        let grown = |mib| {
            let lease = pool.lease_waiting(flag(), Duration::ZERO);
            lease.grow_blocking(mib * MIB).map(|()| lease)
        };
        let beside = grown(250).unwrap();
        grown(250).unwrap_err();
        drop(ending);
        let lease = pool.lease_with_turn(first, 0, flag(), Duration::ZERO);
        lease.book().unwrap();
        drop((beside, lease));
        assert_empty(&pool);
    }

    #[test]
    fn a_turn_in_vain_is_followed_by_a_longer_rest() {
        let turn = Duration::from_millis(200);
        let pool = production(turn);
        let hold = || {
            let lease = pool.lease_waiting(flag(), Duration::ZERO);
            lease.grow_blocking(330 * MIB).map(|()| lease)
        };
        // The one before ends when the next has begun: there is never room for the first.
        let before = hold().unwrap();
        let first = Uuid::new_v4();
        come_back(&pool, first, 727 * MIB);
        let began = Instant::now();
        hold().unwrap_err();
        std::thread::sleep(turn);
        come_back(&pool, first, 727 * MIB);
        let mut running = hold().unwrap();
        drop(before);
        while began.elapsed() < 4 * turn {
            come_back(&pool, first, 727 * MIB);
            running = hold().expect("it had its turn");
            std::thread::sleep(turn / 10);
        }
        drop(running);
    }

    #[test]
    fn steps_that_overlap_do_not_keep_a_large_one_out_forever() {
        // A new enrichment starts before the last one ends, and each lasts longer than a turn.
        let turn = Duration::from_millis(20);
        let pool = production(turn);
        let stuck = Uuid::new_v4();
        let mut running = VecDeque::new();
        let began = Instant::now();
        let mut next = began;
        loop {
            let now = Instant::now();
            while running.front().is_some_and(|(end, _)| *end <= now) {
                running.pop_front();
            }
            let another = pool.lease_waiting(flag(), Duration::ZERO);
            if now >= next && another.grow_blocking(330 * MIB).is_ok() {
                running.push_back((now + 3 * turn, another));
                next = now + 2 * turn;
            }
            let lease = pool.lease_with_turn(stuck, 727 * MIB, flag(), Duration::ZERO);
            if lease.book().is_ok() {
                break;
            }
            lease.comes_back_in(Duration::ZERO);
            assert!(began.elapsed() < 3 * PATIENCE * turn, "never served");
            std::thread::sleep(turn / 20);
        }
    }

    #[test]
    fn a_long_turn_waits_for_what_gets_old_meanwhile() {
        let pool = production(TURN);
        let holder = pool.lease(flag());
        holder.grow_blocking(330 * MIB).unwrap();
        let stuck = pool.lease_waiting(flag(), Duration::ZERO);
        stuck.grow_blocking(727 * MIB).unwrap_err();
        let mut state = pool.shared.state();
        let long = PATIENCE * TURN + REST * TURN;
        // Seconds the holder has run for when the turn starts.
        for (age, given) in [(60, true), (300, true), (500, false)] {
            state.turn = None;
            (state.rest, state.long_rest) = (None, None);
            let start = Instant::now() + long;
            for seconds in 0..230 {
                let now = start + Duration::from_secs(seconds);
                state.refused.values_mut().for_each(|r| r.last = now);
                state.held[0].since = start - Duration::from_secs(age);
                pool.shared.pass_turns(&mut state, now);
                assert_eq!(state.turn.is_some_and(|t| t.long), given, "{age} {seconds}");
            }
        }
    }

    #[test]
    fn long_turns_in_vain_are_late_and_far_apart() {
        // The seconds of two hours a step has a turn next to one that never ends, or to
        // steps that `follow` each other every so many seconds.
        let turns = |follow: Option<u64>| -> Vec<u64> {
            let pool = production(TURN);
            let holder = pool.lease(flag());
            holder.grow_blocking(330 * MIB).unwrap();
            let stuck = pool.lease_waiting(flag(), Duration::ZERO);
            stuck.grow_blocking(727 * MIB).unwrap_err();
            let mut state = pool.shared.state();
            let began = Instant::now();
            let turns = (31..7_200).filter(|s| {
                let now = began + Duration::from_secs(*s);
                state.refused.values_mut().for_each(|r| r.last = now);
                if follow.is_some_and(|every| s % every == 0) {
                    state.held.iter_mut().for_each(|h| h.since = now);
                }
                pool.shared.pass_turns(&mut state, now);
                state.turn.is_some_and(|t| t.long)
            });
            turns.collect()
        };
        // Waiting for one that has lasted that long would help nobody.
        assert_eq!(turns(None), [0; 0]);
        let turns = turns(Some(100));
        // Once the rest after a short one is over.
        assert!((600..760).contains(&turns[0]), "{}", turns[0]);
        for since in &turns {
            let within = turns.iter().filter(|s| (*since..since + 1_440).contains(s));
            assert!(within.count() <= 241);
        }
        assert!(turns.len() > 4 * 240, "{}", turns.len());
    }

    #[test]
    fn how_long_a_step_waits_outlives_its_place_in_line() {
        let pool = production(TURN);
        let holder = pool.lease(flag());
        holder.grow_blocking(900 * MIB).unwrap();
        let key = Uuid::new_v4();
        let first = || pool.shared.state().refused.get(&key).map(|r| r.first);
        come_back(&pool, key, 500 * MIB);
        let began = first();
        assert!(began.is_some());
        // Another worker had it for a while.
        let pass = |later| {
            let mut state = pool.shared.state();
            pool.shared.pass_turns(&mut state, Instant::now() + later);
        };
        pass(TURN_GRACE);
        assert_eq!(pool.waiting(), 0);
        come_back(&pool, key, 500 * MIB);
        assert_eq!((pool.waiting(), first()), (1, began));
        // It never came back.
        pass(PATIENCE * TURN);
        assert_eq!((pool.waiting(), first()), (0, None));
        // It was served.
        come_back(&pool, key, 500 * MIB);
        drop(holder);
        let lease = pool.lease_with_turn(key, 500 * MIB, flag(), Duration::ZERO);
        lease.book().unwrap();
        assert_eq!(first(), None);
    }

    #[test]
    fn a_lone_step_past_the_pool_leaves_the_others_what_is_under_the_ceiling() {
        let pool = production(TURN);
        let grown = |mib| {
            let lease = pool.lease_waiting(flag(), Duration::ZERO);
            lease.grow_blocking(mib * MIB).map(|()| lease)
        };
        // The most one step may hold by default, next to every small one.
        let huge = grown(1760).unwrap();
        let small: Vec<_> = (0..7).map(|_| grown(16).unwrap()).collect();
        grown(79).unwrap_err();
        drop((huge, small));
        // Files of 5 MiB fit next to a 100 MiB CSV, up to the ceiling.
        let large = grown(1450).unwrap();
        let medium: Vec<_> = (0..4).map_while(|_| grown(79).ok()).collect();
        assert_eq!(medium.len(), 2);
        assert!(pool.used() <= 1024 * MIB / 3 * 5);
        drop(large);
        grown(1760).unwrap_err();
        drop(medium);
        grown(1760).unwrap();
    }

    #[test]
    fn a_small_step_never_waits() {
        let pool = MemoryPool::with_wait(64 * MIB, Duration::ZERO).with_concurrency(4);
        assert_eq!(pool.small_share(), 2 * MIB);
        let large = pool.lease(flag());
        large.grow_blocking(80 * MIB).unwrap();
        let medium: Vec<_> = (0..2).map(|_| pool.lease(flag())).collect();
        for lease in &medium {
            lease.grow_blocking(8 * MIB).unwrap();
        }
        let small: Vec<_> = (0..4).map(|_| pool.lease(flag())).collect();
        for lease in &small {
            lease.grow_blocking(MIB).unwrap();
            lease.grow_blocking(MIB).unwrap();
            assert!(!lease.was_refused());
        }
        assert!(
            small[0].grow_blocking(7 * MIB).is_err(),
            "past the small share"
        );
        assert!(small[0].was_refused());
        assert!(!large.was_refused());
        drop((large, medium, small));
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

    #[tokio::test]
    async fn a_waiter_that_goes_away_leaves_the_line() {
        let pool = MemoryPool::with_wait(64 * MIB, Duration::from_secs(30));
        let holder = pool.lease(flag());
        holder.grow(60 * MIB).await.unwrap();
        // One whose future is dropped, one cancelled while it waits.
        let gone = pool.lease(flag());
        let wait = tokio::time::timeout(Duration::from_millis(20), gone.grow(60 * MIB));
        assert!(wait.await.is_err());
        drop(gone);
        let cancelled = flag();
        let stopped = pool.lease(cancelled.clone());
        let blocked = std::thread::spawn(move || stopped.grow_blocking(60 * MIB));
        while pool.waiting() == 0 {
            tokio::task::yield_now().await;
        }
        cancelled.store(true, Ordering::Relaxed);
        assert!(matches!(
            blocked.join().unwrap(),
            Err(PluginError::Cancelled)
        ));
        drop(holder);
        pool.lease(flag()).grow(60 * MIB).await.unwrap();
        assert_empty(&pool);
    }
}
