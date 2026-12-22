//! What the ingest routes may hold in memory at once (`MAX_INFLIGHT_UPLOAD_MB`).
//!
//! Each request holds a share of the [`UploadBudget`], its [`UploadReservation`], from
//! its first body byte until its response is built. A share grows with what the request
//! really holds: the bytes received, then what its JSON takes once parsed. A client that
//! sends nothing holds nothing, whatever length it declares.
//!
//! Growing while others hold their part could leave every request waiting for the rest.
//! So a request also says the most it expects to need, and a share only grows when the
//! requests could still all finish afterwards, one after the other ([`Ledger::is_safe`],
//! the banker's algorithm). One that has to wait leaves its body unread, for up to
//! [`UPLOAD_BUDGET_WAIT`], then gets a 503.
//!
//! - A part of the budget is only for small bodies, so large ones never keep them out.
//! - The bodies of one caller take at most three quarters of the rest.
//! - One JSON body at a time grows past its text, first come first served.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::error::GatewayError;
use crate::state::GatewayConfig;

/// How long a request waits for room in the [`UploadBudget`] before a 503. A JSON body
/// waits up to twice that for its turn to be parsed: longer than the body being parsed
/// may wait for room.
pub const UPLOAD_BUDGET_WAIT: Duration = Duration::from_secs(30);

/// `Retry-After` of a 503 [`GatewayError::Overloaded`], in seconds.
pub const OVERLOADED_RETRY_AFTER_SECS: u32 = 5;

/// The budget is counted in KiB, so a `u32` covers any body.
const UNIT: usize = 1024;
const MIB: usize = 1024 * 1024;

/// Most of the budget kept for small bodies.
pub const SMALL_RESERVE_BYTES: usize = 64 * MIB;
/// A body up to this size may use the part kept for small ones.
const SMALL_BODY_UNITS: u32 = 1024;
/// What a small JSON body may take without waiting for its turn to be parsed.
const SMALL_PARSE_UNITS: u32 = 8 * 1024;
/// A share grows by up to this much more than it needs, so a parser does not come back
/// for every value.
const STEP_UNITS: u32 = 1024;
/// How many times its text a JSON body is expected to take once parsed. Records take 5
/// to 20 times; one that takes more asks for it as it goes.
const JSON_GROWTH: u32 = 24;

fn units(bytes: usize) -> u32 {
    u32::try_from(bytes.div_ceil(UNIT)).unwrap_or(u32::MAX)
}

/// The part of a budget of `total` bytes kept for small bodies.
pub fn small_reserve(total: usize) -> usize {
    SMALL_RESERVE_BYTES.min(total / 8)
}

/// One request's entry in the [`Ledger`].
#[derive(Debug, Clone, Copy)]
struct Share {
    caller: Option<u64>,
    held: u32,
    /// Whether `held` comes from the part kept for small bodies.
    small: bool,
    /// Most it may take from that part.
    small_max: u32,
    /// Size of the body: declared, or the upload limit until it is read.
    body: u32,
    /// Most it is expected to hold before it finishes.
    most: u32,
    /// Still has JSON to parse, so waits for its turn.
    json: bool,
}

impl Share {
    /// Bytes of the body held; the rest is what they were parsed into.
    fn received(&self) -> u32 {
        self.held.min(self.body)
    }
}

/// Who holds what.
#[derive(Debug)]
struct Ledger {
    /// What any body may take.
    shared: u32,
    /// What the bodies of one caller may take of `shared`.
    per_caller: u32,
    /// What only small bodies may take.
    reserve: u32,
    reserve_held: u32,
    max_json: u32,
    shares: HashMap<u64, Share>,
    next_id: u64,
    /// The JSON body whose turn it is, and those that wait for theirs.
    parsing: Option<u64>,
    queue: VecDeque<u64>,
}

impl Ledger {
    /// Whether every request can still get the most it expects: some order exists in
    /// which each one fits in what is free once those before it are done.
    fn is_safe(&self) -> bool {
        let mut free = self.shared;
        let mut by_caller: HashMap<u64, u32> = HashMap::new();
        // Those that hold nothing can always come last.
        let mut left: Vec<(u64, Share)> = Vec::new();
        for (id, share) in &self.shares {
            if share.small || share.held == 0 {
                continue;
            }
            let Some(rest) = free.checked_sub(share.held) else {
                return false;
            };
            free = rest;
            if let Some(caller) = share.caller {
                let received = by_caller.entry(caller).or_default();
                *received += share.received();
                if *received > self.per_caller {
                    return false;
                }
            }
            left.push((*id, *share));
        }
        let mut parsing = self.parsing;
        while !left.is_empty() {
            let before = left.len();
            left.retain(|(id, share)| {
                let received = share.caller.and_then(|c| by_caller.get_mut(&c));
                let caller_free = received
                    .as_ref()
                    .map_or(u32::MAX, |r| self.per_caller - **r);
                if (share.json && parsing.is_some_and(|p| p != *id))
                    || share.most.saturating_sub(share.held) > free
                    || share.body - share.received() > caller_free
                {
                    return true;
                }
                free += share.held;
                if let Some(received) = received {
                    *received -= share.received();
                }
                if parsing == Some(*id) {
                    parsing = None;
                }
                false
            });
            if left.len() == before {
                return false;
            }
        }
        true
    }

    /// Give `id` this new share and turn, unless that is unsafe.
    fn change(&mut self, id: u64, share: Share, parsing: Option<u64>) -> bool {
        let Some(old) = self.shares.insert(id, share) else {
            self.shares.remove(&id);
            return false;
        };
        let turn = std::mem::replace(&mut self.parsing, parsing);
        if self.is_safe() {
            if old.small && !share.small {
                self.reserve_held -= old.held;
            }
            return true;
        }
        self.shares.insert(id, old);
        self.parsing = turn;
        false
    }

    /// Grow the share of `id` to at least `wanted`.
    fn grow(&mut self, id: u64, wanted: u32) -> bool {
        let Some(share) = self.shares.get(&id).copied() else {
            return false;
        };
        if wanted <= share.held {
            return true;
        }
        if wanted <= share.small_max && (share.small || share.held == 0) {
            let held = self.reserve_held - share.held + wanted;
            if held <= self.reserve {
                self.reserve_held = held;
                let small = Share {
                    held: wanted,
                    small: true,
                    ..share
                };
                self.shares.insert(id, small);
                return true;
            }
        }
        let most = share.most.max(wanted);
        // Ahead of the need, by a share of it, so a small body takes little.
        let ahead = wanted
            .saturating_add((wanted / 2).min(STEP_UNITS))
            .min(most);
        [ahead, wanted].into_iter().any(|held| {
            let share = Share {
                held,
                most,
                small: false,
                ..share
            };
            self.change(id, share, self.parsing)
        })
    }

    /// Most a JSON body of `body` is expected to take, its text included.
    fn json_most(&self, body: u32) -> u32 {
        body.saturating_add(body.saturating_mul(JSON_GROWTH).min(self.max_json))
            .min(self.shared)
    }

    /// Whether it is the turn of `id` to be parsed; it joins the queue if not.
    fn take_turn(&mut self, id: u64) -> bool {
        if self.parsing != Some(id) && !self.queue.contains(&id) {
            self.queue.push_back(id);
            self.next_turn();
        }
        self.parsing == Some(id)
    }

    /// Give the turn to the first in the queue that can have it.
    fn next_turn(&mut self) {
        if self.parsing.is_some() {
            return;
        }
        for i in 0..self.queue.len() {
            let id = self.queue[i];
            let Some(share) = self.shares.get(&id).copied() else {
                continue;
            };
            let share = Share {
                small: false,
                json: true,
                most: share.most.max(self.json_most(share.body)),
                ..share
            };
            if self.change(id, share, Some(id)) {
                self.queue.remove(i);
                return;
            }
        }
    }

    /// `id` will take no more: it finishes with what it holds.
    fn settle(&mut self, id: u64) {
        if let Some(share) = self.shares.get_mut(&id) {
            share.json = false;
            share.body = share.received();
            share.most = share.held;
        }
        self.end_turn(id);
    }

    fn end_turn(&mut self, id: u64) {
        self.queue.retain(|queued| *queued != id);
        if self.parsing == Some(id) {
            self.parsing = None;
        }
        self.next_turn();
    }

    fn release(&mut self, id: u64) {
        if let Some(share) = self.shares.remove(&id)
            && share.small
        {
            self.reserve_held -= share.held;
        }
        self.end_turn(id);
    }
}

#[derive(Debug)]
struct Inner {
    ledger: Mutex<Ledger>,
    /// Room or a turn was given back.
    freed: tokio::sync::Notify,
}

impl Inner {
    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.ledger.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Change the ledger in a way that may let others go on.
    fn free(&self, change: impl FnOnce(&mut Ledger)) {
        change(&mut self.ledger());
        self.freed.notify_waiters();
    }
}

/// A bound on the memory the ingest routes hold at once. See the [module](self).
#[derive(Clone, Debug)]
pub struct UploadBudget {
    /// `None`: unbounded.
    inner: Option<Arc<Inner>>,
    max_body: u32,
    wait: Duration,
}

impl UploadBudget {
    /// A budget of `total` bytes (`None`: unbounded) for bodies of at most `max_body`
    /// bytes, raised when needed so that one such body fits beside the part kept for
    /// small ones.
    pub fn new(total: Option<usize>, max_body: usize, wait: Duration) -> Self {
        let max_body = units(max_body);
        let inner = total.map(|total| {
            let reserve = small_reserve(total);
            let shared = units(total - reserve).max(max_body);
            Arc::new(Inner {
                ledger: Mutex::new(Ledger {
                    shared,
                    per_caller: (shared - shared / 4).max(max_body),
                    reserve: units(reserve),
                    reserve_held: 0,
                    max_json: u32::MAX,
                    shares: HashMap::new(),
                    next_id: 0,
                    parsing: None,
                    queue: VecDeque::new(),
                }),
                freed: tokio::sync::Notify::new(),
            })
        });
        Self {
            inner,
            max_body,
            wait,
        }
    }

    /// The budget [`GatewayConfig`] asks for.
    pub fn from_config(config: &GatewayConfig) -> Self {
        if let Some(mb) = config.max_inflight_upload_mb.filter(|mb| *mb != 0) {
            let needed = config.max_json_decoded_mb.max(config.max_upload_mb);
            let total = mb.saturating_mul(MIB);
            if total - small_reserve(total) < needed.saturating_mul(MIB) {
                tracing::warn!(
                    max_inflight_upload_mb = mb,
                    max_upload_mb = config.max_upload_mb,
                    max_json_decoded_mb = config.max_json_decoded_mb,
                    "MAX_INFLIGHT_UPLOAD_MB is too low for one upload of MAX_UPLOAD_MB, or \
                     one JSON body of MAX_JSON_DECODED_MB, next to the part kept for small \
                     bodies ({} MiB, at most an eighth): it is raised to what the upload \
                     needs, and JSON bodies under MAX_JSON_DECODED_MB may be refused",
                    SMALL_RESERVE_BYTES / MIB
                );
            }
        }
        let budget = Self::new(
            config.inflight_upload_bytes(),
            config.max_upload_bytes(),
            UPLOAD_BUDGET_WAIT,
        );
        if let Some(inner) = &budget.inner {
            let max_json = usize::try_from(config.max_json_decoded_bytes()).unwrap_or(usize::MAX);
            inner.ledger().max_json = units(max_json);
        }
        budget
    }

    /// The share of a request about to send a body: nothing yet. `declared` is its
    /// `Content-Length`, `caller` whose body it is (`None`: not limited), and `json`
    /// whether it will be parsed. Given back when the last clone drops.
    pub fn open(
        &self,
        caller: Option<u64>,
        declared: Option<u64>,
        json: bool,
    ) -> UploadReservation {
        let id = self.inner.as_ref().map_or(0, |inner| {
            let mut ledger = inner.ledger();
            let body = declared.map_or(self.max_body, |d| {
                units(usize::try_from(d).unwrap_or(usize::MAX)).min(self.max_body)
            });
            let most = if json { ledger.json_most(body) } else { body };
            // An unknown length may turn out to be small.
            let small = declared.is_none() || body <= SMALL_BODY_UNITS;
            let id = ledger.next_id;
            ledger.next_id += 1;
            ledger.shares.insert(
                id,
                Share {
                    caller,
                    held: 0,
                    small: false,
                    small_max: if small { SMALL_BODY_UNITS } else { 0 },
                    body,
                    most,
                    json,
                },
            );
            id
        });
        UploadReservation(Arc::new(Reserved {
            budget: self.clone(),
            id,
            held: AtomicU32::new(0),
        }))
    }
}

#[derive(Debug)]
struct Reserved {
    budget: UploadBudget,
    id: u64,
    /// What the ledger says is held, to answer without its lock.
    held: AtomicU32,
}

impl Drop for Reserved {
    fn drop(&mut self) {
        if let Some(inner) = &self.budget.inner {
            inner.free(|ledger| ledger.release(self.id));
        }
    }
}

/// One request's share of the [`UploadBudget`], given back when its last clone drops.
#[derive(Debug, Clone)]
pub struct UploadReservation(Arc<Reserved>);

impl UploadReservation {
    /// Try `change` now and each time something is given back, for `wait`.
    async fn until(
        &self,
        wait: Duration,
        mut change: impl FnMut(&mut Ledger, u64) -> bool,
    ) -> Result<(), GatewayError> {
        let Some(inner) = &self.0.budget.inner else {
            return Ok(());
        };
        let mut attempt = || {
            let mut ledger = inner.ledger();
            let done = change(&mut ledger, self.0.id);
            if done && let Some(share) = ledger.shares.get(&self.0.id) {
                self.0.held.store(share.held, Ordering::Relaxed);
            }
            done
        };
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            // Listen before looking, not to miss what is given back in between.
            let mut freed = std::pin::pin!(inner.freed.notified());
            freed.as_mut().enable();
            if attempt() {
                return Ok(());
            }
            if tokio::time::timeout_at(deadline, freed).await.is_err() {
                return Err(GatewayError::Overloaded(
                    "the gateway is holding as many uploads as it can; retry later".into(),
                ));
            }
        }
    }

    /// Grow the share until it covers `bytes`; it never shrinks. Waits when other
    /// requests need the room, then fails with a 503. What could not fit an idle gateway
    /// is a 413 at once.
    pub async fn cover(&self, bytes: u64) -> Result<(), GatewayError> {
        let wanted = units(usize::try_from(bytes).unwrap_or(usize::MAX));
        if wanted <= self.0.held.load(Ordering::Relaxed) {
            return Ok(());
        }
        let Some(inner) = &self.0.budget.inner else {
            return Ok(());
        };
        let shared = inner.ledger().shared;
        if wanted > shared {
            return Err(GatewayError::TooLarge(format!(
                "the JSON body takes more memory once parsed than the {} MiB the gateway \
                 may hold for uploads (MAX_INFLIGHT_UPLOAD_MB); nothing was ingested. Send \
                 the documents in several requests, or upload them as a file (multipart \
                 `file` field)",
                shared / 1024
            )));
        }
        self.until(self.0.budget.wait, |ledger, id| ledger.grow(id, wanted))
            .await
    }

    /// [`UploadReservation::cover`] for `bytes` on top of what is held.
    pub async fn cover_more(&self, bytes: u64) -> Result<(), GatewayError> {
        let held = u64::from(self.0.held.load(Ordering::Relaxed)) * UNIT as u64;
        self.cover(held.saturating_add(bytes)).await
    }

    /// Say that the body holds JSON to parse, when that was not known from the start.
    pub async fn expect_json(&self) -> Result<(), GatewayError> {
        self.until(self.0.budget.wait, |ledger, id| {
            let Some(share) = ledger.shares.get(&id).copied() else {
                return false;
            };
            let share = Share {
                json: true,
                most: share.most.max(ledger.json_most(share.body)),
                ..share
            };
            ledger.change(id, share, ledger.parsing)
        })
        .await
    }

    /// Say that the whole body was received, so no more than what is held is needed for
    /// it.
    pub fn body_read(&self) {
        let Some(inner) = &self.0.budget.inner else {
            return;
        };
        inner.free(|ledger| {
            let Some(mut share) = ledger.shares.get(&self.0.id).copied() else {
                return;
            };
            share.body = share.received();
            share.most = share.held;
            if share.json {
                share.most = share.held.max(ledger.json_most(share.body));
                if share.body <= SMALL_BODY_UNITS {
                    share.small_max = SMALL_PARSE_UNITS;
                }
            }
            ledger.shares.insert(self.0.id, share);
        });
    }

    /// Wait for the turn of this JSON body to be parsed, unless it is small.
    pub async fn start_parse(&self) -> Result<(), GatewayError> {
        if self.0.held.load(Ordering::Relaxed) <= SMALL_BODY_UNITS {
            return Ok(());
        }
        self.turn().await
    }

    async fn turn(&self) -> Result<(), GatewayError> {
        self.until(self.0.budget.wait * 2, Ledger::take_turn).await
    }

    /// [`UploadReservation::cover`] for what a body being parsed takes. Blocks: call it
    /// from the blocking pool.
    pub fn cover_blocking(&self, bytes: u64) -> Result<(), GatewayError> {
        let wanted = units(usize::try_from(bytes).unwrap_or(usize::MAX));
        if wanted <= self.0.held.load(Ordering::Relaxed) || self.0.budget.inner.is_none() {
            return Ok(());
        }
        tokio::runtime::Handle::current().block_on(async {
            // A small body that turns out to take a lot waits for its turn too.
            if wanted > SMALL_PARSE_UNITS {
                self.turn().await?;
            }
            self.cover(bytes).await
        })
    }

    /// Say that the body was parsed, or did not have to be: it will take no more, and
    /// the next one may be.
    pub fn settle(&self) {
        if let Some(inner) = &self.0.budget.inner {
            inner.free(|ledger| ledger.settle(self.0.id));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_millis(50);

    /// `mib` MiB for any body, and an eighth on top for small ones.
    fn budget(mib: usize, max_body: usize) -> UploadBudget {
        UploadBudget::new(Some(mib * MIB * 8 / 7), max_body * MIB, WAIT)
    }

    fn mib(n: usize) -> u64 {
        (n * MIB) as u64
    }

    fn overloaded(result: Result<(), GatewayError>) {
        let err = result.expect_err("no room");
        assert_eq!(err.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(err.code(), "overloaded");
    }

    #[tokio::test]
    async fn a_declared_length_holds_nothing_until_its_bytes_arrive() {
        let budget = budget(120, 100);
        let idle: Vec<_> = (0..50)
            .map(|i| budget.open(Some(i), Some(mib(100)), i % 2 == 0))
            .collect();
        // Two that drip a little of it do not count for more than that.
        for dripping in &idle[..2] {
            dripping.cover(mib(2)).await.unwrap();
        }
        let upload = budget.open(Some(99), Some(mib(90)), false);
        upload.cover(mib(90)).await.unwrap();
    }

    #[tokio::test]
    async fn a_body_that_fits_alone_always_does() {
        // Configured below the upload limit.
        let budget = UploadBudget::new(Some(MIB / 2), MIB, WAIT);
        let full = budget.open(None, None, false);
        full.cover(mib(1)).await.unwrap();
        let other = budget.open(None, Some(mib(1)), false);
        // What is kept for small bodies is separate, and small too.
        other.cover(1024).await.unwrap();
        overloaded(other.cover(mib(1)).await);
        drop(full);
        other.cover(mib(1)).await.unwrap();
        // Off: everything fits.
        let off = UploadBudget::new(None, MIB, WAIT);
        let held: Vec<_> = (0..8).map(|_| off.open(Some(1), None, true)).collect();
        for share in &held {
            share.start_parse().await.unwrap();
            share.cover(mib(100)).await.unwrap();
        }
    }

    #[tokio::test]
    async fn bodies_that_exceed_the_budget_together_finish_one_after_the_other() {
        let budget = UploadBudget::new(Some(115 * MIB), 60 * MIB, Duration::from_secs(20));
        let uploads = (0..8).map(|i| {
            let share = budget.open(Some(i), Some(mib(60)), false);
            tokio::spawn(async move {
                for received in 1..=60 {
                    share.cover(mib(received)).await?;
                    tokio::task::yield_now().await;
                }
                share.body_read();
                Ok::<_, GatewayError>(())
            })
        });
        for upload in uploads.collect::<Vec<_>>() {
            upload.await.unwrap().unwrap();
        }
    }

    #[tokio::test]
    async fn small_bodies_get_in_while_large_ones_hold_the_rest() {
        let budget = budget(70, 70);
        let large = budget.open(None, Some(mib(70)), false);
        large.cover(mib(70)).await.unwrap();
        for declared in [Some(mib(1)), None] {
            let small = budget.open(Some(1), declared, true);
            small.cover(mib(1)).await.unwrap();
            small.body_read();
            small.start_parse().await.unwrap();
            small.cover(mib(6)).await.unwrap();
            // It cannot take what is kept for the others.
            overloaded(small.cover(mib(9)).await);
        }
        let medium = budget.open(Some(1), Some(mib(2)), false);
        overloaded(medium.cover(1024).await);
    }

    #[tokio::test]
    async fn one_caller_leaves_room_for_the_others() {
        let budget = budget(80, 40);
        let bodies: Vec<_> = (0..4)
            .map(|_| budget.open(Some(1), Some(mib(20)), false))
            .collect();
        for body in &bodies[..3] {
            body.cover(mib(20)).await.unwrap();
        }
        overloaded(bodies[3].cover(mib(20)).await);
        let other = budget.open(Some(2), Some(mib(20)), false);
        other.cover(mib(20)).await.unwrap();
        drop(other);
        // The operator's own has the whole budget.
        let own = budget.open(None, Some(mib(20)), false);
        own.cover(mib(20)).await.unwrap();
    }

    #[tokio::test]
    async fn json_bodies_are_parsed_one_at_a_time_in_the_order_they_came() {
        let budget = UploadBudget::new(Some(115 * MIB), 20 * MIB, Duration::from_secs(20));
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut parses = Vec::new();
        for i in 0..10 {
            let share = budget.open(Some(i), Some(mib(5)), true);
            // All were received before the first is parsed.
            share.cover(mib(5)).await.unwrap();
            share.body_read();
            let order = order.clone();
            parses.push(tokio::spawn(async move {
                share.start_parse().await?;
                order.lock().unwrap().push(i);
                for parsed in 6..=45 {
                    share.cover(mib(parsed)).await?;
                    tokio::task::yield_now().await;
                }
                share.settle();
                Ok::<_, GatewayError>(())
            }));
            tokio::task::yield_now().await;
        }
        for parse in parses {
            parse.await.unwrap().unwrap();
        }
        assert_eq!(*order.lock().unwrap(), (0..10).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn what_could_never_fit_is_a_413_and_everything_is_given_back() {
        let budget = budget(16, 1);
        let share = budget.open(Some(1), Some(mib(1)), true);
        let err = share.cover(mib(17)).await.unwrap_err();
        assert_eq!(err.status(), axum::http::StatusCode::PAYLOAD_TOO_LARGE);
        share.cover(mib(3)).await.unwrap();
        let clone = share.clone();
        drop(share);
        assert_eq!(budget.inner.as_ref().unwrap().ledger().shares.len(), 1);
        drop(clone);
        let ledger = budget.inner.as_ref().unwrap().ledger();
        assert!(ledger.shares.is_empty() && ledger.queue.is_empty());
        assert_eq!((ledger.reserve_held, ledger.parsing), (0, None));
    }

    #[tokio::test]
    async fn a_body_that_leaves_the_queue_gives_its_turn_away() {
        let budget = budget(100, 20);
        let open = async |caller| {
            let share = budget.open(Some(caller), Some(mib(2)), true);
            share.cover(mib(2)).await.unwrap();
            share.body_read();
            share
        };
        let (first, second, third) = (open(1).await, open(2).await, open(3).await);
        first.start_parse().await.unwrap();
        overloaded(second.start_parse().await);
        let waits = tokio::spawn(async move { third.start_parse().await.map(|()| third) });
        tokio::task::yield_now().await;
        drop(second);
        first.settle();
        waits.await.unwrap().unwrap();
    }
}
