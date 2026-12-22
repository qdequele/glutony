//! Counting the tries of an activity apart from Temporal's attempts.
//!
//! An activity that finds no memory on this worker ends, so that it holds nothing and
//! leaves its slot, and comes back later. For Temporal that is a failed attempt like any
//! other. So the workflow lets it have as many attempts as it takes, and the activity
//! counts the ones that were real tries itself, in its heartbeat details, which Temporal
//! hands to the next attempt.
//!
//! An activity scheduled by a worker that limited the attempts keeps Temporal's count:
//! see [`Tries::counted`].

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use meili_ingest_plugin_sdk::{MemoryLease, MemoryPool, PluginError, RetryConfig};
use serde::{Deserialize, Serialize};
use temporalio_common::RetryPolicy;
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::{ActivityCloseTimeouts, ApplicationFailure};
use uuid::Uuid;

use crate::dag::retry_params;

/// How long an activity keeps coming back for memory before it fails.
pub const LONGEST_WAIT: Duration = Duration::from_secs(12 * 3_600);

/// How long an activity may take in all, besides its tries: waiting for a slot of a worker
/// with a long queue, and for memory.
const LONGEST_QUEUE: Duration = Duration::from_secs(3 * 24 * 3_600);

/// How long the first step in line waits in place for memory in the middle of its work.
const WAIT_IN_PLACE: Duration = Duration::from_secs(5);

/// When the first in line for memory comes back, and how much later each one behind it.
const COME_BACK: Duration = Duration::from_secs(1);

/// Latest an activity waiting for memory comes back, however long the line.
const COME_BACK_MAX: Duration = Duration::from_secs(5 * 60);

/// Least time before an activity whose attempts are limited is tried again when it found no
/// memory. Spread up to three times that, so that those refused together come back apart.
const LIMITED_DELAY: Duration = Duration::from_secs(20);

/// Longest time between two attempts that Temporal chooses itself, after a worker was
/// lost. A worker that predates the counting uses it for every failure.
const LONGEST_INTERVAL: Duration = Duration::from_secs(10 * 60);

/// Key of the [`Record`] in heartbeat details.
pub(crate) const RECORD_KEY: &str = "tries";

/// What an attempt leaves for the next one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// Tries that started working, the running one included.
    #[serde(default)]
    pub count: u32,
    /// Memory it was refused, in bytes ([`MemoryLease::need`]).
    #[serde(default)]
    pub memory: u64,
    /// Since when it only waits for memory, in seconds since the epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_since: Option<u64>,
}

impl Record {
    /// The record of the previous attempt, empty for the first one and for the details of
    /// a worker that kept none.
    pub(crate) fn previous(ctx: &ActivityContext) -> Self {
        match ctx.heartbeat_details().deserialize::<serde_json::Value>() {
            Ok(Some(details)) => details
                .get(RECORD_KEY)
                .and_then(|r| Self::deserialize(r).ok())
                .unwrap_or_default(),
            Ok(None) => Self::default(),
            Err(e) => {
                tracing::debug!(error = %e, "ignoring undecodable heartbeat details");
                Self::default()
            }
        }
    }
}

/// How an attempt ended without a result, and what its successor has to know.
#[derive(Debug)]
pub struct Verdict {
    /// Why.
    pub error: PluginError,
    /// It is not tried again, whatever the error says.
    pub last: bool,
    /// When it is tried again; `None` leaves it to the retry policy.
    pub retry_in: Option<Duration>,
    /// For the next attempt.
    pub record: Record,
}

/// The tries of one activity, as seen by its running attempt.
#[derive(Debug, Clone)]
pub struct Tries {
    /// `None` when Temporal counts them.
    retry: Option<RetryConfig>,
    before: Record,
    /// Temporal's own count.
    attempt: u32,
    key: Uuid,
}

impl Tries {
    /// The tries of the activity `ctx` runs, which works on `key`. `retry` is what it is
    /// given, `None` when Temporal counts its attempts.
    pub fn new(ctx: &ActivityContext, retry: Option<RetryConfig>, key: Uuid) -> Self {
        Self {
            retry,
            before: Record::previous(ctx),
            attempt: ctx.info().attempt,
            key,
        }
    }

    /// Whether they are counted here. Otherwise an attempt that ends for want of memory
    /// uses up one of the few it has.
    pub fn counted(&self) -> bool {
        self.retry.is_some()
    }

    fn most(&self) -> u32 {
        let most = |retry| retry_params(retry).maximum_attempts;
        self.retry.as_ref().map_or(u32::MAX, most)
    }

    /// Number of the running try, from 1.
    pub fn number(&self) -> u32 {
        match self.retry {
            Some(_) => self.before.count.saturating_add(1),
            None => self.attempt,
        }
    }

    /// What to record before any work, so that a try which takes the worker down counts.
    /// Fails when that already happened to all of them.
    pub fn start(&self) -> Result<Record, PluginError> {
        if self.before.count >= self.most() {
            return Err(PluginError::NonRetryable(format!(
                "given up after {} tries: during the last one the worker stopped, or did not \
                 answer any more",
                self.before.count
            )));
        }
        Ok(Record {
            count: self.number(),
            memory: self.before.memory,
            waiting_since: None,
        })
    }

    /// The lease of this attempt, which keeps its turn from one to the next.
    pub fn lease(&self, pool: &MemoryPool, cancelled: Arc<AtomicBool>) -> MemoryLease {
        pool.lease_with_turn(self.key, self.before.memory, cancelled, WAIT_IN_PLACE)
    }

    /// Whether `error` is only that `memory` found no room.
    pub fn found_no_room(error: &PluginError, memory: &MemoryLease) -> bool {
        error.is_retryable() && memory.was_refused()
    }

    /// Keep the turn of `memory`, which found no room, and say when to come back.
    pub fn come_back(&self, memory: &MemoryLease) -> Duration {
        let ahead = u32::try_from(memory.ahead()).unwrap_or(u32::MAX);
        let delay = COME_BACK
            .saturating_mul(ahead.saturating_add(1))
            .min(COME_BACK_MAX);
        // Not all at once.
        let spread = u32::from(Uuid::new_v4().as_bytes()[0]);
        let delay = delay / 2 + delay / 2 * spread / 255;
        memory.comes_back_in(delay);
        delay
    }

    /// What follows from `error`. `stopping`: the worker is shutting down, which is what
    /// cancelled the attempt.
    pub fn settle(&self, error: PluginError, memory: &MemoryLease, stopping: bool) -> Verdict {
        let Some(retry) = &self.retry else {
            // One of a few attempts was used up: the next one waits for longer.
            let retry_in = Self::found_no_room(&error, memory).then(|| {
                let spread = u32::from(Uuid::new_v4().as_bytes()[0]);
                LIMITED_DELAY + LIMITED_DELAY * 2 * spread / 255
            });
            return Verdict {
                error,
                last: false,
                retry_in,
                record: self.before,
            };
        };
        if stopping && matches!(error, PluginError::Cancelled) {
            return Verdict {
                error: PluginError::Retryable("the worker is shutting down".into()),
                last: false,
                retry_in: Some(COME_BACK),
                record: self.before,
            };
        }
        if Self::found_no_room(&error, memory) {
            let why = match error {
                PluginError::Retryable(why) => why,
                other => other.to_string(),
            };
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let since = self.before.waiting_since.unwrap_or(now);
            if now.saturating_sub(since) >= LONGEST_WAIT.as_secs() {
                return Verdict {
                    error: PluginError::NonRetryable(format!(
                        "given up after {} h without room for it: {why}",
                        LONGEST_WAIT.as_secs() / 3_600
                    )),
                    last: true,
                    retry_in: None,
                    record: self.before,
                };
            }
            return Verdict {
                error: PluginError::Retryable(why),
                last: false,
                retry_in: Some(self.come_back(memory)),
                // Waiting is not a try.
                record: Record {
                    count: self.before.count,
                    memory: memory.need(),
                    waiting_since: Some(since),
                },
            };
        }
        let last = self.number() >= self.most();
        Verdict {
            retry_in: (error.is_retryable() && !last).then(|| delay_after(retry, self.number())),
            error,
            last,
            record: Record {
                count: self.number(),
                memory: self.before.memory,
                waiting_since: None,
            },
        }
    }
}

/// The delay after try number `tried`: what Temporal makes of the same retry policy.
fn delay_after(retry: &RetryConfig, tried: u32) -> Duration {
    let params = retry_params(retry);
    // Temporal takes no interval for 1 s, and grows one up to 100 times.
    let first = params.initial_interval_secs.max(1) as f64;
    let doublings = i32::try_from(tried.saturating_sub(1)).unwrap_or(i32::MAX);
    let grown = params.backoff_coefficient.powi(doublings).min(100.0);
    Duration::try_from_secs_f64(first * grown).unwrap_or(LONGEST_INTERVAL)
}

/// Timeouts and policy of an activity that counts its tries: each may take
/// `start_to_close`.
pub fn counted_options(
    retry: &RetryConfig,
    start_to_close: Duration,
) -> (ActivityCloseTimeouts, RetryPolicy) {
    let params = retry_params(retry);
    let tries = (1..=params.maximum_attempts.min(1_000)).fold(Duration::ZERO, |sum, tried| {
        sum.saturating_add(start_to_close)
            .saturating_add(delay_after(retry, tried))
    });
    let timeouts = ActivityCloseTimeouts::ScheduleAndStartToClose {
        // A century is as good as any longer time, and fits the protocol.
        schedule_to_close: LONGEST_QUEUE
            .saturating_add(tries)
            .min(Duration::from_secs(100 * 365 * 24 * 3_600)),
        start_to_close,
    };
    // Only used when an attempt did not answer, and by workers that do not count: growing
    // even when the step's own does not, so that they do not retry every second for days.
    let first = Duration::from_secs(params.initial_interval_secs.max(1));
    let policy = RetryPolicy::builder()
        .maximum_attempts(0)
        .initial_interval(first)
        .backoff_coefficient(2.0)
        .maximum_interval(LONGEST_INTERVAL.max(first))
        .build();
    (timeouts, policy)
}

/// Whether `ctx` runs an activity whose attempts Temporal limits.
pub fn is_limited(ctx: &ActivityContext) -> bool {
    let policy = ctx.info().retry_policy.as_ref();
    policy.is_some_and(|p| p.maximum_attempts() > 0)
}

/// The failure of an activity that has nothing else to tell than its [`Verdict`].
pub fn failure(verdict: &Verdict) -> ActivityError {
    if matches!(verdict.error, PluginError::Cancelled) {
        return ActivityError::cancelled();
    }
    let message = meili_ingest_usage::clean_error(&verdict.error.to_string());
    ActivityError::application(
        ApplicationFailure::builder(anyhow::anyhow!(message))
            .non_retryable(verdict.last || !verdict.error.is_retryable())
            .maybe_next_retry_delay(verdict.retry_in)
            .build(),
    )
}

/// Record `record` for the next attempt.
pub async fn heartbeat(ctx: &ActivityContext, record: Record) {
    let details = serde_json::json!({ RECORD_KEY: record });
    if let Err(e) = ctx.record_heartbeat(details).await {
        tracing::debug!(error = %e, "heartbeat failed");
    }
}

/// Run `work` as one attempt of an activity without heartbeats of its own. It gets the
/// lease to draw from, and must have let go of what it holds when it returns.
pub async fn run<T, F>(
    ctx: &ActivityContext,
    pool: &MemoryPool,
    retry: RetryConfig,
    key: Uuid,
    work: impl Fn(MemoryLease) -> F,
) -> Result<T, ActivityError>
where
    F: Future<Output = Result<T, PluginError>>,
{
    let tries = Tries::new(ctx, (!is_limited(ctx)).then_some(retry), key);
    let started = tokio::time::Instant::now();
    let record = tries.start().map_err(|error| {
        failure(&Verdict {
            error,
            last: true,
            retry_in: None,
            record: Record::default(),
        })
    })?;
    if tries.counted() {
        heartbeat(ctx, record).await;
    }
    loop {
        let memory = tries.lease(pool, Arc::default());
        let error = match work(memory.clone()).await {
            Ok(out) => return Ok(out),
            Err(e) => e,
        };
        if !tries.counted()
            && Tries::found_no_room(&error, &memory)
            && started.elapsed() < meili_ingest_plugin_sdk::memory::DEFAULT_WAIT
        {
            let delay = tries.come_back(&memory);
            drop(memory);
            tokio::time::sleep(delay).await;
            continue;
        }
        let verdict = tries.settle(error, &memory, false);
        if tries.counted() {
            heartbeat(ctx, verdict.record).await;
        }
        return Err(failure(&verdict));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meili_ingest_plugin_sdk::types::Backoff;

    fn tries(before: Record, max_attempts: u32) -> Tries {
        Tries {
            retry: Some(RetryConfig {
                max_attempts,
                ..Default::default()
            }),
            before,
            attempt: 57,
            key: Uuid::new_v4(),
        }
    }

    fn refused(tries: &Tries, pool: &MemoryPool) -> (PluginError, MemoryLease) {
        let lease = tries.lease(pool, Arc::default());
        lease.shrink(0);
        let holder = pool.lease(Arc::default());
        holder.grow_blocking(pool.capacity()).expect("empty pool");
        // Someone is ahead, so it does not wait.
        let ahead = pool.lease_waiting(Arc::default(), Duration::ZERO);
        ahead.grow_blocking(pool.capacity()).expect_err("full");
        let error = lease.grow_blocking(pool.capacity()).expect_err("full");
        (error, lease)
    }

    #[test]
    fn waiting_for_memory_is_not_a_try() {
        let pool = MemoryPool::new(1_000);
        let t = tries(
            Record {
                count: 2,
                ..Default::default()
            },
            3,
        );
        let (error, lease) = refused(&t, &pool);
        let verdict = t.settle(error, &lease, false);
        assert!(!verdict.last);
        assert_eq!(verdict.record.count, 2);
        assert_eq!(verdict.record.memory, 1_000);
        assert!(verdict.record.waiting_since.is_some());
        let delay = verdict.retry_in.expect("comes back");
        assert!(delay <= Duration::from_secs(2), "{delay:?}");
    }

    #[test]
    fn waiting_for_memory_ends_with_a_clear_failure() {
        let pool = MemoryPool::new(1_000);
        let t = tries(
            Record {
                waiting_since: Some(1),
                ..Default::default()
            },
            3,
        );
        let (error, lease) = refused(&t, &pool);
        let verdict = t.settle(error, &lease, false);
        assert!(verdict.last);
        let message = verdict.error.to_string();
        assert!(message.contains("after 12 h"), "{message}");
        assert!(message.contains("WORKER_MEMORY_BUDGET_MB"), "{message}");
    }

    #[test]
    fn real_failures_follow_the_steps_retry_policy() {
        let lease = MemoryLease::unlimited();
        let after = |count, error: PluginError| {
            let before = Record {
                count,
                ..Default::default()
            };
            tries(before, 3).settle(error, &lease, false)
        };
        let secs = |v: &Verdict| v.retry_in.map(|d| d.as_secs());
        let first = after(0, PluginError::Retryable("x".into()));
        assert_eq!(
            (first.last, secs(&first), first.record.count),
            (false, Some(1), 1)
        );
        let second = after(1, PluginError::Retryable("x".into()));
        assert_eq!(
            (second.last, secs(&second), second.record.count),
            (false, Some(2), 2)
        );
        let third = after(2, PluginError::Retryable("x".into()));
        assert_eq!((third.last, secs(&third)), (true, None));
        assert_eq!(third.error.to_string(), "retryable: x");
        let permanent = after(0, PluginError::NonRetryable("x".into()));
        assert_eq!(secs(&permanent), None);
    }

    #[test]
    fn the_delays_are_the_ones_temporal_takes() {
        let delays = |backoff, initial_interval_secs| {
            let retry = RetryConfig {
                max_attempts: 20,
                backoff,
                initial_interval_secs,
            };
            [1, 2, 3, 12].map(|tried| delay_after(&retry, tried).as_secs())
        };
        assert_eq!(delays(Backoff::Exponential, 2), [2, 4, 8, 200]);
        assert_eq!(delays(Backoff::Linear, 5), [5, 5, 5, 5]);
        assert_eq!(delays(Backoff::None, 9), [1, 1, 1, 1]);
    }

    #[test]
    fn a_worker_lost_during_every_try_ends_the_step() {
        let lost = |count| {
            let before = Record {
                count,
                ..Default::default()
            };
            tries(before, 3).start()
        };
        assert_eq!(lost(2).expect("a third try").count, 3);
        assert!(matches!(lost(3), Err(PluginError::NonRetryable(_))));
    }

    #[test]
    fn a_worker_that_shuts_down_costs_no_try() {
        let t = tries(Record::default(), 1);
        let lease = MemoryLease::unlimited();
        let verdict = t.settle(PluginError::Cancelled, &lease, true);
        assert!(!verdict.last && verdict.error.is_retryable());
        assert_eq!(verdict.record.count, 0);
        let cancelled = t.settle(PluginError::Cancelled, &lease, false);
        assert!(matches!(cancelled.error, PluginError::Cancelled));
    }

    #[test]
    fn any_retry_policy_gives_timeouts_temporal_takes() {
        let retry = RetryConfig {
            max_attempts: u32::MAX,
            backoff: Backoff::Exponential,
            initial_interval_secs: u64::MAX,
        };
        let (timeouts, _) = counted_options(&retry, Duration::from_secs(u64::MAX / 2));
        let ActivityCloseTimeouts::ScheduleAndStartToClose {
            schedule_to_close, ..
        } = timeouts
        else {
            panic!("{timeouts:?}")
        };
        assert!(schedule_to_close <= Duration::from_secs(100 * 365 * 24 * 3_600));
    }
}
