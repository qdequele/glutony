//! How long a script may still run.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The three things that end a running script besides its own end: the document's time
/// budget, the step's, and a cancel.
#[derive(Debug)]
pub(crate) struct Clock {
    /// Start of the step; every deadline is measured from it.
    base: Instant,
    /// Nanoseconds after `base` at which the current document must stop.
    deadline: AtomicU64,
    /// The whole step's budget.
    step_budget: Duration,
    /// The activity's cancellation flag.
    cancelled: Arc<AtomicBool>,
}

impl Clock {
    pub(crate) fn new(step_budget: Duration, cancelled: Arc<AtomicBool>) -> Self {
        Self {
            base: Instant::now(),
            deadline: AtomicU64::new(u64::MAX),
            step_budget,
            cancelled,
        }
    }

    /// Give the next document `budget` from now.
    pub(crate) fn arm(&self, budget: Duration) {
        let end = self.base.elapsed().saturating_add(budget);
        self.deadline.store(nanos(end), Ordering::Relaxed);
    }

    /// Give back time the document did not spend itself.
    pub(crate) fn pause(&self, waited: Duration) {
        // Only the thread that runs the scripts writes it.
        let deadline = self.deadline.load(Ordering::Relaxed);
        self.deadline
            .store(deadline.saturating_add(nanos(waited)), Ordering::Relaxed);
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    /// Whether the step is past its budget.
    pub(crate) fn step_is_over(&self) -> bool {
        self.base.elapsed() >= self.step_budget
    }

    /// Whether the running script must stop.
    pub(crate) fn is_over(&self) -> bool {
        let elapsed = self.base.elapsed();
        nanos(elapsed) >= self.deadline.load(Ordering::Relaxed)
            || elapsed >= self.step_budget
            || self.is_cancelled()
    }

    /// Nanoseconds after the start of the step at which the document must stop.
    #[cfg(test)]
    pub(crate) fn deadline(&self) -> u64 {
        self.deadline.load(Ordering::Relaxed)
    }
}

/// A duration in nanoseconds, saturating at `u64::MAX` (about 584 years).
fn nanos(d: Duration) -> u64 {
    d.as_nanos().min(u128::from(u64::MAX)) as u64
}
