//! Whether the workers can reach what they fetch (`/internal/workers/egress`).
//!
//! A worker's network is not the gateway's: on a box where the workers run with a
//! tighter egress filter (systemd `IPAddressDeny=`), the gateway can be healthy while
//! every worker fails to resolve a host. Each worker resolves a probe host every
//! minute and posts the outcome here; the gateway reads the aggregate for
//! `GET /health`. Kept in memory: a report is a minute old at most, so a restart loses
//! nothing that the next round does not bring back.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use crate::{AppState, CpError, JsonBody};

/// A report older than this no longer counts: three missed rounds of a worker that
/// probes every minute.
pub const FRESH_FOR: Duration = Duration::from_secs(180);

/// Reports kept at most. A worker names itself once per process, so this only bounds
/// a misbehaving caller.
const MAX_WORKERS: usize = 1024;

/// Longest `worker`, `task_queue` or `probe_host` accepted, and the length an `error`
/// is cut to.
const MAX_FIELD: usize = 256;
const MAX_ERROR: usize = 512;

/// One worker's latest probe, as it posts it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EgressReport {
    /// The reporting worker process, unique per process (`<task queue>/<uuid>`).
    pub worker: String,
    /// The task queue it polls.
    pub task_queue: String,
    /// The host it tried to resolve (`FETCH_PROBE_HOST`).
    pub probe_host: String,
    /// The host resolved.
    pub ok: bool,
    /// Why it did not, when `ok` is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// What the workers' reports add up to.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FetchStatus {
    /// Every worker that reported recently resolved its probe host.
    Ok,
    /// At least one worker that reported recently could not.
    Failing,
    /// No recent report: no worker runs, none probes (`FETCH_PROBE_HOST=off`), or
    /// they cannot reach the control plane.
    Unknown,
}

/// One worker in the `GET` answer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerEgress {
    /// The report as posted.
    #[serde(flatten)]
    pub report: EgressReport,
    /// Seconds since it was posted.
    pub age_secs: u64,
}

/// `GET /internal/workers/egress`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EgressSummary {
    /// The aggregate the gateway's `/health` shows.
    pub fetch: FetchStatus,
    /// Recent reports, one per worker process.
    pub workers: Vec<WorkerEgress>,
}

/// The latest report of each worker, shared by the handlers.
#[derive(Debug, Clone, Default)]
pub struct EgressBoard(Arc<Mutex<HashMap<String, (EgressReport, Instant)>>>);

impl EgressBoard {
    /// Record `report`, replacing the worker's previous one, and forget stale ones.
    pub fn record(&self, report: EgressReport, now: Instant) {
        let mut map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        map.retain(|_, (_, at)| now.saturating_duration_since(*at) < FRESH_FOR);
        if map.len() >= MAX_WORKERS && !map.contains_key(&report.worker) {
            return;
        }
        map.insert(report.worker.clone(), (report, now));
    }

    /// The recent reports and their aggregate.
    pub fn summary(&self, now: Instant) -> EgressSummary {
        let map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let mut workers: Vec<WorkerEgress> = map
            .values()
            .filter(|(_, at)| now.saturating_duration_since(*at) < FRESH_FOR)
            .map(|(report, at)| WorkerEgress {
                report: report.clone(),
                age_secs: now.saturating_duration_since(*at).as_secs(),
            })
            .collect();
        workers.sort_by(|a, b| a.report.worker.cmp(&b.report.worker));
        let fetch = if workers.is_empty() {
            FetchStatus::Unknown
        } else if workers.iter().all(|w| w.report.ok) {
            FetchStatus::Ok
        } else {
            FetchStatus::Failing
        };
        EgressSummary { fetch, workers }
    }
}

/// `POST /internal/workers/egress` body [`EgressReport`] → 204.
pub async fn record_egress(
    State(state): State<AppState>,
    JsonBody(mut report): JsonBody<EgressReport>,
) -> Result<StatusCode, CpError> {
    for (name, value) in [
        ("worker", &report.worker),
        ("task_queue", &report.task_queue),
        ("probe_host", &report.probe_host),
    ] {
        if value.trim().is_empty() || value.len() > MAX_FIELD {
            return Err(CpError::Validation(format!(
                "{name} must be 1 to {MAX_FIELD} bytes"
            )));
        }
    }
    if report.ok {
        report.error = None;
    } else if let Some(error) = &mut report.error
        && error.len() > MAX_ERROR
    {
        let mut cut = MAX_ERROR;
        while !error.is_char_boundary(cut) {
            cut -= 1;
        }
        error.truncate(cut);
    }
    state.worker_egress.record(report, Instant::now());
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /internal/workers/egress` → [`EgressSummary`].
pub async fn get_egress(State(state): State<AppState>) -> Json<EgressSummary> {
    Json(state.worker_egress.summary(Instant::now()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(worker: &str, ok: bool) -> EgressReport {
        EgressReport {
            worker: worker.into(),
            task_queue: "workers-io".into(),
            probe_host: "example.com".into(),
            ok,
            error: (!ok).then(|| "Temporary failure in name resolution".into()),
        }
    }

    #[test]
    fn no_report_is_unknown() {
        assert_eq!(
            EgressBoard::default().summary(Instant::now()).fetch,
            FetchStatus::Unknown
        );
    }

    #[test]
    fn one_failing_worker_fails_the_aggregate() {
        let board = EgressBoard::default();
        let now = Instant::now();
        board.record(report("a", true), now);
        assert_eq!(board.summary(now).fetch, FetchStatus::Ok);
        board.record(report("b", false), now);
        let summary = board.summary(now);
        assert_eq!(summary.fetch, FetchStatus::Failing);
        assert_eq!(summary.workers.len(), 2);
        // A worker's next report replaces its last one.
        board.record(report("b", true), now);
        assert_eq!(board.summary(now).fetch, FetchStatus::Ok);
    }

    #[test]
    fn stale_reports_stop_counting() {
        let board = EgressBoard::default();
        let then = Instant::now();
        board.record(report("a", false), then);
        let later = then + FRESH_FOR + Duration::from_secs(1);
        assert_eq!(board.summary(later).fetch, FetchStatus::Unknown);
        assert!(board.summary(later).workers.is_empty());
    }
}
