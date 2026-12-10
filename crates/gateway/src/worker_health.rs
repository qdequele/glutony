//! `workers.fetch` in `GET /health`: whether the workers can resolve what they fetch.
//!
//! The workers probe their DNS every minute and report to the control plane
//! (`/internal/workers/egress`). A background task here reads the aggregate every
//! [`REFRESH_INTERVAL`]; `/health` only reads the last value, so it stays as cheap as
//! it was and never waits on the control plane.

use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::state::ControlPlaneClient;

/// Time between two reads of the control plane.
pub const REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// A value older than this (three missed reads) is shown as [`FetchStatus::Unknown`].
const STALE_AFTER: Duration = Duration::from_secs(90);

/// What the workers' latest probes add up to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FetchStatus {
    /// Every worker that reported recently resolved its probe host.
    Ok,
    /// At least one could not: URL refs and scheduled sources fail on it.
    Failing,
    /// Nothing recent to go on: no worker probes, or the control plane did not answer.
    #[default]
    #[serde(other)]
    Unknown,
}

/// The last aggregate read, shared by the refresher and `/health`.
#[derive(Debug, Clone, Default)]
pub struct WorkerHealth(Arc<RwLock<Option<(FetchStatus, Instant)>>>);

impl WorkerHealth {
    /// The status `/health` shows at `now`.
    pub fn fetch(&self, now: Instant) -> FetchStatus {
        match *self.0.read().unwrap_or_else(|p| p.into_inner()) {
            Some((status, at)) if now.saturating_duration_since(at) < STALE_AFTER => status,
            _ => FetchStatus::Unknown,
        }
    }

    /// Record a status read at `at`.
    pub fn set(&self, status: FetchStatus, at: Instant) {
        *self.0.write().unwrap_or_else(|p| p.into_inner()) = Some((status, at));
    }

    /// Read the control plane once. A control plane that does not answer leaves
    /// [`FetchStatus::Unknown`]: the gateway cannot tell.
    pub async fn refresh(&self, control_plane: &ControlPlaneClient) {
        let status = match control_plane.worker_fetch_status().await {
            Ok(status) => status,
            Err(e) => {
                tracing::debug!(error = %e, "could not read the workers' egress probes");
                FetchStatus::Unknown
            }
        };
        self.set(status, Instant::now());
    }

    /// Refresh every [`REFRESH_INTERVAL`], forever.
    pub async fn run(self, control_plane: ControlPlaneClient) {
        let mut previous = FetchStatus::Unknown;
        loop {
            self.refresh(&control_plane).await;
            let now = self.fetch(Instant::now());
            if now == FetchStatus::Failing && previous != FetchStatus::Failing {
                tracing::error!(
                    "workers report they cannot resolve host names: URL refs and scheduled \
                     sources will fail (control plane: GET /internal/workers/egress)"
                );
            }
            previous = now;
            tokio::time::sleep(REFRESH_INTERVAL).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn nothing_read_is_unknown_and_a_stale_value_expires() {
        let health = WorkerHealth::default();
        let now = Instant::now();
        assert_eq!(health.fetch(now), FetchStatus::Unknown);
        health.set(FetchStatus::Failing, now);
        assert_eq!(health.fetch(now), FetchStatus::Failing);
        assert_eq!(
            health.fetch(now + STALE_AFTER + Duration::from_secs(1)),
            FetchStatus::Unknown
        );
    }

    #[test]
    fn a_status_this_gateway_does_not_know_reads_as_unknown() {
        let s: FetchStatus = serde_json::from_str(r#""degraded""#).unwrap();
        assert_eq!(s, FetchStatus::Unknown);
    }

    #[tokio::test]
    async fn the_refresh_reads_the_control_plane_aggregate() {
        let cp = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/internal/workers/egress"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "fetch": "failing",
                "workers": [{"worker": "workers-io/x", "task_queue": "workers-io",
                             "probe_host": "example.com", "ok": false,
                             "error": "Temporary failure in name resolution", "age_secs": 3}]
            })))
            .mount(&cp)
            .await;
        let health = WorkerHealth::default();
        health
            .refresh(&ControlPlaneClient::new(cp.uri(), reqwest::Client::new()))
            .await;
        assert_eq!(health.fetch(Instant::now()), FetchStatus::Failing);

        // A control plane that does not answer: unknown, not ok.
        health
            .refresh(&ControlPlaneClient::new(
                "http://127.0.0.1:9",
                reqwest::Client::new(),
            ))
            .await;
        assert_eq!(health.fetch(Instant::now()), FetchStatus::Unknown);
    }
}
