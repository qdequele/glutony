//! Whether this worker can resolve the hosts it fetches.
//!
//! URL refs and scheduled sources are fetched by the workers, whose network may not be
//! the gateway's: a box can run the workers under a tighter egress filter (systemd
//! `IPAddressDeny=`) that also cuts them off from their DNS resolver. Then the gateway
//! answers `/health` while every `{"url": …}` job fails on its first step.
//!
//! Every [`PROBE_INTERVAL`] the worker resolves [`PROBE_HOST_ENV`] (default
//! [`DEFAULT_PROBE_HOST`]) through the system resolver, the very lookup the fetch guard
//! makes, logs when the outcome changes, and posts it to the control plane
//! (`POST /internal/workers/egress`). The gateway's `/health` reports the aggregate
//! as `workers.fetch`. Only a DNS lookup: no request is sent to the probe host.

use std::time::Duration;

use serde::Serialize;

/// Environment variable naming the host the worker resolves; `off` turns the probe off.
pub const PROBE_HOST_ENV: &str = "FETCH_PROBE_HOST";

/// Probe host when [`PROBE_HOST_ENV`] is unset: reserved for examples (RFC 2606),
/// resolvable from anywhere with public DNS, and never anyone's production.
pub const DEFAULT_PROBE_HOST: &str = "example.com";

/// Time between two probes.
pub const PROBE_INTERVAL: Duration = Duration::from_secs(60);

/// Longest wait for one lookup. glibc gives up on an unreachable resolver after about
/// 10 s (two attempts of 5 s); past that the probe counts as failed.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// The probe host from [`PROBE_HOST_ENV`]'s value: `None` when the probe is off.
pub fn probe_host(value: Option<&str>) -> anyhow::Result<Option<String>> {
    let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(Some(DEFAULT_PROBE_HOST.to_string()));
    };
    if value.eq_ignore_ascii_case("off") {
        return Ok(None);
    }
    // A bare host name: a URL or a port here is a typo that would probe nothing useful.
    match url::Host::parse(value) {
        Ok(url::Host::Domain(d)) if !d.contains(['/', ':', '@']) => Ok(Some(d.to_string())),
        _ => anyhow::bail!(
            "{PROBE_HOST_ENV} must be a host name (like example.com) or `off`, got {value:?}"
        ),
    }
}

/// Resolve `host` as the fetch guard does (the system resolver, off the async
/// threads). `Ok` with the number of addresses, or why it failed.
pub async fn resolve(host: &str, timeout: Duration) -> Result<usize, String> {
    match tokio::time::timeout(timeout, tokio::net::lookup_host((host, 443))).await {
        Err(_) => Err(format!(
            "could not resolve {host}: no answer within {}s",
            timeout.as_secs()
        )),
        Ok(Err(e)) => Err(format!("could not resolve {host}: {e}")),
        Ok(Ok(addrs)) => match addrs.count() {
            0 => Err(format!("{host} resolved to no addresses")),
            n => Ok(n),
        },
    }
}

/// Body of `POST /internal/workers/egress`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct EgressReport {
    /// This worker process: `<task queue>/<uuid drawn at boot>`.
    pub worker: String,
    /// The task queue it polls.
    pub task_queue: String,
    /// The host it resolved.
    pub probe_host: String,
    /// Whether it resolved.
    pub ok: bool,
    /// Why not.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The probe loop of one worker process.
#[derive(Debug, Clone)]
pub struct EgressProbe {
    host: String,
    worker: String,
    task_queue: String,
    control_plane_url: Option<String>,
    control_plane_token: Option<String>,
    http: reqwest::Client,
}

impl EgressProbe {
    /// A probe of `host` for the worker polling `task_queue`, reporting to the control
    /// plane when there is one.
    pub fn new(
        host: String,
        task_queue: &str,
        control_plane_url: Option<String>,
        control_plane_token: Option<String>,
    ) -> Self {
        Self {
            host,
            worker: format!("{task_queue}/{}", uuid::Uuid::new_v4()),
            task_queue: task_queue.to_string(),
            control_plane_url: control_plane_url.map(|u| u.trim_end_matches('/').to_string()),
            control_plane_token,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap_or_default(),
        }
    }

    /// Probe once: resolve, then the report to post.
    pub async fn probe(&self, timeout: Duration) -> EgressReport {
        let outcome = resolve(&self.host, timeout).await;
        EgressReport {
            worker: self.worker.clone(),
            task_queue: self.task_queue.clone(),
            probe_host: self.host.clone(),
            ok: outcome.is_ok(),
            error: outcome.err(),
        }
    }

    /// Post `report` to the control plane, if any.
    pub async fn post(&self, report: &EgressReport) -> Result<(), String> {
        let Some(base) = &self.control_plane_url else {
            return Ok(());
        };
        let resp = crate::connection::authed(
            self.http
                .post(format!("{base}/internal/workers/egress"))
                .json(report),
            self.control_plane_token.as_deref(),
        )
        .send()
        .await
        .map_err(|e| format!("control plane unreachable: {e}"))?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(format!(
                "control plane returned {} recording the egress probe",
                resp.status()
            ))
        }
    }

    /// Probe every `interval` forever. Logs an error when lookups start failing and
    /// once they work again, not on every round.
    pub async fn run(self, interval: Duration) {
        let mut last_ok: Option<bool> = None;
        loop {
            let report = self.probe(PROBE_TIMEOUT).await;
            match (last_ok, report.ok) {
                (Some(true) | None, false) => tracing::error!(
                    probe_host = %self.host,
                    error = report.error.as_deref().unwrap_or_default(),
                    "this worker cannot resolve host names: every URL ref and scheduled source \
                     will fail to fetch (check its DNS resolver and egress filter)"
                ),
                (Some(false), true) => {
                    tracing::info!(probe_host = %self.host, "host name lookups work again");
                }
                (None, true) => {
                    tracing::info!(probe_host = %self.host, "host name lookups work");
                }
                _ => {}
            }
            last_ok = Some(report.ok);
            if let Err(e) = self.post(&report).await {
                tracing::debug!(error = %e, "egress probe not reported");
            }
            tokio::time::sleep(interval).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{body_partial_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn the_probe_host_defaults_and_can_be_turned_off() {
        assert_eq!(
            probe_host(None).unwrap().as_deref(),
            Some(DEFAULT_PROBE_HOST)
        );
        assert_eq!(
            probe_host(Some("  ")).unwrap().as_deref(),
            Some(DEFAULT_PROBE_HOST)
        );
        assert_eq!(probe_host(Some("OFF")).unwrap(), None);
        assert_eq!(
            probe_host(Some("api.github.com")).unwrap().as_deref(),
            Some("api.github.com")
        );
        for bad in ["https://example.com", "example.com:443", "a/b", "1.1.1.1"] {
            assert!(probe_host(Some(bad)).is_err(), "{bad:?} must be refused");
        }
    }

    #[tokio::test]
    async fn a_name_that_cannot_resolve_fails_the_probe() {
        let err = resolve("no-such-host.invalid", PROBE_TIMEOUT)
            .await
            .expect_err("never resolves");
        assert!(err.contains("no-such-host.invalid"), "{err}");
    }

    #[tokio::test]
    async fn localhost_resolves() {
        assert!(resolve("localhost", PROBE_TIMEOUT).await.unwrap() >= 1);
    }

    #[tokio::test]
    async fn a_failed_probe_is_reported_to_the_control_plane() {
        let cp = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/workers/egress"))
            .and(header("authorization", "Bearer cp-token"))
            .and(body_partial_json(serde_json::json!({
                "task_queue": "workers-io",
                "probe_host": "no-such-host.invalid",
                "ok": false,
            })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&cp)
            .await;
        let probe = EgressProbe::new(
            "no-such-host.invalid".into(),
            "workers-io",
            Some(format!("{}/", cp.uri())),
            Some("cp-token".into()),
        );
        let report = probe.probe(PROBE_TIMEOUT).await;
        assert!(!report.ok);
        assert!(
            report.worker.starts_with("workers-io/"),
            "{}",
            report.worker
        );
        assert!(report.error.is_some());
        probe.post(&report).await.expect("posted");
    }
}
