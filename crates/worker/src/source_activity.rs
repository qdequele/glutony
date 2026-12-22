//! Activities of `SourceRunWorkflow` (spec *`SourceRunWorkflow`*).
//!
//! All of a run's I/O happens here so the workflow stays deterministic. One rule shapes
//! the split: **the fetch credential never crosses into the workflow.** An activity's
//! input and output are recorded in Temporal history, so [`SourceActivities::resolve_source`]
//! loads the source (credential still sealed), opens the credential, fetches, stages the
//! bytes into the blob store and returns only references — never the credential, and
//! never the bytes.
//!
//! Before it fetches anything, `resolve_source` runs the Lab credit pre-check (spec v2
//! §8.1) for a tenant that is a Lab project, through the control plane, which holds the
//! Lab credentials: a run for a project without credits fails before any item is
//! fetched, staged or billed.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use meili_ingest_blob::{BlobError, BlobStore, Upload};
use meili_ingest_plugin_sdk::{
    Backoff, Blob, JobGroup, JobStatus, MeiliContext, MemoryLease, MemoryPool, PipelineDefinition,
    PipelineWorkflowInput, PluginError, RetryConfig,
};
use meili_ingest_router::mime_to_default_index;
use meili_ingest_source::{
    FetchAuth, HostPolicy, IncrementalState, Location, Resolution, ResolveRuntime, RunOutcome,
    SecretKey, SourceConnector, SourceDefinition, SourceError, Spool, SpoolWriter, UrlConnector,
    open_json,
};
use meili_ingest_usage::lab::{SourceStatus, SourceStatusChange, lab_source_status_event};
use serde::{Deserialize, Serialize};
use temporalio_macros::activities;
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use url::Url;
use uuid::Uuid;

use crate::activity::to_activity_error;
use crate::tries;

/// Shared state of the source-run activities.
pub struct SourceActivities {
    /// HTTP client for the control plane.
    pub http: reqwest::Client,
    /// Control plane base URL, trailing slash trimmed.
    pub control_plane_url: Option<String>,
    /// Bearer token for the control plane's `/internal/*` routes (`CONTROL_PLANE_TOKEN`).
    pub control_plane_token: Option<String>,
    /// Where fetched items are staged.
    pub blob: BlobStore,
    /// Opens sealed fetch credentials. `None` when `SOURCE_SECRET_KEY` is unset.
    pub key: Option<Arc<SecretKey>>,
    /// `SOURCE_FETCH_HOSTS`, re-applied at every fetch and every redirect.
    pub fetch_policy: HostPolicy,
    /// Index used when nothing more specific resolves (mirrors the gateway's
    /// `DEFAULT_INDEX`).
    pub default_index: String,
    /// Bound on each control plane request ([`CONTROL_PLANE_TIMEOUT`] by default).
    /// Per request, not on `http`: archive activities fetch input refs with that client.
    pub control_plane_timeout: std::time::Duration,
    /// Post `source.status_changed` to the control plane's Lab outbox
    /// (`LAB_EVENTS_ENABLED`).
    pub lab_events: bool,
    /// The memory budget what is fetched is counted against. Shared with the worker's
    /// steps through [`SourceActivities::with_memory`].
    pub memory: MemoryPool,
}

impl SourceActivities {
    /// Activities talking to `control_plane_url`.
    pub fn new(control_plane_url: Option<String>, blob: BlobStore) -> Self {
        Self {
            http: reqwest::Client::new(),
            control_plane_url: control_plane_url.map(|u| u.trim_end_matches('/').to_string()),
            control_plane_token: None,
            blob,
            key: None,
            fetch_policy: HostPolicy::default(),
            default_index: "documents".into(),
            control_plane_timeout: CONTROL_PLANE_TIMEOUT,
            lab_events: false,
            memory: MemoryPool::new(crate::config::DEFAULT_MEMORY_BUDGET_BYTES),
        }
    }

    /// Draw from `memory`, the budget the worker's steps share.
    pub fn with_memory(mut self, memory: MemoryPool) -> Self {
        self.memory = memory;
        self
    }

    /// Post each Lab source's status changes to the control plane's Lab outbox.
    pub fn with_lab_events(mut self, enabled: bool) -> Self {
        self.lab_events = enabled;
        self
    }

    /// Present `CONTROL_PLANE_TOKEN` on every control plane request.
    pub fn with_control_plane_token(mut self, token: Option<String>) -> Self {
        self.control_plane_token = token;
        self
    }

    /// Set the key that opens fetch credentials and the fetch host policy.
    pub fn with_security(mut self, key: Option<Arc<SecretKey>>, policy: HostPolicy) -> Self {
        self.key = key;
        self.fetch_policy = policy;
        self
    }

    /// Set the fallback index.
    pub fn with_default_index(mut self, index: impl Into<String>) -> Self {
        self.default_index = index.into();
        self
    }

    fn base(&self) -> Result<&str, PluginError> {
        self.control_plane_url.as_deref().ok_or_else(|| {
            PluginError::NonRetryable("no control plane is configured on this worker".into())
        })
    }

    pub(crate) fn url(&self, segments: &[&str]) -> Result<Url, PluginError> {
        let mut url = Url::parse(&format!("{}/", self.base()?))
            .map_err(|e| PluginError::NonRetryable(format!("control plane url: {e}")))?;
        {
            let mut path = url.path_segments_mut().map_err(|()| {
                PluginError::NonRetryable("control plane url cannot be a base".into())
            })?;
            path.pop_if_empty();
            for s in segments {
                path.push(s);
            }
        }
        Ok(url)
    }
}

/// Input of [`SourceActivities::resolve_source`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveSourceInput {
    /// The source to run.
    pub source_id: Uuid,
    /// The run, so job rows can be traced back to it.
    pub run_id: Uuid,
    /// When this run was scheduled for; URL templates render against it (Decision 9).
    pub scheduled_at: DateTime<Utc>,
}

/// One pipeline job a run will start.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceJob {
    /// Everything the child `PipelineWorkflow` needs. `input` is always a staged
    /// reference and `context` carries no destination — the pipeline's connection is
    /// the destination (Decision 13).
    pub workflow_input: PipelineWorkflowInput,
}

/// Output of [`SourceActivities::resolve_source`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ResolveSourceOutput {
    /// Upstream is unchanged: no job, nothing billed.
    Unchanged,
    /// Jobs to start, and the state to persist once they succeed.
    Ready {
        /// One job per fetched item.
        jobs: Vec<SourceJob>,
        /// What to save as the source's incremental state.
        state: IncrementalState,
    },
}

/// Input of [`SourceActivities::record_source_run`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordRunInput {
    /// Run id.
    pub run_id: Uuid,
    /// Source.
    pub source_id: Uuid,
    /// When the run started.
    pub started_at: DateTime<Utc>,
    /// When it finished.
    pub finished_at: DateTime<Utc>,
    /// Outcome.
    pub outcome: RunOutcome,
    /// Items ingested.
    pub items: i32,
    /// Jobs started.
    pub job_ids: Vec<Uuid>,
    /// Failure message.
    pub error: Option<String>,
    /// Incremental state to persist. Only set when every job succeeded, so a failed
    /// run is retried on the next tick instead of being mistaken for "unchanged".
    pub state: Option<IncrementalState>,
}

/// The fields of `GET /internal/sources-by-id/{id}` this worker reads.
#[derive(Debug, Deserialize)]
struct SourceRow {
    #[serde(flatten)]
    definition: SourceDefinition,
    #[serde(default)]
    fetch_auth: Option<Vec<u8>>,
    #[serde(default)]
    state: IncrementalState,
}

/// Map a connector error onto retry semantics: what retrying cannot fix fails now.
/// The [`Blob::origin`] of everything a source fetches: its scope and handle, which
/// together are unique and survive edits to the URL. Not the URL itself: a templated
/// URL (`export-{date}.json`) changes every run, and its documents must keep their ids.
pub(crate) fn source_origin(tenant_id: Option<&str>, uid: &str) -> String {
    format!("source:{}/{uid}", tenant_id.unwrap_or(""))
}

/// The job id of item `ordinal` of a run. Temporal retries `resolve_source` with the
/// same input, so a retry lands on the job (staged blob key, job row, child workflow id)
/// of the attempt it replaces instead of orphaning it. The source and the tick are part
/// of the name because the workflow falls back to a nil `run_id` when it cannot mint one.
fn source_job_id(
    run_id: Uuid,
    source_id: Uuid,
    scheduled_at: DateTime<Utc>,
    ordinal: usize,
) -> Uuid {
    let name = format!(
        "source-item/{source_id}/{}/{ordinal}",
        scheduled_at.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
    );
    Uuid::new_v5(&run_id, name.as_bytes())
}

/// Bound on one control plane request. It answers from its own database (or the Lab's
/// cached credit check), so a request still open after this is hung, and an attempt
/// must not spend its start-to-close on it. Below `record_source_run`'s 30 s.
const CONTROL_PLANE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

fn from_source_error(e: SourceError) -> PluginError {
    match e {
        SourceError::Memory(e) => e,
        // The kind stays in the message (`fetch: …`, `dns: …`): the run's error is what
        // tells the Lab the source was unreachable.
        e @ (SourceError::Fetch(_) | SourceError::Dns(_)) => PluginError::Retryable(e.to_string()),
        other => PluginError::NonRetryable(other.to_string()),
    }
}

/// The index a source's item lands in, in the gateway's order with the source's own
/// `index` in the request's place: pipeline `index_pattern`, then the source's index,
/// then the MIME default, then the deployment default. A `meili_indexer` step that pins
/// its own `index` still wins over all of these when the workflow injects the context.
pub fn resolve_index(
    pipeline: &PipelineDefinition,
    source_index: Option<&str>,
    mime: &str,
    default_index: &str,
) -> String {
    fn non_blank(s: Option<&str>) -> Option<&str> {
        s.map(str::trim).filter(|s| !s.is_empty())
    }
    if let Some(p) = non_blank(
        pipeline
            .trigger
            .as_ref()
            .and_then(|t| t.index_pattern.as_deref()),
    ) {
        return p.to_string();
    }
    if let Some(i) = non_blank(source_index) {
        return i.to_string();
    }
    match mime_to_default_index(mime) {
        "documents" => default_index.to_string(),
        other => other.to_string(),
    }
}

impl SourceActivities {
    pub(crate) async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        url: Url,
        what: &str,
    ) -> Result<Option<T>, PluginError> {
        let resp =
            crate::connection::authed(self.http.get(url), self.control_plane_token.as_deref())
                .timeout(self.control_plane_timeout)
                .send()
                .await
                .map_err(|e| PluginError::Retryable(format!("control plane unreachable: {e}")))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(PluginError::Retryable(format!(
                "control plane returned {} for {what}",
                resp.status()
            )));
        }
        resp.json::<T>()
            .await
            .map(Some)
            .map_err(|e| PluginError::NonRetryable(format!("{what}: unreadable response: {e}")))
    }

    pub(crate) async fn send_json(
        &self,
        req: reqwest::RequestBuilder,
        what: &str,
    ) -> Result<(), PluginError> {
        if self.send_json_unless_gone(req, what).await? {
            Ok(())
        } else {
            Err(PluginError::Retryable(format!(
                "control plane returned 404 Not Found for {what}"
            )))
        }
    }

    /// Like [`Self::send_json`], but a 404 is `Ok(false)` instead of an error: the
    /// thing written about no longer exists, and retrying will not bring it back.
    pub(crate) async fn send_json_unless_gone(
        &self,
        req: reqwest::RequestBuilder,
        what: &str,
    ) -> Result<bool, PluginError> {
        Ok(self.send_unless_gone(req, what).await?.is_some())
    }

    /// Like [`Self::send_json_unless_gone`], returning the successful response.
    async fn send_unless_gone(
        &self,
        req: reqwest::RequestBuilder,
        what: &str,
    ) -> Result<Option<reqwest::Response>, PluginError> {
        // `send_json` delegates here, so this is the one place the token is attached.
        let req = crate::connection::authed(req, self.control_plane_token.as_deref());
        let resp = req
            .timeout(self.control_plane_timeout)
            .send()
            .await
            .map_err(|e| PluginError::Retryable(format!("control plane unreachable: {e}")))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if resp.status().is_success() {
            Ok(Some(resp))
        } else {
            Err(PluginError::Retryable(format!(
                "control plane returned {} for {what}",
                resp.status()
            )))
        }
    }

    /// Ask the control plane whether the Lab `project` may start billable work: workers hold
    /// no Lab credentials, so it asks the Lab for them (`GET
    /// /internal/lab/credits/{project}`, same cache rules as the gateway).
    ///
    /// A `402` fails the run now, non-retryably: it is recorded as failed and the next
    /// tick asks again. Anything else that is not a `2xx` (`503 lab_unavailable`, a
    /// transport error, a `404` from a control plane that predates the route) is
    /// retryable and, once the retries are spent, fails the run too: the check fails
    /// closed.
    async fn check_credits(&self, project: &str) -> Result<(), PluginError> {
        let url = self.url(&["internal", "lab", "credits", project])?;
        let resp =
            crate::connection::authed(self.http.get(url), self.control_plane_token.as_deref())
                .timeout(self.control_plane_timeout)
                .send()
                .await
                .map_err(|e| {
                    PluginError::Retryable(format!(
                        "credit check for project {project}: control plane unreachable: {e}"
                    ))
                })?;
        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }
        if status == reqwest::StatusCode::PAYMENT_REQUIRED {
            // Keep the control plane's message ("… top up in the Lab console").
            let detail = resp
                .json::<serde_json::Value>()
                .await
                .ok()
                .and_then(|b| b.get("error")?.as_str().map(str::to_owned))
                .filter(|m| !m.trim().is_empty());
            // The control plane's message already names the project.
            let msg = match detail {
                Some(d) => format!("source run refused: {d}"),
                None => format!(
                    "project {project} may not spend in the Lab (no balance left, over its \
                     monthly budget, or inactive); source run refused"
                ),
            };
            return Err(PluginError::NonRetryable(msg));
        }
        Err(PluginError::Retryable(format!(
            "credit check for project {project}: control plane returned {status}; \
             the run does not start until the balance can be checked"
        )))
    }

    /// Load, fetch and stage one run. See the module docs for why this is one activity.
    pub async fn resolve(
        &self,
        input: &ResolveSourceInput,
    ) -> Result<ResolveSourceOutput, PluginError> {
        self.resolve_with(input, self.memory.lease(Arc::default()))
            .await
    }

    /// [`Self::resolve`], drawing from `memory`. It fails at once when there is no room, and
    /// may then be called again: what it downloaded is kept.
    async fn resolve_with(
        &self,
        input: &ResolveSourceInput,
        memory: MemoryLease,
    ) -> Result<ResolveSourceOutput, PluginError> {
        let source_id = input.source_id;
        let row: SourceRow = self
            .get_json(
                self.url(&["internal", "sources-by-id", &source_id.to_string()])?,
                "load source",
            )
            .await?
            .ok_or_else(|| {
                PluginError::NonRetryable(format!(
                    "source {source_id} no longer exists or was archived"
                ))
            })?;
        let d = row.definition;

        // Before anything billable is fetched or staged (spec v2 §8.1). Only a Lab
        // project is billed, so only a Lab project is checked: a worker upgraded ahead
        // of its control plane cannot fail the runs of other tenants.
        if let Some(tenant) = d.tenant_id.as_deref()
            && meili_ingest_lab::is_lab_project(tenant)
        {
            self.check_credits(tenant).await?;
        }

        // The pipeline as it is now, so an edit takes effect on the next tick.
        let mut pipeline_url = self.url(&["pipelines", &d.pipeline_uid])?;
        if let Some(p) = &d.tenant_id {
            pipeline_url.query_pairs_mut().append_pair("tenant_id", p);
        }
        let pipeline: PipelineDefinition = self
            .get_json(pipeline_url, "load pipeline")
            .await?
            .ok_or_else(|| {
                PluginError::NonRetryable(format!(
                    "source {:?}: its pipeline {:?} no longer exists",
                    d.uid, d.pipeline_uid
                ))
            })?;
        if !pipeline.pins_destination() {
            return Err(PluginError::NonRetryable(format!(
                "source {:?}: pipeline {:?} no longer names a Meilisearch connection on its \
                 meili_indexer step, and a scheduled run has no request to supply one",
                d.uid, d.pipeline_uid
            )));
        }

        // Opened here and dropped at the end of this activity: never returned.
        let auth: Option<FetchAuth> = match &row.fetch_auth {
            None => None,
            Some(sealed) => {
                let key = self.key.as_deref().ok_or_else(|| {
                    PluginError::NonRetryable(format!(
                        "source {:?} has a credential but SOURCE_SECRET_KEY is not set on \
                         this worker",
                        d.uid
                    ))
                })?;
                Some(open_json(key, sealed).map_err(|_| {
                    PluginError::NonRetryable(format!(
                        "source {:?}: its credential could not be decrypted (is \
                         SOURCE_SECRET_KEY the one it was saved with?)",
                        d.uid
                    ))
                })?)
            }
        };

        let download = Arc::new(BlobSpool {
            store: self.blob.clone(),
            key: BlobStore::staged_key(
                source_job_id(input.run_id, source_id, input.scheduled_at, 0),
                "input/fetched-source",
            ),
        });
        let rt = ResolveRuntime::new(
            self.fetch_policy.clone(),
            input.scheduled_at,
            d.timezone.clone(),
        )
        // A tenant's run error reaches the tenant (the source's last_error): it is told
        // only that a host is not allowed, never which hosts are.
        .listing_allowed_hosts(d.tenant_id.is_none())
        // Held until the items are staged.
        .with_memory(memory.clone())
        .with_spool(download.clone());
        let connector = match &d.location {
            Location::Url { .. } => UrlConnector,
        };
        let resolution = connector
            .resolve(&d.location, auth.as_ref(), &row.state, &rt)
            .await;
        if !memory.was_refused() {
            download.forget().await;
        }
        let resolution = resolution.map_err(from_source_error)?;

        let (items, state) = match resolution {
            Resolution::Unchanged => return Ok(ResolveSourceOutput::Unchanged),
            Resolution::Items { items, state } => (items, state),
        };

        let mut jobs = Vec::with_capacity(items.len());
        for (ordinal, item) in items.into_iter().enumerate() {
            let job_id = source_job_id(input.run_id, source_id, input.scheduled_at, ordinal);
            let index = resolve_index(
                &pipeline,
                d.index_name.as_deref(),
                &item.mime,
                &self.default_index,
            );
            // Always staged: bytes must never enter workflow history. The origin names
            // the source, so its documents' generated ids are its own (two sources
            // fetching `…/data.json` into one index no longer overwrite each other)
            // and stay the same from run to run, even when the URL is templated.
            let blob = Blob::new(item.bytes, item.mime, item.filename)
                .with_origin(Some(source_origin(d.tenant_id.as_deref(), &d.uid)))
                .with_charset(item.charset);
            let staged = self
                .blob
                .stage_upload(job_id, blob, 0)
                .await
                .map_err(|e| PluginError::Retryable(format!("staging a fetched item: {e}")))?;
            let context = MeiliContext {
                tenant_id: d.tenant_id.clone(),
                index: Some(index),
                ..Default::default()
            };
            self.record_job_row(job_id, &pipeline, &context, source_id)
                .await;
            jobs.push(SourceJob {
                workflow_input: PipelineWorkflowInput {
                    job_id,
                    pipeline: pipeline.clone(),
                    input: staged,
                    context,
                    group: Some(JobGroup::source_run(input.run_id, d.name.clone())),
                },
            });
        }
        tracing::info!(
            source = %d.uid,
            run_id = %input.run_id,
            jobs = jobs.len(),
            "source fetched"
        );
        Ok(ResolveSourceOutput::Ready { jobs, state })
    }

    /// Create the job row the jobs list shows. Best effort, like the gateway's: the row
    /// is a cache and Temporal is the source of truth.
    async fn record_job_row(
        &self,
        job_id: Uuid,
        pipeline: &PipelineDefinition,
        context: &MeiliContext,
        source_id: Uuid,
    ) {
        let now = Utc::now();
        let body = serde_json::json!({
            "job_id": job_id,
            "workflow_id": PipelineWorkflowInput::workflow_id(job_id),
            "pipeline_uid": pipeline.uid,
            "tenant_id": context.tenant_id,
            "index_name": context.index,
            "status": JobStatus::Queued.as_str(),
            "started_at": now,
            "updated_at": now,
            "source_id": source_id,
        });
        let result = match self.url(&["internal", "jobs"]) {
            Ok(url) => {
                self.send_json(self.http.post(url).json(&body), "create job")
                    .await
            }
            Err(e) => Err(e),
        };
        if let Err(e) = result {
            tracing::warn!(job_id = %job_id, "could not record the source's job row: {e}");
        }
    }

    /// Record a finished run and, when set, persist the new incremental state.
    ///
    /// A source deleted while its run was in flight has nowhere to record to: that is
    /// logged and treated as done, rather than retried for minutes against a 404.
    pub async fn record(&self, input: &RecordRunInput) -> Result<(), PluginError> {
        let run = serde_json::json!({
            "run_id": input.run_id,
            "source_id": input.source_id,
            "started_at": input.started_at,
            "finished_at": input.finished_at,
            "outcome": input.outcome,
            "items": input.items,
            "job_ids": input.job_ids,
            "error": input.error,
        });
        let recorded = self
            .send_unless_gone(
                self.http
                    .post(self.url(&["internal", "source-runs"])?)
                    .json(&run),
                "record run",
            )
            .await?;
        let Some(recorded) = recorded else {
            tracing::warn!(
                source_id = %input.source_id,
                run_id = %input.run_id,
                "the source was deleted during its run; the run is not recorded"
            );
            return Ok(());
        };
        // A control plane that predates status changes answers without one.
        let status_change = match recorded.json::<RecordedRunAnswer>().await {
            Ok(answer) => answer.status_change,
            Err(e) => {
                tracing::warn!(
                    run_id = %input.run_id,
                    "unreadable answer recording the run, no status change reported: {e}"
                );
                None
            }
        };
        if let Some(state) = &input.state {
            self.send_json_unless_gone(
                self.http
                    .put(self.url(&[
                        "internal",
                        "sources-by-id",
                        &input.source_id.to_string(),
                        "state",
                    ])?)
                    .json(state),
                "save state",
            )
            .await?;
        }
        // Last, so a failing outbox cannot hold back the state: a retry of this
        // activity records the same run again and is told the same change, whose event
        // has the same id.
        if let Some(change) = status_change {
            self.post_status_change(input, change).await?;
        }
        Ok(())
    }

    /// Post a source's `source.status_changed` to the control plane's Lab outbox when
    /// this worker sends Lab events and the source belongs to a Lab project.
    async fn post_status_change(
        &self,
        input: &RecordRunInput,
        change: StatusChangeAnswer,
    ) -> Result<(), PluginError> {
        if !self.lab_events {
            return Ok(());
        }
        let change = SourceStatusChange {
            source_id: input.source_id,
            source_name: change.source_name,
            tenant_id: change.tenant_id.unwrap_or_default(),
            pipeline_uid: change.pipeline_uid,
            run_id: input.run_id,
            status: change.status,
            error: input.error.clone(),
            consecutive_failures: change.consecutive_failures,
            occurred_at: input.finished_at,
        };
        let event = match lab_source_status_event(&change) {
            Ok(event) => event,
            Err(reason) => {
                tracing::debug!(
                    source_id = %input.source_id,
                    reason = reason.as_str(),
                    "no Lab event for this source"
                );
                return Ok(());
            }
        };
        self.send_json(
            self.http
                .post(self.url(&["internal", "lab-events"])?)
                .json(&serde_json::json!({ "events": [&event] })),
            "lab events",
        )
        .await?;
        tracing::info!(
            source_id = %input.source_id,
            run_id = %input.run_id,
            status = ?change.status,
            "source status change sent to the Lab outbox"
        );
        Ok(())
    }
}

/// How often a fetch is tried: transient network failures get a few retries before the run
/// is given up until the next tick.
pub(crate) fn resolve_retry() -> RetryConfig {
    RetryConfig {
        max_attempts: 3,
        backoff: Backoff::Exponential,
        initial_interval_secs: 15,
    }
}

/// Keeps a source's download in the blob store.
#[derive(Debug)]
struct BlobSpool {
    store: BlobStore,
    key: String,
}

impl BlobSpool {
    /// Next to the content: what is known about it, once it is complete.
    fn about(&self) -> String {
        format!("{}.json", self.key)
    }

    /// Nothing reads it again. Best effort.
    async fn forget(&self) {
        for key in [self.about(), self.key.clone()] {
            if let Err(e) = self.store.delete(&key).await {
                tracing::debug!(key, error = %e, "downloaded source not deleted");
            }
        }
    }
}

fn spool_error(e: BlobError) -> PluginError {
    match e {
        BlobError::Memory(e) => e,
        e => PluginError::Retryable(format!("keeping the download in the blob store: {e}")),
    }
}

#[async_trait::async_trait]
impl Spool for BlobSpool {
    async fn start(&self) -> Result<Box<dyn SpoolWriter>, PluginError> {
        let upload = Upload::start(&self.store, &self.key).await;
        Ok(Box::new(BlobSpoolWriter {
            upload: upload.map_err(spool_error)?,
            store: self.store.clone(),
            about: self.about(),
        }))
    }

    async fn finished(&self) -> Result<Option<String>, PluginError> {
        match self.store.get(&self.about()).await {
            Ok(about) => Ok(String::from_utf8(about.into()).ok()),
            Err(BlobError::NotFound(_)) => Ok(None),
            Err(e) => Err(spool_error(e)),
        }
    }

    async fn read(&self, memory: &MemoryLease) -> Result<Vec<u8>, PluginError> {
        let store = self.store.with_memory(memory.clone());
        let body = store.get(&self.key).await.map_err(spool_error)?;
        Ok(body.into())
    }
}

struct BlobSpoolWriter {
    upload: Upload,
    store: BlobStore,
    about: String,
}

#[async_trait::async_trait]
impl SpoolWriter for BlobSpoolWriter {
    async fn write(&mut self, part: Vec<u8>) -> Result<(), PluginError> {
        self.upload.put_part(part).await.map_err(spool_error)
    }

    async fn finish(self: Box<Self>, about: String) -> Result<(), PluginError> {
        self.upload.complete().await.map_err(spool_error)?;
        // Written last: the content is complete once this is there.
        let written = self.store.put(&self.about, about.into_bytes().into()).await;
        written.map_err(spool_error)
    }
}

/// The part of `POST /internal/source-runs`'s answer this worker reads.
#[derive(Debug, Deserialize)]
struct RecordedRunAnswer {
    #[serde(default)]
    status_change: Option<StatusChangeAnswer>,
}

/// A run that flipped its source between ok and failing, as the control plane saw it.
#[derive(Debug, Deserialize)]
struct StatusChangeAnswer {
    status: SourceStatus,
    #[serde(default)]
    consecutive_failures: u64,
    #[serde(default)]
    source_name: String,
    #[serde(default)]
    tenant_id: Option<String>,
    #[serde(default)]
    pipeline_uid: String,
}

#[activities]
impl SourceActivities {
    /// Load, fetch and stage one scheduled run.
    #[activity]
    pub async fn resolve_source(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: ResolveSourceInput,
    ) -> Result<ResolveSourceOutput, ActivityError> {
        let key = source_job_id(input.run_id, input.source_id, input.scheduled_at, 0);
        tries::run(&ctx, &self.memory, resolve_retry(), key, |memory| {
            let (this, input) = (self.clone(), input.clone());
            async move { this.resolve_with(&input, memory).await }
        })
        .await
    }

    /// Record a finished run (and its new state, on success).
    #[activity]
    pub async fn record_source_run(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RecordRunInput,
    ) -> Result<(), ActivityError> {
        self.record(&input).await.map_err(to_activity_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meili_ingest_plugin_sdk::{ContentRef, PipelineTrigger, PluginInput, StepDefinition};
    use meili_ingest_source::seal_json;
    use wiremock::matchers::{header, method, path, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const TOKEN: &str = "sk-fetch-NEVER-IN-HISTORY";
    const LAB_PROJECT: &str = "0192f3c1-7c2e-7b1a-9f00-3c9d2e4a5b61";

    fn key() -> Arc<SecretKey> {
        Arc::new(SecretKey::from_bytes([8; 32]))
    }

    fn pipeline(pinned: bool) -> PipelineDefinition {
        let config = if pinned {
            serde_json::json!({ "connection": "prod-movies" })
        } else {
            serde_json::json!({})
        };
        PipelineDefinition {
            uid: "movies".into(),
            name: "movies".into(),
            description: None,
            version: 1,
            trigger: None,
            steps: vec![
                StepDefinition::new("parse", "json_parser"),
                StepDefinition::new("index", "meili_indexer")
                    .depends_on(["parse"])
                    .config(config),
            ],
            builtin: false,
            tenant_id: Some("tenant-1".into()),
        }
    }

    fn source_row(url: &str, sealed: Option<Vec<u8>>) -> serde_json::Value {
        let mut v = serde_json::json!({
            "id": "11111111-1111-1111-1111-111111111111",
            "uid": "tmdb",
            "name": "tmdb",
            "tenant_id": "tenant-1",
            "pipeline_uid": "movies",
            "location": { "kind": "url", "url": url },
            "cron": "30 0 * * *",
            "timezone": "UTC",
            "index_name": "movies",
            "schedule_id": "source-x",
        });
        if let Some(s) = sealed {
            v["fetch_auth"] = serde_json::json!(s);
        }
        v
    }

    fn input() -> ResolveSourceInput {
        ResolveSourceInput {
            source_id: Uuid::parse_str("11111111-1111-1111-1111-111111111111").expect("uuid"),
            run_id: Uuid::nil(),
            scheduled_at: chrono::TimeZone::with_ymd_and_hms(&Utc, 2026, 9, 13, 0, 30, 0)
                .single()
                .expect("instant"),
        }
    }

    /// A control plane serving `row` and `pipeline`, and accepting job rows. Its credit
    /// check answers "not checked", as a control plane without Lab credentials does.
    async fn control_plane(row: serde_json::Value, pipeline: PipelineDefinition) -> MockServer {
        control_plane_with_credits(
            row,
            pipeline,
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"checked": false})),
        )
        .await
    }

    /// [`control_plane`] whose `GET /internal/lab/credits/{tenant}` answers `credits`.
    async fn control_plane_with_credits(
        row: serde_json::Value,
        pipeline: PipelineDefinition,
        credits: ResponseTemplate,
    ) -> MockServer {
        control_plane_answering(row, pipeline, credits, ResponseTemplate::new(201)).await
    }

    /// [`control_plane_with_credits`] whose `POST /internal/jobs` answers `jobs`.
    async fn control_plane_answering(
        row: serde_json::Value,
        pipeline: PipelineDefinition,
        credits: ResponseTemplate,
        jobs: ResponseTemplate,
    ) -> MockServer {
        let cp = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("^/internal/lab/credits/[^/]+$"))
            .respond_with(credits)
            .mount(&cp)
            .await;
        Mock::given(method("GET"))
            .and(path(
                "/internal/sources-by-id/11111111-1111-1111-1111-111111111111",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(row))
            .mount(&cp)
            .await;
        Mock::given(method("GET"))
            .and(path("/pipelines/movies"))
            .respond_with(ResponseTemplate::new(200).set_body_json(pipeline))
            .mount(&cp)
            .await;
        Mock::given(method("POST"))
            .and(path("/internal/jobs"))
            .respond_with(jobs)
            .mount(&cp)
            .await;
        cp
    }

    fn activities(cp: &MockServer, files: &MockServer) -> SourceActivities {
        let host = files.uri().trim_start_matches("http://").to_string();
        SourceActivities::new(Some(cp.uri()), BlobStore::memory())
            .with_security(Some(key()), HostPolicy::parse(&host).expect("policy"))
    }

    #[tokio::test]
    async fn a_run_fetches_with_the_credential_and_returns_only_staged_refs() {
        let files = MockServer::start().await;
        // The template renders against the SCHEDULED time: 2026-09-13 00:30, minus a day.
        Mock::given(method("GET"))
            .and(path("/movie_ids_09_12_2026.json"))
            .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw("{\"id\":1}\n{\"id\":2}\n", "application/octet-stream"),
            )
            .mount(&files)
            .await;
        let sealed = seal_json(
            &key(),
            &FetchAuth::Bearer {
                token: TOKEN.into(),
            },
        )
        .expect("seal");
        let cp = control_plane(
            source_row(
                &format!("{}/movie_ids_{{{{ date-1d:%m_%d_%Y }}}}.json", files.uri()),
                Some(sealed),
            ),
            pipeline(true),
        )
        .await;

        let out = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect("resolves");

        // What Temporal records for this activity's result.
        let recorded = serde_json::to_string(&out).expect("serialize");
        assert!(
            !recorded.contains(TOKEN),
            "the credential never leaves the activity"
        );
        assert!(
            !recorded.contains("\"id\":2"),
            "the fetched bytes are staged, not returned"
        );

        let ResolveSourceOutput::Ready { jobs, state } = out else {
            panic!("expected jobs");
        };
        assert_eq!(jobs.len(), 1, "one URL is one item");
        let job = &jobs[0].workflow_input;
        let PluginInput::Ref(ContentRef::Staged { origin, .. }) = &job.input else {
            panic!("expected a staged ref, got {:?}", job.input);
        };
        // The source, not the templated URL: tomorrow's `movie_ids_09_13_2026.json`
        // keeps the same origin, so its documents keep their ids.
        assert_eq!(origin.as_deref(), Some("source:tenant-1/tmdb"));
        assert_eq!(
            job.context.index.as_deref(),
            Some("movies"),
            "the source's index"
        );
        assert_eq!(job.context.tenant_id.as_deref(), Some("tenant-1"));
        assert!(
            job.context.host.is_none() && job.context.api_key.is_none(),
            "the destination is the pipeline's connection, not the context"
        );
        assert!(state.hash.is_some());
    }

    /// A source serving one JSON file, and its control plane.
    async fn one_file_source() -> (MockServer, MockServer) {
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/feed.json"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{\"id\":1}", "application/json"))
            .mount(&files)
            .await;
        let cp = control_plane(
            source_row(&format!("{}/feed.json", files.uri()), None),
            pipeline(true),
        )
        .await;
        (files, cp)
    }

    #[tokio::test]
    async fn the_declared_charset_reaches_the_first_step() {
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/page.html"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/html; charset=windows-1252")
                    .set_body_bytes(b"<p>Caf\xE9</p>".to_vec()),
            )
            .mount(&files)
            .await;
        let cp = control_plane(
            source_row(&format!("{}/page.html", files.uri()), None),
            pipeline(true),
        )
        .await;
        let acts = activities(&cp, &files);
        let job = only_job(acts.resolve(&input()).await.expect("resolves"));
        let PluginInput::Ref(r @ ContentRef::Staged { .. }) = &job.input else {
            panic!("expected a staged ref, got {:?}", job.input);
        };
        // What the worker hands the first step.
        let blob = acts
            .blob
            .fetch_ref(r, &reqwest::Client::new())
            .await
            .expect("staged");
        assert_eq!(blob.mime, "text/html");
        assert_eq!(blob.charset.as_deref(), Some("windows-1252"));
        // The job knows its run, so the Lab can report the run as one.
        assert_eq!(
            job.group,
            Some(JobGroup::source_run(input().run_id, "tmdb")),
            "{:?}",
            job.group
        );
    }

    fn only_job(out: ResolveSourceOutput) -> PipelineWorkflowInput {
        let ResolveSourceOutput::Ready { mut jobs, .. } = out else {
            panic!("expected jobs, got {out:?}");
        };
        assert_eq!(jobs.len(), 1);
        jobs.remove(0).workflow_input
    }

    #[tokio::test]
    async fn a_retried_attempt_reuses_its_job_id_and_staged_blob() {
        // Temporal retries `resolve_source` with the same input. An attempt that staged
        // and recorded its job and then timed out must not leave that job orphaned:
        // the retry has to land on the same id, blob key and job row.
        let (files, cp) = one_file_source().await;
        let a = activities(&cp, &files);
        let run = ResolveSourceInput {
            run_id: Uuid::parse_str("7f1c1d0e-58a4-4b0c-9a55-0d5a3c1f2e10").expect("uuid"),
            ..input()
        };

        let first = only_job(a.resolve(&run).await.expect("first attempt"));
        let second = only_job(a.resolve(&run).await.expect("retry"));
        assert_eq!(first.job_id, second.job_id, "one job per run and item");
        assert_eq!(first.input, second.input, "staged under the same key");

        let rows = requests_to(&cp, "/internal/jobs").await;
        assert_eq!(rows.len(), 2);
        for row in rows {
            let body: serde_json::Value = row.body_json().expect("json");
            assert_eq!(
                body["job_id"],
                serde_json::json!(first.job_id),
                "the retry upserts the row of the first attempt"
            );
        }
    }

    #[tokio::test]
    async fn job_ids_differ_between_runs_and_between_sources() {
        let (files, cp) = one_file_source().await;
        let a = activities(&cp, &files);
        let run = ResolveSourceInput {
            run_id: Uuid::parse_str("7f1c1d0e-58a4-4b0c-9a55-0d5a3c1f2e10").expect("uuid"),
            ..input()
        };
        let base = only_job(a.resolve(&run).await.expect("resolves")).job_id;

        let another_run = ResolveSourceInput {
            run_id: Uuid::parse_str("11112222-3333-4444-5555-666677778888").expect("uuid"),
            ..run.clone()
        };
        let other = only_job(a.resolve(&another_run).await.expect("resolves")).job_id;
        assert_ne!(base, other, "the next run is a new job");

        // The workflow falls back to a nil run id if it cannot mint one: the source and
        // the tick still keep such runs apart.
        let nil = |source_id: &str, hour: u32| {
            source_job_id(
                Uuid::nil(),
                Uuid::parse_str(source_id).expect("uuid"),
                chrono::TimeZone::with_ymd_and_hms(&Utc, 2026, 9, 13, hour, 0, 0)
                    .single()
                    .expect("instant"),
                0,
            )
        };
        let one = "11111111-1111-1111-1111-111111111111";
        let two = "22222222-2222-2222-2222-222222222222";
        assert_eq!(nil(one, 0), nil(one, 0));
        assert_ne!(nil(one, 0), nil(two, 0), "another source");
        assert_ne!(nil(one, 0), nil(one, 1), "another tick");
        assert_ne!(
            source_job_id(run.run_id, run.source_id, run.scheduled_at, 0),
            source_job_id(run.run_id, run.source_id, run.scheduled_at, 1),
            "another item of the same run"
        );
    }

    #[tokio::test]
    async fn a_control_plane_that_never_answers_does_not_hang_the_attempt() {
        // The job row is best effort. A control plane that accepts the request and
        // then says nothing must cost a bounded wait, not the whole 15-minute attempt.
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/feed.json"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{\"id\":1}", "application/json"))
            .mount(&files)
            .await;
        let cp = control_plane_answering(
            source_row(&format!("{}/feed.json", files.uri()), None),
            pipeline(true),
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"checked": false})),
            ResponseTemplate::new(201).set_delay(std::time::Duration::from_secs(120)),
        )
        .await;
        let mut a = activities(&cp, &files);
        a.control_plane_timeout = std::time::Duration::from_millis(500);
        let out = tokio::time::timeout(std::time::Duration::from_secs(5), a.resolve(&input()))
            .await
            .expect("the attempt is not held by the control plane")
            .expect("the run goes ahead without its job row");
        assert!(matches!(out, ResolveSourceOutput::Ready { .. }), "{out:?}");
    }

    #[tokio::test]
    async fn an_unchanged_upstream_starts_no_job() {
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(304))
            .mount(&files)
            .await;
        let mut row = source_row(&format!("{}/feed.json", files.uri()), None);
        // The previous run's ETag, as the control plane returns it.
        row["state"] = serde_json::json!({ "etag": "\"v1\"" });
        let cp = control_plane(row, pipeline(true)).await;

        let out = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect("resolves");
        assert_eq!(out, ResolveSourceOutput::Unchanged);
        let jobs_created = cp
            .received_requests()
            .await
            .expect("recorded")
            .iter()
            .filter(|r| r.url.path() == "/internal/jobs")
            .count();
        assert_eq!(jobs_created, 0, "no job, so nothing is billed");
    }

    #[tokio::test]
    async fn a_pipeline_that_lost_its_connection_fails_the_run_clearly() {
        let files = MockServer::start().await;
        let cp = control_plane(
            source_row(&format!("{}/feed.json", files.uri()), None),
            pipeline(false),
        )
        .await;
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("unpinned");
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("connection")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn an_archived_or_deleted_source_is_non_retryable() {
        let files = MockServer::start().await;
        let cp = MockServer::start().await; // every path 404s
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("gone");
        assert!(matches!(err, PluginError::NonRetryable(_)), "{err:?}");
    }

    #[tokio::test]
    async fn a_host_the_fetch_policy_forbids_is_non_retryable() {
        let files = MockServer::start().await;
        let cp = control_plane(
            source_row("http://169.254.169.254/latest/meta-data", None),
            pipeline(true),
        )
        .await;
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("forbidden host");
        assert!(matches!(err, PluginError::NonRetryable(_)), "{err:?}");
    }

    /// A source on `files` (allowed) whose URL redirects to a host the policy does not
    /// allow, owned by `tenant`. Returns the run error and the allowed `host:port`.
    async fn redirected_to_a_forbidden_host(tenant: Option<&str>) -> (String, String) {
        let files = MockServer::start().await;
        let forbidden = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/feed.json"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", format!("{}/secret", forbidden.uri())),
            )
            .mount(&files)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("internal"))
            .expect(0)
            .mount(&forbidden)
            .await;
        let mut row = source_row(&format!("{}/feed.json", files.uri()), None);
        match tenant {
            Some(t) => row["tenant_id"] = serde_json::json!(t),
            None => {
                row.as_object_mut().expect("object").remove("tenant_id");
            }
        }
        let cp = control_plane(row, pipeline(true)).await;
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("the redirect target is forbidden");
        let PluginError::NonRetryable(message) = err else {
            panic!("a forbidden host is non-retryable: {err:?}");
        };
        let allowed = files.uri().trim_start_matches("http://").to_string();
        (message, allowed)
    }

    #[tokio::test]
    async fn a_tenant_source_redirected_to_a_forbidden_host_does_not_see_the_allowlist() {
        let (message, allowed) = redirected_to_a_forbidden_host(Some("tenant-1")).await;
        assert!(message.contains("not an allowed host"), "{message}");
        assert!(!message.contains(&allowed), "{message}");
        assert!(!message.contains("allowed:"), "{message}");
    }

    #[tokio::test]
    async fn a_standalone_source_redirected_to_a_forbidden_host_sees_the_allowlist() {
        let (message, allowed) = redirected_to_a_forbidden_host(None).await;
        assert!(
            message.contains(&format!("allowed: {allowed}")),
            "{message}"
        );
    }

    #[tokio::test]
    async fn a_transient_fetch_failure_is_retryable() {
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&files)
            .await;
        let cp = control_plane(
            source_row(&format!("{}/feed.json", files.uri()), None),
            pipeline(true),
        )
        .await;
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("503");
        assert!(matches!(err, PluginError::Retryable(_)), "{err:?}");
    }

    #[tokio::test]
    async fn a_permanent_client_error_is_non_retryable() {
        // A 404 stays a 404: three attempts only delay the failed run by ~40 s.
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&files)
            .await;
        let cp = control_plane(
            source_row(&format!("{}/feed.json", files.uri()), None),
            pipeline(true),
        )
        .await;
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("404");
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("404")),
            "{err:?}"
        );
    }

    #[test]
    fn the_index_follows_the_gateways_order() {
        let mut p = pipeline(true);
        assert_eq!(
            resolve_index(&p, Some("movies"), "application/json", "documents"),
            "movies",
            "the source's own index beats the MIME default"
        );
        // Without one, the MIME default applies; the generic "documents" defers to the
        // deployment default, exactly as the gateway does.
        let pdf = mime_to_default_index("application/pdf");
        let expected = if pdf == "documents" { "fallback" } else { pdf };
        assert_eq!(
            resolve_index(&p, None, "application/pdf", "fallback"),
            expected
        );
        assert_eq!(
            resolve_index(&p, Some("  "), "text/plain", "fallback"),
            "fallback"
        );
        p.trigger = Some(PipelineTrigger {
            content_types: vec![],
            filename_pattern: None,
            index_pattern: Some("from-pattern".into()),
        });
        assert_eq!(
            resolve_index(&p, Some("movies"), "application/json", "documents"),
            "from-pattern",
            "the pipeline's pattern wins, as it does for requests"
        );
    }

    #[tokio::test]
    async fn recording_a_successful_run_saves_its_state_and_a_failed_one_does_not() {
        let cp = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/source-runs"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&cp)
            .await;
        Mock::given(method("PUT"))
            .and(path(
                "/internal/sources-by-id/11111111-1111-1111-1111-111111111111/state",
            ))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&cp)
            .await;
        let files = MockServer::start().await;
        let a = activities(&cp, &files);
        let base = RecordRunInput {
            run_id: Uuid::new_v4(),
            source_id: input().source_id,
            started_at: Utc::now(),
            finished_at: Utc::now(),
            outcome: RunOutcome::Ingested,
            items: 1,
            job_ids: vec![Uuid::new_v4()],
            error: None,
            state: Some(IncrementalState {
                etag: Some("\"v2\"".into()),
                ..Default::default()
            }),
        };
        a.record(&base).await.expect("recorded with state");

        let failed = RecordRunInput {
            run_id: Uuid::new_v4(),
            outcome: RunOutcome::Failed,
            error: Some("boom".into()),
            state: None,
            ..base
        };
        a.record(&failed).await.expect("recorded without state");
        // `expect(1)` on the state PUT is verified when `cp` drops.
    }

    /// A control plane that records runs, answering `change` as the run's status change,
    /// with a Lab outbox answering `outbox`.
    async fn control_plane_recording(
        change: Option<serde_json::Value>,
        outbox: u16,
        posts: u64,
    ) -> MockServer {
        let cp = MockServer::start().await;
        let mut answer = serde_json::json!({
            "run_id": Uuid::nil(), "source_id": Uuid::nil(), "started_at": Utc::now(),
            "outcome": "failed", "items": 0, "job_ids": [],
        });
        if let Some(change) = change {
            answer["status_change"] = change;
        }
        Mock::given(method("POST"))
            .and(path("/internal/source-runs"))
            .respond_with(ResponseTemplate::new(201).set_body_json(answer))
            .mount(&cp)
            .await;
        Mock::given(method("POST"))
            .and(path("/internal/lab-events"))
            .respond_with(
                ResponseTemplate::new(outbox).set_body_json(serde_json::json!({"inserted": 1})),
            )
            .expect(posts)
            .mount(&cp)
            .await;
        cp
    }

    fn failing_change(tenant: &str) -> serde_json::Value {
        serde_json::json!({
            "status": "failing", "consecutive_failures": 1, "source_name": "tmdb",
            "tenant_id": tenant, "pipeline_uid": "movies",
        })
    }

    fn failed_run() -> RecordRunInput {
        RecordRunInput {
            run_id: Uuid::parse_str("22222222-2222-2222-2222-222222222222").expect("uuid"),
            source_id: input().source_id,
            started_at: Utc::now(),
            finished_at: Utc::now(),
            outcome: RunOutcome::Failed,
            items: 0,
            job_ids: vec![],
            error: Some(
                "non-retryable: fetch rejected: GET https://x/a: status 403 Forbidden".into(),
            ),
            state: None,
        }
    }

    #[tokio::test]
    async fn a_lab_source_that_starts_failing_posts_a_status_change() {
        let cp = control_plane_recording(Some(failing_change(LAB_PROJECT)), 202, 1).await;
        let files = MockServer::start().await;
        let run = failed_run();
        activities(&cp, &files)
            .with_lab_events(true)
            .record(&run)
            .await
            .expect("recorded");
        let posted = cp
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.url.path() == "/internal/lab-events")
            .expect("posted");
        let body: serde_json::Value = serde_json::from_slice(&posted.body).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        let e = &events[0];
        assert_eq!(e["type"], "source.status_changed");
        assert_eq!(
            e["id"],
            meili_ingest_usage::lab::lab_source_status_event_id(run.source_id, run.run_id)
                .to_string()
        );
        assert_eq!(e["project_id"], LAB_PROJECT);
        assert_eq!(e["data"]["status"], "failing");
        assert_eq!(e["data"]["reason"], "source_auth");
        assert_eq!(e["data"]["source_name"], "tmdb");
        assert_eq!(e["data"]["pipeline"], "movies");
        assert_eq!(e["data"]["run_id"], run.run_id.to_string());
        assert_eq!(e["data"]["consecutive_failures"], 1);
    }

    #[tokio::test]
    async fn no_status_change_is_posted_without_the_flag_a_lab_tenant_or_a_change() {
        let files = MockServer::start().await;
        for (flag, change) in [
            (false, Some(failing_change(LAB_PROJECT))),
            (true, Some(failing_change("hackersearch"))),
            (true, None),
        ] {
            let cp = control_plane_recording(change, 202, 0).await;
            activities(&cp, &files)
                .with_lab_events(flag)
                .record(&failed_run())
                .await
                .expect("recorded");
        }
    }

    #[tokio::test]
    async fn an_outbox_failure_retries_the_recording_not_the_run() {
        let cp = control_plane_recording(Some(failing_change(LAB_PROJECT)), 500, 1).await;
        let files = MockServer::start().await;
        let err = activities(&cp, &files)
            .with_lab_events(true)
            .record(&failed_run())
            .await
            .expect_err("the event must not be lost");
        assert!(err.is_retryable(), "{err:?}");
    }

    #[tokio::test]
    async fn a_run_of_a_source_deleted_meanwhile_is_dropped_not_retried() {
        let cp = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/source-runs"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&cp)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&cp)
            .await;
        let files = MockServer::start().await;
        let run = RecordRunInput {
            run_id: Uuid::new_v4(),
            source_id: input().source_id,
            started_at: Utc::now(),
            finished_at: Utc::now(),
            outcome: RunOutcome::Ingested,
            items: 1,
            job_ids: vec![],
            error: None,
            state: Some(IncrementalState::default()),
        };
        activities(&cp, &files)
            .record(&run)
            .await
            .expect("nothing left to record is not an error");
    }

    // --- Credit pre-check (spec v2 §8.1): before anything is fetched or staged ---

    /// Files that must never be fetched: `expect(0)` is verified when they drop.
    async fn files_never_fetched() -> MockServer {
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
            .expect(0)
            .mount(&files)
            .await;
        files
    }

    async fn requests_to(cp: &MockServer, p: &str) -> Vec<wiremock::Request> {
        cp.received_requests()
            .await
            .expect("recorded")
            .into_iter()
            .filter(|r| r.url.path() == p)
            .collect()
    }

    fn lab_row(files: &MockServer) -> serde_json::Value {
        let mut row = source_row(&format!("{}/feed.json", files.uri()), None);
        row["tenant_id"] = serde_json::json!(LAB_PROJECT);
        row
    }

    #[tokio::test]
    async fn a_run_for_a_project_without_credits_fails_before_fetching() {
        let files = files_never_fetched().await;
        let cp = control_plane_with_credits(
            lab_row(&files),
            pipeline(true),
            ResponseTemplate::new(402).set_body_json(serde_json::json!({
                "error": format!("project {LAB_PROJECT} is over its monthly budget; raise it in the Lab console or wait for next month"),
                "code": "insufficient_credits"
            })),
        )
        .await;
        let err = activities(&cp, &files)
            .with_control_plane_token(Some("cp-token".into()))
            .resolve(&input())
            .await
            .expect_err("no credits");
        // The control plane's message names the project; it is not repeated.
        assert!(
            matches!(&err, PluginError::NonRetryable(m)
            if m == &format!(
                "source run refused: project {LAB_PROJECT} is over its monthly budget; \
                 raise it in the Lab console or wait for next month"
            )),
            "the run fails now and the next tick tries again: {err:?}"
        );
        let checks = requests_to(&cp, &format!("/internal/lab/credits/{LAB_PROJECT}")).await;
        assert_eq!(checks.len(), 1);
        assert_eq!(
            checks[0]
                .headers
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer cp-token"),
            "the check presents CONTROL_PLANE_TOKEN"
        );
        assert!(
            requests_to(&cp, "/internal/jobs").await.is_empty(),
            "no job row, nothing staged"
        );
    }

    #[tokio::test]
    async fn a_lab_outage_is_retryable_and_fetches_nothing() {
        let files = files_never_fetched().await;
        let cp = control_plane_with_credits(
            lab_row(&files),
            pipeline(true),
            ResponseTemplate::new(503).set_body_json(serde_json::json!({
                "error": "the Lab has been unreachable", "code": "lab_unavailable"
            })),
        )
        .await;
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("lab down");
        assert!(matches!(err, PluginError::Retryable(_)), "{err:?}");
    }

    #[tokio::test]
    async fn a_control_plane_without_the_credit_route_fails_closed() {
        // An older control plane answers 404: the run does not go ahead unchecked.
        let files = files_never_fetched().await;
        let cp =
            control_plane_with_credits(lab_row(&files), pipeline(true), ResponseTemplate::new(404))
                .await;
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("no route");
        assert!(matches!(err, PluginError::Retryable(_)), "{err:?}");
    }

    #[tokio::test]
    async fn a_run_the_control_plane_does_not_check_proceeds() {
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/feed.json"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{\"id\":1}", "application/json"))
            .expect(1)
            .mount(&files)
            .await;
        let cp = control_plane(lab_row(&files), pipeline(true)).await;
        let out = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect("resolves");
        assert!(matches!(out, ResolveSourceOutput::Ready { .. }), "{out:?}");
        assert_eq!(
            requests_to(&cp, &format!("/internal/lab/credits/{LAB_PROJECT}"))
                .await
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn a_tenant_that_is_not_a_lab_project_is_not_checked() {
        // A Meilisearch Cloud project id (or any non-canonical id) is never billed: the worker does
        // not ask, so it cannot fail such runs against a control plane without the route.
        for tenant in ["tenant-1", "0192F3C1-7C2E-7B1A-9F00-3C9D2E4A5B61"] {
            let files = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/feed.json"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw("{\"id\":1}", "application/json"),
                )
                .mount(&files)
                .await;
            let mut row = source_row(&format!("{}/feed.json", files.uri()), None);
            row["tenant_id"] = serde_json::json!(tenant);
            let cp =
                control_plane_with_credits(row, pipeline(true), ResponseTemplate::new(402)).await;
            activities(&cp, &files)
                .resolve(&input())
                .await
                .unwrap_or_else(|e| panic!("{tenant}: not a Lab project, not checked: {e:?}"));
            let checks = cp
                .received_requests()
                .await
                .expect("recorded")
                .iter()
                .filter(|r| r.url.path().starts_with("/internal/lab/credits/"))
                .count();
            assert_eq!(checks, 0, "{tenant}");
        }
    }

    #[tokio::test]
    async fn a_402_without_a_message_names_the_project() {
        let files = files_never_fetched().await;
        let cp =
            control_plane_with_credits(lab_row(&files), pipeline(true), ResponseTemplate::new(402))
                .await;
        let err = activities(&cp, &files)
            .resolve(&input())
            .await
            .expect_err("no credits");
        assert!(
            matches!(&err, PluginError::NonRetryable(m)
            if m == &format!(
                "project {LAB_PROJECT} may not spend in the Lab (no balance left, over its \
                 monthly budget, or inactive); source run refused"
            )),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_source_without_a_tenant_is_not_checked() {
        let files = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/feed.json"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{\"id\":1}", "application/json"))
            .mount(&files)
            .await;
        let mut row = source_row(&format!("{}/feed.json", files.uri()), None);
        row.as_object_mut().expect("object").remove("tenant_id");
        let cp = control_plane_with_credits(row, pipeline(true), ResponseTemplate::new(402)).await;
        activities(&cp, &files)
            .resolve(&input())
            .await
            .expect("a global source has no project to check");
        let checks = cp
            .received_requests()
            .await
            .expect("recorded")
            .iter()
            .filter(|r| r.url.path().starts_with("/internal/lab/credits/"))
            .count();
        assert_eq!(checks, 0);
    }
}
