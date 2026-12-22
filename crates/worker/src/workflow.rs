//! The `PipelineWorkflow`: one Temporal workflow per ingest job.
//!
//! The workflow walks the pipeline DAG in topological order, running every step that
//! is ready as an `execute_step` activity (fanned out into N parallel activities when
//! `fan_out` is set), routing each activity to the task queue of its plugin
//! (SPEC §8.3) and injecting the tenant [`MeiliContext`] into the indexer's config
//! (SPEC §7.4).
//!
//! Workflow code must stay deterministic: no I/O, no clocks, no tokio primitives —
//! only `ctx.execute_activity` and `temporalio_sdk::workflows::join_all`.

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};

use meili_ingest_plugin_sdk::{
    INDEXER_PLUGIN, IndexReport, JobStatus, PipelineWorkflowInput, PipelineWorkflowOutput,
    PluginInput, PluginOutput, RetryConfig, StepActivityInput, StepActivityOutput, StepDefinition,
    StepTries, WorkflowProgress, inject_meili_context,
};
use meili_ingest_router::plugin_task_queue;
use meili_ingest_usage::lab::reason::INVALID_CONFIG;
use meili_ingest_usage::{JobUsageInput, MAX_REPORT_BYTES, bound_steps, clean_error};
use temporalio_common::RetryPolicy;
use temporalio_common::error::IncomingError;
use temporalio_common::protos::temporal::api::failure::v1::Failure;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::workflows::{join_all, select};
use temporalio_sdk::{
    ActivityCancellationType, ActivityCloseTimeouts, ActivityExecutionError, ActivityOptions,
    ApplicationFailure, SyncWorkflowContext, WorkflowCancellationToken, WorkflowContext,
    WorkflowContextView, WorkflowResult, WorkflowTermination,
};

use crate::activity::{FanOutActivityInput, JobStartedInput, StepActivities, StepFailureDetails};
use crate::dag::{
    BranchError, FanOut, RoundEnd, StepFailure, StepMetering, StepOutcome, fan_out_branches,
    merge_branches, merge_total, ready_steps, resolve_input, settle_round,
};
use crate::tries::counted_options;

/// Upper bound on parallel activities scheduled by one fan-out step (keeps the
/// workflow history well under Temporal's event limits).
pub const MAX_FAN_OUT_BRANCHES: usize = 500;

/// How long the usage activity keeps retrying. Its rows are what the Lab bills from,
/// so a control-plane or analytics outage must not lose them; the job's own status is
/// written first and does not wait on this (spec §5.3).
const USAGE_RETRY_WINDOW: Duration = Duration::from_secs(7 * 24 * 3_600);

/// Heartbeat timeout for every step activity. The activity keeps itself alive every
/// 20 s independently of the plugin.
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(90);

/// How much later than the step's own timeout Temporal cuts an attempt: the activity gives
/// its plugin 10 s to stop, then has to answer.
const TIMEOUT_MARGIN: Duration = Duration::from_secs(20);

/// Patch marker: a cancelled job waits for its running steps to answer the cancellation,
/// because only their answer says how many documents they had written. A history
/// recorded without it stopped at once, and must replay that way.
///
/// Asked for only once a job is cancelled: a worker that does not know the marker cannot
/// go on with a job that has it, so the jobs that are not cancelled survive a rollback.
const WAIT_FOR_CANCELLED_STEPS: &str = "wait-for-cancelled-steps";

/// One ingest job.
#[workflow]
#[derive(Default)]
pub struct PipelineWorkflow {
    progress: WorkflowProgress,
}

#[workflow_methods]
impl PipelineWorkflow {
    /// Run the pipeline to completion.
    #[run]
    pub async fn run(
        ctx: &mut WorkflowContext<Self>,
        input: PipelineWorkflowInput,
    ) -> WorkflowResult<PipelineWorkflowOutput> {
        let order = match input.pipeline.validate() {
            Ok(o) => o,
            Err(e) => {
                let msg = clean_error(&format!("invalid pipeline {}: {e}", input.pipeline.uid));
                ctx.state_mut(|s| {
                    s.progress.status = JobStatus::Failed;
                    s.progress.error = Some(msg.clone());
                });
                // Report it like any failed job: the status write-back and the Lab's
                // job.failed go through the usage activity. Nothing ran, so the job
                // started and ended now.
                let now = ctx.workflow_time();
                Self::emit_usage(
                    ctx,
                    &input,
                    JobEnd {
                        status: JobStatus::Failed,
                        started_at: now,
                        error: Some(msg.clone()),
                        reason: Some(INVALID_CONFIG.to_string()),
                        index_report: None,
                    },
                )
                .await;
                return Err(ApplicationFailure::non_retryable(anyhow::anyhow!(msg)).into());
            }
        };
        ctx.state_mut(|s| {
            s.progress.status = JobStatus::Running;
            s.progress.total_steps = order.len();
        });
        // Workflow time, not the wall clock: workflow code must stay deterministic on
        // replay, and this is the value Temporal records in history.
        let started_at = ctx.workflow_time();

        // Tell the control plane the job is running, so the job list does not show
        // "queued" for work that is already under way. Best effort: a failure here
        // must not fail the ingest.
        let started_input = JobStartedInput {
            job_id: input.job_id,
            current_step: order.first().cloned(),
        };
        if let Err(e) = ctx
            .execute_activity(
                StepActivities::record_job_started,
                started_input,
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30))
                    .task_queue("workers-general".to_string())
                    .retry_policy(RetryPolicy::builder().maximum_attempts(3).build())
                    .build(),
            )
            .await
        {
            tracing::warn!(job_id = %input.job_id, error = %e, "could not mark the job running");
        }

        let mut done: HashMap<String, PluginOutput> = HashMap::new();
        let mut index_report: Option<IndexReport> = None;

        loop {
            if ctx.state(|s| s.progress.cancel_requested) {
                return Self::finish_cancelled(ctx, &input, started_at, index_report.as_ref())
                    .await;
            }
            let ready: Vec<StepDefinition> = ready_steps(&input.pipeline, &order, &done)
                .into_iter()
                .cloned()
                .collect();
            if ready.is_empty() {
                break;
            }
            ctx.state_mut(|s| {
                s.progress.current_step = ready.first().map(|st| clean_error(&st.id));
            });

            // Run all ready (mutually independent) steps in parallel.
            let mut step_futs = Vec::with_capacity(ready.len());
            for step in &ready {
                step_futs.push(Self::run_step(ctx, &input, step, &done));
            }
            let results = join_all(step_futs).await;

            // Every step of the round has finished: record all of them before acting
            // on a failure or a cancellation, so what the siblings of a failed step
            // consumed is still metered.
            let round = settle_round(&ready, results);
            if round.index_report.is_some() {
                index_report = round.index_report;
            }
            let completed = round.outputs.len();
            let rows = round.rows;
            ctx.state_mut(|s| {
                s.progress.completed_steps += completed;
                s.progress.steps.extend(rows);
            });
            done.extend(round.outputs);
            // A step asked to stop may fail instead (its request was cut short): the job
            // was cancelled all the same.
            let cancelled =
                ctx.cancellation_token().is_cancelled() && ctx.patched(WAIT_FOR_CANCELLED_STEPS);
            match round.end {
                None => {}
                Some(_) if cancelled => {
                    return Self::finish_cancelled(ctx, &input, started_at, index_report.as_ref())
                        .await;
                }
                Some(RoundEnd::Cancelled) => {
                    return Self::finish_cancelled(ctx, &input, started_at, index_report.as_ref())
                        .await;
                }
                Some(RoundEnd::Failed(full)) => {
                    ctx.state_mut(|s| {
                        s.progress.status = JobStatus::Failed;
                        s.progress.error = Some(full.clone());
                    });
                    // A failed job still consumed tokens and CPU, so meter it
                    // before failing. Cancellation does the same.
                    Self::emit_usage(
                        ctx,
                        &input,
                        JobEnd {
                            status: JobStatus::Failed,
                            started_at,
                            error: Some(full.clone()),
                            reason: None,
                            index_report: index_report.as_ref(),
                        },
                    )
                    .await;
                    return Err(ApplicationFailure::non_retryable(anyhow::anyhow!(full)).into());
                }
            }
        }

        ctx.state_mut(|s| {
            s.progress.status = JobStatus::Succeeded;
            s.progress.current_step = None;
        });
        Self::emit_usage(
            ctx,
            &input,
            JobEnd {
                status: JobStatus::Succeeded,
                started_at,
                error: None,
                reason: None,
                index_report: index_report.as_ref(),
            },
        )
        .await;
        // The output is a payload too.
        let steps = bound_steps(ctx.state(|s| s.progress.steps.clone()), MAX_REPORT_BYTES);
        Ok(PipelineWorkflowOutput {
            job_id: input.job_id,
            status: JobStatus::Succeeded,
            steps,
            index_report,
            error: None,
        })
    }

    /// Request cancellation: no further steps are scheduled.
    #[signal]
    pub fn cancel(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _input: ()) {
        self.progress.cancel_requested = true;
    }

    /// Full progress snapshot.
    #[query]
    pub fn progress(&self, _ctx: &WorkflowContextView) -> WorkflowProgress {
        let mut progress = self.progress.clone();
        progress.steps = bound_steps(progress.steps, MAX_REPORT_BYTES);
        progress
    }

    /// Currently executing step id (empty when none).
    #[query]
    pub fn current_step(&self, _ctx: &WorkflowContextView) -> String {
        self.progress.current_step.clone().unwrap_or_default()
    }
}

/// Human-readable reason an activity failed.
///
/// Temporal's own `Display` is always "Activity task failed"; the message a plugin
/// produced sits in the failure's cause chain. Walk it and return the deepest
/// non-empty message so `GET /jobs/{id}` shows something actionable.
///
/// This and [`deepest_failure_message`] are where an error enters workflow state, so
/// both return it cleaned ([`clean_error`]): every payload built from the state then
/// stays small and storable.
pub(crate) fn describe_activity_failure(err: &ActivityExecutionError) -> String {
    err.failure()
        .and_then(deepest_failure_message)
        .unwrap_or_else(|| clean_error(&err.to_string()))
}

/// Deepest non-generic message in a failure's cause chain, cleaned.
pub(crate) fn deepest_failure_message(failure: &Failure) -> Option<String> {
    {
        fn deepest(failure: &Failure) -> Option<String> {
            let mut best = non_empty(&failure.message);
            let mut current = failure.cause.as_deref();
            while let Some(f) = current {
                if let Some(m) = non_empty(&f.message) {
                    best = Some(m);
                }
                current = f.cause.as_deref();
            }
            best
        }
        fn non_empty(s: &str) -> Option<String> {
            let s = s.trim();
            (!s.is_empty() && s != "Activity task failed").then(|| s.to_string())
        }
        deepest(failure).map(|m| clean_error(&m))
    }
}

/// Documents a step activity that did not complete had already written, over every
/// attempt: carried by the failure the activity returned, or by its last heartbeat when
/// it timed out. 0 when neither says, as in every history recorded before
/// [`StepFailureDetails`] existed.
fn documents_written(err: &ActivityExecutionError) -> usize {
    let details = match err {
        ActivityExecutionError::Failed(e) => match e.cause() {
            Some(IncomingError::Application(e)) => e.details::<StepFailureDetails>(),
            Some(IncomingError::Timeout(e)) => e.last_heartbeat_details(),
            _ => return 0,
        },
        ActivityExecutionError::Cancelled(e) => e.details(),
        _ => return 0,
    };
    let written = details.ok().flatten().map_or(0, |d| d.documents_written);
    usize::try_from(written).unwrap_or(usize::MAX)
}

#[cfg(test)]
fn describe_failure_for_test(failure: &Failure) -> String {
    deepest_failure_message(failure).unwrap_or_default()
}

/// Workflow time as a UTC timestamp for the usage event.
///
/// Uses `WorkflowContext::workflow_time`, which replays identically, rather than the
/// wall clock, which would make the workflow non-deterministic.
pub(crate) fn to_utc(time: Option<SystemTime>) -> DateTime<Utc> {
    time.map(DateTime::<Utc>::from)
        .unwrap_or_else(|| DateTime::<Utc>::from(UNIX_EPOCH))
}

/// MIME of the job's original input, when it is known. Documents are JSON whether
/// the gateway sent them inline or staged them in the blob store.
fn initial_mime(input: &PluginInput) -> String {
    match input {
        PluginInput::Bytes(b) => b.mime.clone(),
        PluginInput::Ref(r) if r.mime() == Some(meili_ingest_blob::SPILLED_OUTPUT_MIME) => {
            "application/json".to_string()
        }
        PluginInput::Ref(r) => r.mime().unwrap_or("").to_string(),
        PluginInput::Documents(_) => "application/json".to_string(),
        _ => String::new(),
    }
}

/// How a job ended, for [`PipelineWorkflow::emit_usage`].
struct JobEnd<'a> {
    status: JobStatus,
    started_at: Option<SystemTime>,
    error: Option<String>,
    /// A Lab `reason` code the workflow knows better than the error text.
    reason: Option<String>,
    /// The indexer's report, when it ran.
    index_report: Option<&'a IndexReport>,
}

/// The Meilisearch index a job writes to: the one the indexer reported, else the one
/// every indexer step names itself (it beats the request's), else the request's.
/// Empty when none is known.
fn job_index(report: Option<&IndexReport>, input: &PipelineWorkflowInput) -> String {
    report
        .map(|r| r.index.as_str())
        .or_else(|| input.pipeline.fixed_index())
        .or(input.context.index.as_deref())
        .map(str::trim)
        .filter(|i| !i.is_empty())
        .unwrap_or_default()
        .to_string()
}

impl PipelineWorkflow {
    async fn finish_cancelled(
        ctx: &mut WorkflowContext<Self>,
        input: &PipelineWorkflowInput,
        started_at: Option<SystemTime>,
        index_report: Option<&IndexReport>,
    ) -> WorkflowResult<PipelineWorkflowOutput> {
        ctx.state_mut(|s| {
            s.progress.status = JobStatus::Cancelled;
            s.progress.current_step = None;
        });
        Self::emit_usage(
            ctx,
            input,
            JobEnd {
                status: JobStatus::Cancelled,
                started_at,
                error: None,
                reason: None,
                index_report,
            },
        )
        .await;
        Err(WorkflowTermination::cancelled())
    }

    /// Ship this job's usage to the analytics store.
    ///
    /// Delivery is at-least-once: the activity is retried by Temporal until it
    /// succeeds, which is what makes the data safe to bill from. Duplicates from a
    /// retry are collapsed downstream because every row carries a deterministic id.
    /// The activity is best-effort in one direction only — if it exhausts its
    /// retries the job's own outcome is not changed, since losing a usage row must
    /// never turn a successful ingest into a failure.
    async fn emit_usage(
        ctx: &WorkflowContext<Self>,
        input: &PipelineWorkflowInput,
        end: JobEnd<'_>,
    ) {
        let JobEnd {
            status,
            started_at,
            error,
            reason,
            index_report,
        } = end;
        let steps = ctx.state(|s| s.progress.steps.clone());
        let usage_input = JobUsageInput {
            job_id: input.job_id,
            workflow_id: PipelineWorkflowInput::workflow_id(input.job_id),
            pipeline_uid: input.pipeline.uid.clone(),
            pipeline_builtin: input.pipeline.builtin,
            tenant_id: input.context.tenant_id.clone().unwrap_or_default(),
            region: input.context.region.clone().unwrap_or_default(),
            index_name: job_index(index_report, input),
            task_queue: "workers-general".to_string(),
            status,
            started_at: to_utc(started_at),
            finished_at: to_utc(ctx.workflow_time()),
            input_bytes: input.input.approx_size() as u64,
            input_mime: initial_mime(&input.input),
            steps,
            error,
            reason,
            group: input.group.clone(),
        }
        .bounded();
        let opts =
            ActivityOptions::with_close_timeouts(ActivityCloseTimeouts::ScheduleAndStartToClose {
                schedule_to_close: USAGE_RETRY_WINDOW,
                start_to_close: Duration::from_secs(60),
            })
            .task_queue("workers-general".to_string())
            // Detached from the workflow's cancellation token. Activities inherit
            // workflow cancellation, so on a cancelled job this one would be killed
            // before it ran — and a cancelled job has still consumed tokens and CPU
            // that must be billed.
            .cancellation_token(WorkflowCancellationToken::new())
            .retry_policy(
                RetryPolicy::builder()
                    .initial_interval(Duration::from_secs(2))
                    .backoff_coefficient(2.0)
                    .maximum_interval(Duration::from_secs(300))
                    .build(),
            )
            .build();
        if let Err(e) = ctx
            .execute_activity(StepActivities::record_usage, usage_input, opts)
            .await
        {
            // Swallow: the job's result must not depend on the analytics store.
            tracing::error!(job_id = %input.job_id, error = %e, "usage event was not recorded");
        }
    }

    fn activity_options(step: &StepDefinition) -> ActivityOptions {
        // The activity ends a try that takes too long itself; this is for one that cannot.
        let start_to_close =
            Duration::from_secs(step.effective_timeout_secs()).saturating_add(TIMEOUT_MARGIN);
        let (timeouts, policy) = counted_options(&step.effective_retry(), start_to_close);
        ActivityOptions::with_close_timeouts(timeouts)
            .task_queue(plugin_task_queue(&step.plugin).to_string())
            .heartbeat_timeout(HEARTBEAT_TIMEOUT)
            .retry_policy(policy)
            .cancellation_type(ActivityCancellationType::WaitCancellationCompleted)
            .build()
    }

    /// Run one step activity. When the job is cancelled, wait for it to answer: it gives
    /// its plugin a few seconds to stop, and one whose worker is gone ends with its
    /// heartbeat timeout. See [`WAIT_FOR_CANCELLED_STEPS`].
    async fn execute_step(
        ctx: &WorkflowContext<Self>,
        input: StepActivityInput,
        opts: ActivityOptions,
    ) -> Result<StepActivityOutput, BranchError> {
        let mut step = ctx.execute_activity(StepActivities::execute_step, input, opts);
        let token = ctx.cancellation_token();
        let mut cancelled = token.cancelled();
        let ended = select! {
            ended = step => ended,
            _ = cancelled => {
                if !ctx.patched(WAIT_FOR_CANCELLED_STEPS) {
                    return Err(BranchError::Cancelled { documents: 0 });
                }
                step.await
            }
        };
        ended.map_err(Self::branch_error)
    }

    fn step_config(step: &StepDefinition, input: &PipelineWorkflowInput) -> serde_json::Value {
        let mut config = step.config.clone();
        if step.plugin == INDEXER_PLUGIN {
            inject_meili_context(&mut config, &input.context);
        }
        config
    }

    fn branch_error(e: ActivityExecutionError) -> BranchError {
        let documents = documents_written(&e);
        match e {
            ActivityExecutionError::Cancelled(_) => BranchError::Cancelled { documents },
            other => BranchError::Failed {
                message: describe_activity_failure(&other),
                documents,
            },
        }
    }

    /// Failure of a step that is one activity: there is nothing to meter but the
    /// documents it had written, since a failed activity returns no output.
    fn step_failure(e: BranchError) -> StepFailure {
        let metering = |documents| StepMetering {
            documents,
            ..StepMetering::none(1)
        };
        match e {
            BranchError::Cancelled { documents } => {
                StepFailure::Cancelled((documents > 0).then(|| metering(documents)))
            }
            BranchError::Failed { message, documents } => StepFailure::Failed {
                message,
                metering: Box::new(metering(documents)),
            },
        }
    }

    /// Run one step (all its branches). Returns the merged output and its metering.
    async fn run_step(
        ctx: &WorkflowContext<Self>,
        input: &PipelineWorkflowInput,
        step: &StepDefinition,
        done: &HashMap<String, PluginOutput>,
    ) -> Result<StepOutcome, StepFailure> {
        let opts = Self::activity_options(step);
        let config = Self::step_config(step, input);
        let merge_total = merge_total(&input.pipeline, &step.id);
        let mk = |branch: Option<usize>, total: Option<usize>, branch_input: PluginInput| {
            StepActivityInput {
                job_id: input.job_id,
                step_id: step.id.clone(),
                plugin: step.plugin.clone(),
                config: config.clone(),
                input: branch_input,
                branch,
                branch_total: total,
                merge_total,
                tenant_id: input.context.tenant_id.clone(),
                tries: Some(StepTries {
                    retry: step.effective_retry(),
                    timeout_secs: step.effective_timeout_secs(),
                }),
            }
        };

        let Some(path) = step.fan_out.as_deref() else {
            let step_input = resolve_input(step, &input.input, done);
            let out = Self::execute_step(ctx, mk(None, None, step_input), opts)
                .await
                .map_err(Self::step_failure)?;
            return Ok(StepOutcome {
                metering: StepMetering {
                    branches: 1,
                    duration_ms: out.duration_ms,
                    input_bytes: out.input_bytes,
                    usage: out.usage,
                    documents: out.documents_out as usize,
                },
                output: out.output,
            });
        };

        // Fan-out: exactly one dependency (validated).
        let upstream = step
            .depends_on
            .first()
            .and_then(|d| done.get(d))
            .cloned()
            .unwrap_or(PluginOutput::Empty);
        let branches = match fan_out_branches(path, upstream, MAX_FAN_OUT_BRANCHES) {
            FanOut::Branches(b) => b,
            FanOut::NeedsActivity(spilled) => {
                let (timeouts, policy) =
                    counted_options(&RetryConfig::default(), Duration::from_secs(300));
                let expanded = ctx
                    .execute_activity(
                        StepActivities::expand_fan_out,
                        FanOutActivityInput {
                            job_id: input.job_id,
                            step_id: step.id.clone(),
                            upstream: spilled,
                            path: path.to_string(),
                            max_branches: MAX_FAN_OUT_BRANCHES,
                        },
                        ActivityOptions::with_close_timeouts(timeouts)
                            .task_queue("workers-general".to_string())
                            .retry_policy(policy)
                            .build(),
                    )
                    .await
                    .map_err(|e| Self::step_failure(Self::branch_error(e)))?;
                expanded.branches
            }
            FanOut::Invalid(why) => {
                return Err(StepFailure::Failed {
                    message: format!(
                        "fan_out {path:?} cannot split the output of step {}: {why}",
                        step.depends_on.first().map_or("?", String::as_str)
                    ),
                    metering: Box::new(StepMetering::none(1)),
                });
            }
        };
        let total = branches.len();
        let futs: Vec<_> = branches
            .into_iter()
            .enumerate()
            .map(|(i, b)| Self::execute_step(ctx, mk(Some(i), Some(total), b), opts.clone()))
            .collect();
        let results = join_all(futs).await;
        merge_branches(results)
    }
}

#[cfg(test)]
mod tests {
    use temporalio_common::protos::temporal::api::failure::v1::Failure;

    fn failure(message: &str, cause: Option<Failure>) -> Failure {
        Failure {
            message: message.to_string(),
            cause: cause.map(Box::new),
            ..Default::default()
        }
    }

    #[test]
    fn documents_report_the_same_input_mime_inline_or_staged() {
        use meili_ingest_plugin_sdk::{Blob, ContentRef, Document, PluginInput};
        let inline = PluginInput::Documents(vec![Document::with_id("1", "x")]);
        // What the gateway sends for documents above INLINE_MAX_BYTES.
        let staged = PluginInput::Ref(ContentRef::Staged {
            uri: "jobs/j/gateway/documents.json".into(),
            mime: Some(meili_ingest_blob::SPILLED_OUTPUT_MIME.into()),
            filename: None,
            origin: None,
            charset: None,
        });
        assert_eq!(super::initial_mime(&inline), "application/json");
        assert_eq!(super::initial_mime(&staged), "application/json");
        // Every other input keeps its own type.
        let upload = PluginInput::Ref(ContentRef::Staged {
            uri: "jobs/j/input/a.pdf".into(),
            mime: Some("application/pdf".into()),
            filename: Some("a.pdf".into()),
            origin: None,
            charset: None,
        });
        assert_eq!(super::initial_mime(&upload), "application/pdf");
        let bytes = PluginInput::Bytes(Blob::new(vec![1], "text/csv", None));
        assert_eq!(super::initial_mime(&bytes), "text/csv");
    }

    #[test]
    fn the_job_index_prefers_what_the_indexer_reported() {
        use meili_ingest_plugin_sdk::{
            IndexReport, MeiliContext, PipelineDefinition, PipelineWorkflowInput, PluginInput,
            StepDefinition,
        };
        let pipeline = |index: Option<&str>| PipelineDefinition {
            uid: "movies".into(),
            name: "movies".into(),
            description: None,
            version: 1,
            trigger: None,
            steps: vec![
                StepDefinition::new("index", "meili_indexer").config(match index {
                    Some(i) => serde_json::json!({ "index": i }),
                    None => serde_json::json!({}),
                }),
            ],
            builtin: false,
            tenant_id: None,
        };
        let input = |index: Option<&str>, ctx: Option<&str>| PipelineWorkflowInput {
            job_id: uuid::Uuid::nil(),
            pipeline: pipeline(index),
            input: PluginInput::Empty,
            context: MeiliContext {
                index: ctx.map(str::to_string),
                ..Default::default()
            },
            group: None,
        };
        let report = IndexReport {
            index: "reported".into(),
            document_count: 1,
            task_uids: vec![],
        };
        assert_eq!(
            super::job_index(Some(&report), &input(Some("pinned"), Some("ctx"))),
            "reported"
        );
        assert_eq!(
            super::job_index(None, &input(Some("pinned"), Some("ctx"))),
            "pinned",
            "a step's own index beats the request's"
        );
        assert_eq!(super::job_index(None, &input(None, Some("ctx"))), "ctx");
        assert_eq!(super::job_index(None, &input(None, None)), "");
        assert_eq!(super::job_index(None, &input(None, Some("  "))), "");
    }

    #[test]
    fn deepest_cause_message_is_reported() {
        // Temporal wraps the plugin's message two levels down.
        let inner = failure(
            "plugin \"chunker\" received bytes that are not valid UTF-8 text",
            None,
        );
        let middle = failure("activity error", Some(inner));
        let top = failure("Activity task failed", Some(middle));
        assert_eq!(
            super::describe_failure_for_test(&top),
            "plugin \"chunker\" received bytes that are not valid UTF-8 text"
        );
    }

    #[test]
    fn generic_wrapper_alone_is_not_reported_as_the_reason() {
        let top = failure("Activity task failed", None);
        assert_eq!(super::describe_failure_for_test(&top), "");
    }

    #[test]
    fn a_message_enters_workflow_state_small_and_without_nul() {
        // What `throw doc.content` leaves: Temporal lets about 2 MB through.
        let huge = failure(&format!("a\0{}", "x".repeat(1_950_000)), None);
        let message =
            super::describe_failure_for_test(&failure("Activity task failed", Some(huge)));
        assert!(message.starts_with("ax"));
        assert_eq!(
            message.chars().count(),
            meili_ingest_usage::MAX_JOB_ERROR_CHARS
        );
    }

    #[test]
    fn single_message_is_kept() {
        let top = failure("meilisearch rejected the batch", None);
        assert_eq!(
            super::describe_failure_for_test(&top),
            "meilisearch rejected the batch"
        );
    }
}
