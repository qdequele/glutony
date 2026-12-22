//! `POST /ingest` and `POST /ingest/batch` (SPEC §4 Tier 1), plus the submission flow
//! shared with the explicit-pipeline route.

use axum::Json;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode};
use chrono::Utc;
use meili_ingest_plugin_sdk::{
    ARCHIVE_JOB_PIPELINE, ArchiveWorkflowInput, ContentRef, ForcedPipeline, JobStatus,
    MeiliContext, PipelineDefinition, PipelineWorkflowInput, PluginInput,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Query, QueryParams, query_param, receive_payload};
use crate::connections::require_tenant_connections;
use crate::context::{
    lists_fetch_allowlist, require_destination, resolve_index, resolve_request_context,
};
use crate::error::{ErrorBody, GatewayError};
use crate::extract::{BatchItem, Extracted, IngestPayload};
use crate::state::{AppState, JobRecord};

/// Response of the ingest routes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestResponse {
    /// Job id (also the suffix of the Temporal workflow id).
    pub job_id: Uuid,
    /// Pipeline uid that will run.
    pub pipeline_used: String,
    /// Fully resolved index name.
    pub target_index: String,
    /// Always `"queued"`.
    pub status: String,
}

/// One entry of a batch response: a started job or a per-item error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BatchEntry {
    /// Started.
    Job(IngestResponse),
    /// Failed; the other items are unaffected.
    Error(ErrorBody),
}

/// Response of `POST /ingest/batch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchResponse {
    /// One entry per item, in request order.
    pub jobs: Vec<BatchEntry>,
}

/// How the pipeline is chosen for a submission.
#[derive(Debug, Clone, PartialEq)]
pub enum PipelineSelection {
    /// MIME/filename routing by the control plane, optionally forcing a pipeline uid
    /// (`?pipeline=` / `pipeline` field).
    Auto {
        /// Explicit pipeline uid, if any.
        explicit: Option<String>,
    },
    /// Pipeline already fetched (`POST /ingest/pipeline/{name}`).
    Explicit(Box<PipelineDefinition>),
}

/// Resolve the tenant context from headers + query + body fields. The `?index=` query
/// param beats the `index` body field, which beats the `X-Meili-Index` header.
///
/// Never fails on a missing destination: whether one is needed depends on the pipeline,
/// which [`submit_one`] checks once it knows it.
pub fn context_for(
    state: &AppState,
    headers: &HeaderMap,
    query: &QueryParams,
    extracted: &Extracted,
) -> Result<MeiliContext, GatewayError> {
    let query_index = query_param(query, "index").or(extracted.index.as_deref());
    resolve_request_context(headers, query_index, &state.config)
}

/// Refuse, before the body is read, a request that no pipeline it can reach would
/// accept: one without a Meilisearch destination, unless a pipeline pinned to a
/// connection may take it.
///
/// `pipeline` is the pipeline the request is bound to, when headers, path and query
/// settle it. Otherwise the body or its type decides, so any pinned pipeline the caller
/// can see lets the request through, and [`submit_one`] checks the one it gets.
async fn check_context(
    state: &AppState,
    headers: &HeaderMap,
    query: &QueryParams,
    pipeline: Option<&str>,
) -> Result<(), GatewayError> {
    let ctx = resolve_request_context(headers, query_param(query, "index"), &state.config)?;
    let Err(missing) = require_destination(&ctx) else {
        return Ok(());
    };
    let visible = state
        .control_plane
        .list_pipelines(ctx.tenant_id.as_deref())
        .await?;
    let accepted = match pipeline {
        // The caller's own pipelines come first, as when it is resolved.
        Some(uid) => visible
            .iter()
            .find(|p| p.uid == uid)
            .ok_or_else(|| GatewayError::NotFound(format!("pipeline {uid:?} not found")))?
            .pins_destination(),
        None => visible.iter().any(PipelineDefinition::pins_destination),
    };
    if accepted { Ok(()) } else { Err(missing) }
}

/// Validate an index uid a request names (in the URL path, `?index=`, the `index`
/// field, `X-Meili-Index` or a batch item) with Meilisearch's own rule (alphanumeric,
/// `-` and `_`, at most 400 bytes), so a malformed one is a 400 here rather than a
/// job that fails at the indexer.
pub fn check_index_uid(index_uid: &str) -> Result<&str, GatewayError> {
    let valid = !index_uid.is_empty()
        && index_uid.len() <= 400
        && index_uid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if valid {
        Ok(index_uid)
    } else {
        Err(GatewayError::BadRequest(format!(
            "invalid index uid {index_uid:?}: only alphanumeric characters, `-` and `_` \
             are allowed, up to 400 bytes"
        )))
    }
}

/// The blob-store key of an input this gateway staged for the job, if it staged one.
/// A `Staged` ref is only ever built here, by `stage_upload` or `stage_documents`: a
/// caller's own `url` or `s3` ref is never one.
fn staged_key_of(input: &PluginInput) -> Option<String> {
    match input {
        PluginInput::Ref(ContentRef::Staged { uri, .. }) => Some(uri.clone()),
        _ => None,
    }
}

/// Remove the input staged for a workflow that did not start. No job row and no
/// workflow names the object, so nothing else would ever find it, and a client that
/// retries stages a new copy under a new job id each time.
///
/// Best effort: a failure is logged and the start error is what the caller gets. If
/// the start failed after Temporal accepted it (a lost response), that workflow fails
/// at its first read of the input; the caller was told the request failed and
/// retries, which beats keeping the upload of every failed request.
async fn discard_staged(state: &AppState, job_id: Uuid, key: Option<&str>) {
    let Some(key) = key else {
        return;
    };
    if let Err(e) = state.blob.delete(key).await {
        tracing::warn!(job_id = %job_id, key = %key, "could not remove the staged input of a job that did not start: {e}");
    }
}

fn blank(s: Option<&str>) -> bool {
    s.is_none_or(|s| s.trim().is_empty())
}

/// The index the request itself names, whichever way: `?index=`, the `index` field,
/// `X-Meili-Index` or a batch item's `index`.
fn request_index(ctx: &MeiliContext) -> Option<&str> {
    ctx.index
        .as_deref()
        .map(str::trim)
        .filter(|i| !i.is_empty())
}

/// Submit one item: route → resolve index → preflight → stage bytes → start workflow →
/// cache job.
///
/// `locked_index` is the index named by an `/indexes/{index_uid}/…` path. It wins over
/// every other source — `?index=`, the `index` field, `X-Meili-Index` and the pipeline
/// trigger's `index_pattern` — the same way `/indexes/{uid}/documents` can only ever
/// write to `uid`.
pub async fn submit_one(
    state: &AppState,
    payload: IngestPayload,
    mut ctx: MeiliContext,
    selection: &PipelineSelection,
    locked_index: Option<&str>,
) -> Result<IngestResponse, GatewayError> {
    let filename = payload.filename();
    let mut mime = payload
        .mime()
        .ok_or_else(|| GatewayError::BadRequest("nested batches are not supported".into()))?;

    // The worker enforces SOURCE_FETCH_HOSTS on every hop regardless; checking here too
    // turns an obviously forbidden URL into a 422 now instead of a failed job later.
    // Only a definite refusal counts: a DNS failure here may be transient, and the
    // worker re-checks (and re-resolves) at fetch time anyway.
    if let IngestPayload::Url { url, .. } = &payload {
        let parsed = url::Url::parse(url)
            .map_err(|e| GatewayError::BadRequest(format!("invalid url {url:?}: {e}")))?;
        // A tenant-enabled deployment never tells the allowlist (internal hosts); a
        // standalone one tells its caller.
        let list_allowed = lists_fetch_allowlist(&state.config, ctx.tenant_id.as_deref());
        if let Err(e @ meili_ingest_source::SourceError::Blocked(_)) = state
            .fetch_policy
            .check_disclosing(&parsed, list_allowed)
            .await
        {
            return Err(GatewayError::Unprocessable(format!(
                "{e} (URL refs obey SOURCE_FETCH_HOSTS)"
            )));
        }
        // Neither the name (`https://example.com/`, `/api/users`) nor a `content_type`
        // hint says what this is: ask the server, so it can be routed at all.
        if mime == meili_ingest_router::OCTET_STREAM
            && let Ok(Some(probed)) = meili_ingest_source::probe_content_type(
                &state.probe_http,
                Some(&state.fetch_policy),
                &parsed,
                &meili_ingest_source::UrlGuard::default(),
            )
            .await
        {
            mime = meili_ingest_router::canonical_mime(&probed).to_string();
        }
    }
    // `{"s3": …}` refs must name a cloud object store other than the blob store's bucket
    // (and one of OBJECT_REF_BUCKETS when set); the worker refuses the rest (`file://`
    // would read its own filesystem), so say so now instead of queueing.
    if let IngestPayload::S3 { uri, .. } = &payload {
        match state.blob.authorize_object_ref(uri) {
            Ok(_) => {}
            Err(e @ meili_ingest_blob::BlobError::Blocked(_)) => {
                return Err(GatewayError::Unprocessable(e.to_string()));
            }
            Err(e) => return Err(GatewayError::BadRequest(e.to_string())),
        }
    }

    // An archive is expanded into one job per file, unless a pipeline asks for the
    // archive type itself.
    if meili_ingest_router::is_archive(&mime)
        && let ArchivePlan::Expand(forced) =
            archive_plan(state, &mime, filename.as_deref(), &ctx, selection).await?
    {
        let forced = forced.map(|f| *f);
        return submit_archive(state, payload, ctx, forced, locked_index, &mime).await;
    }

    let (pipeline, index_pattern) = match selection {
        PipelineSelection::Auto { explicit } => {
            match state
                .control_plane
                .resolve(
                    &mime,
                    filename.as_deref(),
                    ctx.tenant_id.as_deref(),
                    explicit.as_deref(),
                )
                .await
            {
                Ok(r) => (r.pipeline, r.index_pattern),
                Err(GatewayError::NotFound(msg)) => {
                    return Err(match explicit {
                        Some(_) => GatewayError::NotFound(msg),
                        None => GatewayError::Unsupported(mime),
                    });
                }
                Err(e) => return Err(e),
            }
        }
        PipelineSelection::Explicit(def) => {
            let pattern = def.trigger.as_ref().and_then(|t| t.index_pattern.clone());
            ((**def).clone(), pattern)
        }
    };

    // Only now is it known whether the request must carry a destination: a pipeline
    // pinned to Meilisearch connections needs none (spec Decision 12).
    if !pipeline.pins_destination() {
        require_destination(&ctx)?;
    }
    // A tenant's job can only write through connections the tenant owns.
    require_tenant_connections(&state.control_plane, &pipeline, ctx.tenant_id.as_deref()).await?;

    // An indexer step that names its own `index` writes there whatever the request says
    // (the worker only fills an unset one). Under `/indexes/{uid}/…` that would write
    // somewhere other than the path promises, so refuse rather than queue; overriding
    // the step instead would let a caller aim a pinned connection's key at any index.
    if let Some(index) = locked_index
        && let Some(other) = pipeline.step_indexes().find(|named| *named != index)
    {
        return Err(GatewayError::Unprocessable(format!(
            "pipeline {:?} writes to index {other:?}, not {index:?}; send it to \
             /ingest/pipeline/{} instead",
            pipeline.uid, pipeline.uid
        )));
    }

    let target_index = match (locked_index, pipeline.fixed_index()) {
        (Some(index), _) => {
            ctx.index = Some(index.to_string());
            index.to_string()
        }
        // Report (and preflight) the index the job will actually write to.
        (None, Some(fixed)) => {
            ctx.index = Some(fixed.to_string());
            fixed.to_string()
        }
        (None, None) => {
            // Nothing above names the index, so unless the trigger's `index_pattern`
            // does, the job writes to the request's own. Only then is it the
            // caller's to get right: one that is overridden is never used.
            if blank(index_pattern.as_deref())
                && let Some(index) = request_index(&ctx)
            {
                check_index_uid(index)?;
            }
            resolve_index(
                &mut ctx,
                index_pattern.as_deref(),
                &mime,
                &state.config.default_index,
            )
        }
    };

    // A pinned pipeline writes with its connection's sealed key, which the caller never
    // sees; only the request's own key is the caller's to prove.
    if state.config.write_preflight
        && !pipeline.pins_destination()
        && let (Some(host), Some(key)) = (&ctx.host, &ctx.api_key)
    {
        crate::preflight::check_write(&state.http, host, key, &target_index).await?;
    }

    // A pinned pipeline never reads the request's destination: its indexer steps
    // write with their connection's key. Drop it, so that a key the edge forwards on
    // every request is not written to the workflow history for nothing.
    if pipeline.pins_destination() {
        ctx.host = None;
        ctx.api_key = None;
    }

    // A Lab engine refuses work for a project out of credits (spec v2 §8.1), and
    // refuses rather than runs unbilled work when the Lab cannot answer (decision A:
    // every Lab-project job is billed).
    if let (Some(lab), Some(project)) = (&state.lab, ctx.tenant_id.as_deref()) {
        lab.check_credits(project).await?;
    }

    let job_id = Uuid::new_v4();

    let input = match payload {
        IngestPayload::File(blob) => {
            state
                .blob
                .stage_upload(job_id, blob, state.config.inline_max_bytes)
                .await?
        }
        IngestPayload::Url { url, filename, .. } => PluginInput::Ref(ContentRef::Url {
            url,
            mime: Some(mime.clone()).filter(|m| m != "application/octet-stream"),
            filename,
        }),
        IngestPayload::S3 { uri, filename, .. } => PluginInput::Ref(ContentRef::S3 {
            uri,
            mime: Some(mime.clone()).filter(|m| m != "application/octet-stream"),
            filename,
        }),
        // Like an upload, documents above the inline limit go to the blob store:
        // Temporal refuses a workflow input over 2 MB. The worker reads them back as
        // the same documents.
        IngestPayload::Documents(docs) => {
            state
                .blob
                .stage_documents(job_id, docs, state.config.inline_max_bytes)
                .await?
        }
        IngestPayload::Batch(_) => {
            return Err(GatewayError::BadRequest(
                "nested batches are not supported".into(),
            ));
        }
    };

    let pipeline_uid = pipeline.uid.clone();
    let staged = staged_key_of(&input);
    let wf_input = PipelineWorkflowInput {
        job_id,
        pipeline,
        input,
        context: ctx.clone(),
        group: None,
    };
    let started = match state.temporal.start(&wf_input).await {
        Ok(started) => started,
        Err(e) => {
            discard_staged(state, job_id, staged.as_deref()).await;
            return Err(e);
        }
    };
    tracing::info!(
        job_id = %job_id,
        workflow_id = %started.workflow_id,
        pipeline = %pipeline_uid,
        index = %target_index,
        mime = %mime,
        context = %ctx.redacted(),
        "job queued"
    );

    // Best effort: the control plane row is a cache, Temporal is the source of truth.
    let now = Utc::now();
    let record = JobRecord {
        job_id,
        workflow_id: started.workflow_id,
        pipeline_uid: pipeline_uid.clone(),
        tenant_id: ctx.tenant_id.clone(),
        index_name: Some(target_index.clone()),
        status: JobStatus::Queued,
        current_step: None,
        error: None,
        started_at: now,
        updated_at: now,
    };
    if let Err(e) = state.control_plane.create_job(&record).await {
        tracing::warn!(job_id = %job_id, "could not record job in the control plane: {e}");
    }

    Ok(IngestResponse {
        job_id,
        pipeline_used: pipeline_uid,
        target_index,
        status: "queued".into(),
    })
}

/// What to do with an archive upload.
#[derive(Debug, Clone, PartialEq)]
enum ArchivePlan {
    /// A pipeline names the archive type in its trigger: it takes the archive whole.
    Whole,
    /// Expand it, every file through the forced pipeline or routed by its own type.
    Expand(Option<Box<ForcedPipeline>>),
}

/// Whether `pipeline` asks for `mime` by name. A wildcard (`*/*`, `application/*`)
/// does not count: a catch-all pipeline was not written for archives.
fn takes_archive_whole(pipeline: &PipelineDefinition, mime: &str) -> bool {
    meili_ingest_router::trigger_names_type(pipeline, mime)
}

/// Decide how an archive upload runs. A forced pipeline (`?pipeline=`, or the
/// explicit-pipeline route) that does not take the archive whole runs on every file.
async fn archive_plan(
    state: &AppState,
    mime: &str,
    filename: Option<&str>,
    ctx: &MeiliContext,
    selection: &PipelineSelection,
) -> Result<ArchivePlan, GatewayError> {
    let tenant = ctx.tenant_id.as_deref();
    match selection {
        PipelineSelection::Auto { explicit: None } => {
            match state
                .control_plane
                .resolve(mime, filename, tenant, None)
                .await
            {
                Ok(r) if takes_archive_whole(&r.pipeline, mime) => Ok(ArchivePlan::Whole),
                Ok(_) | Err(GatewayError::NotFound(_)) => Ok(ArchivePlan::Expand(None)),
                Err(e) => Err(e),
            }
        }
        PipelineSelection::Auto {
            explicit: Some(uid),
        } => {
            let r = state
                .control_plane
                .resolve(mime, filename, tenant, Some(uid))
                .await?;
            if takes_archive_whole(&r.pipeline, mime) {
                Ok(ArchivePlan::Whole)
            } else {
                Ok(ArchivePlan::Expand(Some(Box::new(ForcedPipeline {
                    pipeline: r.pipeline,
                    index_pattern: r.index_pattern,
                }))))
            }
        }
        PipelineSelection::Explicit(def) => {
            if takes_archive_whole(def, mime) {
                Ok(ArchivePlan::Whole)
            } else {
                Ok(ArchivePlan::Expand(Some(Box::new(ForcedPipeline {
                    pipeline: (**def).clone(),
                    index_pattern: def.trigger.as_ref().and_then(|t| t.index_pattern.clone()),
                }))))
            }
        }
    }
}

/// What `target_index` reads for an archive whose files may land in several indexes.
pub const ARCHIVE_ANY_INDEX: &str = "*";

/// The one index every file of an archive writes to, when that is known up front: the
/// route's index, or a forced pipeline's own index, trigger pattern or the request's
/// index. Files routed by their own type can each land elsewhere.
fn archive_target_index(
    locked: Option<&str>,
    forced: Option<&ForcedPipeline>,
    request_index: Option<&str>,
) -> Option<String> {
    fn non_blank(s: Option<&str>) -> Option<&str> {
        s.map(str::trim).filter(|s| !s.is_empty())
    }
    if let Some(i) = non_blank(locked) {
        return Some(i.to_string());
    }
    let f = forced?;
    f.pipeline
        .fixed_index()
        .or(non_blank(f.index_pattern.as_deref()))
        .or(non_blank(request_index))
        .map(str::to_string)
}

/// Submit an archive: stage it and start an `ArchiveWorkflow`, which gives each file
/// its own job. Checks that hold for every file (destination, index, credits) happen
/// here; the per-file ones happen as each file is routed.
async fn submit_archive(
    state: &AppState,
    payload: IngestPayload,
    mut ctx: MeiliContext,
    forced: Option<ForcedPipeline>,
    locked_index: Option<&str>,
    mime: &str,
) -> Result<IngestResponse, GatewayError> {
    if let Some(f) = &forced {
        if !f.pipeline.pins_destination() {
            require_destination(&ctx)?;
        }
        if let Some(index) = locked_index
            && let Some(other) = f.pipeline.step_indexes().find(|named| *named != index)
        {
            return Err(GatewayError::Unprocessable(format!(
                "pipeline {:?} writes to index {other:?}, not {index:?}; send it to \
                 /ingest/pipeline/{} instead",
                f.pipeline.uid, f.pipeline.uid
            )));
        }
    }
    // The request's index is where a file is written when nothing else names one:
    // every file under a forced pipeline that names none, and any file routed by its
    // own type. Refuse a malformed one now rather than fail those files later.
    let request_index_is_used = locked_index.is_none()
        && forced.as_ref().is_none_or(|f| {
            f.pipeline.fixed_index().is_none() && blank(f.index_pattern.as_deref())
        });
    if request_index_is_used && let Some(index) = request_index(&ctx) {
        check_index_uid(index)?;
    }
    let target_index = archive_target_index(locked_index, forced.as_ref(), ctx.index.as_deref());

    if state.config.write_preflight
        && !forced
            .as_ref()
            .is_some_and(|f| f.pipeline.pins_destination())
        && let (Some(index), Some(host), Some(key)) = (&target_index, &ctx.host, &ctx.api_key)
    {
        crate::preflight::check_write(&state.http, host, key, index).await?;
    }
    // Every file runs through the forced pipeline; pinned, it never reads the
    // request's destination, so keep the caller's key out of the workflow history.
    // Files routed by their own type may need it: the worker drops it file by file.
    if forced
        .as_ref()
        .is_some_and(|f| f.pipeline.pins_destination())
    {
        ctx.host = None;
        ctx.api_key = None;
    }
    if let (Some(lab), Some(project)) = (&state.lab, ctx.tenant_id.as_deref()) {
        lab.check_credits(project).await?;
    }

    let job_id = Uuid::new_v4();
    let input = match payload {
        // Always staged, whatever its size: workflow history never holds the bytes.
        IngestPayload::File(blob) => state.blob.stage_upload(job_id, blob, 0).await?,
        IngestPayload::Url { url, filename, .. } => PluginInput::Ref(ContentRef::Url {
            url,
            mime: Some(mime.to_string()),
            filename,
        }),
        IngestPayload::S3 { uri, filename, .. } => PluginInput::Ref(ContentRef::S3 {
            uri,
            mime: Some(mime.to_string()),
            filename,
        }),
        IngestPayload::Documents(_) | IngestPayload::Batch(_) => {
            return Err(GatewayError::BadRequest(
                "only a file, a URL or an object reference can be an archive".into(),
            ));
        }
    };
    let staged = staged_key_of(&input);
    let wf_input = ArchiveWorkflowInput {
        job_id,
        input,
        context: ctx.clone(),
        forced_pipeline: forced.clone(),
        locked_index: locked_index.map(str::to_string),
        resume: None,
        batching: None,
    };
    let started = match state.temporal.start_archive(&wf_input).await {
        Ok(started) => started,
        Err(e) => {
            discard_staged(state, job_id, staged.as_deref()).await;
            return Err(e);
        }
    };
    tracing::info!(
        job_id = %job_id,
        workflow_id = %started.workflow_id,
        forced_pipeline = forced.as_ref().map(|f| f.pipeline.uid.as_str()),
        index = target_index.as_deref().unwrap_or(ARCHIVE_ANY_INDEX),
        mime = %mime,
        context = %ctx.redacted(),
        "archive job queued"
    );

    let now = Utc::now();
    let record = JobRecord {
        job_id,
        workflow_id: started.workflow_id,
        pipeline_uid: ARCHIVE_JOB_PIPELINE.to_string(),
        tenant_id: ctx.tenant_id.clone(),
        index_name: target_index.clone(),
        status: JobStatus::Queued,
        current_step: None,
        error: None,
        started_at: now,
        updated_at: now,
    };
    if let Err(e) = state.control_plane.create_job(&record).await {
        tracing::warn!(job_id = %job_id, "could not record job in the control plane: {e}");
    }

    Ok(IngestResponse {
        job_id,
        pipeline_used: ARCHIVE_JOB_PIPELINE.to_string(),
        target_index: target_index.unwrap_or_else(|| ARCHIVE_ANY_INDEX.to_string()),
        status: "queued".into(),
    })
}

/// Submit every item of a batch, continuing past per-item failures.
pub async fn submit_batch(
    state: &AppState,
    items: Vec<BatchItem>,
    ctx: &MeiliContext,
    selection: &PipelineSelection,
    locked_index: Option<&str>,
) -> BatchResponse {
    let mut jobs = Vec::with_capacity(items.len());
    for item in items {
        // An item's own `index` and `pipeline` win over the batch's for that item; a
        // path index (`/indexes/{uid}/…`) still wins over every other.
        let mut item_ctx = ctx.clone();
        if let Some(index) = &item.index {
            item_ctx.index = Some(index.clone());
        }
        let item_selection = match (&item.pipeline, selection) {
            (None, _) => Ok(selection.clone()),
            (Some(uid), PipelineSelection::Auto { .. }) => Ok(PipelineSelection::Auto {
                explicit: Some(uid.clone()),
            }),
            (Some(uid), PipelineSelection::Explicit(def)) if *uid == def.uid => {
                Ok(selection.clone())
            }
            (Some(uid), PipelineSelection::Explicit(def)) => {
                Err(GatewayError::BadRequest(format!(
                    "item names pipeline {uid:?}, but this route runs {:?}",
                    def.uid
                )))
            }
        };
        let result = match item_selection {
            Ok(sel) => submit_one(state, item.payload, item_ctx, &sel, locked_index).await,
            Err(e) => Err(e),
        };
        match result {
            Ok(r) => jobs.push(BatchEntry::Job(r)),
            Err(e) => jobs.push(BatchEntry::Error(ErrorBody {
                error: e.to_string(),
                code: e.code().to_string(),
            })),
        }
    }
    BatchResponse { jobs }
}

/// `POST /ingest` — auto-routing.
pub async fn ingest(
    State(state): State<AppState>,
    Query(query): Query<QueryParams>,
    headers: HeaderMap,
    req: Request,
) -> Result<(StatusCode, Json<IngestResponse>), GatewayError> {
    ingest_inner(state, query, headers, req, None).await
}

/// `POST /indexes/{index_uid}/ingest` — auto-routing into the index named by the path.
pub async fn ingest_into_index(
    State(state): State<AppState>,
    Path(index_uid): Path<String>,
    Query(query): Query<QueryParams>,
    headers: HeaderMap,
    req: Request,
) -> Result<(StatusCode, Json<IngestResponse>), GatewayError> {
    let index = check_index_uid(&index_uid)?;
    ingest_inner(state, query, headers, req, Some(index)).await
}

async fn ingest_inner(
    state: AppState,
    query: QueryParams,
    headers: HeaderMap,
    req: Request,
    locked_index: Option<&str>,
) -> Result<(StatusCode, Json<IngestResponse>), GatewayError> {
    check_context(&state, &headers, &query, query_param(&query, "pipeline")).await?;
    // Held until the response is built.
    let (extracted, _room) = receive_payload(&state, &headers, &query, req).await?;
    let ctx = context_for(&state, &headers, &query, &extracted)?;
    let explicit = query_param(&query, "pipeline")
        .map(str::to_string)
        .or(extracted.pipeline);
    if matches!(extracted.payload, IngestPayload::Batch(_)) {
        return Err(GatewayError::BadRequest(
            "`items` batches must be sent to POST /ingest/batch".into(),
        ));
    }
    let resp = submit_one(
        &state,
        extracted.payload,
        ctx,
        &PipelineSelection::Auto { explicit },
        locked_index,
    )
    .await?;
    Ok((StatusCode::ACCEPTED, Json(resp)))
}

/// `POST /ingest/batch` — one job per item; a single-item body is accepted too.
pub async fn ingest_batch(
    State(state): State<AppState>,
    Query(query): Query<QueryParams>,
    headers: HeaderMap,
    req: Request,
) -> Result<(StatusCode, Json<BatchResponse>), GatewayError> {
    ingest_batch_inner(state, query, headers, req, None).await
}

/// `POST /indexes/{index_uid}/ingest/batch` — every item goes to the path's index.
pub async fn ingest_batch_into_index(
    State(state): State<AppState>,
    Path(index_uid): Path<String>,
    Query(query): Query<QueryParams>,
    headers: HeaderMap,
    req: Request,
) -> Result<(StatusCode, Json<BatchResponse>), GatewayError> {
    let index = check_index_uid(&index_uid)?;
    ingest_batch_inner(state, query, headers, req, Some(index)).await
}

async fn ingest_batch_inner(
    state: AppState,
    query: QueryParams,
    headers: HeaderMap,
    req: Request,
    locked_index: Option<&str>,
) -> Result<(StatusCode, Json<BatchResponse>), GatewayError> {
    // An item may name its own pipeline, over `?pipeline=`.
    check_context(&state, &headers, &query, None).await?;
    // Held until the response is built.
    let (extracted, _room) = receive_payload(&state, &headers, &query, req).await?;
    let ctx = context_for(&state, &headers, &query, &extracted)?;
    let explicit = query_param(&query, "pipeline")
        .map(str::to_string)
        .or(extracted.pipeline);
    let items = match extracted.payload {
        IngestPayload::Batch(items) => items,
        single => vec![BatchItem::from(single)],
    };
    if items.is_empty() {
        return Err(GatewayError::BadRequest("`items` must not be empty".into()));
    }
    let resp = submit_batch(
        &state,
        items,
        &ctx,
        &PipelineSelection::Auto { explicit },
        locked_index,
    )
    .await;
    Ok((StatusCode::ACCEPTED, Json(resp)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::*;
    use axum::body::Body;
    use axum::http::Request;
    use axum::http::header::CONTENT_TYPE;
    use meili_ingest_plugin_sdk::{Blob, PluginInput};
    use serde_json::json;
    use tower::ServiceExt;
    use wiremock::matchers::{body_partial_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// A JSON-documents ingest the way the qdq Caddy (standing in for Envoy) forwards it:
    /// host and tenant injected, the caller's own key left in `Authorization`.
    fn index_scoped_request(uri: &str, host: &str, key: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .header(CONTENT_TYPE, "application/json")
            .header("x-meili-host", host)
            .header("x-meili-project-id", "hackersearch")
            .header("authorization", format!("Bearer {key}"))
            .body(Body::from(
                json!({"documents": [{"id": "1"}], "index": "from-field"}).to_string(),
            ))
            .unwrap()
    }

    #[tokio::test]
    async fn path_index_beats_query_field_and_index_pattern() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.json", Some("from-pattern")).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let resp = app
            .oneshot(index_scoped_request(
                "/indexes/movies/ingest?index=from-query",
                "http://meili",
                "callerKey",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(json_body(resp).await["target_index"], "movies");
        let ctx = &starter.inputs()[0].context;
        assert_eq!(ctx.index.as_deref(), Some("movies"));
        assert_eq!(
            ctx.api_key.as_deref(),
            Some("callerKey"),
            "caller key forwarded"
        );
    }

    /// Mount `POST /internal/resolve` → a pipeline whose indexer step names `index`.
    async fn mount_resolve_step_index(server: &MockServer, index: &str) {
        let mut pipeline = sample_pipeline("p", None);
        pipeline.steps[0].config = json!({ "index": index });
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"pipeline": pipeline})))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn path_index_refuses_a_pipeline_that_writes_elsewhere() {
        // The worker keeps a step's own `index`, so `/indexes/hn/…` would say `hn` and
        // write to `movies`: refuse instead of queueing.
        let server = MockServer::start().await;
        mount_resolve_step_index(&server, "movies").await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let resp = app
            .oneshot(index_scoped_request(
                "/indexes/hn/ingest",
                "http://meili",
                "k",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(
            json_body(resp).await["error"]
                .as_str()
                .unwrap()
                .contains("movies")
        );
        assert!(starter.inputs().is_empty());
    }

    #[tokio::test]
    async fn a_step_index_is_the_reported_target() {
        let server = MockServer::start().await;
        mount_resolve_step_index(&server, "movies").await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        for uri in ["/indexes/movies/ingest", "/ingest?index=from-query"] {
            let resp = app
                .clone()
                .oneshot(index_scoped_request(uri, "http://meili", "k"))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::ACCEPTED, "{uri}");
            assert_eq!(json_body(resp).await["target_index"], "movies", "{uri}");
        }
        assert_eq!(starter.inputs().len(), 2);
    }

    #[tokio::test]
    async fn path_index_applies_to_every_batch_item() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", Some("from-pattern")).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body =
            json!({"items": [{"url": "https://e.com/a.pdf"}, {"url": "https://e.com/b.pdf"}]});
        let req = Request::builder()
            .method("POST")
            .uri("/indexes/movies/ingest/batch")
            .header(CONTENT_TYPE, "application/json")
            .header("x-meili-host", "http://meili")
            .header("authorization", "Bearer k")
            .body(Body::from(body.to_string()))
            .unwrap();
        assert_eq!(
            app.oneshot(req).await.unwrap().status(),
            StatusCode::ACCEPTED
        );
        let inputs = starter.inputs();
        assert_eq!(inputs.len(), 2);
        assert!(
            inputs
                .iter()
                .all(|i| i.context.index.as_deref() == Some("movies"))
        );
    }

    #[tokio::test]
    async fn invalid_path_index_is_rejected_before_anything_runs() {
        let server = MockServer::start().await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let resp = app
            .oneshot(index_scoped_request(
                "/indexes/bad.uid/ingest",
                "http://meili",
                "k",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert!(starter.inputs().is_empty());
    }

    #[tokio::test]
    async fn preflight_refuses_a_key_that_cannot_write_the_index() {
        let cp = MockServer::start().await;
        mount_resolve(&cp, "builtin.json", None).await;
        mount_jobs_ok(&cp).await;
        let meili = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/indexes/hn/documents"))
            .respond_with(ResponseTemplate::new(403).set_body_json(json!({
                "message": "The API key cannot acces the index `hn`, authorized indexes are [\"glutony-*\"].",
                "code": "invalid_api_key"
            })))
            .mount(&meili)
            .await;
        Mock::given(method("POST"))
            .and(path("/indexes/glutony-demo/documents"))
            .respond_with(ResponseTemplate::new(415))
            .mount(&meili)
            .await;
        Mock::given(method("GET"))
            .and(path("/indexes/glutony-demo"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&meili)
            .await;
        let config = GatewayConfig {
            write_preflight: true,
            ..Default::default()
        };
        let (app, starter) = test_app(&cp, config).await;

        let resp = app
            .clone()
            .oneshot(index_scoped_request(
                "/indexes/hn/ingest",
                &meili.uri(),
                "scoped",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        assert!(
            json_body(resp).await["error"]
                .as_str()
                .unwrap()
                .contains("authorized indexes")
        );
        assert!(starter.inputs().is_empty(), "no job for a refused key");

        let resp = app
            .oneshot(index_scoped_request(
                "/indexes/glutony-demo/ingest",
                &meili.uri(),
                "scoped",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(starter.inputs().len(), 1);
    }

    #[tokio::test]
    async fn a_url_outside_the_fetch_policy_is_422_and_queues_nothing() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        for url in [
            "http://127.0.0.1:8123/?query=SELECT%201",
            "https://169.254.169.254/latest/meta-data/",
        ] {
            let resp = app
                .clone()
                .oneshot(standalone_request(
                    "/ingest",
                    "application/json",
                    json!({ "url": url }).to_string().into(),
                ))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY, "{url}");
            assert!(
                json_body(resp).await["error"]
                    .as_str()
                    .unwrap()
                    .contains("SOURCE_FETCH_HOSTS")
            );
        }
        assert!(starter.inputs().is_empty());
    }

    /// A tenant learns only that the host is not allowed; a standalone caller (the
    /// operator) still sees the allowlist, to fix the request or the config.
    #[tokio::test]
    async fn a_tenant_refused_by_the_fetch_allowlist_does_not_see_it() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let config = GatewayConfig {
            control_plane_url: server.uri(),
            ..GatewayConfig::default()
        };
        let mut state = AppState::new(
            config,
            std::sync::Arc::new(FakeStarter::default()),
            meili_ingest_blob::BlobStore::memory(),
            reqwest::Client::new(),
        );
        state.fetch_policy =
            meili_ingest_source::HostPolicy::parse("files.internal:8080,exports.corp.lan").unwrap();
        let app = crate::router(state);
        let body = || json!({"url": "http://anything.test/x"}).to_string().into();

        let mut req = standalone_request("/ingest", "application/json", body());
        req.headers_mut()
            .insert("x-meili-tenant-id", "tenant-1".parse().unwrap());
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let error = json_body(resp).await["error"].as_str().unwrap().to_owned();
        assert!(error.contains("not an allowed host"), "{error}");
        assert!(error.contains("SOURCE_FETCH_HOSTS"), "{error}");
        for internal in ["files.internal", "exports.corp.lan"] {
            assert!(!error.contains(internal), "{internal} leaked: {error}");
        }

        let resp = app
            .oneshot(standalone_request("/ingest", "application/json", body()))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let error = json_body(resp).await["error"].as_str().unwrap().to_owned();
        assert!(error.contains("files.internal:8080"), "{error}");
    }

    /// The allowlist is a deployment-level secret: a gateway behind a tenant edge
    /// (`ENVOY_TRUSTED_HEADER` set) never lists it, not even to a request without the
    /// edge secret, which it otherwise treats as standalone.
    #[tokio::test]
    async fn a_tenant_edge_gateway_hides_the_fetch_allowlist_from_unproven_requests() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        // The unproven headers name no destination: a pinned pipeline lets it through.
        mount_pinned_list(&server, "prod-movies").await;
        mount_jobs_ok(&server).await;
        let config = GatewayConfig {
            control_plane_url: server.uri(),
            envoy_trusted_header: Some("edge-secret".into()),
            ..GatewayConfig::default()
        };
        let mut state = AppState::new(
            config,
            std::sync::Arc::new(FakeStarter::default()),
            meili_ingest_blob::BlobStore::memory(),
            reqwest::Client::new(),
        );
        state.fetch_policy =
            meili_ingest_source::HostPolicy::parse("files.internal:8080,exports.corp.lan").unwrap();
        let app = crate::router(state);
        let resp = app
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                json!({"url": "http://anything.test/x"}).to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let error = json_body(resp).await["error"].as_str().unwrap().to_owned();
        assert!(error.contains("not an allowed host"), "{error}");
        for internal in ["files.internal", "exports.corp.lan"] {
            assert!(!error.contains(internal), "{internal} leaked: {error}");
        }
    }

    #[tokio::test]
    async fn an_object_ref_outside_cloud_stores_is_422_and_queues_nothing() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.text", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        for uri in ["file:///etc/passwd", "memory:///k"] {
            let resp = app
                .clone()
                .oneshot(standalone_request(
                    "/ingest",
                    "application/json",
                    json!({ "s3": uri, "filename": "x.txt" }).to_string().into(),
                ))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY, "{uri}");
        }
        assert!(starter.inputs().is_empty());
    }

    #[tokio::test]
    async fn an_object_ref_to_the_blob_store_bucket_is_422_and_queues_nothing() {
        // Tenants' staged uploads live in the blob store's bucket: naming it would read
        // another tenant's files with the platform's credentials.
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let config = GatewayConfig {
            control_plane_url: server.uri(),
            ..GatewayConfig::default()
        };
        let starter = std::sync::Arc::new(FakeStarter::default());
        let blob = meili_ingest_blob::BlobStore::from_url("s3://lab-blobs/glutony").unwrap();
        let app = crate::router(AppState::new(
            config,
            starter.clone(),
            blob,
            reqwest::Client::new(),
        ));
        let resp = app
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                json!({ "s3": "s3://lab-blobs/glutony/jobs/other/input/a.pdf" })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(
            json_body(resp).await["error"]
                .as_str()
                .unwrap()
                .contains("blob store's bucket")
        );
        assert!(starter.inputs().is_empty());
    }

    #[tokio::test]
    async fn batch_items_are_checked_one_by_one() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"items": [
            {"url": "https://1.1.1.1/a.pdf"},
            {"url": "http://localhost:9090/api/v1/query"}
        ]});
        let resp = app
            .oneshot(standalone_request(
                "/indexes/movies/ingest/batch",
                "application/json",
                body.to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let jobs = json_body(resp).await["jobs"].clone();
        assert!(jobs[0]["job_id"].is_string(), "{jobs}");
        assert_eq!(jobs[1]["code"], "validation", "{jobs}");
        assert_eq!(starter.inputs().len(), 1);
    }

    #[test]
    fn index_uids_follow_meilisearch_uid_rules() {
        assert!(check_index_uid("glutony-demo_2").is_ok());
        assert!(check_index_uid("").is_err());
        assert!(check_index_uid("a b").is_err());
        assert!(check_index_uid(&"a".repeat(401)).is_err());
    }

    #[tokio::test]
    async fn a_malformed_request_index_is_400_and_queues_nothing() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.json", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let docs = |index: Option<&str>| {
            let mut body = json!({"documents": [{"id": "1"}]});
            if let Some(i) = index {
                body["index"] = json!(i);
            }
            body.to_string().into_bytes()
        };

        let mut by_header = standalone_request("/ingest", "application/json", docs(None));
        by_header
            .headers_mut()
            .insert("x-meili-index", "bad.uid".parse().unwrap());
        let requests = [
            standalone_request("/ingest?index=bad.uid", "application/json", docs(None)),
            standalone_request("/ingest", "application/json", docs(Some("a b/c"))),
            by_header,
            // An archive: any of its files may be written to the request's index.
            zip_upload("/ingest?index=bad.uid"),
        ];
        for req in requests {
            let what = format!("{} {:?}", req.uri(), req.headers().get("x-meili-index"));
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{what}");
            let err = json_body(resp).await;
            assert_eq!(err["code"], "bad_request", "{what}");
            assert!(
                err["error"].as_str().unwrap().contains("invalid index uid"),
                "{err}"
            );
        }
        assert!(starter.inputs().is_empty());
        assert!(starter.archive_inputs().is_empty());
    }

    #[tokio::test]
    async fn a_malformed_item_index_fails_that_item_only() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.json", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"items": [
            {"documents": [{"id": "1"}], "index": "a b/c"},
            {"documents": [{"id": "2"}]}
        ]});
        let resp = app
            .oneshot(standalone_request(
                "/ingest/batch",
                "application/json",
                body.to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let jobs = json_body(resp).await["jobs"].clone();
        assert_eq!(jobs[0]["code"], "bad_request", "{jobs}");
        assert_eq!(jobs[1]["status"], "queued", "{jobs}");
        assert_eq!(starter.inputs().len(), 1);
    }

    #[tokio::test]
    async fn a_request_index_that_is_overridden_is_not_checked() {
        // Only the index the job writes to is the caller's to get right: one that the
        // path, the pipeline's trigger or its indexer step overrides is never used.
        let server = MockServer::start().await;
        mount_resolve(&server, "contracts-pipe", Some("contracts")).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"documents": [{"id": "1"}]}).to_string();
        for (uri, target) in [
            ("/ingest?index=bad.uid", "contracts"),
            ("/indexes/movies/ingest?index=bad.uid", "movies"),
        ] {
            let resp = app
                .clone()
                .oneshot(standalone_request(
                    uri,
                    "application/json",
                    body.clone().into(),
                ))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::ACCEPTED, "{uri}");
            assert_eq!(json_body(resp).await["target_index"], target, "{uri}");
        }
        // An archive whose forced pipeline names the index, or under a path index.
        for uri in [
            "/ingest?pipeline=contracts-pipe&index=bad.uid",
            "/indexes/movies/ingest?index=bad.uid",
        ] {
            let resp = app.clone().oneshot(zip_upload(uri)).await.unwrap();
            assert_eq!(resp.status(), StatusCode::ACCEPTED, "{uri}");
        }
        assert_eq!(starter.inputs().len(), 2);
        assert_eq!(starter.archive_inputs().len(), 2);
    }

    #[tokio::test]
    async fn multipart_pdf_starts_workflow_with_context_pipeline_and_index() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let (ct, body) = multipart_body("file", "report.pdf", "application/pdf", PDF_MAGIC);
        let req = Request::builder()
            .method("POST")
            .uri("/ingest?index=from-query")
            .header(CONTENT_TYPE, ct)
            .header("x-meili-host", "https://xxx.us-west.meilisearch.io")
            .header("x-meili-api-key", "envoyKey")
            .header("x-meili-project-id", "xxx")
            .header("x-meili-index", "from-header")
            .header("x-meili-region", "us-west")
            .body(Body::from(body))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let json = json_body(resp).await;
        assert_eq!(json["pipeline_used"], "builtin.pdf");
        assert_eq!(json["target_index"], "from-query");
        assert_eq!(json["status"], "queued");
        let job_id: Uuid = json["job_id"].as_str().unwrap().parse().unwrap();

        let inputs = starter.inputs();
        assert_eq!(inputs.len(), 1);
        let wf = &inputs[0];
        assert_eq!(wf.job_id, job_id);
        assert_eq!(wf.pipeline.uid, "builtin.pdf");
        assert_eq!(
            wf.context,
            MeiliContext {
                tenant_id: Some("xxx".into()),
                host: Some("https://xxx.us-west.meilisearch.io".into()),
                api_key: Some("envoyKey".into()),
                index: Some("from-query".into()),
                region: Some("us-west".into()),
            }
        );
        match &wf.input {
            PluginInput::Bytes(Blob {
                data,
                mime,
                filename,
                origin,
                charset: None,
            }) => {
                assert_eq!(data, PDF_MAGIC);
                assert_eq!(mime, "application/pdf");
                assert_eq!(filename.as_deref(), Some("report.pdf"));
                assert_eq!(origin, &None, "an upload has no origin");
            }
            other => panic!("expected inline bytes, got {other:?}"),
        }
        // resolve was called with the tenant and the filename
        let requests = server.received_requests().await.unwrap();
        let resolve = requests
            .iter()
            .find(|r| r.url.path() == "/internal/resolve")
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&resolve.body).unwrap();
        assert_eq!(body["mime"], "application/pdf");
        assert_eq!(body["filename"], "report.pdf");
        assert_eq!(body["tenant_id"], "xxx");
        // job was cached
        let created = requests
            .iter()
            .find(|r| r.url.path() == "/internal/jobs")
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&created.body).unwrap();
        assert_eq!(body["job_id"], job_id.to_string());
        assert_eq!(body["pipeline_uid"], "builtin.pdf");
        assert_eq!(body["index_name"], "from-query");
        assert_eq!(body["status"], "queued");
    }

    #[tokio::test]
    async fn large_upload_is_staged_as_ref() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let cfg = GatewayConfig {
            inline_max_bytes: 16,
            ..GatewayConfig::default()
        };
        let (app, starter) = test_app(&server, cfg).await;

        let (ct, body) = multipart_body("file", "big.pdf", "application/pdf", PDF_MAGIC);
        let resp = app
            .oneshot(standalone_request("/ingest", ct, body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let inputs = starter.inputs();
        match &inputs[0].input {
            PluginInput::Ref(ContentRef::Staged {
                uri,
                mime,
                filename,
                origin,
                charset: None,
            }) => {
                assert!(uri.contains(&inputs[0].job_id.to_string()), "{uri}");
                assert_eq!(mime.as_deref(), Some("application/pdf"));
                assert_eq!(filename.as_deref(), Some("big.pdf"));
                assert_eq!(origin, &None, "an upload has no origin");
            }
            other => panic!("expected staged ref, got {other:?}"),
        }
    }

    /// Like `test_app`, also handing back the blob store the gateway stages into.
    fn app_with_blob(
        server: &MockServer,
        mut config: GatewayConfig,
    ) -> (
        axum::Router,
        std::sync::Arc<FakeStarter>,
        meili_ingest_blob::BlobStore,
    ) {
        config.control_plane_url = server.uri();
        let starter = std::sync::Arc::new(FakeStarter::default());
        let blob = meili_ingest_blob::BlobStore::memory();
        let app = crate::router(AppState::new(
            config,
            starter.clone(),
            blob.clone(),
            reqwest::Client::new(),
        ));
        (app, starter, blob)
    }

    #[tokio::test]
    async fn large_inline_documents_are_staged_as_a_ref() {
        // Temporal refuses payloads over 2 MB, so documents above INLINE_MAX_BYTES go
        // to the blob store like a file upload does, and come back as documents.
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.json", None).await;
        mount_jobs_ok(&server).await;
        let cfg = GatewayConfig {
            inline_max_bytes: 16,
            ..GatewayConfig::default()
        };
        let (app, starter, blob) = app_with_blob(&server, cfg);

        let single = json!({"documents": [
            {"id": "1", "title": "Hello", "content": "world", "year": 1999},
            {"id": "2", "content": "again"}
        ]});
        let resp = app
            .clone()
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                single.to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let batch = json!({"items": [{"documents": [{"id": "3", "content": "item"}]}]});
        let resp = app
            .oneshot(standalone_request(
                "/ingest/batch",
                "application/json",
                batch.to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        let inputs = starter.inputs();
        assert_eq!(inputs.len(), 2);
        let mut ids = Vec::new();
        for wf in &inputs {
            match &wf.input {
                PluginInput::Ref(ContentRef::Staged {
                    uri,
                    mime,
                    filename,
                    origin,
                    charset: None,
                }) => {
                    assert_eq!(
                        uri,
                        &format!("jobs/{}/gateway/documents.json", wf.job_id),
                        "under gateway/, where no step output or upload can collide"
                    );
                    assert_eq!(
                        mime.as_deref(),
                        Some(meili_ingest_blob::SPILLED_OUTPUT_MIME)
                    );
                    assert_eq!((filename, origin), (&None, &None));
                }
                other => panic!("expected a staged ref, got {other:?}"),
            }
            // What the worker's first step receives: the documents, not JSON bytes.
            let resolved = blob
                .resolve_input(wf.input.clone(), &reqwest::Client::new())
                .await
                .unwrap();
            let PluginInput::Documents(docs) = resolved else {
                panic!("expected documents, got {resolved:?}");
            };
            ids.extend(docs.iter().map(|d| d.id.clone()));
            if docs[0].id == "1" {
                assert_eq!(docs[0].title.as_deref(), Some("Hello"));
                assert_eq!(docs[0].content, "world");
                assert_eq!(docs[0].fields["year"], 1999);
            }
        }
        assert_eq!(ids, ["1", "2", "3"]);
    }

    /// The key of a staged input.
    fn staged_uri(input: &PluginInput) -> &str {
        match input {
            PluginInput::Ref(ContentRef::Staged { uri, .. }) => uri,
            other => panic!("expected a staged ref, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_staged_input_is_removed_when_the_workflow_does_not_start() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let cfg = GatewayConfig {
            inline_max_bytes: 16,
            ..GatewayConfig::default()
        };
        let (app, starter, blob) = app_with_blob(&server, cfg);
        starter.fail_start();

        // A file above the inline limit, documents above it, and an archive (always
        // staged).
        let (ct, body) = multipart_body("file", "big.pdf", "application/pdf", PDF_MAGIC);
        let documents = json!({"documents": [{"id": "1", "content": "more than 16 bytes"}]});
        let requests = [
            standalone_request("/ingest", ct, body),
            standalone_request("/ingest", "application/json", documents.to_string().into()),
            zip_upload("/ingest"),
        ];
        for req in requests {
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        }
        let refused = starter.refused_inputs();
        assert_eq!(refused.len(), 3);
        for input in &refused {
            let uri = staged_uri(input);
            assert!(
                matches!(
                    blob.get(uri).await,
                    Err(meili_ingest_blob::BlobError::NotFound(_))
                ),
                "{uri} is still in the blob store, where nothing references it"
            );
        }
    }

    #[tokio::test]
    async fn a_staged_input_is_kept_when_the_workflow_starts() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let cfg = GatewayConfig {
            inline_max_bytes: 16,
            ..GatewayConfig::default()
        };
        let (app, starter, blob) = app_with_blob(&server, cfg);
        let (ct, body) = multipart_body("file", "big.pdf", "application/pdf", PDF_MAGIC);
        let resp = app
            .oneshot(standalone_request("/ingest", ct, body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let inputs = starter.inputs();
        assert_eq!(
            blob.get(staged_uri(&inputs[0].input)).await.unwrap(),
            PDF_MAGIC
        );
    }

    #[tokio::test]
    async fn index_pattern_from_trigger_overrides_query_and_mime_default_applies() {
        let server = MockServer::start().await;
        mount_resolve(&server, "contracts-pipe", Some("contracts")).await;
        mount_jobs_ok(&server).await;
        let (app, _starter) = test_app(&server, GatewayConfig::default()).await;
        let (ct, body) = multipart_body("file", "a.pdf", "application/pdf", PDF_MAGIC);
        let resp = app
            .clone()
            .oneshot(standalone_request("/ingest?index=q", ct, body))
            .await
            .unwrap();
        let json = json_body(resp).await;
        assert_eq!(json["target_index"], "contracts");
        assert_eq!(json["pipeline_used"], "contracts-pipe");

        // no index anywhere → mime default for html
        let server2 = MockServer::start().await;
        mount_resolve(&server2, "builtin.html", None).await;
        mount_jobs_ok(&server2).await;
        let (app2, starter2) = test_app(&server2, GatewayConfig::default()).await;
        let req = Request::builder()
            .method("POST")
            .uri("/ingest?filename=page.html")
            .header(CONTENT_TYPE, "text/html")
            .header("authorization", "Bearer k")
            .header("x-meili-host", "http://localhost:7700")
            .body(Body::from("<html><body>hi</body></html>"))
            .unwrap();
        let json = json_body(app2.oneshot(req).await.unwrap()).await;
        assert_eq!(json["target_index"], "pages");
        assert_eq!(starter2.inputs()[0].context.index.as_deref(), Some("pages"));
    }

    #[tokio::test]
    async fn json_url_and_documents_bodies() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let body = json!({"url": "https://example.com/doc.pdf", "index": "from-body"}).to_string();
        let resp = app
            .clone()
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                body.into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let json = json_body(resp).await;
        assert_eq!(json["target_index"], "from-body");
        match &starter.inputs()[0].input {
            PluginInput::Ref(ContentRef::Url {
                url,
                mime,
                filename,
            }) => {
                assert_eq!(url, "https://example.com/doc.pdf");
                assert_eq!(mime.as_deref(), Some("application/pdf"));
                assert_eq!(filename, &None);
            }
            other => panic!("{other:?}"),
        }

        let body =
            json!({"documents": [{"id": "1", "title": "Hello", "content": "world"}]}).to_string();
        let resp = app
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                body.into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        match &starter.inputs()[1].input {
            PluginInput::Documents(d) => {
                assert_eq!(d.len(), 1);
                assert_eq!(d[0].id, "1");
                assert_eq!(d[0].content, "world");
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn no_pipeline_for_mime_is_415_and_missing_context_is_400() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .respond_with(
                ResponseTemplate::new(404).set_body_json(json!({"error": "no pipeline matches"})),
            )
            .mount(&server)
            .await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let req = Request::builder()
            .method("POST")
            .uri("/ingest")
            .header(CONTENT_TYPE, "application/x-unknown")
            .header("x-meili-host", "http://h")
            .header("x-meili-api-key", "k")
            .body(Body::from(vec![0u8, 1, 2, 3, 4, 5, 6, 7]))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        let json = json_body(resp).await;
        assert_eq!(json["code"], "unsupported_media_type");
        assert!(starter.inputs().is_empty());
    }

    #[tokio::test]
    async fn missing_context_is_400_for_a_pipeline_without_a_connection() {
        // Another pipeline is pinned, so the request is routed first; the one it gets
        // pins no connection, so the request's context is required.
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_pinned_list(&server, "prod-movies").await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let req = Request::builder()
            .method("POST")
            .uri("/ingest")
            .header(CONTENT_TYPE, "application/pdf")
            .body(Body::from(PDF_MAGIC))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(json_body(resp).await["code"], "missing_context");
        assert!(starter.inputs().is_empty(), "no workflow is started");
    }

    #[tokio::test]
    async fn a_pipeline_pinned_to_a_connection_needs_no_context() {
        let server = MockServer::start().await;
        mount_pinned_resolve(&server, "prod-movies").await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        // No X-Meili-* headers, no bearer token, no MEILI_URL / MEILI_API_KEY.
        let req = Request::builder()
            .method("POST")
            .uri("/ingest")
            .header(CONTENT_TYPE, "application/pdf")
            .body(Body::from(PDF_MAGIC))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        let inputs = starter.inputs();
        assert_eq!(inputs.len(), 1);
        assert!(
            inputs[0].context.host.is_none() && inputs[0].context.api_key.is_none(),
            "the destination comes from the connection, not the request"
        );
    }

    /// The pipeline `movies`, whose indexer pins `connection`.
    fn pinned_pipeline(connection: &str) -> PipelineDefinition {
        let mut pinned = sample_pipeline("movies", None);
        pinned.steps[0].config = json!({ "connection": connection });
        pinned
    }

    /// Mount `GET /pipelines` → an unpinned pipeline and [`pinned_pipeline`].
    async fn mount_pinned_list(server: &MockServer, connection: &str) {
        let list = [
            sample_pipeline("builtin.pdf", None),
            pinned_pipeline(connection),
        ];
        Mock::given(method("GET"))
            .and(path("/pipelines"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!(list)))
            .mount(server)
            .await;
    }

    /// Mount `POST /internal/resolve` → [`pinned_pipeline`], and list it.
    async fn mount_pinned_resolve(server: &MockServer, connection: &str) {
        mount_pinned_list(server, connection).await;
        let pinned = pinned_pipeline(connection);
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "pipeline": pinned })))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn a_pinned_pipeline_keeps_the_request_key_out_of_the_workflow() {
        // The edge forwards the caller's own key on every request. A pipeline pinned
        // to a connection never uses it, so it must not sit in Temporal's history.
        let server = MockServer::start().await;
        mount_pinned_resolve(&server, "prod-movies").await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let resp = app
            .clone()
            .oneshot(index_scoped_request("/ingest", "http://meili", "callerKey"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let ctx = &starter.inputs()[0].context;
        assert_eq!(ctx.api_key, None, "the caller's key is dropped");
        assert_eq!(ctx.host, None);
        assert_eq!(ctx.tenant_id.as_deref(), Some("hackersearch"));
        assert_eq!(ctx.index.as_deref(), Some("from-field"));

        // The same pipeline forced on every file of an archive.
        let mut req = zip_upload("/ingest?pipeline=movies");
        req.headers_mut()
            .insert("x-meili-project-id", "hackersearch".parse().unwrap());
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let ctx = &starter.archive_inputs()[0].context;
        assert_eq!(ctx.api_key, None, "the caller's key is dropped");
        assert_eq!(ctx.host, None);
        assert_eq!(ctx.tenant_id.as_deref(), Some("hackersearch"));
    }

    #[tokio::test]
    async fn an_archive_routed_file_by_file_keeps_the_request_destination() {
        // Its files are routed by their own type in the worker; one whose pipeline
        // pins nothing still needs the request's destination.
        let server = MockServer::start().await;
        mount_pinned_resolve(&server, "prod-movies").await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let resp = app.oneshot(zip_upload("/ingest")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let ctx = &starter.archive_inputs()[0].context;
        assert_eq!(ctx.api_key.as_deref(), Some("masterKey"));
        assert_eq!(ctx.host.as_deref(), Some("http://localhost:7700"));
    }

    fn tenant_pdf_request(tenant: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/ingest")
            .header(CONTENT_TYPE, "application/pdf")
            .header("x-meili-project-id", tenant)
            .body(Body::from(PDF_MAGIC))
            .unwrap()
    }

    #[tokio::test]
    async fn a_tenant_cannot_ingest_through_a_global_connection() {
        let server = MockServer::start().await;
        mount_pinned_resolve(&server, "prod-movies").await;
        mount_connection(&server, "prod-movies", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let resp = app.oneshot(tenant_pdf_request("acme")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let json = json_body(resp).await;
        let msg = json["error"].as_str().unwrap_or_default();
        assert!(
            msg.contains("prod-movies") && msg.contains("global"),
            "{json}"
        );
        assert!(starter.inputs().is_empty(), "no workflow is started");
    }

    #[tokio::test]
    async fn a_tenant_ingests_through_its_own_connection() {
        let server = MockServer::start().await;
        mount_pinned_resolve(&server, "prod-movies").await;
        mount_connection(&server, "prod-movies", Some("acme")).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let resp = app.oneshot(tenant_pdf_request("acme")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(starter.inputs().len(), 1);
    }

    #[tokio::test]
    async fn untagged_ingest_through_a_global_connection_is_unchanged() {
        let server = MockServer::start().await;
        mount_pinned_resolve(&server, "prod-movies").await;
        mount_connection(&server, "prod-movies", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let req = Request::builder()
            .method("POST")
            .uri("/ingest")
            .header(CONTENT_TYPE, "application/pdf")
            .body(Body::from(PDF_MAGIC))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(starter.inputs().len(), 1);
    }

    #[tokio::test]
    async fn explicit_pipeline_param_unknown_is_404() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .and(body_partial_json(json!({"pipeline": "ghost"})))
            .respond_with(
                ResponseTemplate::new(404)
                    .set_body_json(json!({"error": "pipeline ghost not found"})),
            )
            .mount(&server)
            .await;
        let (app, _) = test_app(&server, GatewayConfig::default()).await;
        let (ct, body) = multipart_body("file", "a.pdf", "application/pdf", PDF_MAGIC);
        let resp = app
            .oneshot(standalone_request("/ingest?pipeline=ghost", ct, body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert_matches_openapi("POST", "/ingest", 404, &json_body(resp).await);
        let params = &openapi_spec()["paths"]["/ingest"]["post"]["parameters"];
        for name in ["PipelineQuery", "FilenameQuery"] {
            let reference = format!("#/components/parameters/{name}");
            assert!(
                params
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|p| p["$ref"] == reference.as_str()),
                "POST /ingest reads it; docs/openapi.yaml must declare {name}"
            );
        }
    }

    #[tokio::test]
    async fn control_plane_down_is_502_and_job_cache_failure_is_tolerated() {
        // control plane unreachable → 502
        let cfg = GatewayConfig {
            control_plane_url: "http://127.0.0.1:9".into(),
            ..GatewayConfig::default()
        };
        let (app, _) = test_app_with_url(cfg, "http://127.0.0.1:9").await;
        let (ct, body) = multipart_body("file", "a.pdf", "application/pdf", PDF_MAGIC);
        let resp = app
            .oneshot(standalone_request("/ingest", ct, body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);

        // resolve works but POST /internal/jobs fails → still 202
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        Mock::given(method("POST"))
            .and(path("/internal/jobs"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let (ct, body) = multipart_body("file", "a.pdf", "application/pdf", PDF_MAGIC);
        let resp = app
            .oneshot(standalone_request("/ingest", ct, body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(starter.inputs().len(), 1);
    }

    #[tokio::test]
    async fn temporal_failure_is_502() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        starter.fail_start();
        let (ct, body) = multipart_body("file", "a.pdf", "application/pdf", PDF_MAGIC);
        let resp = app
            .oneshot(standalone_request("/ingest", ct, body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        // no job row is written when the workflow did not start
        assert!(
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .all(|r| r.url.path() != "/internal/jobs")
        );
    }

    #[tokio::test]
    async fn batch_continues_past_failures() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .and(body_partial_json(json!({"mime": "application/pdf"})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"pipeline": sample_pipeline("builtin.pdf", None)})),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .and(body_partial_json(
                json!({"mime": "application/octet-stream"}),
            ))
            .respond_with(
                ResponseTemplate::new(404).set_body_json(json!({"error": "no pipeline matches"})),
            )
            .mount(&server)
            .await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"items": [
            {"url": "https://e.com/a.pdf"},
            {"s3": "s3://bucket/unknown-blob"},
            {"url": "https://e.com/b.pdf"}
        ]})
        .to_string();
        let resp = app
            .oneshot(standalone_request(
                "/ingest/batch",
                "application/json",
                body.into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let json = json_body(resp).await;
        let jobs = json["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 3);
        assert_eq!(jobs[0]["status"], "queued");
        assert_eq!(jobs[1]["code"], "unsupported_media_type");
        assert_eq!(jobs[2]["pipeline_used"], "builtin.pdf");
        assert_eq!(starter.inputs().len(), 2);
        assert_matches_openapi("POST", "/ingest/batch", 202, &json);
    }

    #[tokio::test]
    async fn batch_items_write_to_their_own_index() {
        // The Lab's MCP tool offers `index` per item; it used to be dropped silently and
        // every item landed in the default index.
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.json", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"items": [
            {"documents": [{"id": "1"}], "index": "item-index"},
            {"documents": [{"id": "2"}]}
        ], "index": "batch-index"});
        let resp = app
            .oneshot(standalone_request(
                "/ingest/batch",
                "application/json",
                body.to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let jobs = json_body(resp).await["jobs"].clone();
        assert_eq!(jobs[0]["target_index"], "item-index", "{jobs}");
        assert_eq!(jobs[1]["target_index"], "batch-index", "{jobs}");
        let inputs = starter.inputs();
        assert_eq!(inputs[0].context.index.as_deref(), Some("item-index"));
        assert_eq!(inputs[1].context.index.as_deref(), Some("batch-index"));
    }

    #[tokio::test]
    async fn the_path_index_still_beats_an_item_index() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.json", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"items": [{"documents": [{"id": "1"}], "index": "elsewhere"}]});
        let resp = app
            .oneshot(standalone_request(
                "/indexes/movies/ingest/batch",
                "application/json",
                body.to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(json_body(resp).await["jobs"][0]["target_index"], "movies");
        assert_eq!(starter.inputs()[0].context.index.as_deref(), Some("movies"));
    }

    #[tokio::test]
    async fn batch_items_run_their_own_pipeline() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .and(body_partial_json(json!({"pipeline": "item-pipeline"})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"pipeline": sample_pipeline("item-pipeline", None)})),
            )
            .with_priority(1)
            .mount(&server)
            .await;
        mount_resolve(&server, "builtin.json", None).await;
        mount_jobs_ok(&server).await;
        let (app, _starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"items": [
            {"documents": [{"id": "1"}], "pipeline": "item-pipeline"},
            {"documents": [{"id": "2"}]}
        ]});
        let resp = app
            .oneshot(standalone_request(
                "/ingest/batch",
                "application/json",
                body.to_string().into(),
            ))
            .await
            .unwrap();
        let jobs = json_body(resp).await["jobs"].clone();
        assert_eq!(jobs[0]["pipeline_used"], "item-pipeline", "{jobs}");
        assert_eq!(jobs[1]["pipeline_used"], "builtin.json", "{jobs}");
    }

    #[tokio::test]
    async fn a_content_type_hint_routes_an_extensionless_url() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .and(body_partial_json(json!({"mime": "text/html"})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"pipeline": sample_pipeline("builtin.html", None)})),
            )
            .mount(&server)
            .await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"url": "https://1.1.1.1/", "content_type": "text/html"});
        let resp = app
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                body.to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let PluginInput::Ref(ContentRef::Url { mime, .. }) = &starter.inputs()[0].input else {
            panic!("expected a URL ref");
        };
        assert_eq!(mime.as_deref(), Some("text/html"));
    }

    #[tokio::test]
    async fn an_extensionless_url_is_routed_by_the_type_its_server_names() {
        // `https://example.com/` used to be a 415: nothing in its name says HTML.
        let cp = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .and(body_partial_json(json!({"mime": "text/html"})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"pipeline": sample_pipeline("builtin.html", None)})),
            )
            .mount(&cp)
            .await;
        mount_jobs_ok(&cp).await;
        let site = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path("/"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/html; charset=utf-8"),
            )
            .mount(&site)
            .await;
        let starter = std::sync::Arc::new(FakeStarter::default());
        let config = GatewayConfig {
            control_plane_url: cp.uri(),
            ..GatewayConfig::default()
        };
        let mut state = AppState::new(
            config,
            starter.clone(),
            meili_ingest_blob::BlobStore::memory(),
            reqwest::Client::new(),
        );
        state.fetch_policy =
            meili_ingest_source::HostPolicy::parse(site.uri().trim_start_matches("http://"))
                .unwrap();
        let app = crate::router(state);
        let body = json!({"url": format!("{}/", site.uri())});
        let resp = app
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                body.to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(json_body(resp).await["pipeline_used"], "builtin.html");
        let PluginInput::Ref(ContentRef::Url { mime, .. }) = &starter.inputs()[0].input else {
            panic!("expected a URL ref");
        };
        assert_eq!(mime.as_deref(), Some("text/html"));
    }

    #[tokio::test]
    async fn batch_body_on_ingest_is_400_and_single_on_batch_is_wrapped() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let (app, _) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"items": [{"url": "https://e.com/a.pdf"}]}).to_string();
        let resp = app
            .clone()
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                body.into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let body = json!({"url": "https://e.com/a.pdf"}).to_string();
        let resp = app
            .oneshot(standalone_request(
                "/ingest/batch",
                "application/json",
                body.into(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(json_body(resp).await["jobs"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn body_over_limit_is_413() {
        let server = MockServer::start().await;
        let cfg = GatewayConfig {
            max_upload_mb: 1,
            ..GatewayConfig::default()
        };
        let (app, _) = test_app(&server, cfg).await;
        let big = vec![b'a'; 1024 * 1024 + 10];
        let resp = app
            .oneshot(standalone_request("/ingest", "text/plain", big))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn a_hosted_engine_refuses_a_lab_project_without_credits() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        const PROJECT: &str = "0192f3c1-7c2e-7b1a-9f00-3c9d2e4a5b61";
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        mount_jobs_ok(&server).await;
        let lab = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/internal/projects/{PROJECT}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "active": true, "project_id": PROJECT, "tier": "free",
                "balance_micro_usd": 0, "can_spend": false, "cache_ttl": 30
            })))
            .mount(&lab)
            .await;
        let client = std::sync::Arc::new(crate::lab::LabClient::new(
            meili_ingest_lab::LabCredentials::new(
                &lab.uri(),
                "7b4a2c1e-5d6f-4a8b-9c0d-1e2f3a4b5c6d",
                "s",
            )
            .unwrap(),
            reqwest::Client::new(),
        ));
        client.set_identity(meili_ingest_lab::InstanceInfo {
            instance_id: "7b4a2c1e-5d6f-4a8b-9c0d-1e2f3a4b5c6d".into(),
            kind: meili_ingest_lab::InstanceKind::Hosted,
            product: "glutony".into(),
            region: None,
            lab_url: None,
        });
        let (app, starter) = test_app_with_lab(&server, GatewayConfig::default(), client).await;
        let (ct, body) = multipart_body("file", "a.pdf", "application/pdf", PDF_MAGIC);
        let mut req = standalone_request("/ingest", ct, body);
        req.headers_mut()
            .insert("x-meili-tenant-id", PROJECT.parse().unwrap());
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::PAYMENT_REQUIRED);
        assert_eq!(json_body(resp).await["code"], "insufficient_credits");
        assert!(starter.inputs().is_empty(), "nothing was queued");
    }

    // -- archives ---------------------------------------------------------

    /// The smallest valid zip: just its end-of-central-directory record.
    const EMPTY_ZIP: &[u8] = b"PK\x05\x06\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0";

    async fn mount_resolve_none(server: &MockServer) {
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({"error": "no match"})))
            .mount(server)
            .await;
    }

    fn zip_upload(uri: &str) -> Request<Body> {
        let (ct, body) = multipart_body("file", "bundle.zip", "application/zip", EMPTY_ZIP);
        standalone_request(uri, ct, body)
    }

    #[tokio::test]
    async fn a_zip_starts_an_archive_job_routed_file_by_file() {
        let server = MockServer::start().await;
        mount_resolve_none(&server).await;
        Mock::given(method("POST"))
            .and(path("/internal/jobs"))
            .and(body_partial_json(
                json!({"pipeline_uid": "archive", "status": "queued"}),
            ))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let resp = app.oneshot(zip_upload("/ingest")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let body = json_body(resp).await;
        assert_eq!(body["pipeline_used"], "archive");
        assert_eq!(
            body["target_index"], "*",
            "files may land in several indexes"
        );
        assert_eq!(body["status"], "queued");

        assert!(
            starter.inputs().is_empty(),
            "no pipeline job for the archive itself"
        );
        let archives = starter.archive_inputs();
        assert_eq!(archives.len(), 1);
        let a = &archives[0];
        assert_eq!(body["job_id"], a.job_id.to_string());
        assert_eq!(a.forced_pipeline, None);
        assert_eq!(a.locked_index, None);
        assert_eq!(a.resume, None);
        assert_eq!(a.context.host.as_deref(), Some("http://localhost:7700"));
        // Staged even though it is tiny: bytes never enter workflow history.
        match &a.input {
            PluginInput::Ref(ContentRef::Staged {
                uri,
                mime,
                filename,
                origin,
                charset: None,
            }) => {
                assert!(uri.contains(&a.job_id.to_string()), "{uri}");
                assert_eq!(mime.as_deref(), Some("application/zip"));
                assert_eq!(filename.as_deref(), Some("bundle.zip"));
                assert_eq!(origin, &None, "an upload has no origin");
            }
            other => panic!("expected a staged ref, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_pipeline_that_names_the_archive_type_takes_it_whole() {
        let server = MockServer::start().await;
        let mut whole = sample_pipeline("zip-inspector", None);
        whole.trigger.as_mut().unwrap().content_types = vec!["application/zip".into()];
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"pipeline": whole})))
            .mount(&server)
            .await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let resp = app.oneshot(zip_upload("/ingest")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(json_body(resp).await["pipeline_used"], "zip-inspector");
        assert_eq!(starter.inputs().len(), 1);
        assert!(starter.archive_inputs().is_empty());
    }

    #[tokio::test]
    async fn a_catch_all_pipeline_does_not_swallow_archives() {
        // `sample_pipeline` triggers on `*/*`.
        let server = MockServer::start().await;
        mount_resolve(&server, "catch-all", None).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let resp = app.oneshot(zip_upload("/ingest")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(starter.archive_inputs().len(), 1);
        assert_eq!(starter.archive_inputs()[0].forced_pipeline, None);
    }

    #[tokio::test]
    async fn an_explicit_pipeline_runs_on_every_file_of_the_archive() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/resolve"))
            .and(body_partial_json(json!({"pipeline": "builtin.pdf"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "pipeline": sample_pipeline("builtin.pdf", None),
                "index_pattern": "contracts",
            })))
            .mount(&server)
            .await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;

        let resp = app
            .oneshot(zip_upload("/ingest?pipeline=builtin.pdf"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(json_body(resp).await["target_index"], "contracts");
        let forced = starter.archive_inputs()[0].forced_pipeline.clone().unwrap();
        assert_eq!(forced.pipeline.uid, "builtin.pdf");
        assert_eq!(forced.index_pattern.as_deref(), Some("contracts"));
    }

    #[tokio::test]
    async fn an_index_route_locks_every_file_of_the_archive() {
        let server = MockServer::start().await;
        mount_resolve_none(&server).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let resp = app
            .oneshot(zip_upload("/indexes/manuals/ingest"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(json_body(resp).await["target_index"], "manuals");
        assert_eq!(
            starter.archive_inputs()[0].locked_index.as_deref(),
            Some("manuals")
        );
    }

    #[tokio::test]
    async fn an_archive_url_is_expanded_by_the_worker() {
        let server = MockServer::start().await;
        mount_resolve_none(&server).await;
        mount_jobs_ok(&server).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let body = json!({"url": "https://1.1.1.1/exports/dump.tar.gz"}).to_string();
        let resp = app
            .oneshot(standalone_request(
                "/ingest",
                "application/json",
                body.into_bytes(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        match &starter.archive_inputs()[0].input {
            PluginInput::Ref(ContentRef::Url { url, mime, .. }) => {
                assert_eq!(url, "https://1.1.1.1/exports/dump.tar.gz");
                assert_eq!(mime.as_deref(), Some("application/gzip"));
            }
            other => panic!("expected a URL ref, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_forced_pipeline_without_a_destination_is_refused_up_front() {
        let server = MockServer::start().await;
        mount_resolve(&server, "builtin.pdf", None).await;
        let (app, starter) = test_app(&server, GatewayConfig::default()).await;
        let (ct, body) = multipart_body("file", "bundle.zip", "application/zip", EMPTY_ZIP);
        let req = Request::builder()
            .method("POST")
            .uri("/ingest?pipeline=builtin.pdf")
            .header(CONTENT_TYPE, ct)
            .body(Body::from(body))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert!(resp.status().is_client_error(), "{}", resp.status());
        assert!(starter.archive_inputs().is_empty());
    }

    #[test]
    fn the_archive_target_index_is_known_only_when_shared() {
        let forced = |fixed: Option<&str>, pattern: Option<&str>| {
            let mut p = sample_pipeline("p", None);
            if let Some(i) = fixed {
                p.steps[0].config = json!({"index": i});
            }
            ForcedPipeline {
                pipeline: p,
                index_pattern: pattern.map(str::to_string),
            }
        };
        assert_eq!(
            archive_target_index(Some("l"), None, Some("q")).as_deref(),
            Some("l")
        );
        assert_eq!(archive_target_index(None, None, Some("q")), None);
        let f = forced(Some("fixed"), Some("pat"));
        assert_eq!(
            archive_target_index(None, Some(&f), Some("q")).as_deref(),
            Some("fixed")
        );
        let f = forced(None, Some("pat"));
        assert_eq!(
            archive_target_index(None, Some(&f), Some("q")).as_deref(),
            Some("pat")
        );
        let f = forced(None, None);
        assert_eq!(
            archive_target_index(None, Some(&f), Some("q")).as_deref(),
            Some("q")
        );
        assert_eq!(archive_target_index(None, Some(&f), None), None);
    }
}
