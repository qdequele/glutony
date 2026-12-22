//! Denormalized job cache (`jobs` table). Temporal stays the source of truth; the
//! gateway writes through here so status polls do not always hit Temporal.

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use meili_ingest_plugin_sdk::JobStatus;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

use crate::db::without_nul;
use crate::error::CpError;
use crate::{AppState, JsonBody};

/// One row of the `jobs` table, as exchanged with the gateway.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRecord {
    /// Job id (also the workflow input's `job_id`).
    pub job_id: Uuid,
    /// Temporal workflow id (`ingest-<job_id>`).
    pub workflow_id: String,
    /// Pipeline that was started.
    pub pipeline_uid: String,
    /// Tenant scope.
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "project_id")]
    pub tenant_id: Option<String>,
    /// Resolved target index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_name: Option<String>,
    /// Last known status.
    #[serde(default)]
    pub status: JobStatus,
    /// Step currently running (or last seen).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_step: Option<String>,
    /// Failure message, when failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// When the job was accepted.
    pub started_at: DateTime<Utc>,
    /// Last write.
    pub updated_at: DateTime<Utc>,
    /// Scheduled source that started this job; `None` for request-driven jobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_id: Option<Uuid>,
    /// Archive job this job ingests one file of; `None` for every other job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_job_id: Option<Uuid>,
}

/// Partial update for `PATCH /internal/jobs/{job_id}`; absent fields are left as-is.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobUpdate {
    /// New status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<JobStatus>,
    /// New current step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_step: Option<String>,
    /// New error message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// New index name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_name: Option<String>,
}

/// Parse the `status` column (stored via [`JobStatus::as_str`]).
pub fn parse_status(s: &str) -> Option<JobStatus> {
    match s {
        "queued" => Some(JobStatus::Queued),
        "running" => Some(JobStatus::Running),
        "succeeded" => Some(JobStatus::Succeeded),
        "failed" => Some(JobStatus::Failed),
        "cancelled" => Some(JobStatus::Cancelled),
        _ => None,
    }
}

/// Raw row; `status` is text in the database.
#[derive(Debug, sqlx::FromRow)]
struct JobRow {
    job_id: Uuid,
    workflow_id: String,
    pipeline_uid: String,
    tenant_id: Option<String>,
    index_name: Option<String>,
    status: String,
    current_step: Option<String>,
    error: Option<String>,
    started_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    source_id: Option<Uuid>,
    parent_job_id: Option<Uuid>,
}

impl TryFrom<JobRow> for JobRecord {
    type Error = CpError;

    fn try_from(r: JobRow) -> Result<Self, CpError> {
        let status = parse_status(&r.status).ok_or_else(|| {
            CpError::Internal(format!(
                "job {} has unknown status {:?}",
                r.job_id, r.status
            ))
        })?;
        Ok(JobRecord {
            job_id: r.job_id,
            workflow_id: r.workflow_id,
            pipeline_uid: r.pipeline_uid,
            tenant_id: r.tenant_id,
            index_name: r.index_name,
            status,
            current_step: r.current_step,
            error: r.error,
            started_at: r.started_at,
            updated_at: r.updated_at,
            source_id: r.source_id,
            parent_job_id: r.parent_job_id,
        })
    }
}

/// How far along a status is: `queued`, then `running`, then the terminal ones.
///
/// The row has several writers with no ordering between them (the gateway's insert at
/// submit time, its write-through of a Temporal snapshot, the worker's patches), so
/// the SQL below refuses a status that ranks below the stored one. The terminal
/// statuses share a rank: one may replace another (a cancel landing after a failure).
fn status_rank(status: JobStatus) -> i32 {
    match status {
        JobStatus::Queued => 0,
        JobStatus::Running => 1,
        JobStatus::Succeeded | JobStatus::Failed | JobStatus::Cancelled => 2,
    }
}

/// Insert a job row. Idempotent: a repeated insert of the same `job_id` overwrites,
/// except that it never moves the status backwards. When the stored status is further
/// along than the inserted one (see [`status_rank`]), the stored status, step, error
/// and start time are kept.
pub async fn insert_job(pool: &PgPool, job: &JobRecord) -> Result<JobRecord, CpError> {
    let row: JobRow = sqlx::query_as(
        "INSERT INTO jobs (job_id, workflow_id, pipeline_uid, tenant_id, index_name, status, \
                           current_step, error, started_at, updated_at, source_id, \
                           parent_job_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
         ON CONFLICT (job_id) DO UPDATE SET \
            workflow_id = EXCLUDED.workflow_id, pipeline_uid = EXCLUDED.pipeline_uid, \
            tenant_id = EXCLUDED.tenant_id, index_name = EXCLUDED.index_name, \
            status = CASE WHEN $13 < (CASE jobs.status WHEN 'queued' THEN 0 \
                                                       WHEN 'running' THEN 1 ELSE 2 END) \
                          THEN jobs.status ELSE EXCLUDED.status END, \
            current_step = CASE WHEN $13 < (CASE jobs.status WHEN 'queued' THEN 0 \
                                                             WHEN 'running' THEN 1 ELSE 2 END) \
                                THEN jobs.current_step ELSE EXCLUDED.current_step END, \
            error = CASE WHEN $13 < (CASE jobs.status WHEN 'queued' THEN 0 \
                                                      WHEN 'running' THEN 1 ELSE 2 END) \
                         THEN jobs.error ELSE EXCLUDED.error END, \
            started_at = CASE WHEN $13 < (CASE jobs.status WHEN 'queued' THEN 0 \
                                                           WHEN 'running' THEN 1 ELSE 2 END) \
                              THEN jobs.started_at ELSE EXCLUDED.started_at END, \
            updated_at = now(), \
            source_id = COALESCE(EXCLUDED.source_id, jobs.source_id), \
            parent_job_id = COALESCE(EXCLUDED.parent_job_id, jobs.parent_job_id) \
         RETURNING job_id, workflow_id, pipeline_uid, tenant_id, index_name, status, \
                   current_step, error, started_at, updated_at, source_id, parent_job_id",
    )
    .bind(job.job_id)
    .bind(without_nul(&job.workflow_id))
    .bind(without_nul(&job.pipeline_uid))
    .bind(job.tenant_id.as_deref())
    .bind(job.index_name.as_deref().map(without_nul))
    .bind(job.status.as_str())
    .bind(job.current_step.as_deref().map(without_nul))
    .bind(job.error.as_deref().map(without_nul))
    .bind(job.started_at)
    .bind(job.updated_at)
    .bind(job.source_id)
    .bind(job.parent_job_id)
    .bind(status_rank(job.status))
    .fetch_one(pool)
    .await?;
    JobRecord::try_from(row)
}

/// Apply a partial update; `None` when the job does not exist.
///
/// A status that ranks below the stored one (see [`status_rank`]) is a stale write:
/// the stored status, step and error are kept, and the stored row is returned like
/// any other, since the gateway uses the answer as its cached record. `index_name` is
/// not about the status and is written either way.
pub async fn update_job_row(
    pool: &PgPool,
    job_id: Uuid,
    upd: &JobUpdate,
) -> Result<Option<JobRecord>, CpError> {
    // Invariant enforced here rather than trusted from the caller: a job that
    // succeeded is not "on" a step, so the last running value must not stick and make
    // the job list read "succeeded, extract". Failed and cancelled jobs keep it,
    // because where they stopped is exactly what an operator wants to see.
    let clear_step = upd.status == Some(JobStatus::Succeeded);
    let row: Option<JobRow> = sqlx::query_as(
        "UPDATE jobs SET \
            status = CASE WHEN $7 < (CASE status WHEN 'queued' THEN 0 \
                                                 WHEN 'running' THEN 1 ELSE 2 END) \
                          THEN status ELSE COALESCE($2, status) END, \
            current_step = CASE WHEN $7 < (CASE status WHEN 'queued' THEN 0 \
                                                       WHEN 'running' THEN 1 ELSE 2 END) \
                                THEN current_step \
                                WHEN $6 THEN NULL \
                                ELSE COALESCE($3, current_step) END, \
            error = CASE WHEN $7 < (CASE status WHEN 'queued' THEN 0 \
                                                WHEN 'running' THEN 1 ELSE 2 END) \
                         THEN error ELSE COALESCE($4, error) END, \
            index_name = COALESCE($5, index_name), \
            updated_at = now() \
         WHERE job_id = $1 \
         RETURNING job_id, workflow_id, pipeline_uid, tenant_id, index_name, status, \
                   current_step, error, started_at, updated_at, source_id, parent_job_id",
    )
    .bind(job_id)
    .bind(upd.status.map(|s| s.as_str()))
    .bind(upd.current_step.as_deref().map(without_nul))
    .bind(upd.error.as_deref().map(without_nul))
    .bind(upd.index_name.as_deref().map(without_nul))
    .bind(clear_step)
    // NULL without a status: the comparison is then NULL and nothing is refused.
    .bind(upd.status.map(status_rank))
    .fetch_optional(pool)
    .await?;
    row.map(JobRecord::try_from).transpose()
}

/// Fetch one job.
pub async fn fetch_job(pool: &PgPool, job_id: Uuid) -> Result<Option<JobRecord>, CpError> {
    let row: Option<JobRow> = sqlx::query_as(
        "SELECT job_id, workflow_id, pipeline_uid, tenant_id, index_name, status, \
                current_step, error, started_at, updated_at, source_id, parent_job_id \
         FROM jobs WHERE job_id = $1",
    )
    .bind(job_id)
    .fetch_optional(pool)
    .await?;
    row.map(JobRecord::try_from).transpose()
}

/// `POST /internal/jobs` body `JobRecord` → 201 `JobRecord`.
pub async fn create_job(
    State(state): State<AppState>,
    JsonBody(job): JsonBody<JobRecord>,
) -> Result<Response, CpError> {
    let stored = insert_job(&state.pool, &job).await?;
    tracing::info!(job_id = %stored.job_id, pipeline = %stored.pipeline_uid, "job recorded");
    Ok((StatusCode::CREATED, Json(stored)).into_response())
}

/// `PATCH /internal/jobs/{job_id}` body `JobUpdate` → 200 `JobRecord` | 404.
pub async fn update_job(
    State(state): State<AppState>,
    Path(job_id): Path<Uuid>,
    JsonBody(upd): JsonBody<JobUpdate>,
) -> Result<Json<JobRecord>, CpError> {
    update_job_row(&state.pool, job_id, &upd)
        .await?
        .map(Json)
        .ok_or_else(|| CpError::NotFound(format!("job {job_id} not found")))
}

/// Filters accepted by [`list_jobs`].
#[derive(Debug, Clone, Default, Deserialize)]
pub struct JobListQuery {
    /// Tenant scope. Falls back to the `X-Meili-Project-Id` header.
    #[serde(alias = "project_id")]
    pub tenant_id: Option<String>,
    /// Only jobs in this status.
    pub status: Option<String>,
    /// Only jobs started by this pipeline.
    pub pipeline_uid: Option<String>,
    /// Only the file jobs of this archive job.
    pub parent_job_id: Option<Uuid>,
    /// Page size, 1..=200, default 50.
    pub limit: Option<i64>,
    /// Rows to skip, for paging.
    pub offset: Option<i64>,
}

/// One page of jobs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobList {
    /// The jobs, newest first.
    pub jobs: Vec<JobRecord>,
    /// Page size that was applied.
    pub limit: i64,
    /// Offset that was applied.
    pub offset: i64,
    /// Total rows matching the filters, ignoring paging, capped at [`TOTAL_CAP`]. Lets a
    /// client show a page count and disable "next" on the real last page instead of
    /// guessing from whether the page came back full; at the cap there may be more.
    pub total: i64,
}

/// `JobList::total` stops counting here.
pub const TOTAL_CAP: i64 = 10_000;

/// `GET /jobs?tenant_id=&status=&pipeline_uid=&parent_job_id=&limit=&offset=` → newest
/// first.
///
/// Reads the denormalized `jobs` table rather than Temporal: listing is a browsing
/// operation and must not fan out gRPC calls per row. Individual job detail still
/// comes from Temporal, which stays the source of truth for live status.
pub async fn list_jobs(
    State(state): State<AppState>,
    Query(q): Query<JobListQuery>,
    headers: HeaderMap,
) -> Result<Json<JobList>, CpError> {
    let tenant_id = crate::tenant_scope(q.tenant_id.as_deref(), &headers);
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let offset = q.offset.unwrap_or(0).max(0);

    // A single statement with NULL-tolerant predicates keeps the SQL static, which
    // sqlx 0.9 requires, and lets Postgres use the (tenant_id, started_at) index.
    let rows: Vec<JobRow> = sqlx::query_as(
        "SELECT job_id, workflow_id, pipeline_uid, tenant_id, index_name, status, \
                current_step, error, started_at, updated_at, source_id, parent_job_id \
         FROM jobs \
         WHERE ($1::text IS NULL OR tenant_id = $1) \
           AND ($2::text IS NULL OR status = $2) \
           AND ($3::text IS NULL OR pipeline_uid = $3) \
           AND ($6::uuid IS NULL OR parent_job_id = $6) \
         ORDER BY started_at DESC \
         LIMIT $4 OFFSET $5",
    )
    .bind(tenant_id.as_deref())
    .bind(q.status.as_deref())
    .bind(q.pipeline_uid.as_deref())
    .bind(limit)
    .bind(offset)
    .bind(q.parent_job_id)
    .fetch_all(&state.pool)
    .await?;

    let jobs = rows
        .into_iter()
        .map(JobRecord::try_from)
        .collect::<Result<Vec<_>, _>>()?;

    // Counting stops at TOTAL_CAP rows, so a page request costs at most that many
    // index entries however long the history is.
    let (total,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM ( \
             SELECT 1 FROM jobs \
             WHERE ($1::text IS NULL OR tenant_id = $1) \
               AND ($2::text IS NULL OR status = $2) \
               AND ($3::text IS NULL OR pipeline_uid = $3) \
               AND ($4::uuid IS NULL OR parent_job_id = $4) \
             LIMIT $5) AS capped",
    )
    .bind(tenant_id.as_deref())
    .bind(q.status.as_deref())
    .bind(q.pipeline_uid.as_deref())
    .bind(q.parent_job_id)
    .bind(TOTAL_CAP)
    .fetch_one(&state.pool)
    .await?;

    Ok(Json(JobList {
        jobs,
        limit,
        offset,
        total,
    }))
}

/// `GET /internal/jobs/{job_id}` → `JobRecord` | 404.
pub async fn get_job(
    State(state): State<AppState>,
    Path(job_id): Path<Uuid>,
) -> Result<Json<JobRecord>, CpError> {
    fetch_job(&state.pool, job_id)
        .await?
        .map(Json)
        .ok_or_else(|| CpError::NotFound(format!("job {job_id} not found")))
}

/// Default of `BLOB_TTL_DAYS`: how long after a job ended its blobs are deleted.
pub const DEFAULT_BLOB_TTL_DAYS: u32 = 7;

/// How long a claimed job stays with the worker that claimed it. A worker that dies
/// mid-sweep leaves its jobs to the next claim after this.
pub const BLOB_SWEEP_LEASE_SECS: i64 = 60 * 60;

/// Body of `POST /internal/blob-sweep/claim`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BlobSweepClaimRequest {
    /// Most jobs to claim, 1..=500, default 100.
    #[serde(default)]
    pub limit: Option<i64>,
}

/// Answer of `POST /internal/blob-sweep/claim`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobSweepClaim {
    /// `false` when `BLOB_TTL_DAYS=0`: blobs are never deleted.
    pub enabled: bool,
    /// The jobs whose blobs the caller now deletes.
    pub jobs: Vec<BlobSweepJob>,
}

/// One job to sweep.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobSweepJob {
    /// Its blobs are under `jobs/<job_id>/`.
    pub job_id: Uuid,
    /// `archive` for an archive job, whose files were staged under their own ids.
    pub pipeline_uid: String,
}

/// Body of `POST /internal/blob-sweep/done`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BlobSweepDone {
    /// Jobs whose blobs are gone.
    pub job_ids: Vec<Uuid>,
}

/// Claim up to `limit` jobs whose blobs are due for deletion: over (succeeded, failed
/// or cancelled) for more than `ttl_days`, not swept yet, not claimed by another
/// worker in the last [`BLOB_SWEEP_LEASE_SECS`], and, for an archive, with no file
/// job still running. Oldest first.
pub async fn claim_blob_sweep(
    pool: &PgPool,
    ttl_days: u32,
    limit: i64,
) -> Result<Vec<BlobSweepJob>, CpError> {
    let rows: Vec<(Uuid, String)> = sqlx::query_as(
        "UPDATE jobs SET blobs_claimed_at = now() \
         WHERE job_id IN ( \
             SELECT j.job_id FROM jobs j \
             WHERE j.status IN ('succeeded', 'failed', 'cancelled') \
               AND j.blobs_deleted_at IS NULL \
               AND j.updated_at < now() - make_interval(days => $1) \
               AND (j.blobs_claimed_at IS NULL \
                    OR j.blobs_claimed_at < now() - make_interval(secs => $3)) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM jobs c \
                   WHERE c.parent_job_id = j.job_id \
                     AND c.status NOT IN ('succeeded', 'failed', 'cancelled')) \
             ORDER BY j.updated_at \
             LIMIT $2 \
             FOR UPDATE SKIP LOCKED) \
         RETURNING job_id, pipeline_uid",
    )
    .bind(i32::try_from(ttl_days).unwrap_or(i32::MAX))
    .bind(limit)
    .bind(BLOB_SWEEP_LEASE_SECS as f64)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(job_id, pipeline_uid)| BlobSweepJob {
            job_id,
            pipeline_uid,
        })
        .collect())
}

/// Record that the blobs of `job_ids` are gone; they are never claimed again.
pub async fn mark_blobs_deleted(pool: &PgPool, job_ids: &[Uuid]) -> Result<u64, CpError> {
    let done = sqlx::query("UPDATE jobs SET blobs_deleted_at = now() WHERE job_id = ANY($1)")
        .bind(job_ids)
        .execute(pool)
        .await?;
    Ok(done.rows_affected())
}

/// `POST /internal/blob-sweep/claim` body [`BlobSweepClaimRequest`] → 200
/// [`BlobSweepClaim`]. Workers call it on a timer and delete each job's blobs.
pub async fn claim_blob_sweep_route(
    State(state): State<AppState>,
    JsonBody(req): JsonBody<BlobSweepClaimRequest>,
) -> Result<Json<BlobSweepClaim>, CpError> {
    if state.blob_ttl_days == 0 {
        return Ok(Json(BlobSweepClaim {
            enabled: false,
            jobs: Vec::new(),
        }));
    }
    let limit = req.limit.unwrap_or(100).clamp(1, 500);
    let jobs = claim_blob_sweep(&state.pool, state.blob_ttl_days, limit).await?;
    Ok(Json(BlobSweepClaim {
        enabled: true,
        jobs,
    }))
}

/// `POST /internal/blob-sweep/done` body [`BlobSweepDone`] → 204.
pub async fn blob_sweep_done_route(
    State(state): State<AppState>,
    JsonBody(done): JsonBody<BlobSweepDone>,
) -> Result<StatusCode, CpError> {
    let marked = mark_blobs_deleted(&state.pool, &done.job_ids).await?;
    tracing::info!(jobs = marked, "job blobs deleted");
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_round_trips_through_text_column() {
        for s in [
            JobStatus::Queued,
            JobStatus::Running,
            JobStatus::Succeeded,
            JobStatus::Failed,
            JobStatus::Cancelled,
        ] {
            assert_eq!(parse_status(s.as_str()), Some(s));
            // The JSON form and the column form are the same lowercase word.
            let json = serde_json::to_string(&s).unwrap();
            assert_eq!(json, format!("\"{}\"", s.as_str()));
        }
        assert_eq!(parse_status("QUEUED"), None);
        assert_eq!(parse_status(""), None);
    }

    #[test]
    fn row_with_unknown_status_is_an_internal_error() {
        let now = Utc::now();
        let row = JobRow {
            job_id: Uuid::nil(),
            workflow_id: "ingest-x".into(),
            pipeline_uid: "builtin.pdf".into(),
            tenant_id: None,
            index_name: None,
            status: "weird".into(),
            current_step: None,
            error: None,
            started_at: now,
            updated_at: now,
            source_id: None,
            parent_job_id: None,
        };
        assert_eq!(JobRecord::try_from(row).unwrap_err().code(), "internal");
    }

    #[test]
    fn job_update_defaults_to_no_change() {
        let u: JobUpdate = serde_json::from_str("{}").unwrap();
        assert_eq!(u, JobUpdate::default());
        let u: JobUpdate = serde_json::from_str(r#"{"status":"failed","error":"boom"}"#).unwrap();
        assert_eq!(u.status, Some(JobStatus::Failed));
        assert_eq!(u.error.as_deref(), Some("boom"));
        assert_eq!(u.current_step, None);
    }

    #[test]
    fn job_record_json_shape() {
        let now = Utc::now();
        let rec = JobRecord {
            job_id: Uuid::nil(),
            workflow_id: "ingest-00000000-0000-0000-0000-000000000000".into(),
            pipeline_uid: "builtin.pdf".into(),
            tenant_id: Some("t1".into()),
            index_name: None,
            status: JobStatus::Queued,
            current_step: None,
            error: None,
            started_at: now,
            updated_at: now,
            source_id: None,
            parent_job_id: None,
        };
        let v = serde_json::to_value(&rec).unwrap();
        assert!(
            v.get("source_id").is_none(),
            "request-driven jobs omit source_id, so older readers are unaffected"
        );
        assert!(
            v.get("parent_job_id").is_none(),
            "only archive file jobs carry it"
        );
        assert_eq!(v["status"], "queued");
        assert_eq!(v["tenant_id"], "t1");
        assert!(v.get("index_name").is_none());
        let back: JobRecord = serde_json::from_value(v).unwrap();
        assert_eq!(back, rec);
    }
}
