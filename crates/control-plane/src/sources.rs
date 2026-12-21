//! Scheduled-source repository (`sources`, `source_runs`).
//!
//! The repository never decrypts anything: `fetch_auth` moves through it as opaque
//! sealed bytes. Only the gateway and the worker activity hold a `SecretKey`, which keeps
//! the blast radius of the control plane small.
//!
//! A source holds no Meilisearch destination. That lives on its pipeline's
//! `meili_indexer` step as a named connection, since a cron run has no request to carry
//! one (spec Decision 6).
//!
//! Temporal owns the schedule; `sources.last_*` and `source_runs` are a queryable mirror
//! for the UI, the same arrangement `jobs` has with workflow state.

use chrono::{DateTime, Utc};
use meili_ingest_source::model::{IncrementalState, Location, RunOutcome, SourceDefinition};
use serde::{Deserialize, Serialize};
// Every query below is built from the `SOURCE_COLUMNS` const plus string literals — no
// caller data is ever interpolated — which is the audit `AssertSqlSafe` asks for.
use sqlx::types::Json as SqlJson;
use sqlx::{AssertSqlSafe, PgPool};
use uuid::Uuid;

use crate::error::CpError;

/// Everything needed to create a source. Secrets arrive already sealed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewSource {
    /// Surrogate id, chosen by the caller so it can name the Temporal schedule.
    pub id: Uuid,
    /// Handle, unique per project.
    pub uid: String,
    /// Display name.
    pub name: String,
    /// Optional description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Tenant scope; `None` = global.
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "project_id")]
    pub tenant_id: Option<String>,
    /// Pipeline this source feeds.
    pub pipeline_uid: String,
    /// Where the content comes from.
    pub location: Location,
    /// Cron expression.
    pub cron: String,
    /// IANA timezone.
    pub timezone: String,
    /// Index override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_name: Option<String>,
    /// Sealed fetch credential; `None` for an unauthenticated source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fetch_auth: Option<Vec<u8>>,
    /// Temporal schedule id.
    pub schedule_id: String,
}

/// Partial update. Absent fields are left untouched, which is what makes a `PATCH` that
/// omits `auth` preserve the stored credential.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourcePatch {
    /// New display name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// New description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// New pipeline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline_uid: Option<String>,
    /// New location.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<Location>,
    /// New cron.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// New timezone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// `Some(Some(name))` replaces the index override, `Some(None)` clears it, `None`
    /// leaves it alone (same JSON handling as `fetch_auth`).
    #[serde(
        default,
        deserialize_with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub index_name: Option<Option<String>>,
    /// `Some(Some(bytes))` replaces the credential, `Some(None)` clears it, `None`
    /// leaves it alone. That three-way distinction is the whole point of the type.
    ///
    /// `deserialize_with` is what makes it survive JSON: serde's default reads a
    /// `null` as the *outer* `None`, which would turn "clear" into "keep".
    #[serde(
        default,
        deserialize_with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub fetch_auth: Option<Option<Vec<u8>>>,
    /// New paused flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused: Option<bool>,
}

/// Deserialize a present field (including an explicit `null`) as `Some(inner)`. Paired
/// with `#[serde(default)]`, an absent field stays `None`.
fn double_option<'de, D, T>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

/// A source as stored, including its sealed secrets and incremental state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRecord {
    /// The public shape.
    #[serde(flatten)]
    pub definition: SourceDefinition,
    /// Sealed fetch credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fetch_auth: Option<Vec<u8>>,
    /// What the previous run learned.
    #[serde(default)]
    pub state: IncrementalState,
    /// When the last run started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<DateTime<Utc>>,
    /// Outcome of the last run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_status: Option<String>,
    /// Error of the last run, when it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// One row of `source_runs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRecord {
    /// Run id.
    pub run_id: Uuid,
    /// Source this run belongs to.
    pub source_id: Uuid,
    /// When the run started.
    pub started_at: DateTime<Utc>,
    /// When it finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<DateTime<Utc>>,
    /// Terminal outcome.
    pub outcome: RunOutcome,
    /// Number of source items ingested.
    #[serde(default)]
    pub items: i32,
    /// Jobs started by this run.
    #[serde(default)]
    pub job_ids: Vec<Uuid>,
    /// Failure message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Whether a source works, as `source.status_changed` reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceHealth {
    /// Its last run failed.
    Failing,
    /// Its last run ingested or found nothing new.
    Ok,
}

/// A run that flipped its source between working and failing: the first failed run
/// after a run that did not fail (or as the first run ever), or the first run that did
/// not fail after a failed one. The worker turns it into a Lab `source.status_changed`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceStatusChange {
    /// What the source is now.
    pub status: SourceHealth,
    /// Failed runs in a row up to this one, this one included; 0 when ok.
    pub consecutive_failures: i64,
    /// The source's name.
    pub source_name: String,
    /// The source's tenant; `None` for a global source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    /// The pipeline the source runs.
    pub pipeline_uid: String,
}

/// What `POST /internal/source-runs` answers: the stored run, and the status change it
/// caused, if any.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedRun {
    /// The run as stored.
    #[serde(flatten)]
    pub run: RunRecord,
    /// Set when this run flipped the source between ok and failing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_change: Option<SourceStatusChange>,
}

/// How many of the runs before one to look at when counting failures in a row.
const FAILURE_STREAK_WINDOW: i64 = 1_000;

/// The status change of a run, from the outcomes of the source's runs up to it, newest
/// first, `outcomes[0]` being the run itself. Depends only on the runs that started
/// before it, so recording the same run again finds the same change.
pub fn status_transition(outcomes: &[RunOutcome]) -> Option<SourceHealth> {
    let (current, earlier) = outcomes.split_first()?;
    let failed = |o: &RunOutcome| *o == RunOutcome::Failed;
    match (failed(current), earlier.first().is_some_and(failed)) {
        (true, false) => Some(SourceHealth::Failing),
        (false, true) => Some(SourceHealth::Ok),
        _ => None,
    }
}

/// Failed runs in a row at the head of `outcomes` (newest first).
pub fn failure_streak(outcomes: &[RunOutcome]) -> i64 {
    outcomes
        .iter()
        .take_while(|o| **o == RunOutcome::Failed)
        .count() as i64
}

/// Columns selected by every source query, in the order [`SourceRow`] declares them.
const SOURCE_COLUMNS: &str = "id, uid, name, description, tenant_id, pipeline_uid, location, \
     cron, timezone, paused, index_name, schedule_id, archived_at, fetch_auth, \
     last_etag, last_modified, last_hash, last_run_at, last_status, last_error";

/// Raw row as Postgres returns it.
#[derive(Debug, sqlx::FromRow)]
struct SourceRow {
    id: Uuid,
    uid: String,
    name: String,
    description: Option<String>,
    tenant_id: Option<String>,
    pipeline_uid: String,
    location: SqlJson<Location>,
    cron: String,
    timezone: String,
    paused: bool,
    index_name: Option<String>,
    schedule_id: String,
    archived_at: Option<DateTime<Utc>>,
    fetch_auth: Option<Vec<u8>>,
    last_etag: Option<String>,
    last_modified: Option<String>,
    last_hash: Option<String>,
    last_run_at: Option<DateTime<Utc>>,
    last_status: Option<String>,
    last_error: Option<String>,
}

impl From<SourceRow> for SourceRecord {
    fn from(r: SourceRow) -> Self {
        SourceRecord {
            definition: SourceDefinition {
                id: r.id,
                uid: r.uid,
                name: r.name,
                description: r.description,
                tenant_id: r.tenant_id,
                pipeline_uid: r.pipeline_uid,
                location: r.location.0,
                cron: r.cron,
                timezone: r.timezone,
                paused: r.paused,
                index_name: r.index_name,
                schedule_id: r.schedule_id,
                archived_at: r.archived_at,
            },
            fetch_auth: r.fetch_auth,
            state: IncrementalState {
                etag: r.last_etag,
                last_modified: r.last_modified,
                hash: r.last_hash,
            },
            last_run_at: r.last_run_at,
            last_status: r.last_status,
            last_error: r.last_error,
        }
    }
}

/// Raw `source_runs` row; `outcome` is text in the database.
#[derive(Debug, sqlx::FromRow)]
struct RunRow {
    run_id: Uuid,
    source_id: Uuid,
    started_at: DateTime<Utc>,
    finished_at: Option<DateTime<Utc>>,
    outcome: String,
    items: i32,
    job_ids: Vec<Uuid>,
    error: Option<String>,
}

impl TryFrom<RunRow> for RunRecord {
    type Error = CpError;

    fn try_from(r: RunRow) -> Result<Self, CpError> {
        let outcome: RunOutcome = r.outcome.parse().map_err(|_| {
            CpError::Internal(format!(
                "source run {} has unknown outcome {:?}",
                r.run_id, r.outcome
            ))
        })?;
        Ok(RunRecord {
            run_id: r.run_id,
            source_id: r.source_id,
            started_at: r.started_at,
            finished_at: r.finished_at,
            outcome,
            items: r.items,
            job_ids: r.job_ids,
            error: r.error,
        })
    }
}

/// Repository over `sources` and `source_runs`.
#[derive(Debug, Clone)]
pub struct SourceRepo {
    pool: PgPool,
}

impl SourceRepo {
    /// Repository over `pool`.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Global sources plus the ones scoped to `tenant_id`.
    ///
    /// Archived sources are hidden unless `include_archived`; they never fire, so a list
    /// that showed them by default would read as a set of broken schedules.
    pub async fn list(
        &self,
        tenant_id: Option<&str>,
        include_archived: bool,
    ) -> Result<Vec<SourceRecord>, CpError> {
        let sql = format!(
            "SELECT {SOURCE_COLUMNS} FROM sources \
             WHERE (tenant_id IS NULL OR tenant_id = $1) \
               AND ($2 OR archived_at IS NULL) \
             ORDER BY (tenant_id IS NULL), uid"
        );
        let rows: Vec<SourceRow> = sqlx::query_as(AssertSqlSafe(sql))
            .bind(tenant_id)
            .bind(include_archived)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().map(SourceRecord::from).collect())
    }

    /// Fetch one source by uid: the tenant-scoped row when `tenant_id` is given and
    /// exists, otherwise the global row.
    pub async fn get(
        &self,
        uid: &str,
        tenant_id: Option<&str>,
    ) -> Result<Option<SourceRecord>, CpError> {
        let sql = format!(
            "SELECT {SOURCE_COLUMNS} FROM sources \
             WHERE uid = $1 AND (tenant_id IS NULL OR tenant_id = $2) \
             ORDER BY (tenant_id IS NULL) \
             LIMIT 1"
        );
        let row: Option<SourceRow> = sqlx::query_as(AssertSqlSafe(sql))
            .bind(uid)
            .bind(tenant_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(SourceRecord::from))
    }

    /// Fetch one source by id for a run. Archived sources are never returned: a schedule
    /// that outlived its archive must not ingest.
    pub async fn load_for_run(&self, id: Uuid) -> Result<Option<SourceRecord>, CpError> {
        let sql =
            format!("SELECT {SOURCE_COLUMNS} FROM sources WHERE id = $1 AND archived_at IS NULL");
        let row: Option<SourceRow> = sqlx::query_as(AssertSqlSafe(sql))
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(SourceRecord::from))
    }

    /// Insert a source. It starts paused; the caller unpauses once the Temporal schedule
    /// exists, so a crash in between leaves something visible and repairable rather than
    /// a schedule firing against a row that does not exist.
    pub async fn insert(&self, new: &NewSource) -> Result<SourceRecord, CpError> {
        let sql = format!(
            "INSERT INTO sources (id, uid, name, description, tenant_id, pipeline_uid, \
                                  location, cron, timezone, paused, index_name, fetch_auth, \
                                  schedule_id) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, true, $10, $11, $12) \
             RETURNING {SOURCE_COLUMNS}"
        );
        let inserted = sqlx::query_as::<_, SourceRow>(AssertSqlSafe(sql))
            .bind(new.id)
            .bind(&new.uid)
            .bind(&new.name)
            .bind(new.description.as_deref())
            .bind(new.tenant_id.as_deref())
            .bind(&new.pipeline_uid)
            .bind(SqlJson(&new.location))
            .bind(&new.cron)
            .bind(&new.timezone)
            .bind(new.index_name.as_deref())
            .bind(new.fetch_auth.as_deref())
            .bind(&new.schedule_id)
            .fetch_one(&self.pool)
            .await;
        match inserted {
            Ok(row) => Ok(SourceRecord::from(row)),
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23505") => {
                Err(self.duplicate_uid(new).await)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// The error for an insert whose uid is already taken in its scope. An archived
    /// holder is hidden from the default list, so the answer names it (409); archive is
    /// one-way and an archived source keeps its uid until it is deleted.
    async fn duplicate_uid(&self, new: &NewSource) -> CpError {
        /// The holder's pipeline and archive time.
        type Holder = (String, Option<DateTime<Utc>>);
        let holder: Option<Holder> = match sqlx::query_as(
            "SELECT pipeline_uid, archived_at FROM sources \
                 WHERE uid = $1 AND COALESCE(tenant_id, '') = COALESCE($2, '')",
        )
        .bind(&new.uid)
        .bind(new.tenant_id.as_deref())
        .fetch_optional(&self.pool)
        .await
        {
            Ok(h) => h,
            Err(e) => return e.into(),
        };
        match holder {
            Some((pipeline_uid, Some(archived_at))) => CpError::Conflict(format!(
                "a source named {:?} already exists for this tenant: it was archived on {} \
                 when its pipeline {pipeline_uid:?} was deleted, and archived sources keep \
                 their uid. Delete it (DELETE /sources/{}) to reuse the name, or pick another uid",
                new.uid,
                archived_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                new.uid
            )),
            _ => CpError::Validation(format!(
                "a source named {:?} already exists for this tenant",
                new.uid
            )),
        }
    }

    /// Apply a partial update to the row in exactly `tenant_id`'s scope. `None` when no
    /// such row exists.
    ///
    /// Writes never fall back to the global row the way [`SourceRepo::get`] does: a
    /// tenant must not be able to rename, repoint or delete a global source.
    pub async fn update(
        &self,
        uid: &str,
        tenant_id: Option<&str>,
        patch: &SourcePatch,
    ) -> Result<Option<SourceRecord>, CpError> {
        // `$10` distinguishes "clear the credential" from "leave it alone": COALESCE
        // alone cannot express the former, because both arrive as SQL NULL.
        let (set_auth, auth_value) = match &patch.fetch_auth {
            None => (false, None),
            Some(v) => (true, v.as_deref()),
        };
        // Same three-way split for the index override: `$13` says "write `$9`, even
        // when it is NULL".
        let (set_index, index_value) = match &patch.index_name {
            None => (false, None),
            Some(v) => (true, v.as_deref()),
        };
        // The incremental state says "this content was already ingested", which holds
        // only for the URL, credential, pipeline and index it was learned with. A real
        // change to one of them forgets it, so the next run fetches in full and feeds
        // the new destination. A field resent with its current value is not a change:
        // compare with the row, not with "present in the patch". In an UPDATE the
        // column names on the right-hand side are the old values.
        let reset = "(($5 IS NOT NULL AND $5 IS DISTINCT FROM pipeline_uid) \
                     OR ($6 IS NOT NULL AND $6 IS DISTINCT FROM location) \
                     OR ($8 IS NOT NULL AND $8 IS DISTINCT FROM timezone) \
                     OR ($13 AND $9 IS DISTINCT FROM index_name) \
                     OR ($10 AND $11 IS DISTINCT FROM fetch_auth))";
        let sql = format!(
            "UPDATE sources SET \
                last_etag = CASE WHEN {reset} THEN NULL ELSE last_etag END, \
                last_modified = CASE WHEN {reset} THEN NULL ELSE last_modified END, \
                last_hash = CASE WHEN {reset} THEN NULL ELSE last_hash END, \
                name = COALESCE($3, name), \
                description = COALESCE($4, description), \
                pipeline_uid = COALESCE($5, pipeline_uid), \
                location = COALESCE($6, location), \
                cron = COALESCE($7, cron), \
                timezone = COALESCE($8, timezone), \
                index_name = CASE WHEN $13 THEN $9 ELSE index_name END, \
                fetch_auth = CASE WHEN $10 THEN $11 ELSE fetch_auth END, \
                paused = COALESCE($12, paused), \
                updated_at = now() \
             WHERE uid = $1 AND COALESCE(tenant_id, '') = COALESCE($2, '') \
             RETURNING {SOURCE_COLUMNS}"
        );
        let row: Option<SourceRow> = sqlx::query_as(AssertSqlSafe(sql))
            .bind(uid)
            .bind(tenant_id)
            .bind(patch.name.as_deref())
            .bind(patch.description.as_deref())
            .bind(patch.pipeline_uid.as_deref())
            .bind(patch.location.as_ref().map(SqlJson))
            .bind(patch.cron.as_deref())
            .bind(patch.timezone.as_deref())
            .bind(index_value)
            .bind(set_auth)
            .bind(auth_value)
            .bind(patch.paused)
            .bind(set_index)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(SourceRecord::from))
    }

    /// Set the paused flag by id.
    pub async fn set_paused(&self, id: Uuid, paused: bool) -> Result<bool, CpError> {
        let done = sqlx::query("UPDATE sources SET paused = $2, updated_at = now() WHERE id = $1")
            .bind(id)
            .bind(paused)
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected() > 0)
    }

    /// Delete the source in exactly `tenant_id`'s scope. Its runs cascade.
    ///
    /// Exact scope matters: a looser `tenant_id IS NULL OR tenant_id = $2` would make a
    /// tenant's delete remove the global source of the same uid as well.
    pub async fn delete(&self, uid: &str, tenant_id: Option<&str>) -> Result<bool, CpError> {
        let done = sqlx::query(
            "DELETE FROM sources WHERE uid = $1 AND COALESCE(tenant_id, '') = COALESCE($2, '')",
        )
        .bind(uid)
        .bind(tenant_id)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() > 0)
    }

    /// Archive every source feeding `pipeline_uid`, returning their ids so the caller can
    /// delete the corresponding Temporal schedules.
    ///
    /// Archiving rather than deleting: the row holds credentials a tenant supplied by
    /// hand, and destroying them as a side effect of an unrelated pipeline delete is not
    /// recoverable.
    pub async fn archive_for_pipeline(
        &self,
        pipeline_uid: &str,
        tenant_id: Option<&str>,
    ) -> Result<Vec<Uuid>, CpError> {
        let rows: Vec<(Uuid,)> = sqlx::query_as(
            "UPDATE sources SET archived_at = now(), paused = true, updated_at = now() \
             WHERE pipeline_uid = $1 \
               AND COALESCE(tenant_id, '') = COALESCE($2, '') \
               AND archived_at IS NULL \
             RETURNING id",
        )
        .bind(pipeline_uid)
        .bind(tenant_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    /// Forget the incremental state (ETag, Last-Modified, hash) of the source in exactly
    /// `tenant_id`'s scope, so its next run fetches and ingests in full. `None` when no
    /// such row exists. A run already in flight still saves the state it learns.
    pub async fn reset_state(
        &self,
        uid: &str,
        tenant_id: Option<&str>,
    ) -> Result<Option<SourceRecord>, CpError> {
        let sql = format!(
            "UPDATE sources SET last_etag = NULL, last_modified = NULL, last_hash = NULL, \
                                updated_at = now() \
             WHERE uid = $1 AND COALESCE(tenant_id, '') = COALESCE($2, '') \
             RETURNING {SOURCE_COLUMNS}"
        );
        let row: Option<SourceRow> = sqlx::query_as(AssertSqlSafe(sql))
            .bind(uid)
            .bind(tenant_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(SourceRecord::from))
    }

    /// Persist the incremental state learned by a run.
    pub async fn save_state(&self, id: Uuid, state: &IncrementalState) -> Result<(), CpError> {
        sqlx::query(
            "UPDATE sources SET last_etag = $2, last_modified = $3, last_hash = $4, \
                                updated_at = now() \
             WHERE id = $1",
        )
        .bind(id)
        .bind(state.etag.as_deref())
        .bind(state.last_modified.as_deref())
        .bind(state.hash.as_deref())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Record one run, mirror its outcome onto the source's denormalized columns, and
    /// say whether it flipped the source between ok and failing ([`status_transition`]).
    /// Idempotent on `run_id`, status change included.
    pub async fn record_run(&self, run: &RunRecord) -> Result<RecordedRun, CpError> {
        let mut tx = self.pool.begin().await?;
        let row: RunRow = sqlx::query_as(
            "INSERT INTO source_runs (run_id, source_id, started_at, finished_at, outcome, \
                                      items, job_ids, error) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
             ON CONFLICT (run_id) DO UPDATE SET \
                finished_at = EXCLUDED.finished_at, outcome = EXCLUDED.outcome, \
                items = EXCLUDED.items, job_ids = EXCLUDED.job_ids, error = EXCLUDED.error \
             RETURNING run_id, source_id, started_at, finished_at, outcome, items, job_ids, error",
        )
        .bind(run.run_id)
        .bind(run.source_id)
        .bind(run.started_at)
        .bind(run.finished_at)
        .bind(run.outcome.as_str())
        .bind(run.items)
        .bind(&run.job_ids)
        .bind(run.error.as_deref().map(crate::db::without_nul))
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| match &e {
            // The source was deleted while this run was in flight.
            sqlx::Error::Database(db) if db.code().as_deref() == Some("23503") => {
                CpError::NotFound(format!("source {}", run.source_id))
            }
            _ => e.into(),
        })?;

        let source: Option<(String, Option<String>, String)> = sqlx::query_as(
            "UPDATE sources SET last_run_at = $2, last_status = $3, last_error = $4, \
                                updated_at = now() \
             WHERE id = $1 \
             RETURNING name, tenant_id, pipeline_uid",
        )
        .bind(run.source_id)
        .bind(run.started_at)
        .bind(run.outcome.as_str())
        .bind(run.error.as_deref().map(crate::db::without_nul))
        .fetch_optional(&mut *tx)
        .await?;

        // This run and the ones that started before it, newest first. The stored
        // started_at, not the request's: a re-recorded run keeps its first one.
        let outcomes: Vec<String> = sqlx::query_scalar(
            "SELECT outcome FROM source_runs \
             WHERE source_id = $1 AND (started_at, run_id) <= ($2, $3) \
             ORDER BY started_at DESC, run_id DESC \
             LIMIT $4",
        )
        .bind(run.source_id)
        .bind(row.started_at)
        .bind(row.run_id)
        .bind(FAILURE_STREAK_WINDOW)
        .fetch_all(&mut *tx)
        .await?;

        tx.commit().await?;
        let outcomes: Vec<RunOutcome> = outcomes.iter().filter_map(|o| o.parse().ok()).collect();
        let status_change = source.and_then(|(source_name, tenant_id, pipeline_uid)| {
            let status = status_transition(&outcomes)?;
            Some(SourceStatusChange {
                status,
                consecutive_failures: failure_streak(&outcomes),
                source_name,
                tenant_id,
                pipeline_uid,
            })
        });
        Ok(RecordedRun {
            run: RunRecord::try_from(row)?,
            status_change,
        })
    }

    /// Most recent runs of one source, newest first.
    pub async fn list_runs(&self, source_id: Uuid, limit: i64) -> Result<Vec<RunRecord>, CpError> {
        let rows: Vec<RunRow> = sqlx::query_as(
            "SELECT run_id, source_id, started_at, finished_at, outcome, items, job_ids, error \
             FROM source_runs WHERE source_id = $1 \
             ORDER BY started_at DESC, run_id DESC \
             LIMIT $2",
        )
        .bind(source_id)
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(RunRecord::try_from).collect()
    }
}

// ---------------------------------------------------------------------------
// `/internal/sources` handlers.
//
// Two families: the gateway addresses a source by uid within a tenant; the worker
// addresses it by id, because that is what a Temporal Schedule's frozen payload
// carries. The id routes live under their own prefix so a source *named* `by-id` can
// never collide with them.
// ---------------------------------------------------------------------------

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::{AppState, JsonBody, tenant_scope};

/// Query of `GET /internal/sources`.
#[derive(Debug, Default, Deserialize)]
pub struct SourceListQuery {
    /// Tenant scope; falls back to the `X-Meili-Project-Id` header.
    #[serde(default, alias = "project_id")]
    pub tenant_id: Option<String>,
    /// Include archived sources (their pipeline was deleted).
    #[serde(default)]
    pub include_archived: bool,
}

/// Query of the uid routes.
#[derive(Debug, Default, Deserialize)]
pub struct SourceScopeQuery {
    /// Tenant scope; falls back to the `X-Meili-Project-Id` header.
    #[serde(default, alias = "project_id")]
    pub tenant_id: Option<String>,
}

/// Query of `GET /internal/sources-by-id/{id}/runs`.
#[derive(Debug, Default, Deserialize)]
pub struct RunsQuery {
    /// Maximum runs returned, newest first. Clamped to 1..=500.
    #[serde(default)]
    pub limit: Option<i64>,
}

/// Body of `PUT /internal/sources-by-id/{id}/paused`.
#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
pub struct PausedBody {
    /// New paused flag.
    pub paused: bool,
}

fn repo(state: &AppState) -> SourceRepo {
    SourceRepo::new(state.pool.clone())
}

fn uid_not_found(uid: &str, tenant_id: Option<&str>) -> CpError {
    CpError::NotFound(format!(
        "source {uid:?} not found (tenant_id={tenant_id:?})"
    ))
}

fn id_not_found(id: Uuid) -> CpError {
    CpError::NotFound(format!("source {id} not found or archived"))
}

/// `GET /internal/sources?tenant_id=&include_archived=`.
pub async fn list_sources(
    State(state): State<AppState>,
    Query(q): Query<SourceListQuery>,
    headers: HeaderMap,
) -> Result<Json<Vec<SourceRecord>>, CpError> {
    let tenant_id = tenant_scope(q.tenant_id.as_deref(), &headers);
    Ok(Json(
        repo(&state)
            .list(tenant_id.as_deref(), q.include_archived)
            .await?,
    ))
}

/// `POST /internal/sources` body [`NewSource`] → 201 [`SourceRecord`], created paused.
pub async fn create_source(
    State(state): State<AppState>,
    JsonBody(new): JsonBody<NewSource>,
) -> Result<Response, CpError> {
    let stored = repo(&state).insert(&new).await?;
    tracing::info!(
        uid = %stored.definition.uid,
        tenant_id = ?stored.definition.tenant_id,
        "source created"
    );
    Ok((StatusCode::CREATED, Json(stored)).into_response())
}

/// `GET /internal/sources/{uid}?tenant_id=`.
pub async fn get_source(
    State(state): State<AppState>,
    Path(uid): Path<String>,
    Query(q): Query<SourceScopeQuery>,
    headers: HeaderMap,
) -> Result<Json<SourceRecord>, CpError> {
    let tenant_id = tenant_scope(q.tenant_id.as_deref(), &headers);
    repo(&state)
        .get(&uid, tenant_id.as_deref())
        .await?
        .map(Json)
        .ok_or_else(|| uid_not_found(&uid, tenant_id.as_deref()))
}

/// `PATCH /internal/sources/{uid}?tenant_id=` body [`SourcePatch`].
pub async fn patch_source(
    State(state): State<AppState>,
    Path(uid): Path<String>,
    Query(q): Query<SourceScopeQuery>,
    headers: HeaderMap,
    JsonBody(patch): JsonBody<SourcePatch>,
) -> Result<Json<SourceRecord>, CpError> {
    let tenant_id = tenant_scope(q.tenant_id.as_deref(), &headers);
    repo(&state)
        .update(&uid, tenant_id.as_deref(), &patch)
        .await?
        .map(Json)
        .ok_or_else(|| uid_not_found(&uid, tenant_id.as_deref()))
}

/// `POST /internal/sources/{uid}/reset-state?tenant_id=` → 200 [`SourceRecord`] with
/// no incremental state, or 404 when no source is in exactly that scope.
pub async fn reset_source_state(
    State(state): State<AppState>,
    Path(uid): Path<String>,
    Query(q): Query<SourceScopeQuery>,
    headers: HeaderMap,
) -> Result<Json<SourceRecord>, CpError> {
    let tenant_id = tenant_scope(q.tenant_id.as_deref(), &headers);
    let record = repo(&state)
        .reset_state(&uid, tenant_id.as_deref())
        .await?
        .ok_or_else(|| uid_not_found(&uid, tenant_id.as_deref()))?;
    tracing::info!(uid = %uid, tenant_id = ?tenant_id, "source incremental state reset");
    Ok(Json(record))
}

/// `DELETE /internal/sources/{uid}?tenant_id=` → 204; its runs cascade.
pub async fn delete_source(
    State(state): State<AppState>,
    Path(uid): Path<String>,
    Query(q): Query<SourceScopeQuery>,
    headers: HeaderMap,
) -> Result<StatusCode, CpError> {
    let tenant_id = tenant_scope(q.tenant_id.as_deref(), &headers);
    if repo(&state).delete(&uid, tenant_id.as_deref()).await? {
        tracing::info!(uid = %uid, tenant_id = ?tenant_id, "source deleted");
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(uid_not_found(&uid, tenant_id.as_deref()))
    }
}

/// `GET /internal/sources-by-id/{id}` — load for a run. Archived sources are 404.
pub async fn load_source_for_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<SourceRecord>, CpError> {
    repo(&state)
        .load_for_run(id)
        .await?
        .map(Json)
        .ok_or_else(|| id_not_found(id))
}

/// `PUT /internal/sources-by-id/{id}/state` body [`IncrementalState`] → 204.
pub async fn save_source_state(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    JsonBody(incremental): JsonBody<IncrementalState>,
) -> Result<StatusCode, CpError> {
    repo(&state).save_state(id, &incremental).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// `PUT /internal/sources-by-id/{id}/paused` body [`PausedBody`] → 204, or 404.
pub async fn set_source_paused(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    JsonBody(body): JsonBody<PausedBody>,
) -> Result<StatusCode, CpError> {
    if repo(&state).set_paused(id, body.paused).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(CpError::NotFound(format!("source {id} not found")))
    }
}

/// `GET /internal/sources-by-id/{id}/runs?limit=` → newest first.
pub async fn list_source_runs(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Query(q): Query<RunsQuery>,
) -> Result<Json<Vec<RunRecord>>, CpError> {
    Ok(Json(
        repo(&state).list_runs(id, q.limit.unwrap_or(50)).await?,
    ))
}

/// `POST /internal/source-runs` body [`RunRecord`] → 201 [`RecordedRun`]. Idempotent on
/// `run_id`, so a retried activity can record the same run twice safely, and is told
/// the same status change each time.
pub async fn record_source_run(
    State(state): State<AppState>,
    JsonBody(run): JsonBody<RunRecord>,
) -> Result<Response, CpError> {
    let stored = repo(&state).record_run(&run).await?;
    Ok((StatusCode::CREATED, Json(stored)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_patch_distinguishes_absent_null_and_bytes_for_the_credential_over_json() {
        // The gateway sends patches as JSON, so the three cases must survive the wire.
        let absent: SourcePatch = serde_json::from_str("{}").expect("absent");
        assert_eq!(absent.fetch_auth, None, "omitted: keep the credential");

        let null: SourcePatch = serde_json::from_str(r#"{"fetch_auth": null}"#).expect("null");
        assert_eq!(null.fetch_auth, Some(None), "null: clear the credential");

        let bytes: SourcePatch = serde_json::from_str(r#"{"fetch_auth": [1, 2]}"#).expect("bytes");
        assert_eq!(
            bytes.fetch_auth,
            Some(Some(vec![1, 2])),
            "bytes: replace it"
        );
    }

    #[test]
    fn a_source_changes_status_only_when_a_run_flips_it() {
        use RunOutcome::{Failed, Ingested, Unchanged};
        // Newest first: the run being recorded, then the ones before it.
        assert_eq!(status_transition(&[]), None);
        assert_eq!(
            status_transition(&[Failed]),
            Some(SourceHealth::Failing),
            "a source whose first run fails is failing"
        );
        assert_eq!(
            status_transition(&[Ingested]),
            None,
            "never failed: no news"
        );
        assert_eq!(status_transition(&[Unchanged]), None);
        assert_eq!(
            status_transition(&[Failed, Ingested, Failed]),
            Some(SourceHealth::Failing)
        );
        assert_eq!(
            status_transition(&[Failed, Unchanged]),
            Some(SourceHealth::Failing)
        );
        assert_eq!(
            status_transition(&[Failed, Failed]),
            None,
            "still failing: no news"
        );
        assert_eq!(
            status_transition(&[Ingested, Failed, Failed]),
            Some(SourceHealth::Ok)
        );
        assert_eq!(
            status_transition(&[Unchanged, Failed]),
            Some(SourceHealth::Ok),
            "an unchanged skip is a working fetch"
        );
        assert_eq!(status_transition(&[Ingested, Unchanged]), None);

        assert_eq!(failure_streak(&[Failed, Failed, Ingested, Failed]), 2);
        assert_eq!(failure_streak(&[Ingested, Failed]), 0);
        assert_eq!(failure_streak(&[]), 0);
    }

    #[test]
    fn a_recorded_run_answers_the_run_and_its_status_change_flat() {
        let run = RunRecord {
            run_id: Uuid::nil(),
            source_id: Uuid::nil(),
            started_at: chrono::DateTime::<Utc>::from_timestamp(0, 0).unwrap(),
            finished_at: None,
            outcome: RunOutcome::Failed,
            items: 0,
            job_ids: vec![],
            error: Some("boom".into()),
        };
        let quiet = serde_json::to_value(RecordedRun {
            run: run.clone(),
            status_change: None,
        })
        .unwrap();
        assert_eq!(quiet, serde_json::to_value(&run).unwrap(), "same as before");
        let changed = serde_json::to_value(RecordedRun {
            run,
            status_change: Some(SourceStatusChange {
                status: SourceHealth::Failing,
                consecutive_failures: 1,
                source_name: "tmdb".into(),
                tenant_id: None,
                pipeline_uid: "movies".into(),
            }),
        })
        .unwrap();
        assert_eq!(changed["outcome"], "failed");
        assert_eq!(
            changed["status_change"],
            serde_json::json!({
                "status": "failing",
                "consecutive_failures": 1,
                "source_name": "tmdb",
                "pipeline_uid": "movies",
            })
        );
    }

    #[test]
    fn a_clearing_patch_round_trips() {
        let clear = SourcePatch {
            fetch_auth: Some(None),
            ..Default::default()
        };
        let back: SourcePatch =
            serde_json::from_str(&serde_json::to_string(&clear).expect("serialize"))
                .expect("deserialize");
        assert_eq!(
            back.fetch_auth,
            Some(None),
            "a clear must not turn into a keep"
        );
    }
}
