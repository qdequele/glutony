//! `/sources`: fetch a location on a cron and run it through a pipeline (spec *API*).
//!
//! Every route answers 501 until `SOURCE_SECRET_KEY` is configured (a source's fetch
//! credential is sealed with it) and until Temporal schedules are wired.
//!
//! Create is not atomic across Postgres and Temporal, so it runs in an order whose
//! every failure is visible and repairable: validate everything, write the row paused,
//! create the schedule, then unpause. If the schedule cannot be created the row is
//! removed again, so no half-created source is left behind.

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use meili_ingest_source::{SecretKey, SourceRunInput, seal_json};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::auth::Scope;
use crate::connections::{require_tenant_connections, valid_uid};
use crate::context::lists_fetch_allowlist;
use crate::error::GatewayError;
use crate::handlers::Query;
use crate::schedules::SourceSchedule;
use crate::sources::{
    CreateSource, NewSource, RunRecord, SourcePatch, SourceRecord, SourceView, UpdateSource,
    require_pinned, same_fetch_origin, validate_location,
};
use crate::state::AppState;

fn parse_body<T: DeserializeOwned>(body: &Bytes) -> Result<T, GatewayError> {
    serde_json::from_slice(body)
        .map_err(|e| GatewayError::BadRequest(format!("invalid source body: {e}")))
}

fn check_uid(uid: &str) -> Result<(), GatewayError> {
    if valid_uid(uid) {
        Ok(())
    } else {
        Err(GatewayError::BadRequest(format!(
            "invalid source uid {uid:?}: must be 1-128 characters of [a-zA-Z0-9._-]"
        )))
    }
}

fn not_found(uid: &str) -> GatewayError {
    GatewayError::NotFound(format!("source {uid:?} not found"))
}

fn non_blank(s: Option<String>) -> Option<String> {
    s.map(|v| v.trim().to_owned()).filter(|v| !v.is_empty())
}

/// A source's cron must be the standard 5 fields (minute hour day-of-month month
/// day-of-week). Temporal also takes a leading seconds field and a trailing years field
/// (6 or 7 fields) and `@`-descriptors; those are refused so a source cannot fire every
/// second and so the API matches what the docs and the Lab console offer. This only
/// counts fields: whether each one is valid is still Temporal's call (Decision 10).
fn check_cron(cron: &str) -> Result<(), GatewayError> {
    let fields = cron.split_whitespace().count();
    if fields == 5 {
        return Ok(());
    }
    Err(GatewayError::Unprocessable(format!(
        "invalid cron {cron:?}: expected 5 fields (minute hour day-of-month month \
         day-of-week), got {fields}"
    )))
}

/// Seal a fetch credential.
fn seal(key: &SecretKey, auth: &meili_ingest_source::FetchAuth) -> Result<Vec<u8>, GatewayError> {
    seal_json(key, auth).map_err(|e| GatewayError::Internal(e.to_string()))
}

/// Load the source in exactly the caller's scope, for a write. Reads fall back to the
/// global row; writes never do, so a tenant cannot reach a global source.
async fn owned(
    state: &AppState,
    uid: &str,
    tenant_id: Option<&str>,
) -> Result<SourceRecord, GatewayError> {
    state
        .control_plane
        .get_source(uid, tenant_id)
        .await?
        .filter(|r| r.definition.tenant_id.as_deref() == tenant_id)
        .ok_or_else(|| not_found(uid))
}

/// The pipeline a source will run, checked to supply its own destination through
/// connections the source's tenant may use.
async fn schedulable_pipeline(
    state: &AppState,
    pipeline: &str,
    tenant_id: Option<&str>,
) -> Result<(), GatewayError> {
    let def = match state.control_plane.get_pipeline(pipeline, tenant_id).await {
        Ok(def) => def,
        Err(GatewayError::NotFound(_)) => {
            return Err(GatewayError::Unprocessable(format!(
                "pipeline {pipeline:?} does not exist"
            )));
        }
        Err(e) => return Err(e),
    };
    require_pinned(&def)?;
    require_tenant_connections(&state.control_plane, &def, tenant_id).await
}

fn schedule_of(r: &SourceRecord) -> SourceSchedule {
    let d = &r.definition;
    SourceSchedule {
        schedule_id: d.schedule_id.clone(),
        source_id: d.id,
        tenant_id: d.tenant_id.clone(),
        cron: d.cron.clone(),
        timezone: d.timezone.clone(),
        paused: d.paused,
    }
}

/// Query of `GET /sources`.
#[derive(Debug, Default, Deserialize)]
pub struct ListQuery {
    /// Include sources archived because their pipeline was deleted.
    #[serde(default)]
    pub include_archived: bool,
}

/// `GET /sources`.
pub async fn list_sources(
    State(state): State<AppState>,
    scope: Scope,
    Query(q): Query<ListQuery>,
) -> Result<Json<Vec<SourceView>>, GatewayError> {
    let key = state.connections.key()?;
    let tenant_id = scope.tenant_id.clone();
    let rows = state
        .control_plane
        .list_sources(tenant_id.as_deref(), q.include_archived)
        .await?;
    Ok(Json(
        rows.into_iter()
            .map(|r| SourceView::from_record(r, key, None))
            .collect(),
    ))
}

/// `POST /sources`.
pub async fn create_source(
    State(state): State<AppState>,
    scope: Scope,
    body: Bytes,
) -> Result<(StatusCode, Json<SourceView>), GatewayError> {
    let key = state.connections.key()?;
    let req: CreateSource = parse_body(&body)?;
    let uid = req.uid.trim().to_owned();
    check_uid(&uid)?;
    let tenant_id = scope.tenant_id.clone();

    check_cron(&req.cron)?;
    validate_location(
        &req.location,
        &req.timezone,
        &state.fetch_policy,
        lists_fetch_allowlist(&state.config, tenant_id.as_deref()),
    )
    .await?;
    schedulable_pipeline(&state, &req.pipeline, tenant_id.as_deref()).await?;
    let fetch_auth = req.auth.as_ref().map(|a| seal(key, a)).transpose()?;

    let id = Uuid::new_v4();
    let new = NewSource {
        id,
        uid: uid.clone(),
        name: non_blank(req.name).unwrap_or_else(|| uid.clone()),
        description: non_blank(req.description),
        tenant_id: tenant_id.clone(),
        pipeline_uid: req.pipeline,
        location: req.location,
        cron: req.cron,
        timezone: req.timezone,
        index_name: non_blank(req.index),
        fetch_auth,
        schedule_id: SourceRunInput::schedule_id(id),
    };

    // 1. The row, paused.
    let record = state.control_plane.create_source(&new).await?;

    // 2. The schedule, live. Temporal validates the cron here (Decision 10); if it or
    //    anything after fails, undo so no half-created source remains.
    let mut schedule = schedule_of(&record);
    schedule.paused = false;
    if let Err(e) = state.schedules.create(&schedule).await {
        undo_create(&state, &record, false).await;
        return Err(e);
    }

    // 3. Unpause the row so it mirrors the schedule.
    let patch = SourcePatch {
        paused: Some(false),
        ..Default::default()
    };
    let record = match state
        .control_plane
        .update_source(&uid, tenant_id.as_deref(), &patch)
        .await
    {
        Ok(Some(r)) => r,
        Ok(None) => {
            undo_create(&state, &record, true).await;
            return Err(GatewayError::Internal(format!(
                "source {uid:?} vanished while it was being created"
            )));
        }
        Err(e) => {
            undo_create(&state, &record, true).await;
            return Err(e);
        }
    };

    let next = state
        .schedules
        .describe(&record.definition.schedule_id)
        .await
        .ok()
        .flatten()
        .and_then(|i| i.next_run_at);
    tracing::info!(uid = %uid, tenant_id = ?tenant_id, "source created");
    Ok((
        StatusCode::CREATED,
        Json(SourceView::from_record(record, key, next)),
    ))
}

/// Best-effort rollback of a failed create. Failures are logged, not returned: the
/// caller is already reporting the error that caused the rollback.
async fn undo_create(state: &AppState, record: &SourceRecord, schedule_created: bool) {
    let d = &record.definition;
    if schedule_created && let Err(e) = state.schedules.delete(&d.schedule_id).await {
        tracing::error!(uid = %d.uid, schedule = %d.schedule_id, "rollback: could not delete schedule: {e}");
    }
    if let Err(e) = state
        .control_plane
        .delete_source(&d.uid, d.tenant_id.as_deref())
        .await
    {
        tracing::error!(uid = %d.uid, "rollback: could not delete source row: {e}");
    }
}

/// `GET /sources/{uid}` — includes the next run from Temporal.
pub async fn get_source(
    State(state): State<AppState>,
    scope: Scope,
    Path(uid): Path<String>,
) -> Result<Json<SourceView>, GatewayError> {
    let key = state.connections.key()?;
    check_uid(&uid)?;
    let tenant_id = scope.tenant_id.clone();
    let record = state
        .control_plane
        .get_source(&uid, tenant_id.as_deref())
        .await?
        .ok_or_else(|| not_found(&uid))?;
    // Temporal is the truth for whether it fires and when; the row only mirrors it.
    let info = state
        .schedules
        .describe(&record.definition.schedule_id)
        .await
        .unwrap_or_else(|e| {
            tracing::warn!(uid = %uid, "could not describe schedule: {e}");
            None
        });
    let mut view = SourceView::from_record(record, key, info.as_ref().and_then(|i| i.next_run_at));
    if let Some(i) = info {
        view.paused = i.paused;
    }
    Ok(Json(view))
}

/// `PATCH /sources/{uid}`. Omitting `auth` keeps the stored credential, unless the
/// location moves to another origin: that is a 422 until `auth` is re-sent or cleared.
pub async fn patch_source(
    State(state): State<AppState>,
    scope: Scope,
    Path(uid): Path<String>,
    body: Bytes,
) -> Result<Json<SourceView>, GatewayError> {
    let key = state.connections.key()?;
    check_uid(&uid)?;
    let req: UpdateSource = parse_body(&body)?;
    let tenant_id = scope.tenant_id.clone();
    if let Some(cron) = &req.cron {
        check_cron(cron)?;
    }
    let stored = owned(&state, &uid, tenant_id.as_deref()).await?;
    let d = &stored.definition;

    let timezone = req.timezone.clone().unwrap_or_else(|| d.timezone.clone());
    // A stored credential was given for the origin it was saved with: moving the source
    // elsewhere needs it re-sent (or cleared with `null`), never silently carried along.
    // Checked before any write, so a refusal leaves the schedule and the row unchanged.
    if req.auth.is_none()
        && stored.fetch_auth.is_some()
        && !same_fetch_origin(
            &d.location,
            &d.timezone,
            req.location.as_ref().unwrap_or(&d.location),
            &timezone,
        )
    {
        return Err(GatewayError::Unprocessable(format!(
            "source {uid:?}: its location moves to another host, so send `auth` again \
             (or `\"auth\": null` to drop it); the stored credential is only ever sent \
             to the host it was saved for"
        )));
    }
    if req.location.is_some() || req.timezone.is_some() {
        let location = req.location.as_ref().unwrap_or(&d.location);
        validate_location(
            location,
            &timezone,
            &state.fetch_policy,
            lists_fetch_allowlist(&state.config, tenant_id.as_deref()),
        )
        .await?;
    }
    if let Some(pipeline) = &req.pipeline {
        schedulable_pipeline(&state, pipeline, tenant_id.as_deref()).await?;
    }
    let fetch_auth = match &req.auth {
        None => None,
        Some(None) => Some(None),
        Some(Some(a)) => Some(Some(seal(key, a)?)),
    };

    // The schedule first: Temporal validates the cron, and a rejection leaves nothing
    // changed anywhere.
    let rescheduled = req.cron.is_some() || req.timezone.is_some();
    if rescheduled {
        let mut schedule = schedule_of(&stored);
        if let Some(c) = &req.cron {
            schedule.cron = c.clone();
        }
        schedule.timezone = timezone.clone();
        state.schedules.update(&schedule).await?;
    }

    let patch = SourcePatch {
        name: non_blank(req.name),
        description: req.description,
        pipeline_uid: req.pipeline,
        location: req.location,
        cron: req.cron,
        timezone: req.timezone,
        index_name: req.index.map(non_blank),
        fetch_auth,
        paused: None,
    };
    // The row second. If it cannot be written, put the schedule back on the row's cron
    // and timezone: Temporal alone decides when the source fires, so it must not keep
    // a spec the API does not show.
    let updated = state
        .control_plane
        .update_source(&uid, tenant_id.as_deref(), &patch)
        .await
        .and_then(|row| row.ok_or_else(|| not_found(&uid)));
    let record = match updated {
        Ok(record) => record,
        Err(e) => {
            if rescheduled {
                undo_reschedule(&state, &stored).await;
            }
            return Err(e);
        }
    };
    Ok(Json(SourceView::from_record(record, key, None)))
}

/// Best-effort rollback of a schedule change whose row update failed: back to what the
/// row says. Failures are logged, not returned: the caller is already reporting the
/// error that caused the rollback. A schedule that is gone (the source was deleted
/// meanwhile) has nothing to restore and is not recreated.
async fn undo_reschedule(state: &AppState, stored: &SourceRecord) {
    let d = &stored.definition;
    match state.schedules.update(&schedule_of(stored)).await {
        Ok(()) | Err(GatewayError::NotFound(_)) => {}
        Err(e) => {
            tracing::error!(uid = %d.uid, schedule = %d.schedule_id, "rollback: could not restore the schedule's cron: {e}");
        }
    }
}

async fn set_paused(
    state: &AppState,
    uid: &str,
    tenant_id: Option<&str>,
    paused: bool,
) -> Result<StatusCode, GatewayError> {
    state.connections.key()?;
    check_uid(uid)?;
    let stored = owned(state, uid, tenant_id).await?;
    let d = &stored.definition;
    state.schedules.set_paused(&d.schedule_id, paused).await?;
    if let Err(e) = state.control_plane.set_source_paused(d.id, paused).await {
        // Same as a failed update: the schedule goes back to what the row says. Best
        // effort; the error reported is the one that caused the rollback.
        match state.schedules.set_paused(&d.schedule_id, d.paused).await {
            Ok(()) | Err(GatewayError::NotFound(_)) => {}
            Err(undo) => {
                tracing::error!(uid = %d.uid, schedule = %d.schedule_id, "rollback: could not restore the schedule's paused state: {undo}");
            }
        }
        return Err(e);
    }
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /sources/{uid}/pause`.
pub async fn pause_source(
    State(state): State<AppState>,
    scope: Scope,
    Path(uid): Path<String>,
) -> Result<StatusCode, GatewayError> {
    set_paused(&state, &uid, scope.tenant(), true).await
}

/// `POST /sources/{uid}/unpause`.
pub async fn unpause_source(
    State(state): State<AppState>,
    scope: Scope,
    Path(uid): Path<String>,
) -> Result<StatusCode, GatewayError> {
    set_paused(&state, &uid, scope.tenant(), false).await
}

/// `POST /sources/{uid}/run` — run now, off-schedule. Skipped by Temporal if a run is
/// already in flight.
pub async fn run_source(
    State(state): State<AppState>,
    scope: Scope,
    Path(uid): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), GatewayError> {
    state.connections.key()?;
    check_uid(&uid)?;
    let tenant_id = scope.tenant_id.clone();
    let stored = owned(&state, &uid, tenant_id.as_deref()).await?;
    if stored.definition.archived_at.is_some() {
        return Err(GatewayError::Unprocessable(format!(
            "source {uid:?} is archived: its pipeline was deleted"
        )));
    }
    // A manual run starts billable work for the tenant: the same credit pre-check as
    // POST /ingest (spec v2 §8.1). Every run, scheduled or manual, is checked again at
    // its start by the worker, through the control plane.
    if let (Some(lab), Some(project)) = (&state.lab, tenant_id.as_deref()) {
        lab.check_credits(project).await?;
    }
    state
        .schedules
        .trigger(&stored.definition.schedule_id)
        .await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({ "status": "triggered" })),
    ))
}

/// `POST /sources/{uid}/reset-state` — forget the ETag, Last-Modified and content hash
/// the last successful run saved, so the next run (scheduled or `POST .../run`) fetches
/// in full and ingests even when upstream has not changed. Nothing is reset on its own
/// when the pipeline's steps are edited: this is the explicit way to re-ingest.
pub async fn reset_source_state(
    State(state): State<AppState>,
    scope: Scope,
    Path(uid): Path<String>,
) -> Result<StatusCode, GatewayError> {
    state.connections.key()?;
    check_uid(&uid)?;
    let tenant_id = scope.tenant_id.clone();
    owned(&state, &uid, tenant_id.as_deref()).await?;
    match state
        .control_plane
        .reset_source_state(&uid, tenant_id.as_deref())
        .await
    {
        Ok(()) => {}
        // Deleted between the two calls.
        Err(GatewayError::NotFound(_)) => return Err(not_found(&uid)),
        Err(e) => return Err(e),
    }
    tracing::info!(uid = %uid, tenant_id = ?tenant_id, "source incremental state reset");
    Ok(StatusCode::NO_CONTENT)
}

/// `DELETE /sources/{uid}` — the schedule first, so nothing fires against a row that
/// is about to disappear.
pub async fn delete_source(
    State(state): State<AppState>,
    scope: Scope,
    Path(uid): Path<String>,
) -> Result<StatusCode, GatewayError> {
    state.connections.key()?;
    check_uid(&uid)?;
    let tenant_id = scope.tenant_id.clone();
    let stored = owned(&state, &uid, tenant_id.as_deref()).await?;
    state
        .schedules
        .delete(&stored.definition.schedule_id)
        .await?;
    state
        .control_plane
        .delete_source(&uid, tenant_id.as_deref())
        .await?;
    tracing::info!(uid = %uid, tenant_id = ?tenant_id, "source deleted");
    Ok(StatusCode::NO_CONTENT)
}

/// Query of `GET /sources/{uid}/runs`.
#[derive(Debug, Default, Deserialize)]
pub struct RunsQuery {
    /// Maximum runs, newest first (default 20, at most 200).
    #[serde(default)]
    pub limit: Option<i64>,
}

/// `GET /sources/{uid}/runs`.
pub async fn list_runs(
    State(state): State<AppState>,
    scope: Scope,
    Path(uid): Path<String>,
    Query(q): Query<RunsQuery>,
) -> Result<Json<Vec<RunRecord>>, GatewayError> {
    state.connections.key()?;
    check_uid(&uid)?;
    let tenant_id = scope.tenant_id.clone();
    let record = state
        .control_plane
        .get_source(&uid, tenant_id.as_deref())
        .await?
        .ok_or_else(|| not_found(&uid))?;
    let limit = q.limit.unwrap_or(20).clamp(1, 200);
    Ok(Json(
        state
            .control_plane
            .list_source_runs(record.definition.id, limit)
            .await?,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use meili_ingest_blob::BlobStore;
    use meili_ingest_source::{HostPolicy, SecretKey};
    use tower::ServiceExt;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::connections::ConnectionConfig;
    use crate::error::GatewayError;
    use crate::schedules::{ScheduleClient, ScheduleInfo, SourceSchedule};
    use crate::state::{AppState, GatewayConfig};
    use crate::test_support::{
        FakeStarter, assert_matches_openapi, mount_connection, openapi_declares, sample_pipeline,
    };

    /// Records every call; `reject_create` makes `create` fail like a bad cron would.
    #[derive(Default)]
    struct FakeSchedules {
        calls: Mutex<Vec<String>>,
        created: Mutex<Vec<SourceSchedule>>,
        reject_create: bool,
    }

    impl FakeSchedules {
        fn calls(&self) -> Vec<String> {
            self.calls.lock().expect("lock").clone()
        }
        fn log(&self, c: String) {
            self.calls.lock().expect("lock").push(c);
        }
    }

    #[async_trait]
    impl ScheduleClient for FakeSchedules {
        async fn create(&self, s: &SourceSchedule) -> Result<(), GatewayError> {
            self.log(format!(
                "create {} {} paused={}",
                s.schedule_id, s.cron, s.paused
            ));
            if self.reject_create {
                return Err(GatewayError::Unprocessable("invalid cron string".into()));
            }
            self.created.lock().expect("lock").push(s.clone());
            Ok(())
        }
        async fn update(&self, s: &SourceSchedule) -> Result<(), GatewayError> {
            self.log(format!(
                "update {} {} {}",
                s.schedule_id, s.cron, s.timezone
            ));
            Ok(())
        }
        async fn delete(&self, id: &str) -> Result<(), GatewayError> {
            self.log(format!("delete {id}"));
            Ok(())
        }
        async fn set_paused(&self, id: &str, paused: bool) -> Result<(), GatewayError> {
            self.log(format!("paused {id} {paused}"));
            Ok(())
        }
        async fn trigger(&self, id: &str) -> Result<(), GatewayError> {
            self.log(format!("trigger {id}"));
            Ok(())
        }
        async fn describe(&self, _id: &str) -> Result<Option<ScheduleInfo>, GatewayError> {
            Ok(Some(ScheduleInfo {
                paused: false,
                next_run_at: None,
            }))
        }
    }

    fn key() -> Arc<SecretKey> {
        Arc::new(SecretKey::from_bytes([6; 32]))
    }

    fn app(cp: &MockServer, schedules: Arc<FakeSchedules>, with_key: bool) -> Router {
        let config = GatewayConfig {
            control_plane_url: cp.uri(),
            ..GatewayConfig::default()
        };
        let state = AppState::new(
            config,
            Arc::new(FakeStarter::default()),
            BlobStore::memory(),
            reqwest::Client::new(),
        )
        .with_connections(ConnectionConfig::new(with_key.then(key), HostPolicy::Any))
        .with_sources(
            schedules,
            HostPolicy::parse("files.example,other.example").expect("policy"),
        );
        crate::router(state)
    }

    async fn call(app: &Router, req: Request<Body>) -> (StatusCode, serde_json::Value) {
        let res = app.clone().oneshot(req).await.expect("response");
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    fn req(method: &str, uri: &str, body: serde_json::Value) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .expect("request")
    }

    fn create_body() -> serde_json::Value {
        serde_json::json!({
            "uid": "tmdb",
            "pipeline": "movies",
            "location": {
                "kind": "url",
                "url": "http://files.example/movie_ids_{{ date-1d:%m_%d_%Y }}.json.gz"
            },
            "cron": "30 0 * * *",
            "auth": { "kind": "bearer", "token": "s3cret" }
        })
    }

    fn record(paused: bool) -> serde_json::Value {
        serde_json::json!({
            "id": "11111111-1111-1111-1111-111111111111",
            "uid": "tmdb",
            "name": "tmdb",
            "pipeline_uid": "movies",
            "location": {
                "kind": "url",
                "url": "http://files.example/movie_ids_{{ date-1d:%m_%d_%Y }}.json.gz"
            },
            "cron": "30 0 * * *",
            "timezone": "UTC",
            "paused": paused,
            "schedule_id": "source-11111111-1111-1111-1111-111111111111",
        })
    }

    async fn mount_pipeline(cp: &MockServer, pinned: bool) {
        let mut p = sample_pipeline("movies", None);
        if pinned {
            p.steps[0].config = serde_json::json!({ "connection": "prod-movies" });
        }
        Mock::given(method("GET"))
            .and(path("/pipelines/movies"))
            .respond_with(ResponseTemplate::new(200).set_body_json(p))
            .mount(cp)
            .await;
    }

    async fn mount_source(cp: &MockServer) {
        Mock::given(method("GET"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record(false)))
            .mount(cp)
            .await;
    }

    #[tokio::test]
    async fn every_route_is_501_without_a_secret_key() {
        let cp = MockServer::start().await;
        let schedules = Arc::new(FakeSchedules::default());
        let app = app(&cp, schedules.clone(), false);
        let (status, _) = call(&app, req("POST", "/sources", create_body())).await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert!(schedules.calls().is_empty());
    }

    #[tokio::test]
    async fn create_writes_paused_then_schedules_then_unpauses() {
        let cp = MockServer::start().await;
        mount_pipeline(&cp, true).await;
        Mock::given(method("POST"))
            .and(path("/internal/sources"))
            .respond_with(ResponseTemplate::new(201).set_body_json(record(true)))
            .mount(&cp)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record(false)))
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let app = app(&cp, schedules.clone(), true);

        let (status, body) = call(&app, req("POST", "/sources", create_body())).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        assert!(
            !body.to_string().contains("s3cret"),
            "the token is never returned"
        );

        // The schedule is created live, with the source's cron.
        let created = schedules.created.lock().expect("lock").clone();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].cron, "30 0 * * *");
        assert!(!created[0].paused);

        // The control plane saw a sealed credential, and was then asked to unpause.
        let requests = cp.received_requests().await.expect("recorded");
        let post = requests
            .iter()
            .find(|r| r.method.as_str() == "POST")
            .expect("row written");
        assert!(!String::from_utf8_lossy(&post.body).contains("s3cret"));
        let patch = requests
            .iter()
            .find(|r| r.method.as_str() == "PATCH")
            .expect("row unpaused");
        let patch: serde_json::Value = serde_json::from_slice(&patch.body).expect("json");
        assert_eq!(patch, serde_json::json!({ "paused": false }));
    }

    #[tokio::test]
    async fn a_pipeline_without_a_connection_is_422_and_nothing_is_created() {
        let cp = MockServer::start().await;
        mount_pipeline(&cp, false).await;
        Mock::given(method("POST"))
            .and(path("/internal/sources"))
            .respond_with(ResponseTemplate::new(201))
            .expect(0)
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let (status, body) = call(
            &app(&cp, schedules.clone(), true),
            req("POST", "/sources", create_body()),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(
            body["error"].as_str().unwrap_or("").contains("connection"),
            "{body}"
        );
        assert!(schedules.calls().is_empty());
    }

    fn as_tenant(mut req: Request<Body>, tenant: &str) -> Request<Body> {
        req.headers_mut()
            .insert("x-meili-project-id", tenant.parse().expect("header"));
        req
    }

    #[tokio::test]
    async fn a_tenant_source_cannot_run_a_pipeline_pinned_to_a_global_connection() {
        let cp = MockServer::start().await;
        // A global pipeline pinned to a global connection: fine untagged, not for a
        // tenant.
        mount_pipeline(&cp, true).await;
        mount_connection(&cp, "prod-movies", None).await;
        Mock::given(method("POST"))
            .and(path("/internal/sources"))
            .respond_with(ResponseTemplate::new(201))
            .expect(0)
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let (status, body) = call(
            &app(&cp, schedules.clone(), true),
            as_tenant(req("POST", "/sources", create_body()), "acme"),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        let msg = body["error"].as_str().unwrap_or_default();
        assert!(
            msg.contains("prod-movies") && msg.contains("global"),
            "{body}"
        );
        assert!(schedules.calls().is_empty());
    }

    #[tokio::test]
    async fn a_tenant_source_cannot_be_repointed_at_a_global_connection() {
        let cp = MockServer::start().await;
        mount_pipeline(&cp, true).await;
        mount_connection(&cp, "prod-movies", None).await;
        let mut owned = record(false);
        owned["tenant_id"] = "acme".into();
        Mock::given(method("GET"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(owned))
            .mount(&cp)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&cp)
            .await;
        let (status, _) = call(
            &app(&cp, Arc::new(FakeSchedules::default()), true),
            as_tenant(
                req(
                    "PATCH",
                    "/sources/tmdb",
                    serde_json::json!({ "pipeline": "movies" }),
                ),
                "acme",
            ),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[tokio::test]
    async fn an_unknown_pipeline_is_422_and_nothing_is_created() {
        let cp = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/pipelines/movies"))
            .respond_with(
                ResponseTemplate::new(404)
                    .set_body_json(serde_json::json!({"error": "pipeline movies not found"})),
            )
            .mount(&cp)
            .await;
        Mock::given(method("POST"))
            .and(path("/internal/sources"))
            .respond_with(ResponseTemplate::new(201))
            .expect(0)
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let (status, body) = call(
            &app(&cp, schedules.clone(), true),
            req("POST", "/sources", create_body()),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(body["code"], "validation", "{body}");
        assert!(schedules.calls().is_empty());
        assert_matches_openapi("POST", "/sources", 422, &body);
        // An unknown pipeline was the only 404 the spec documented for this route.
        assert!(
            !openapi_declares("POST", "/sources", 404),
            "POST /sources never answers 404; docs/openapi.yaml must not declare one"
        );
    }

    /// The control plane answers 409 when an archived source holds the uid; the
    /// gateway passes it on with its message, and creates no schedule.
    #[tokio::test]
    async fn a_uid_held_by_an_archived_source_is_409() {
        let cp = MockServer::start().await;
        mount_pipeline(&cp, true).await;
        let message = "a source named \"tmdb\" already exists for this tenant: it was archived \
                       on 2026-11-02T09:00:00Z when its pipeline \"old\" was deleted, and \
                       archived sources keep their uid";
        Mock::given(method("POST"))
            .and(path("/internal/sources"))
            .respond_with(
                ResponseTemplate::new(409)
                    .set_body_json(serde_json::json!({"error": message, "code": "conflict"})),
            )
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let (status, body) = call(
            &app(&cp, schedules.clone(), true),
            req("POST", "/sources", create_body()),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "conflict", "{body}");
        assert_eq!(body["error"], message, "{body}");
        assert!(schedules.calls().is_empty());
        assert_matches_openapi("POST", "/sources", 409, &body);
    }

    #[tokio::test]
    async fn a_host_outside_the_fetch_policy_is_422() {
        let cp = MockServer::start().await;
        let mut body = create_body();
        body["location"]["url"] = serde_json::json!("http://169.254.169.254/latest/meta-data");
        let (status, _) = call(
            &app(&cp, Arc::new(FakeSchedules::default()), true),
            req("POST", "/sources", body),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }

    /// Behind a tenant edge (`ENVOY_TRUSTED_HEADER` set), a source save refused by the
    /// allowlist never names it, even without the edge secret (no tenant resolved).
    #[tokio::test]
    async fn a_tenant_edge_gateway_hides_the_fetch_allowlist_on_source_save() {
        let cp = MockServer::start().await;
        let config = GatewayConfig {
            control_plane_url: cp.uri(),
            envoy_trusted_header: Some("edge-secret".into()),
            ..GatewayConfig::default()
        };
        let state = AppState::new(
            config,
            Arc::new(FakeStarter::default()),
            BlobStore::memory(),
            reqwest::Client::new(),
        )
        .with_connections(ConnectionConfig::new(Some(key()), HostPolicy::Any))
        .with_sources(
            Arc::new(FakeSchedules::default()),
            HostPolicy::parse("files.example,other.example").expect("policy"),
        );
        let mut body = create_body();
        body["location"]["url"] = serde_json::json!("http://anything.test/x.json");
        let (status, body) = call(&crate::router(state), req("POST", "/sources", body)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        let error = body["error"].as_str().expect("error").to_owned();
        assert!(error.contains("not an allowed host"), "{error}");
        for internal in ["files.example", "other.example"] {
            assert!(!error.contains(internal), "{internal} leaked: {error}");
        }
    }

    #[tokio::test]
    async fn a_rejected_cron_rolls_the_row_back() {
        let cp = MockServer::start().await;
        mount_pipeline(&cp, true).await;
        Mock::given(method("POST"))
            .and(path("/internal/sources"))
            .respond_with(ResponseTemplate::new(201).set_body_json(record(true)))
            .mount(&cp)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules {
            reject_create: true,
            ..Default::default()
        });
        let (status, _) = call(
            &app(&cp, schedules.clone(), true),
            req("POST", "/sources", create_body()),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        // `expect(1)` on the DELETE is verified when `cp` drops: the row was removed.
        assert!(
            !schedules.calls().iter().any(|c| c.starts_with("delete")),
            "no schedule was created, so none is deleted"
        );
    }

    #[tokio::test]
    async fn changing_the_cron_updates_the_schedule_and_a_rename_does_not() {
        let cp = MockServer::start().await;
        mount_source(&cp).await;
        Mock::given(method("PATCH"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record(false)))
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let app = app(&cp, schedules.clone(), true);

        let (status, _) = call(
            &app,
            req(
                "PATCH",
                "/sources/tmdb",
                serde_json::json!({ "cron": "0 9 * * *" }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            schedules.calls(),
            vec!["update source-11111111-1111-1111-1111-111111111111 0 9 * * * UTC".to_string()]
        );

        let (status, _) = call(
            &app,
            req(
                "PATCH",
                "/sources/tmdb",
                serde_json::json!({ "name": "TMDB" }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(schedules.calls().len(), 1, "a rename touches no schedule");
    }

    const SCHEDULE: &str = "source-11111111-1111-1111-1111-111111111111";

    #[tokio::test]
    async fn a_failed_row_update_puts_the_schedule_back_on_the_stored_cron() {
        // The schedule is updated first; when the row then cannot be written, Temporal
        // must not keep firing on a cron the API does not show.
        for (cp_status, expected) in [(500, StatusCode::BAD_GATEWAY), (404, StatusCode::NOT_FOUND)]
        {
            let cp = MockServer::start().await;
            mount_source(&cp).await;
            Mock::given(method("PATCH"))
                .and(path("/internal/sources/tmdb"))
                .respond_with(
                    ResponseTemplate::new(cp_status)
                        .set_body_json(serde_json::json!({ "error": "nope" })),
                )
                .mount(&cp)
                .await;
            let schedules = Arc::new(FakeSchedules::default());
            let (status, body) = call(
                &app(&cp, schedules.clone(), true),
                req(
                    "PATCH",
                    "/sources/tmdb",
                    serde_json::json!({ "cron": "0 9 * * *", "timezone": "Europe/Paris" }),
                ),
            )
            .await;
            assert_eq!(status, expected, "{body}");
            assert_eq!(
                schedules.calls(),
                vec![
                    format!("update {SCHEDULE} 0 9 * * * Europe/Paris"),
                    format!("update {SCHEDULE} 30 0 * * * UTC"),
                ],
                "control plane answered {cp_status}"
            );
        }
    }

    /// `tmdb` as stored with a sealed bearer token, on `files.example`.
    async fn mount_source_with_auth(cp: &MockServer) {
        let mut stored = record(false);
        let sealed = meili_ingest_source::seal_json(
            &key(),
            &meili_ingest_source::FetchAuth::Bearer {
                token: "s3cret".into(),
            },
        )
        .expect("seal");
        stored["fetch_auth"] = serde_json::json!(sealed);
        Mock::given(method("GET"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(stored))
            .mount(cp)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record(false)))
            .mount(cp)
            .await;
    }

    async fn sent_patches(cp: &MockServer) -> Vec<serde_json::Value> {
        cp.received_requests()
            .await
            .expect("recorded")
            .iter()
            .filter(|r| r.method.as_str() == "PATCH")
            .map(|r| serde_json::from_slice(&r.body).expect("json"))
            .collect()
    }

    fn url_location(url: &str) -> serde_json::Value {
        serde_json::json!({ "location": { "kind": "url", "url": url } })
    }

    #[tokio::test]
    async fn moving_a_source_to_another_host_without_its_auth_is_422() {
        for url in [
            "http://other.example/movie_ids.json.gz",
            "https://files.example/movie_ids.json.gz",
            "http://files.example:8080/movie_ids.json.gz",
            "http://{{ date:%Y }}.files.example/movie_ids.json.gz",
        ] {
            let cp = MockServer::start().await;
            mount_source_with_auth(&cp).await;
            let schedules = Arc::new(FakeSchedules::default());
            let mut body = url_location(url);
            body["cron"] = serde_json::json!("0 9 * * *");
            let (status, err) = call(
                &app(&cp, schedules.clone(), true),
                req("PATCH", "/sources/tmdb", body),
            )
            .await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{url}: {err}");
            assert_eq!(err["code"], "validation");
            assert!(
                err["error"].as_str().unwrap_or("").contains("auth"),
                "{err}"
            );
            assert!(sent_patches(&cp).await.is_empty(), "{url}: nothing stored");
            assert!(schedules.calls().is_empty(), "{url}: schedule untouched");
        }
    }

    #[tokio::test]
    async fn moving_a_source_with_new_or_cleared_auth_or_on_its_host_is_accepted() {
        let cp = MockServer::start().await;
        mount_source_with_auth(&cp).await;
        let app = app(&cp, Arc::new(FakeSchedules::default()), true);

        let mut cleared = url_location("http://other.example/x.json");
        cleared["auth"] = serde_json::Value::Null;
        let mut replaced = url_location("http://other.example/x.json");
        replaced["auth"] = serde_json::json!({ "kind": "bearer", "token": "n3w" });
        let same_host = url_location("http://FILES.example:80/other_{{ date:%Y }}.json");
        let timezone_only = serde_json::json!({ "timezone": "Europe/Paris" });
        for body in [cleared, replaced, same_host, timezone_only] {
            let (status, err) = call(&app, req("PATCH", "/sources/tmdb", body.clone())).await;
            assert_eq!(status, StatusCode::OK, "{body}: {err}");
        }
        let sent = sent_patches(&cp).await;
        assert_eq!(sent.len(), 4);
        assert_eq!(sent[0]["fetch_auth"], serde_json::Value::Null, "cleared");
        assert!(sent[1]["fetch_auth"].is_array(), "a new sealed credential");
        assert!(sent[2].get("fetch_auth").is_none(), "same host keeps it");
        assert!(sent[3].get("fetch_auth").is_none(), "same host keeps it");
    }

    #[tokio::test]
    async fn moving_a_source_without_stored_auth_needs_no_auth() {
        let cp = MockServer::start().await;
        mount_source(&cp).await; // no fetch_auth
        Mock::given(method("PATCH"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record(false)))
            .mount(&cp)
            .await;
        let (status, err) = call(
            &app(&cp, Arc::new(FakeSchedules::default()), true),
            req(
                "PATCH",
                "/sources/tmdb",
                url_location("http://other.example/x.json"),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{err}");
    }

    #[tokio::test]
    async fn a_failed_row_update_leaves_an_untouched_schedule_alone() {
        let cp = MockServer::start().await;
        mount_source(&cp).await;
        Mock::given(method("PATCH"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let (status, _) = call(
            &app(&cp, schedules.clone(), true),
            req(
                "PATCH",
                "/sources/tmdb",
                serde_json::json!({ "name": "TMDB" }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(schedules.calls().is_empty(), "{:?}", schedules.calls());
    }

    #[tokio::test]
    async fn a_failed_pause_write_puts_the_schedule_back() {
        let cp = MockServer::start().await;
        mount_source(&cp).await; // stored unpaused
        Mock::given(method("PUT"))
            .and(path(
                "/internal/sources-by-id/11111111-1111-1111-1111-111111111111/paused",
            ))
            .respond_with(ResponseTemplate::new(500))
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let (status, _) = call(
            &app(&cp, schedules.clone(), true),
            req("POST", "/sources/tmdb/pause", serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(
            schedules.calls(),
            vec![
                format!("paused {SCHEDULE} true"),
                format!("paused {SCHEDULE} false"),
            ]
        );
    }

    #[tokio::test]
    async fn an_empty_or_null_index_clears_the_override() {
        let cp = MockServer::start().await;
        mount_source(&cp).await;
        Mock::given(method("PATCH"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record(false)))
            .mount(&cp)
            .await;
        let app = app(&cp, Arc::new(FakeSchedules::default()), true);

        for body in [
            serde_json::json!({ "index": "" }),
            serde_json::json!({ "index": "   " }),
            serde_json::json!({ "index": null }),
            serde_json::json!({ "index": " movies " }),
            serde_json::json!({ "name": "TMDB" }),
        ] {
            let (status, _) = call(&app, req("PATCH", "/sources/tmdb", body.clone())).await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }
        let sent: Vec<serde_json::Value> = cp
            .received_requests()
            .await
            .expect("recorded")
            .iter()
            .filter(|r| r.method.as_str() == "PATCH")
            .map(|r| serde_json::from_slice(&r.body).expect("json"))
            .collect();
        assert_eq!(
            sent,
            vec![
                serde_json::json!({ "index_name": null }),
                serde_json::json!({ "index_name": null }),
                serde_json::json!({ "index_name": null }),
                serde_json::json!({ "index_name": "movies" }),
                serde_json::json!({ "name": "TMDB" }),
            ],
            "blank and null clear the override; absent keeps it"
        );
    }

    #[tokio::test]
    async fn a_cron_without_exactly_five_fields_is_422() {
        let cp = MockServer::start().await;
        mount_pipeline(&cp, true).await;
        mount_source(&cp).await;
        Mock::given(method("POST"))
            .and(path("/internal/sources"))
            .respond_with(ResponseTemplate::new(201).set_body_json(record(true)))
            .expect(0)
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let app = app(&cp, schedules.clone(), true);

        for cron in ["* * * * * *", "0 0 9 * * * 2026", "0 9 * *", "@daily", ""] {
            let mut body = create_body();
            body["cron"] = serde_json::json!(cron);
            let (status, err) = call(&app, req("POST", "/sources", body)).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "create {cron:?}");
            assert!(
                err["error"].as_str().unwrap_or("").contains("5 fields"),
                "{err}"
            );
            let (status, _) = call(
                &app,
                req(
                    "PATCH",
                    "/sources/tmdb",
                    serde_json::json!({ "cron": cron }),
                ),
            )
            .await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "patch {cron:?}");
        }
        assert!(schedules.calls().is_empty(), "{:?}", schedules.calls());
    }

    #[tokio::test]
    async fn run_triggers_and_delete_removes_the_schedule_first() {
        let cp = MockServer::start().await;
        mount_source(&cp).await;
        Mock::given(method("DELETE"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let app = app(&cp, schedules.clone(), true);

        let (status, body) = call(
            &app,
            req("POST", "/sources/tmdb/run", serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        let (status, _) = call(
            &app,
            Request::builder()
                .method("DELETE")
                .uri("/sources/tmdb")
                .body(Body::empty())
                .expect("request"),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(
            schedules.calls(),
            vec![
                "trigger source-11111111-1111-1111-1111-111111111111".to_string(),
                "delete source-11111111-1111-1111-1111-111111111111".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn a_manual_run_for_a_lab_project_without_credits_is_402_and_nothing_runs() {
        // A manual run starts billable work for the tenant, so it gets the same credit
        // pre-check as POST /ingest (spec v2 §8.1).
        const PROJECT: &str = "0192f3c1-7c2e-7b1a-9f00-3c9d2e4a5b61";
        const INSTANCE: &str = "7b4a2c1e-5d6f-4a8b-9c0d-1e2f3a4b5c6d";
        let cp = MockServer::start().await;
        let mut owned = record(false);
        owned["tenant_id"] = serde_json::json!(PROJECT);
        Mock::given(method("GET"))
            .and(path("/internal/sources/tmdb"))
            .respond_with(ResponseTemplate::new(200).set_body_json(owned))
            .mount(&cp)
            .await;
        let lab = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/internal/projects/{PROJECT}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "active": true, "project_id": PROJECT, "tier": "free",
                "balance_micro_usd": 0, "can_spend": false, "cache_ttl": 30
            })))
            .expect(1)
            .mount(&lab)
            .await;
        let client = Arc::new(crate::lab::LabClient::new(
            meili_ingest_lab::LabCredentials::new(&lab.uri(), INSTANCE, "s").expect("creds"),
            reqwest::Client::new(),
        ));
        client.set_identity(meili_ingest_lab::InstanceInfo {
            instance_id: INSTANCE.into(),
            kind: meili_ingest_lab::InstanceKind::Hosted,
            product: "glutony".into(),
            region: None,
            lab_url: None,
        });
        let schedules = Arc::new(FakeSchedules::default());
        let config = GatewayConfig {
            control_plane_url: cp.uri(),
            ..GatewayConfig::default()
        };
        let state = AppState::new(
            config,
            Arc::new(FakeStarter::default()),
            BlobStore::memory(),
            reqwest::Client::new(),
        )
        .with_connections(ConnectionConfig::new(Some(key()), HostPolicy::Any))
        .with_sources(schedules.clone(), HostPolicy::Any)
        .with_lab(client);
        let app = crate::router(state);

        let req = Request::builder()
            .method("POST")
            .uri("/sources/tmdb/run")
            .header("x-meili-tenant-id", PROJECT)
            .body(Body::empty())
            .expect("request");
        let (status, body) = call(&app, req).await;
        assert_eq!(status, StatusCode::PAYMENT_REQUIRED, "{body}");
        assert_eq!(body["code"], "insufficient_credits");
        assert!(schedules.calls().is_empty(), "nothing was triggered");
    }

    /// `POST /sources/{uid}/reset-state` asks the control plane to forget the source's
    /// incremental state in the caller's own scope; the schedule is left alone.
    #[tokio::test]
    async fn reset_state_clears_the_incremental_state_of_an_owned_source() {
        let cp = MockServer::start().await;
        mount_source(&cp).await;
        Mock::given(method("POST"))
            .and(path("/internal/sources/tmdb/reset-state"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record(false)))
            .expect(1)
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let (status, body) = call(
            &app(&cp, schedules.clone(), true),
            Request::builder()
                .method("POST")
                .uri("/sources/tmdb/reset-state")
                .body(Body::empty())
                .expect("request"),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert!(schedules.calls().is_empty(), "{:?}", schedules.calls());
        assert!(openapi_declares("POST", "/sources/{uid}/reset-state", 204));

        // A tenant cannot reset a global source: 404 and nothing is asked.
        let other = MockServer::start().await;
        mount_source(&other).await;
        Mock::given(method("POST"))
            .and(path("/internal/sources/tmdb/reset-state"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record(false)))
            .expect(0)
            .mount(&other)
            .await;
        let req = Request::builder()
            .method("POST")
            .uri("/sources/tmdb/reset-state")
            .header("x-meili-project-id", "tenant-1")
            .body(Body::empty())
            .expect("request");
        let (status, body) = call(&app(&other, schedules, true), req).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_matches_openapi("POST", "/sources/{uid}/reset-state", 404, &body);
    }

    #[tokio::test]
    async fn a_tenant_cannot_trigger_a_global_source() {
        let cp = MockServer::start().await;
        mount_source(&cp).await; // the record has no tenant_id: it is global
        let schedules = Arc::new(FakeSchedules::default());
        let req = Request::builder()
            .method("POST")
            .uri("/sources/tmdb/run")
            .header("x-meili-project-id", "tenant-1")
            .body(Body::empty())
            .expect("request");
        let (status, _) = call(&app(&cp, schedules.clone(), true), req).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(schedules.calls().is_empty());
    }

    #[tokio::test]
    async fn deleting_a_pipeline_deletes_the_schedules_of_the_sources_it_archived() {
        let cp = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/pipelines/movies"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "archived_sources": ["22222222-2222-2222-2222-222222222222"]
            })))
            .mount(&cp)
            .await;
        let schedules = Arc::new(FakeSchedules::default());
        let (status, _) = call(
            &app(&cp, schedules.clone(), true),
            Request::builder()
                .method("DELETE")
                .uri("/pipelines/movies")
                .body(Body::empty())
                .expect("request"),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NO_CONTENT,
            "the public contract is unchanged"
        );
        assert_eq!(
            schedules.calls(),
            vec!["delete source-22222222-2222-2222-2222-222222222222".to_string()]
        );
    }
}
