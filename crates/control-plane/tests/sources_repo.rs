//! `SourceRepo` against a live Postgres.
//!
//! Skips cleanly when `DATABASE_URL` is unset so the suite stays green without a server.

use meili_ingest_control_plane::sources::{NewSource, RunRecord, SourceHealth, SourceRepo};
use meili_ingest_source::model::{IncrementalState, Location, RunOutcome};
use sqlx::PgPool;
use uuid::Uuid;

/// Tests in one file run concurrently against the same database, so each takes its own
/// uid namespace and cleans only that. A shared `LIKE 'test-repo-%'` wipe would delete
/// rows out from under a neighbouring test.
async fn repo(prefix: &str) -> Option<SourceRepo> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let pool = PgPool::connect(&url).await.ok()?;
    sqlx::migrate!("../../migrations")
        .run(&pool)
        .await
        .expect("migrations apply");
    // The trailing dash matters: a bare `tr-a%` also matches `tr-arch-p1`, so one test
    // would wipe another's rows. Every uid in this file is `<prefix>-<suffix>`.
    sqlx::query("DELETE FROM sources WHERE uid LIKE $1")
        .bind(format!("{prefix}-%"))
        .execute(&pool)
        .await
        .expect("clean");
    Some(SourceRepo::new(pool))
}

fn new_source(uid: &str, tenant_id: Option<&str>, pipeline_uid: &str) -> NewSource {
    NewSource {
        id: Uuid::new_v4(),
        uid: uid.to_string(),
        name: format!("source {uid}"),
        description: None,
        tenant_id: tenant_id.map(str::to_owned),
        pipeline_uid: pipeline_uid.to_string(),
        location: Location::Url {
            url: "https://example.test/feed.json".into(),
            method: None,
            headers: Default::default(),
        },
        cron: "30 0 * * *".into(),
        timezone: "UTC".into(),
        index_name: None,
        fetch_auth: Some(vec![1, 2, 3]),
        schedule_id: format!("source-{uid}"),
    }
}

#[tokio::test]
async fn insert_then_get_roundtrips() {
    let Some(repo) = repo("tr-a").await else {
        eprintln!("DATABASE_URL unset; skipping");
        return;
    };
    let new = new_source("tr-a-1", None, "builtin.json");
    let id = new.id;
    let stored = repo.insert(&new).await.expect("insert");
    assert_eq!(stored.definition.uid, "tr-a-1");
    assert_eq!(stored.definition.id, id);
    assert!(
        stored.definition.paused,
        "a source is created paused, then unpaused once its schedule exists"
    );

    let got = repo
        .get("tr-a-1", None)
        .await
        .expect("get")
        .expect("exists");
    assert_eq!(got.fetch_auth.as_deref(), Some(&[1u8, 2, 3][..]));
    assert!(got.state.etag.is_none(), "a fresh source has no state");
}

#[tokio::test]
async fn the_same_uid_may_exist_globally_and_per_tenant() {
    let Some(repo) = repo("tr-dup").await else {
        return;
    };
    repo.insert(&new_source("tr-dup-1", None, "builtin.json"))
        .await
        .expect("global insert");
    repo.insert(&new_source("tr-dup-1", Some("proj-1"), "builtin.json"))
        .await
        .expect("tenant insert");

    let global = repo
        .get("tr-dup-1", None)
        .await
        .expect("get")
        .expect("exists");
    let tenant = repo
        .get("tr-dup-1", Some("proj-1"))
        .await
        .expect("get")
        .expect("exists");
    assert_ne!(global.definition.id, tenant.definition.id);
    assert_eq!(tenant.definition.tenant_id.as_deref(), Some("proj-1"));
}

#[tokio::test]
async fn list_scopes_to_the_tenant_and_hides_archived() {
    let Some(repo) = repo("tr-list").await else {
        return;
    };
    repo.insert(&new_source("tr-list-global", None, "builtin.json"))
        .await
        .expect("insert");
    repo.insert(&new_source(
        "tr-list-tenant",
        Some("proj-2"),
        "builtin.json",
    ))
    .await
    .expect("insert");
    repo.insert(&new_source("tr-list-other", Some("proj-3"), "builtin.json"))
        .await
        .expect("insert");

    let listed = repo.list(Some("proj-2"), false).await.expect("list");
    let uids: Vec<&str> = listed.iter().map(|s| s.definition.uid.as_str()).collect();
    assert!(uids.contains(&"tr-list-tenant"), "tenant's own source");
    assert!(
        uids.contains(&"tr-list-global"),
        "global sources are visible"
    );
    assert!(
        !uids.contains(&"tr-list-other"),
        "another tenant's source must not leak"
    );
}

#[tokio::test]
async fn archive_for_pipeline_stamps_and_hides() {
    let Some(repo) = repo("tr-arch").await else {
        return;
    };
    repo.insert(&new_source("tr-arch-p1", Some("proj-4"), "doomed.pipeline"))
        .await
        .expect("insert");
    repo.insert(&new_source("tr-arch-p2", Some("proj-4"), "doomed.pipeline"))
        .await
        .expect("insert");
    repo.insert(&new_source("tr-arch-p3", Some("proj-4"), "safe.pipeline"))
        .await
        .expect("insert");

    let archived = repo
        .archive_for_pipeline("doomed.pipeline", Some("proj-4"))
        .await
        .expect("archive");
    assert_eq!(archived.len(), 2, "both dependents archived");

    let visible: Vec<String> = repo
        .list(Some("proj-4"), false)
        .await
        .expect("list")
        .into_iter()
        .map(|s| s.definition.uid)
        .collect();
    assert!(!visible.contains(&"tr-arch-p1".to_string()));
    assert!(visible.contains(&"tr-arch-p3".to_string()), "unaffected");

    let with_archived: Vec<String> = repo
        .list(Some("proj-4"), true)
        .await
        .expect("list")
        .into_iter()
        .map(|s| s.definition.uid)
        .collect();
    assert!(with_archived.contains(&"tr-arch-p1".to_string()));

    // The credentials survive with the row (archive is one-way: it never runs again).
    let kept = repo
        .get("tr-arch-p1", Some("proj-4"))
        .await
        .expect("get")
        .expect("exists");
    assert_eq!(
        kept.fetch_auth.as_deref(),
        Some(&[1u8, 2, 3][..]),
        "the sealed credential is retained"
    );
    assert!(kept.definition.archived_at.is_some());
}

/// An archived source keeps its uid: creating another one with that uid is a 409 that
/// names the archived holder, since the default list hides it. A live duplicate is
/// still the plain 422.
#[tokio::test]
async fn an_archived_source_keeps_its_uid_and_says_so() {
    use meili_ingest_control_plane::CpError;

    let Some(repo) = repo("tr-held").await else {
        return;
    };
    repo.insert(&new_source("tr-held-1", Some("proj-9"), "doomed.pipeline"))
        .await
        .expect("insert");
    repo.insert(&new_source("tr-held-2", Some("proj-9"), "safe.pipeline"))
        .await
        .expect("insert");
    repo.archive_for_pipeline("doomed.pipeline", Some("proj-9"))
        .await
        .expect("archive");

    let err = repo
        .insert(&new_source("tr-held-1", Some("proj-9"), "safe.pipeline"))
        .await
        .expect_err("the uid is held");
    assert!(matches!(err, CpError::Conflict(_)), "{err:?}");
    assert_eq!(err.status(), axum::http::StatusCode::CONFLICT);
    let msg = err.to_string();
    for needle in [
        "\"tr-held-1\"",
        "archived",
        "\"doomed.pipeline\"",
        "keep their uid",
    ] {
        assert!(msg.contains(needle), "{needle} missing from {msg}");
    }

    let err = repo
        .insert(&new_source("tr-held-2", Some("proj-9"), "safe.pipeline"))
        .await
        .expect_err("live duplicate");
    assert!(matches!(err, CpError::Validation(_)), "{err:?}");
    // Another tenant, or the global scope, may still use the uid.
    repo.insert(&new_source("tr-held-1", Some("proj-10"), "safe.pipeline"))
        .await
        .expect("other tenant");
    repo.insert(&new_source("tr-held-1", None, "safe.pipeline"))
        .await
        .expect("global");
}

#[tokio::test]
async fn save_state_advances_the_incremental_state() {
    let Some(repo) = repo("tr-state").await else {
        return;
    };
    let new = new_source("tr-state-1", None, "builtin.json");
    let id = new.id;
    repo.insert(&new).await.expect("insert");

    repo.save_state(
        id,
        &IncrementalState {
            etag: Some("\"v9\"".into()),
            last_modified: None,
            hash: Some("abc123".into()),
        },
    )
    .await
    .expect("save state");

    let got = repo
        .get("tr-state-1", None)
        .await
        .expect("get")
        .expect("exists");
    assert_eq!(got.state.etag.as_deref(), Some("\"v9\""));
    assert_eq!(got.state.hash.as_deref(), Some("abc123"));
}

#[tokio::test]
async fn an_edit_to_what_is_fetched_or_where_it_goes_forgets_the_incremental_state() {
    use meili_ingest_control_plane::sources::SourcePatch;
    let Some(repo) = repo("tr-reset").await else {
        return;
    };
    let new = new_source("tr-reset-1", Some("proj-9"), "builtin.json");
    let id = new.id;
    repo.insert(&new).await.expect("insert");
    let learned = IncrementalState {
        etag: Some("\"v1\"".into()),
        last_modified: Some("Wed, 21 Oct 2026 07:28:00 GMT".into()),
        hash: Some("abc123".into()),
    };
    let state_after = |patch: serde_json::Value| {
        let repo = repo.clone();
        let learned = learned.clone();
        async move {
            repo.save_state(id, &learned).await.expect("save state");
            let patch: SourcePatch = serde_json::from_value(patch).expect("patch");
            repo.update("tr-reset-1", Some("proj-9"), &patch)
                .await
                .expect("update")
                .expect("row");
            repo.load_for_run(id)
                .await
                .expect("load")
                .expect("exists")
                .state
        }
    };

    // The content was skipped as "unchanged" for the old index, pipeline or URL: the
    // new one has never received it.
    for changed in [
        serde_json::json!({ "index_name": "films" }),
        serde_json::json!({ "pipeline_uid": "other.pipeline" }),
        serde_json::json!({ "location": {
            "kind": "url", "url": "https://example.test/other.json"
        } }),
        serde_json::json!({ "timezone": "Europe/Paris" }),
        serde_json::json!({ "fetch_auth": [4, 5, 6] }),
    ] {
        assert_eq!(
            state_after(changed.clone()).await,
            IncrementalState::default(),
            "{changed}"
        );
    }

    // Edits that change neither, and fields resent with the value they already have,
    // keep what was learned.
    let current = repo
        .load_for_run(id)
        .await
        .expect("load")
        .expect("exists")
        .definition;
    for unchanged in [
        serde_json::json!({ "paused": true }),
        serde_json::json!({ "name": "renamed", "cron": "0 * * * *" }),
        serde_json::json!({
            "index_name": current.index_name,
            "pipeline_uid": current.pipeline_uid,
            "location": current.location,
            "timezone": current.timezone,
        }),
    ] {
        assert_eq!(state_after(unchanged.clone()).await, learned, "{unchanged}");
    }
}

#[tokio::test]
async fn runs_are_recorded_and_listed_newest_first() {
    let Some(repo) = repo("tr-runs").await else {
        return;
    };
    let new = new_source("tr-runs-1", None, "builtin.json");
    let source_id = new.id;
    repo.insert(&new).await.expect("insert");

    for (outcome, items) in [
        (RunOutcome::Unchanged, 0),
        (RunOutcome::Ingested, 3),
        (RunOutcome::Failed, 0),
    ] {
        repo.record_run(&RunRecord {
            run_id: Uuid::new_v4(),
            source_id,
            started_at: chrono::Utc::now(),
            finished_at: Some(chrono::Utc::now()),
            outcome,
            items,
            job_ids: if items > 0 {
                vec![Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()]
            } else {
                vec![]
            },
            error: (outcome == RunOutcome::Failed).then(|| "boom".to_string()),
        })
        .await
        .expect("record run");
    }

    let runs = repo.list_runs(source_id, 10).await.expect("list runs");
    assert_eq!(runs.len(), 3);
    assert_eq!(runs[0].outcome, RunOutcome::Failed, "newest first");
    assert_eq!(runs[0].error.as_deref(), Some("boom"));
    let ingested = runs
        .iter()
        .find(|r| r.outcome == RunOutcome::Ingested)
        .expect("ingested run");
    assert_eq!(ingested.job_ids.len(), 3, "job ids round-trip");

    // The source's denormalized status mirrors the newest run.
    let got = repo
        .get("tr-runs-1", None)
        .await
        .expect("get")
        .expect("exists");
    assert_eq!(got.last_status.as_deref(), Some("failed"));
    assert!(got.last_run_at.is_some());
}

#[tokio::test]
async fn a_run_that_flips_the_source_reports_its_status_change_once_per_run() {
    let Some(repo) = repo("tr-flip").await else {
        return;
    };
    let new = new_source("tr-flip-1", Some("tenant-flip"), "movies");
    let source_id = new.id;
    repo.insert(&new).await.expect("insert");
    let t0 = chrono::Utc::now();
    let run = |minutes: i64, outcome: RunOutcome| RunRecord {
        run_id: Uuid::new_v4(),
        source_id,
        started_at: t0 + chrono::Duration::minutes(minutes),
        finished_at: Some(t0 + chrono::Duration::minutes(minutes)),
        outcome,
        items: 0,
        job_ids: vec![],
        error: (outcome == RunOutcome::Failed).then(|| "boom".to_string()),
    };

    let first = repo
        .record_run(&run(0, RunOutcome::Ingested))
        .await
        .expect("record");
    assert_eq!(first.status_change, None, "a source that works is no news");

    // A fetch error can quote what the server sent, U+0000 included, which Postgres
    // cannot store: the run is recorded without it.
    let mut failing = run(1, RunOutcome::Failed);
    failing.error = Some("bo\0om".into());
    let recorded = repo.record_run(&failing).await.expect("record");
    let change = recorded.status_change.expect("ok -> failing");
    assert_eq!(change.status, SourceHealth::Failing);
    assert_eq!(change.consecutive_failures, 1);
    assert_eq!(change.source_name, "source tr-flip-1");
    assert_eq!(change.tenant_id.as_deref(), Some("tenant-flip"));
    assert_eq!(change.pipeline_uid, "movies");
    assert_eq!(recorded.run.run_id, failing.run_id);

    // A retried recording of the same run is told the same change (same event id).
    let again = repo.record_run(&failing).await.expect("record again");
    assert_eq!(again.status_change, Some(change));

    let still = repo
        .record_run(&run(2, RunOutcome::Failed))
        .await
        .expect("record");
    assert_eq!(still.status_change, None, "still failing: no news");

    let back = repo
        .record_run(&run(3, RunOutcome::Unchanged))
        .await
        .expect("record");
    let change = back.status_change.expect("failing -> ok");
    assert_eq!(change.status, SourceHealth::Ok);
    assert_eq!(change.consecutive_failures, 0);

    let quiet = repo
        .record_run(&run(4, RunOutcome::Ingested))
        .await
        .expect("record");
    assert_eq!(quiet.status_change, None);

    // A source whose very first run fails is failing.
    let new = new_source("tr-flip-2", None, "movies");
    let source_id = new.id;
    repo.insert(&new).await.expect("insert");
    let mut first = run(0, RunOutcome::Failed);
    first.source_id = source_id;
    let change = repo
        .record_run(&first)
        .await
        .expect("record")
        .status_change
        .expect("never ok -> failing");
    assert_eq!(change.status, SourceHealth::Failing);
    assert_eq!(change.tenant_id, None, "a global source");
}

#[tokio::test]
async fn delete_removes_the_source_and_its_runs() {
    let Some(repo) = repo("tr-del").await else {
        return;
    };
    let new = new_source("tr-del-1", None, "builtin.json");
    let source_id = new.id;
    repo.insert(&new).await.expect("insert");
    repo.record_run(&RunRecord {
        run_id: Uuid::new_v4(),
        source_id,
        started_at: chrono::Utc::now(),
        finished_at: None,
        outcome: RunOutcome::Unchanged,
        items: 0,
        job_ids: vec![],
        error: None,
    })
    .await
    .expect("record run");

    assert!(repo.delete("tr-del-1", None).await.expect("delete"));
    assert!(
        repo.get("tr-del-1", None).await.expect("get").is_none(),
        "gone"
    );
    assert!(
        repo.list_runs(source_id, 10)
            .await
            .expect("runs")
            .is_empty(),
        "runs cascade"
    );
    assert!(
        !repo.delete("tr-del-1", None).await.expect("delete"),
        "deleting twice reports false"
    );
}

#[tokio::test]
async fn load_for_run_finds_by_id_and_skips_archived() {
    let Some(repo) = repo("tr-load").await else {
        return;
    };
    let new = new_source("tr-load-1", Some("proj-5"), "doomed2.pipeline");
    let id = new.id;
    repo.insert(&new).await.expect("insert");

    let loaded = repo.load_for_run(id).await.expect("load").expect("exists");
    assert_eq!(loaded.definition.uid, "tr-load-1");
    assert_eq!(loaded.fetch_auth.as_deref(), Some(&[1u8, 2, 3][..]));

    repo.archive_for_pipeline("doomed2.pipeline", Some("proj-5"))
        .await
        .expect("archive");
    assert!(
        repo.load_for_run(id).await.expect("load").is_none(),
        "an archived source must never be run"
    );
}

#[tokio::test]
async fn a_tenant_cannot_modify_or_delete_a_global_source() {
    let Some(repo) = repo("tr-scope").await else {
        return;
    };
    // The same uid exists globally and for one tenant.
    repo.insert(&new_source("tr-scope-1", None, "builtin.json"))
        .await
        .expect("global insert");
    repo.insert(&new_source("tr-scope-1", Some("proj-6"), "builtin.json"))
        .await
        .expect("tenant insert");

    // The tenant renames and deletes "its" source...
    let patch = meili_ingest_control_plane::sources::SourcePatch {
        name: Some("renamed by tenant".into()),
        ..Default::default()
    };
    repo.update("tr-scope-1", Some("proj-6"), &patch)
        .await
        .expect("update")
        .expect("tenant row exists");
    assert!(
        repo.delete("tr-scope-1", Some("proj-6"))
            .await
            .expect("delete")
    );

    // ...and the global row is untouched.
    let global = repo
        .get("tr-scope-1", None)
        .await
        .expect("get")
        .expect("the global source must survive a tenant delete");
    assert_eq!(global.definition.name, "source tr-scope-1", "not renamed");
    assert!(global.definition.tenant_id.is_none());

    // A tenant with no row of its own cannot reach the global one either.
    assert!(
        repo.update("tr-scope-1", Some("proj-7"), &patch)
            .await
            .expect("update")
            .is_none(),
        "no tenant row, so nothing to update"
    );
    assert!(
        !repo
            .delete("tr-scope-1", Some("proj-7"))
            .await
            .expect("delete")
    );
    assert!(repo.get("tr-scope-1", None).await.expect("get").is_some());
}

#[tokio::test]
async fn archiving_a_tenant_pipeline_leaves_global_sources_alone() {
    let Some(repo) = repo("tr-garch").await else {
        return;
    };
    repo.insert(&new_source("tr-garch-global", None, "tr-garch.pipeline"))
        .await
        .expect("global insert");
    repo.insert(&new_source(
        "tr-garch-tenant",
        Some("proj-8"),
        "tr-garch.pipeline",
    ))
    .await
    .expect("tenant insert");

    let archived = repo
        .archive_for_pipeline("tr-garch.pipeline", Some("proj-8"))
        .await
        .expect("archive");
    assert_eq!(archived.len(), 1, "only the tenant's own source");

    let global = repo
        .get("tr-garch-global", None)
        .await
        .expect("get")
        .expect("exists");
    assert!(
        global.definition.archived_at.is_none(),
        "a tenant deleting its pipeline must not archive a global source"
    );
}

#[tokio::test]
async fn the_index_override_can_be_set_kept_and_cleared() {
    use meili_ingest_control_plane::sources::SourcePatch;
    let Some(repo) = repo("tr-idx").await else {
        return;
    };
    repo.insert(&new_source("tr-idx-1", Some("proj-8"), "builtin.json"))
        .await
        .expect("insert");
    let index_after = |patch: serde_json::Value| {
        let repo = repo.clone();
        async move {
            // Through JSON, as the gateway sends it: `null` must survive as "clear".
            let patch: SourcePatch = serde_json::from_value(patch).expect("patch");
            repo.update("tr-idx-1", Some("proj-8"), &patch)
                .await
                .expect("update")
                .expect("row")
                .definition
                .index_name
        }
    };
    assert_eq!(
        index_after(serde_json::json!({ "index_name": "movies" })).await,
        Some("movies".to_string())
    );
    assert_eq!(
        index_after(serde_json::json!({ "name": "renamed" })).await,
        Some("movies".to_string()),
        "absent keeps it"
    );
    assert_eq!(
        index_after(serde_json::json!({ "index_name": null })).await,
        None,
        "null clears it"
    );
}
