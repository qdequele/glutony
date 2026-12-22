//! What a job that did not succeed reports, through a real Temporal server, with the
//! control plane played by wiremock.
//!
//! Skips cleanly unless `TEMPORAL_TEST_URL` is set (e.g. `http://localhost:57233`),
//! and fails instead when `CI` is set (the CI `test` job runs a Temporal dev server).
//! What these check that the unit tests cannot: that `record_usage` is scheduled at all
//! when a step fails with a message near Temporal's 2 MB payload limit, and that the
//! documents a step had written survive the trip through the failure's details, the
//! cancellation or its last heartbeat, including from the real indexer.

use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use meili_ingest_blob::BlobStore;
use meili_ingest_plugin_meili_indexer::MeiliIndexerPlugin;
use meili_ingest_plugin_sdk::{
    ActivityContext, Document, MeiliContext, PipelineDefinition, PipelineWorkflowInput, Plugin,
    PluginError, PluginInput, PluginManifest, PluginOutput, RetryConfig, StepDefinition,
};
use meili_ingest_worker::{PipelineWorkflow, PluginRegistry, StepActivities};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowCancelOptions,
    WorkflowGetResultOptions, WorkflowSignalOptions, WorkflowStartOptions,
};
use temporalio_sdk::runtime::worker_tuner::{FixedSizeSlotSupplier, TunerHolder};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};
use uuid::Uuid;
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Step activities are routed to this queue whatever queue the workflow runs on.
const QUEUE: &str = "workers-general";

/// One test at a time: every test's worker polls [`QUEUE`].
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn client() -> Option<Client> {
    let Ok(raw) = std::env::var("TEMPORAL_TEST_URL") else {
        assert!(
            std::env::var_os("CI").is_none(),
            "CI is set but TEMPORAL_TEST_URL is not: the Temporal tests would skip"
        );
        eprintln!("TEMPORAL_TEST_URL unset; skipping");
        return None;
    };
    let url = Url::from_str(&raw).expect("TEMPORAL_TEST_URL is a url");
    let connection = Connection::connect(ConnectionOptions::new(url).build())
        .await
        .expect("connect to Temporal");
    Some(Client::new(connection, ClientOptions::new("default").build()).expect("client"))
}

/// Stands in for the indexer. By the content of its document: `ok` succeeds, `fails`
/// has 40 documents accepted then fails with a message no payload can hold twice, and
/// `hangs` has 7 accepted then never returns.
struct FakeIndexer;

#[async_trait]
impl Plugin for FakeIndexer {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new("meili_indexer", "0")
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        input: PluginInput,
        _config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        let docs = input.into_documents()?;
        match docs.first().map(|d| d.content.as_str()) {
            Some("fails") => {
                ctx.set_documents_written(40);
                Err(PluginError::NonRetryable(format!(
                    "task failed:\0 {}",
                    "x".repeat(1_300_000)
                )))
            }
            Some("hangs") => {
                ctx.set_documents_written(7);
                ctx.heartbeat("7 documents accepted");
                std::future::pending().await
            }
            _ => Ok(PluginOutput::Documents(docs)),
        }
    }
}

/// Hands its documents on, for the indexer to fan out over.
struct PassThrough;

#[async_trait]
impl Plugin for PassThrough {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new("pass_through", "0")
    }

    async fn execute(
        &self,
        _ctx: &ActivityContext,
        input: PluginInput,
        _config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        Ok(PluginOutput::Documents(input.into_documents()?))
    }
}

/// Always fails, with a message of characters JSON writes on six bytes.
struct Fails;

#[async_trait]
impl Plugin for Fails {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new("fails", "0")
    }

    async fn execute(
        &self,
        _ctx: &ActivityContext,
        _input: PluginInput,
        _config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        Err(PluginError::NonRetryable("\u{1}".repeat(1_000)))
    }
}

/// Runs until it is cancelled, then fails for another reason.
struct FailsWhenCancelled;

#[async_trait]
impl Plugin for FailsWhenCancelled {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new("fails_when_cancelled", "0")
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        _input: PluginInput,
        _config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        while !ctx.is_cancelled() {
            ctx.heartbeat("running");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(PluginError::NonRetryable("the connection was cut".into()))
    }
}

/// How the tasks of the fake Meilisearch end, from how long ago it started.
type TaskStatus = fn(Duration) -> &'static str;

/// A Meilisearch that accepts every batch.
async fn meilisearch(status: TaskStatus) -> MockServer {
    let server = MockServer::start().await;
    let date = "2026-01-01T00:00:00Z";
    Mock::given(method("GET"))
        .and(path("/indexes/movies"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "uid": "movies", "primaryKey": "id", "createdAt": date, "updatedAt": date,
        })))
        .mount(&server)
        .await;
    let next = AtomicU32::new(0);
    Mock::given(method("POST"))
        .and(path("/indexes/movies/documents"))
        .respond_with(move |_: &wiremock::Request| {
            ResponseTemplate::new(202).set_body_json(serde_json::json!({
                "taskUid": next.fetch_add(1, Ordering::Relaxed), "indexUid": "movies",
                "status": "enqueued", "type": "documentAdditionOrUpdate", "enqueuedAt": date,
            }))
        })
        .mount(&server)
        .await;
    let started = Instant::now();
    Mock::given(method("GET"))
        .and(path_regex("^/tasks/"))
        .respond_with(move |r: &wiremock::Request| {
            let uid: u32 = r.url.path()["/tasks/".len()..].parse().expect("a task uid");
            let status = status(started.elapsed());
            let mut task = serde_json::json!({
                "uid": uid, "indexUid": "movies", "status": status, "canceledBy": null,
                "type": "documentAdditionOrUpdate", "enqueuedAt": date, "error": null,
                "details": {"receivedDocuments": 10, "indexedDocuments": 0},
            });
            if status != "enqueued" {
                task["startedAt"] = date.into();
                task["finishedAt"] = date.into();
                task["duration"] = "PT1S".into();
            }
            if status == "failed" {
                task["error"] = serde_json::json!({
                    "message": "bad id", "code": "invalid_document_id",
                    "type": "invalid_request", "link": "",
                });
            }
            ResponseTemplate::new(200).set_body_json(task)
        })
        .mount(&server)
        .await;
    server
}

async fn batches_sent(meilisearch: &MockServer) -> usize {
    let requests = meilisearch.received_requests().await.expect("requests");
    let posts = requests.iter().filter(|r| r.method.as_str() == "POST");
    posts.count()
}

/// The real indexer step, in batches of 10.
fn index_step(task_timeout_secs: u64) -> StepDefinition {
    StepDefinition::new("index", "meili_indexer").config(serde_json::json!({
        "batch_size": 10, "task_timeout_secs": task_timeout_secs,
    }))
}

/// Run a job whose indexer has one branch per document, and return the body of its last
/// job patch, the `units` of its Lab usage event and the workflow's error.
async fn run_job(
    client: Client,
    contents: &[&str],
) -> (serde_json::Value, serde_json::Value, String) {
    let mut index = StepDefinition::new("index", "meili_indexer").depends_on(["docs"]);
    index.fan_out = Some("$.documents".into());
    index.timeout_secs = Some(3);
    index.retry = Some(RetryConfig {
        max_attempts: 1,
        ..RetryConfig::default()
    });
    let steps = vec![StepDefinition::new("docs", "pass_through"), index];
    let host = "http://meili.invalid:7700".to_string();
    let never = std::future::pending();
    run_steps(client, Arc::new(FakeIndexer), steps, contents, host, never).await
}

/// Run `steps` with `indexer` as the `meili_indexer` plugin, cancel the job the way the
/// gateway does once `cancel_when` resolves, and return what [`run_job`] does.
async fn run_steps(
    client: Client,
    indexer: Arc<dyn Plugin>,
    steps: Vec<StepDefinition>,
    contents: &[&str],
    host: String,
    cancel_when: impl Future<Output = ()>,
) -> (serde_json::Value, serde_json::Value, String) {
    let cp = MockServer::start().await;
    Mock::given(method("PATCH"))
        .and(path_regex("^/internal/jobs/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&cp)
        .await;
    Mock::given(method("POST"))
        .and(path("/internal/lab-events"))
        .respond_with(ResponseTemplate::new(202).set_body_json(serde_json::json!({"inserted": 1})))
        .mount(&cp)
        .await;

    let mut registry = PluginRegistry::new();
    registry.register(Arc::new(PassThrough));
    registry.register(Arc::new(Fails));
    registry.register(Arc::new(FailsWhenCancelled));
    registry.register(indexer);
    let activities = StepActivities::new(Arc::new(registry), BlobStore::memory(), 1 << 20)
        .with_control_plane(Some(cp.uri()))
        .with_lab_events(true);
    let runtime = Runtime::from_current_tokio(Default::default()).expect("runtime");
    let tuner = TunerHolder::builder()
        .workflow_task_slot_supplier(FixedSizeSlotSupplier::new(10))
        .activity_task_slot_supplier(FixedSizeSlotSupplier::new(10))
        .local_activity_task_slot_supplier(FixedSizeSlotSupplier::new(2))
        .nexus_task_slot_supplier(FixedSizeSlotSupplier::new(2))
        .build();
    let options = WorkerOptions::new(QUEUE.to_string())
        .register_workflow::<PipelineWorkflow>()
        .expect("register PipelineWorkflow")
        .register_activities(activities)
        .tuner(tuner)
        // An activity learns that it is cancelled from the answer to a heartbeat, and
        // the SDK holds heartbeats back for up to a minute by default.
        .max_heartbeat_throttle_interval(Duration::from_secs(1))
        .build();
    let mut worker = Worker::new(&runtime, client.clone(), options).expect("worker");
    let shutdown = worker.shutdown_handle();

    let job_id = Uuid::new_v4();
    let input = PipelineWorkflowInput {
        job_id,
        pipeline: PipelineDefinition {
            uid: "usage".into(),
            name: "usage".into(),
            description: None,
            version: 1,
            trigger: None,
            steps,
            builtin: false,
            tenant_id: None,
        },
        input: PluginInput::Documents(
            contents
                .iter()
                .enumerate()
                .map(|(i, c)| Document::with_id(i.to_string(), *c))
                .collect(),
        ),
        context: MeiliContext {
            tenant_id: Some("0192f3c1-7c2e-7b1a-9f00-3c9d2e4a5b61".into()),
            host: Some(host),
            api_key: Some("unused".into()),
            index: Some("movies".into()),
            region: None,
        },
        group: None,
    };
    let body = async {
        let handle = client
            .start_workflow(
                PipelineWorkflow::run,
                input,
                WorkflowStartOptions::new(
                    QUEUE.to_string(),
                    PipelineWorkflowInput::workflow_id(job_id),
                )
                .build(),
            )
            .await
            .expect("start");
        let cancel = async {
            cancel_when.await;
            handle
                .signal(
                    PipelineWorkflow::cancel,
                    (),
                    WorkflowSignalOptions::default(),
                )
                .await
                .expect("signal");
            handle
                .cancel(WorkflowCancelOptions::default())
                .await
                .expect("cancel");
            std::future::pending::<()>().await
        };
        let ended = async {
            tokio::select! {
                result = handle.get_result(WorkflowGetResultOptions::builder().build()) => result,
                () = cancel => unreachable!("never resolves"),
            }
        };
        let result = tokio::time::timeout(Duration::from_secs(45), ended).await;
        shutdown();
        result
    };
    let (ran, result) = tokio::join!(worker.run(), body);
    ran.expect("worker ran");
    let error = result
        .expect("the job ends: its usage report fits in a payload")
        .map(|_| ())
        .expect_err("the job does not succeed");

    let requests = cp.received_requests().await.expect("requests");
    // This job's only: a worker also picks up what a failed test left on the queue.
    let bodies = |verb: &str| -> Vec<serde_json::Value> {
        requests
            .iter()
            .filter(|r| r.method.as_str() == verb)
            .filter(|r| verb == "POST" || r.url.path().ends_with(&job_id.to_string()))
            .map(|r| serde_json::from_slice(&r.body).expect("json"))
            .collect()
    };
    let patch = bodies("PATCH").pop().expect("the job row was written");
    let units = bodies("POST")
        .iter()
        .flat_map(|b| b["events"].as_array().cloned().unwrap_or_default())
        .find(|e| e["type"] == "usage.recorded" && e["data"]["job_id"] == job_id.to_string())
        .expect("the job was billed")["data"]["units"]
        .clone();
    (patch, units, format!("{error:?}"))
}

#[tokio::test]
async fn a_step_failing_with_a_huge_message_is_recorded_and_billed() {
    let Some(client) = client().await else { return };
    let _serial = SERIAL.lock().await;
    let (patch, units, _) = run_job(client, &["ok", "fails"]).await;
    assert_eq!(patch["status"], "failed");
    let error = patch["error"].as_str().expect("an error");
    assert!(error.contains("task failed: x"), "{error}");
    assert!(error.chars().count() <= 1000, "{} chars", error.len());
    // 1 from the branch that completed, 40 from the one that failed.
    assert_eq!(units["documents"], 41, "{units}");
}

#[tokio::test]
async fn a_step_that_times_out_is_billed_for_what_it_wrote() {
    let Some(client) = client().await else { return };
    let _serial = SERIAL.lock().await;
    let (patch, units, error) = run_job(client, &["ok", "hangs"]).await;
    assert_eq!(patch["status"], "failed", "{error}");
    assert_eq!(units["documents"], 8, "{units}");
}

#[tokio::test]
async fn a_job_cancelled_while_meilisearch_works_is_billed_for_what_it_accepted() {
    let Some(client) = client().await else { return };
    let _serial = SERIAL.lock().await;
    let meili = meilisearch(|_| "enqueued").await;
    let sent = async {
        while batches_sent(&meili).await < 5 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let indexer = Arc::new(MeiliIndexerPlugin::new());
    let steps = vec![index_step(60)];
    let (patch, units, error) =
        run_steps(client, indexer, steps, &["x"; 50], meili.uri(), sent).await;
    assert_eq!(patch["status"], "cancelled", "{error}");
    assert_eq!(units["documents"], 50, "{units}");
}

#[tokio::test]
async fn a_step_that_fails_because_it_was_cancelled_leaves_the_job_cancelled() {
    let Some(client) = client().await else { return };
    let _serial = SERIAL.lock().await;
    let steps = vec![StepDefinition::new("a", "fails_when_cancelled")];
    let started = tokio::time::sleep(Duration::from_secs(2));
    let host = "http://meili.invalid:7700".to_string();
    let (patch, units, error) =
        run_steps(client, Arc::new(FakeIndexer), steps, &["x"], host, started).await;
    assert_eq!(patch["status"], "cancelled", "{error}");
    assert_eq!(units["documents"], 0, "{units}");
}

/// The first attempt gives up on five accepted batches; the second learns they failed.
#[tokio::test]
async fn batches_a_retry_finds_failed_are_not_billed() {
    let Some(client) = client().await else { return };
    let _serial = SERIAL.lock().await;
    let failed_later = |elapsed| match elapsed > Duration::from_secs(12) {
        true => "failed",
        false => "enqueued",
    };
    let meili = meilisearch(failed_later).await;
    let indexer = Arc::new(MeiliIndexerPlugin::new());
    let never = std::future::pending();
    let steps = vec![index_step(1)];
    let (patch, units, error) =
        run_steps(client, indexer, steps, &["x"; 50], meili.uri(), never).await;
    assert_eq!(patch["status"], "failed", "{error}");
    assert_eq!(
        batches_sent(&meili).await,
        5,
        "the retry waits, it does not resend"
    );
    assert_eq!(units["documents"], 0, "{units}");
}

/// Each error is within its own limit; together they are over what one payload holds,
/// and so is the id of the last step.
#[tokio::test]
async fn hundreds_of_failed_steps_and_a_huge_step_id_are_recorded_and_billed() {
    let Some(client) = client().await else { return };
    let _serial = SERIAL.lock().await;
    let meili = meilisearch(|_| "succeeded").await;
    let mut steps = vec![
        StepDefinition::new("docs", "pass_through"),
        index_step(60).depends_on(["docs"]),
    ];
    steps.extend((0..400).map(|i| StepDefinition::new(format!("s{i}"), "fails")));
    steps.push(StepDefinition::new("s".repeat(1_050_000), "fails"));
    for step in &mut steps[2..] {
        step.depends_on = vec!["docs".into()];
    }
    let indexer = Arc::new(MeiliIndexerPlugin::new());
    let never = std::future::pending();
    let (patch, units, _) = run_steps(client, indexer, steps, &["x"; 50], meili.uri(), never).await;
    assert_eq!(patch["status"], "failed");
    assert_eq!(units["documents"], 50, "{units} {patch}");
}
