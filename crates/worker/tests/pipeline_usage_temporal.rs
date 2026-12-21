//! What a job that did not succeed reports, through a real Temporal server, with the
//! control plane played by wiremock.
//!
//! Skips cleanly unless `TEMPORAL_TEST_URL` is set (e.g. `http://localhost:57233`),
//! and fails instead when `CI` is set (the CI `test` job runs a Temporal dev server).
//! What these check that the unit tests cannot: that `record_usage` is scheduled at all
//! when a step fails with a message near Temporal's 2 MB payload limit, and that the
//! documents a failed step had written survive the trip through the failure's details
//! or its last heartbeat.

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use meili_ingest_blob::BlobStore;
use meili_ingest_plugin_sdk::{
    ActivityContext, Document, MeiliContext, PipelineDefinition, PipelineWorkflowInput, Plugin,
    PluginError, PluginInput, PluginManifest, PluginOutput, RetryConfig, StepDefinition,
};
use meili_ingest_worker::{PipelineWorkflow, PluginRegistry, StepActivities};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowGetResultOptions,
    WorkflowStartOptions,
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

/// Run a job whose indexer has one branch per document, and return the body of its last
/// job patch, the `units` of its Lab usage event and the workflow's error.
async fn run_job(
    client: Client,
    contents: &[&str],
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
    registry.register(Arc::new(FakeIndexer));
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
        .build();
    let mut worker = Worker::new(&runtime, client.clone(), options).expect("worker");
    let shutdown = worker.shutdown_handle();

    let mut index = StepDefinition::new("index", "meili_indexer").depends_on(["docs"]);
    index.fan_out = Some("$.documents".into());
    index.timeout_secs = Some(3);
    index.retry = Some(RetryConfig {
        max_attempts: 1,
        ..RetryConfig::default()
    });
    let job_id = Uuid::new_v4();
    let input = PipelineWorkflowInput {
        job_id,
        pipeline: PipelineDefinition {
            uid: "usage".into(),
            name: "usage".into(),
            description: None,
            version: 1,
            trigger: None,
            steps: vec![StepDefinition::new("docs", "pass_through"), index],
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
            host: Some("http://meili.invalid:7700".into()),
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
        let result = tokio::time::timeout(
            Duration::from_secs(45),
            handle.get_result(WorkflowGetResultOptions::builder().build()),
        )
        .await;
        shutdown();
        result
    };
    let (ran, result) = tokio::join!(worker.run(), body);
    ran.expect("worker ran");
    let error = result
        .expect("the job ends: its usage report fits in a payload")
        .map(|_| ())
        .expect_err("the job fails");

    let requests = cp.received_requests().await.expect("requests");
    let bodies = |verb: &str| -> Vec<serde_json::Value> {
        requests
            .iter()
            .filter(|r| r.method.as_str() == verb)
            .map(|r| serde_json::from_slice(&r.body).expect("json"))
            .collect()
    };
    let patch = bodies("PATCH").pop().expect("the job row was written");
    let units = bodies("POST")
        .iter()
        .flat_map(|b| b["events"].as_array().cloned().unwrap_or_default())
        .find(|e| e["type"] == "usage.recorded")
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
