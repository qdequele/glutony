//! Steps that wait for the worker's memory, through a real Temporal server: they hold no
//! slot, use up no attempt and can be cancelled.
//!
//! Skips cleanly unless `TEMPORAL_TEST_URL` is set (e.g. `http://localhost:57233`), and
//! fails instead when `CI` is set.

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use meili_ingest_blob::BlobStore;
use meili_ingest_plugin_sdk::{
    ActivityContext, MeiliContext, MemoryPool, PipelineDefinition, PipelineWorkflowInput, Plugin,
    PluginError, PluginInput, PluginManifest, PluginOutput, RetryConfig, StepDefinition,
};
use meili_ingest_worker::{PipelineWorkflow, PluginRegistry, StepActivities};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowCancelOptions,
    WorkflowFetchHistoryOptions, WorkflowGetResultOptions, WorkflowStartOptions,
};
use temporalio_sdk::runtime::worker_tuner::{FixedSizeSlotSupplier, TunerHolder};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};
use tokio::sync::Semaphore;
use uuid::Uuid;

/// Step activities are routed to this queue whatever queue the workflow runs on.
const QUEUE: &str = "workers-general";

const SLOTS: usize = 4;

/// Takes `bytes` of memory, and with `keep` holds them until `release` is opened.
struct Takes {
    release: Arc<Semaphore>,
}

#[async_trait]
impl Plugin for Takes {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new("takes", "0")
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        _input: PluginInput,
        config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        let bytes = config["bytes"].as_u64().unwrap_or_default();
        ctx.memory().grow(bytes).await?;
        if config["keep"] == true {
            let _ = self.release.acquire().await;
        }
        Ok(PluginOutput::Empty)
    }
}

/// A job of one `takes` step, which is tried once.
fn job(config: serde_json::Value) -> PipelineWorkflowInput {
    let mut step = StepDefinition::new("take", "takes");
    step.config = config;
    step.retry = Some(RetryConfig {
        max_attempts: 1,
        ..RetryConfig::default()
    });
    PipelineWorkflowInput {
        job_id: Uuid::new_v4(),
        pipeline: PipelineDefinition {
            uid: "memory".into(),
            name: "memory".into(),
            description: None,
            version: 1,
            trigger: None,
            steps: vec![step],
            builtin: false,
            tenant_id: None,
        },
        input: PluginInput::Empty,
        context: MeiliContext::default(),
        group: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_waiting_for_memory_leave_the_worker_to_the_others() {
    let Ok(raw) = std::env::var("TEMPORAL_TEST_URL") else {
        assert!(
            std::env::var_os("CI").is_none(),
            "CI is set but TEMPORAL_TEST_URL is not: the Temporal tests would skip"
        );
        eprintln!("TEMPORAL_TEST_URL unset; skipping");
        return;
    };
    let url = Url::from_str(&raw).expect("TEMPORAL_TEST_URL is a url");
    let connection = Connection::connect(ConnectionOptions::new(url).build())
        .await
        .expect("connect to Temporal");
    let client = Client::new(connection, ClientOptions::new("default").build()).expect("client");

    let pool = MemoryPool::new(1 << 20).with_concurrency(SLOTS);
    let release = Arc::new(Semaphore::new(0));
    let mut registry = PluginRegistry::new();
    registry.register(Arc::new(Takes {
        release: release.clone(),
    }));
    let activities = StepActivities::new(Arc::new(registry), BlobStore::memory(), 1 << 20)
        .with_memory(pool.clone())
        .with_concurrency(SLOTS);
    let runtime = Runtime::from_current_tokio(Default::default()).expect("runtime");
    let tuner = TunerHolder::builder()
        .workflow_task_slot_supplier(FixedSizeSlotSupplier::new(10))
        .activity_task_slot_supplier(FixedSizeSlotSupplier::new(SLOTS))
        .local_activity_task_slot_supplier(FixedSizeSlotSupplier::new(2))
        .nexus_task_slot_supplier(FixedSizeSlotSupplier::new(2))
        .build();
    let options = WorkerOptions::new(QUEUE.to_string())
        .register_workflow::<PipelineWorkflow>()
        .expect("register PipelineWorkflow")
        .register_activities(activities)
        .tuner(tuner)
        .max_heartbeat_throttle_interval(Duration::from_secs(1))
        .build();
    let mut worker = Worker::new(&runtime, client.clone(), options).expect("worker");
    let shutdown = worker.shutdown_handle();

    let start = async |config: serde_json::Value| {
        let input = job(config);
        let id = PipelineWorkflowInput::workflow_id(input.job_id);
        let options = WorkflowStartOptions::new(QUEUE.to_string(), id).build();
        client
            .start_workflow(PipelineWorkflow::run, input, options)
            .await
            .expect("start")
    };
    let within = Duration::from_secs(15);
    let body = async {
        let holder = start(serde_json::json!({"bytes": 900_000, "keep": true})).await;
        while pool.used() < 900_000 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut waiting = Vec::new();
        for _ in 0..2 * SLOTS {
            waiting.push(start(serde_json::json!({"bytes": 400_000})).await);
        }
        while pool.waiting() < waiting.len() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(pool.used(), 900_000, "they keep nothing");

        // Steps that find room run as if the others were not there.
        for bytes in [1_000, 100_000, 1_000] {
            let other = start(serde_json::json!({"bytes": bytes})).await;
            let ended = other.get_result(WorkflowGetResultOptions::builder().build());
            let ended = tokio::time::timeout(within, ended).await;
            ended.expect("it does not wait").expect("it succeeds");
        }

        let cancelled = waiting.pop().expect("a waiting job");
        cancelled
            .cancel(WorkflowCancelOptions::default())
            .await
            .expect("cancel");
        let ended = cancelled.get_result(WorkflowGetResultOptions::builder().build());
        let ended = tokio::time::timeout(within, ended).await;
        ended.expect("it stops at once").expect_err("cancelled");

        // They had one attempt, and waited for longer than several.
        tokio::time::sleep(Duration::from_secs(5)).await;
        release.add_permits(1);
        waiting.push(holder);
        for job in &waiting {
            let ended = job.get_result(WorkflowGetResultOptions::builder().build());
            let ended = tokio::time::timeout(4 * within, ended).await;
            ended.expect("it had its turn").expect("it succeeds");
        }
        // A worker that does not know the marker can go on with a job that has none.
        let history = |job: &temporalio_client::WorkflowHandle<_, _>| {
            job.fetch_history(WorkflowFetchHistoryOptions::default())
        };
        let marked = |history: Vec<u8>| {
            String::from_utf8_lossy(&history).contains("MarkerRecordedEventAttributes")
        };
        let left = history(&waiting[0]).to_json().await.expect("history");
        assert!(!marked(left));
        let left = history(&cancelled).to_json().await.expect("history");
        assert!(marked(left));
        shutdown();
    };
    let (ran, ()) = tokio::join!(worker.run(), body);
    ran.expect("worker ran");
}
