//! Workflow histories recorded by earlier versions of the worker still replay: a job
//! that is open while the worker is upgraded goes on from its history.

use meili_ingest_worker::PipelineWorkflow;
use temporalio_client::WorkflowHistory;
use temporalio_sdk::workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions};

async fn replays(history: &[u8]) {
    let history = WorkflowHistory::from_json(history).expect("a history");
    let options = WorkflowReplayerOptions::new()
        .register_workflow::<PipelineWorkflow>()
        .expect("register")
        .build();
    WorkflowReplayer::new(options)
        .expect("replayer")
        .replay_workflow(history)
        .await
        .expect("the history replays");
}

/// Cancelled while its indexer waited for Meilisearch, by a worker that did not wait for
/// cancelled steps: the usage report was scheduled right after the cancellation.
#[tokio::test]
async fn a_job_cancelled_before_the_wait_marker_replays() {
    replays(include_bytes!(
        "fixtures/cancelled_job_before_wait_marker.json"
    ))
    .await;
}

/// Recorded by a worker at d96f564, with a Meilisearch that never finished the tasks of the
/// open and the cancelled jobs.
#[tokio::test]
async fn the_jobs_of_d96f564_replay() {
    for history in [
        &include_bytes!("fixtures/d96f564_open.json")[..],
        include_bytes!("fixtures/d96f564_open_fan_out.json"),
        include_bytes!("fixtures/d96f564_fan_out.json"),
        include_bytes!("fixtures/d96f564_failed_beside_another_step.json"),
        // One of three parallel steps was done, two were waiting.
        include_bytes!("fixtures/d96f564_cancelled_parallel_steps.json"),
        include_bytes!("fixtures/d96f564_cancelled_fan_out.json"),
    ] {
        replays(history).await;
    }
}
