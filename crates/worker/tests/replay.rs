//! Workflow histories recorded by earlier versions of the worker still replay: a job
//! that is open while the worker is upgraded goes on from its history.

use meili_ingest_worker::PipelineWorkflow;
use temporalio_client::WorkflowHistory;
use temporalio_sdk::workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions};

/// Cancelled while its indexer waited for Meilisearch, by a worker that did not wait for
/// cancelled steps: the usage report was scheduled right after the cancellation.
#[tokio::test]
async fn a_job_cancelled_before_the_wait_marker_replays() {
    let history = include_bytes!("fixtures/cancelled_job_before_wait_marker.json");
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
