//! meili-ingest worker library: the `PipelineWorkflow`, the `ArchiveWorkflow` that
//! expands archive uploads, the `execute_step` activity,
//! the plugin registry and pure DAG-scheduling helpers.
//!
//! The binary in `main.rs` wires these to a Temporal worker polling one task queue.

pub mod activity;
pub mod ai_target;
pub mod archive_activity;
pub mod archive_workflow;
pub mod blob_sweep;
pub mod config;
pub mod connection;
pub mod dag;
pub mod egress_probe;
pub mod fetch_guard;
pub mod malloc;
pub mod registry;
pub mod source_activity;
pub mod source_workflow;
pub mod tries;
pub mod workflow;

pub use activity::StepActivities;
pub use archive_activity::ArchiveActivities;
pub use archive_workflow::ArchiveWorkflow;
pub use config::WorkerConfig;
pub use registry::PluginRegistry;
pub use source_activity::SourceActivities;
pub use source_workflow::SourceRunWorkflow;
pub use workflow::PipelineWorkflow;
