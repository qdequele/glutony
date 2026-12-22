//! meili-ingest worker binary. Polls one Temporal task queue (`TASK_QUEUE`) and runs
//! the `PipelineWorkflow` plus the `execute_step` / `expand_fan_out` activities, and the
//! `SourceRunWorkflow` that scheduled sources start, and the `ArchiveWorkflow` that
//! expands archive uploads into one job per file.

use std::str::FromStr;
use std::sync::Arc;

use anyhow::Context;
use meili_ingest_blob::BlobStore;
use meili_ingest_worker::{
    ArchiveActivities, ArchiveWorkflow, PipelineWorkflow, PluginRegistry, SourceActivities,
    SourceRunWorkflow, StepActivities, WorkerConfig,
};
use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url};
use temporalio_sdk::runtime::worker_tuner::{FixedSizeSlotSupplier, TunerHolder};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};
use tracing_subscriber::EnvFilter;

fn main() -> anyhow::Result<()> {
    // Before the runtime starts its threads.
    limit_malloc_arenas();
    run()
}

/// Let malloc use two arenas, unless the operator set `MALLOC_ARENA_MAX`.
///
/// glibc gives every thread its own arena, up to eight per core, and what a step frees
/// stays in the arena of the thread it ran on: a worker that is within its memory budget
/// can still grow past its limit. Other C libraries have no such arenas.
fn limit_malloc_arenas() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        use std::ffi::c_int;
        /// `M_ARENA_MAX` of glibc's `malloc.h`.
        const M_ARENA_MAX: c_int = -8;
        unsafe extern "C" {
            fn mallopt(param: c_int, value: c_int) -> c_int;
        }
        if std::env::var_os("MALLOC_ARENA_MAX").is_none() {
            // SAFETY: the signature is glibc's, both arguments are plain integers, and
            // no other thread exists yet. A refusal (0) leaves malloc as it was.
            unsafe { mallopt(M_ARENA_MAX, 2) };
        }
    }
}

#[tokio::main]
async fn run() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    init_tracing();
    let config = WorkerConfig::from_env()?;
    tracing::info!(
        task_queue = %config.task_queue,
        temporal_url = %config.temporal_url,
        namespace = %config.temporal_namespace,
        "starting meili-ingest worker"
    );

    // The provider cost table loads lazily on the first paid call; load it now so a bad
    // PROVIDER_COSTS_FILE stops the worker before it takes traffic instead of surfacing
    // mid-run as unpriced events.
    let costs = meili_ingest_plugin_sdk::cost::ProviderCosts::load_from_env()
        .map_err(anyhow::Error::msg)
        .context("invalid PROVIDER_COSTS_FILE")?;
    if meili_ingest_worker::config::lab_events_use_placeholder_prices(
        config.lab_events_enabled,
        &costs,
    ) {
        tracing::error!(
            "LAB_EVENTS_ENABLED is on but the provider cost table is the bundled one: Lab \
             events are priced with placeholder list prices, not what this deployment pays; \
             set PROVIDER_COSTS_FILE to your own prices"
        );
    }

    // Plugins
    // With LAB_AI_GATEWAY, AI plugins without their env key still register: a Lab
    // tenant's step runs on the team's Gateway; any other fails naming the key.
    tracing::info!(limits = ?config.parser_limits, "record parser limits");
    let mut registry = PluginRegistry::builtin_with(config.lab_ai_gateway, config.parser_limits);
    if let Some(spec) = &config.external_plugins {
        registry.load_external(spec).await;
    }
    tracing::info!(plugins = ?registry.names(), unavailable = ?registry.unavailable(), "plugins registered");
    // A provider plugin with no price entry, or only zero prices, bills every call at
    // 0: say so now, once, rather than only when its first call is warned about.
    let names = registry.names();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let unpriced = costs.unpriced_plugins(&names);
    if !unpriced.is_empty() {
        tracing::error!(
            plugins = ?unpriced,
            "provider plugins with no entry, or only zero prices, in the provider cost table: their calls are billed at 0 provider cost (flagged unpriced when there is no entry); add their prices to PROVIDER_COSTS_FILE"
        );
    }
    let registry = Arc::new(registry);

    // URL fetches on a tenant's behalf — scheduled sources AND `{"url": …}` refs in
    // step inputs — obey SOURCE_FETCH_HOSTS, re-checked on every redirect hop.
    let fetch_policy =
        meili_ingest_source::HostPolicy::from_env_var(meili_ingest_source::FETCH_HOSTS_ENV)
            .context("invalid SOURCE_FETCH_HOSTS")?;
    tracing::info!(policy = ?fetch_policy, "fetch host policy (sources and URL refs)");

    // Can this worker resolve what it fetches? Logged on change and reported to the
    // control plane, which the gateway's /health reads (`workers.fetch`).
    let probe_host = meili_ingest_worker::egress_probe::probe_host(
        std::env::var(meili_ingest_worker::egress_probe::PROBE_HOST_ENV)
            .ok()
            .as_deref(),
    )?;
    match probe_host {
        Some(host) => {
            tokio::spawn(
                meili_ingest_worker::egress_probe::EgressProbe::new(
                    host,
                    &config.task_queue,
                    config.control_plane_url.clone(),
                    config.control_plane_token.clone(),
                )
                .run(meili_ingest_worker::egress_probe::PROBE_INTERVAL),
            );
        }
        None => tracing::info!("FETCH_PROBE_HOST=off: this worker does not probe its DNS"),
    }

    // Blob store
    let blob = match &config.blob_store_url {
        Some(url) => BlobStore::from_url(url).context("invalid BLOB_STORE_URL")?,
        None => BlobStore::from_env()?,
    }
    .with_fetch_guard(meili_ingest_worker::fetch_guard::fetch_guard(
        fetch_policy.clone(),
    ))
    .with_object_ref_policy(
        meili_ingest_blob::ObjectRefPolicy::from_env()
            .context("invalid OBJECT_REF_AMBIENT_CREDENTIALS or OBJECT_REF_BUCKETS")?,
    )
    // A URL or object ref is read into memory: larger ones fail the step.
    .with_ref_max_bytes(meili_ingest_blob::ref_max_bytes_from_env()?);
    tracing::info!(policy = ?blob.object_ref_policy(), "object ref policy (s3://, gs://, az:// refs)");

    // Publish manifests to the control plane (best effort).
    if let Some(cp) = &config.control_plane_url {
        publish_manifests(cp, config.control_plane_token.as_deref(), &registry).await;
    }

    // Temporal
    let url = Url::from_str(&config.temporal_url).context("invalid TEMPORAL_URL")?;
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let connection = Connection::connect(ConnectionOptions::new(url).build())
        .await
        .context("connecting to Temporal")?;
    let client = Client::new(
        connection,
        ClientOptions::new(config.temporal_namespace.clone()).build(),
    )?;

    // Usage reporting is optional: without TINYBIRD_TOKEN or USAGE_CLICKHOUSE_URL the
    // activity is a no-op.
    let usage = meili_ingest_usage::UsageClient::from_env()
        .context("invalid usage analytics configuration")?;
    match &usage {
        Some(c) => {
            tracing::info!(
                backend = c.backend(),
                datasource = c.datasource(),
                "usage analytics enabled"
            );
            // Create the ClickHouse table now, so bad grants show up at boot. Not
            // fatal: an analytics outage must not stop ingestion, and the reporting
            // step retries the creation.
            if let Err(e) = c.prepare().await {
                tracing::error!(error = %e, "usage store not ready; reporting will retry");
            }
        }
        None => tracing::warn!(
            "usage analytics disabled (neither TINYBIRD_TOKEN nor USAGE_CLICKHOUSE_URL is set)"
        ),
    }

    // Meilisearch connections: optional, so a worker without SOURCE_SECRET_KEY still
    // runs every request-driven pipeline and only fails steps that name a connection. A
    // malformed policy, unlike a missing key, stops the worker: silently falling back
    // to a different policy than the operator wrote would be worse than not starting.
    let connection_key = meili_ingest_source::SecretKey::from_env()
        .context("invalid SOURCE_SECRET_KEY")?
        .map(Arc::new);
    let host_policy =
        meili_ingest_source::HostPolicy::from_env().context("invalid MEILI_CONNECTION_HOSTS")?;
    if connection_key.is_none() {
        tracing::warn!(
            "SOURCE_SECRET_KEY is not set: steps that name a Meilisearch connection will fail"
        );
    }
    tracing::info!(policy = ?host_policy, "Meilisearch connection host policy");

    let default_index = std::env::var("DEFAULT_INDEX")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "documents".to_string());
    // Every running step, source fetch and archive draws its input and decoded values
    // from one budget, so work that is each within its limits cannot add up to more
    // than the process has.
    let memory = meili_ingest_plugin_sdk::MemoryPool::new(config.memory_budget_bytes)
        .with_concurrency(config.max_concurrent_activities);
    let source_activities = SourceActivities::new(config.control_plane_url.clone(), blob.clone())
        .with_control_plane_token(config.control_plane_token.clone())
        .with_security(connection_key.clone(), fetch_policy)
        .with_default_index(default_index.clone())
        .with_lab_events(config.lab_events_enabled)
        .with_memory(memory.clone());
    // Archives route their files through the control plane like the gateway does, and
    // stage them in the same blob store; they need no fetch credential.
    // One archive expands at a time on this worker, holding at most
    // ARCHIVE_INFLIGHT_MB of its decompressed files in memory at once.
    let archive_activities = ArchiveActivities::new(
        SourceActivities::new(config.control_plane_url.clone(), blob.clone())
            .with_control_plane_token(config.control_plane_token.clone())
            .with_default_index(default_index)
            .with_memory(memory.clone()),
        config.archive_limits.clone(),
    )
    .with_inflight_bytes(config.archive_inflight_bytes);
    tracing::info!(
        limits = ?config.archive_limits,
        inflight_bytes = archive_activities.budget().bytes(),
        "archive limits"
    );

    if config.lab_events_enabled && config.control_plane_url.is_none() {
        anyhow::bail!("LAB_EVENTS_ENABLED needs CONTROL_PLANE_URL: the events go to its outbox");
    }
    if config.lab_events_enabled {
        tracing::info!("Lab billing events enabled");
    }
    if config.lab_ai_gateway && config.control_plane_url.is_none() {
        anyhow::bail!(
            "LAB_AI_GATEWAY needs CONTROL_PLANE_URL: AI steps of Lab projects ask it for \
             the team's Gateway"
        );
    }
    if config.lab_ai_gateway {
        tracing::info!("AI steps of Lab projects run on the team's Gateway");
    }

    // Finished jobs' blobs are deleted BLOB_TTL_DAYS (control plane) after they
    // ended; the control plane's job table says which. Without one, they stay.
    match &config.control_plane_url {
        Some(cp) => {
            let sweeper = meili_ingest_worker::blob_sweep::BlobSweeper::new(
                cp,
                config.control_plane_token.clone(),
                blob.clone(),
            );
            tokio::spawn(sweeper.run(meili_ingest_worker::blob_sweep::SWEEP_INTERVAL));
        }
        None => {
            tracing::warn!("CONTROL_PLANE_URL is not set: finished jobs' blobs are never deleted")
        }
    }

    let activities = StepActivities::new(registry, blob, config.payload_spill_bytes)
        .with_memory(memory)
        .with_usage(usage)
        .with_lab_events(config.lab_events_enabled)
        .with_lab_ai_gateway(config.lab_ai_gateway)
        .with_control_plane(config.control_plane_url.clone())
        .with_control_plane_token(config.control_plane_token.clone())
        .with_connections(meili_ingest_worker::connection::ConnectionSettings {
            key: connection_key,
            policy: host_policy,
        });
    let tuner = TunerHolder::builder()
        .workflow_task_slot_supplier(FixedSizeSlotSupplier::new(50))
        .activity_task_slot_supplier(FixedSizeSlotSupplier::new(config.max_concurrent_activities))
        .local_activity_task_slot_supplier(FixedSizeSlotSupplier::new(10))
        .nexus_task_slot_supplier(FixedSizeSlotSupplier::new(10))
        .build();
    let options = WorkerOptions::new(config.task_queue.clone())
        .register_workflow::<PipelineWorkflow>()?
        .register_workflow::<SourceRunWorkflow>()?
        .register_workflow::<ArchiveWorkflow>()?
        .register_activities(activities)
        .register_activities(source_activities)
        .register_activities(archive_activities)
        .tuner(tuner)
        // A running step learns that its job was cancelled from a heartbeat's answer. By
        // default the SDK holds heartbeats back for up to 60 s.
        .max_heartbeat_throttle_interval(meili_ingest_worker::activity::KEEPALIVE_HEARTBEAT)
        // On SIGTERM the worker stops polling at once; activities still running after
        // this long are cancelled, which Temporal records as a retryable `WorkerShutdown`
        // failure and retries on another worker.
        .graceful_shutdown_period(config.shutdown_grace)
        .build();
    let mut worker = Worker::new(&runtime, client, options)?;

    let shutdown = worker.shutdown_handle();
    let grace = config.shutdown_grace;
    tokio::spawn(async move {
        wait_for_signal().await;
        tracing::info!(
            grace_secs = grace.as_secs(),
            "shutdown signal received, draining worker"
        );
        shutdown();
        // Backstop: an activity that never returns would hold `worker.run()` until the
        // orchestrator's SIGKILL. Exit first; Temporal retries what it had once its
        // heartbeat (or start-to-close) timeout passes.
        let deadline = grace + meili_ingest_worker::config::SHUTDOWN_HARD_MARGIN;
        tokio::time::sleep(deadline).await;
        tracing::error!(
            after_secs = deadline.as_secs(),
            "worker did not drain in time, exiting with activities still running"
        );
        std::process::exit(1);
    });

    tracing::info!(task_queue = %config.task_queue, "worker polling");
    worker.run().await.context("worker run failed")?;
    tracing::info!("worker stopped");
    Ok(())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let json = std::env::var("LOG_FORMAT")
        .map(|v| v != "text")
        .unwrap_or(true);
    if json {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "cannot listen for SIGTERM");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = term.recv() => {},
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn publish_manifests(
    control_plane_url: &str,
    token: Option<&str>,
    registry: &PluginRegistry,
) {
    let url = format!(
        "{}/internal/plugins",
        control_plane_url.trim_end_matches('/')
    );
    let manifests = registry.manifests();
    match meili_ingest_worker::connection::authed(reqwest::Client::new().post(&url), token)
        .json(&manifests)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            tracing::info!(
                count = manifests.len(),
                "published plugin manifests to control plane"
            );
        }
        Ok(resp) => {
            tracing::warn!(status = %resp.status(), "control plane rejected plugin manifests");
        }
        Err(e) => {
            tracing::warn!(error = %e, url = %url, "could not publish plugin manifests");
        }
    }
}
