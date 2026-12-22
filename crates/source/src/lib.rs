//! # meili-ingest source
//!
//! Scheduled sources: turning a location into items, and the two security primitives
//! that make that safe (sealed secrets, an SSRF guard).
//!
//! This crate deliberately depends on neither the gateway, the control plane nor the
//! worker, so every part of it is unit-testable without a server. Blob staging lives in
//! the worker activity, not here — which is what keeps the connector tests free of an
//! object store.
//!
//! See `docs/superpowers/specs/2026-09-13-scheduled-sources-design.md`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod connector;
pub mod guard;
pub mod host_policy;
pub mod model;
pub mod secret;
pub mod spool;
pub mod template;
pub mod url;

pub use connector::{Resolution, ResolveRuntime, ResolvedItem, SourceConnector};
pub use guard::{AddressClass, UrlGuard, check_scheme, classify};
pub use host_policy::{FETCH_HOSTS_ENV, HOSTS_ENV, HostPolicy, HostPort};
pub use model::{
    FetchAuth, IncrementalState, Location, RunOutcome, SOURCE_RUN_WORKFLOW, SourceDefinition,
    SourceRunInput, redact,
};
pub use secret::{SecretKey, open_json, seal_json};
pub use spool::{Spool, SpoolWriter};
pub use template::render;
pub use url::{UrlConnector, probe_content_type};

/// `User-Agent` sent with every fetch. Several hosts (Wikimedia, some CDNs) answer `403`
/// to a request that carries none, which reqwest sends by default.
pub const USER_AGENT: &str = concat!(
    "meili-ingest/",
    env!("CARGO_PKG_VERSION"),
    " (+https://github.com/qdequele/glutony)"
);

/// Errors produced while handling a source.
#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    /// `SOURCE_SECRET_KEY` is missing, malformed, or not 32 bytes.
    #[error("source secret key: {0}")]
    Key(String),
    /// Sealing or opening failed (wrong key, truncated or tampered ciphertext).
    #[error("sealed value: {0}")]
    Seal(String),
    /// A sealed payload did not deserialize into the expected type.
    #[error("sealed payload: {0}")]
    Payload(String),
    /// The URL was rejected before any socket was opened (scheme or address policy).
    #[error("blocked url: {0}")]
    Blocked(String),
    /// DNS resolution failed.
    #[error("dns: {0}")]
    Dns(String),
    /// A URL template could not be rendered.
    #[error("url template: {0}")]
    Template(String),
    /// The upstream fetch failed in a way that may pass on a retry: a transport error,
    /// a 5xx, `408 Request Timeout` or `429 Too Many Requests`.
    #[error("fetch: {0}")]
    Fetch(String),
    /// The upstream answered with a client error other than 408/429 (404, 403, 410…).
    /// Not transient: the same request gets the same answer, so it is not retried.
    #[error("fetch rejected: {0}")]
    Rejected(String),
    /// The content is larger than the fetch cap, compressed or once decompressed.
    /// Not transient: fetching the same file again yields the same size.
    #[error("too large: {0}")]
    TooLarge(String),
    /// The content did not fit in the memory the fetch may use
    /// ([`ResolveRuntime::with_memory`]). Carries the lease's own error: retryable when
    /// the memory stayed full.
    #[error(transparent)]
    Memory(#[from] meili_ingest_plugin_sdk::PluginError),
}
