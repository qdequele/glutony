//! The connector abstraction.
//!
//! A connector turns a [`Location`] into zero or more **source items**. An item is a
//! file, not a document: one TMDB export is a single item that later yields ~600k
//! documents, so the workflow's fan-out cap never applies to a source's document count
//! (Decision 7).
//!
//! v1 ships only [`crate::url::UrlConnector`]. [`Resolution::Items`] is a `Vec` from the
//! start so a future bucket connector returning 400 objects needs no change here or in
//! the scheduler.
//!
//! [`ResolvedItem`] carries bytes rather than a staged reference on purpose: staging
//! into the blob store is the worker activity's job, and keeping it out of this crate is
//! what lets every connector test run without an object store.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use meili_ingest_plugin_sdk::MemoryLease;

use crate::SourceError;
use crate::guard::UrlGuard;
use crate::host_policy::HostPolicy;
use crate::model::{FetchAuth, IncrementalState, Location};
use crate::spool::Spool;

/// One fetched item, before it is staged into the blob store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedItem {
    /// Decompressed content.
    pub bytes: Vec<u8>,
    /// MIME of the content as it will be routed.
    pub mime: String,
    /// Filename hint, used for MIME detection and provenance.
    pub filename: Option<String>,
    /// The `charset` the server declared in its `Content-Type`, lower-cased, if any.
    /// Never part of `mime`.
    pub charset: Option<String>,
}

/// Outcome of resolving a location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    /// Upstream is byte-identical to the previous run. No job, no usage.
    Unchanged,
    /// Items to ingest, plus the state to persist for the next run.
    Items {
        /// One entry per source item.
        items: Vec<ResolvedItem>,
        /// Etag / last-modified / hash learned from this fetch.
        state: IncrementalState,
    },
}

/// Ambient services a connector needs.
#[derive(Debug, Clone)]
pub struct ResolveRuntime {
    /// HTTP client. **Must not follow redirects on its own** — the connector follows
    /// them itself so the host policy is re-applied at every hop. Build it with
    /// [`ResolveRuntime::http_client`].
    pub http: reqwest::Client,
    /// Which hosts may be fetched (`SOURCE_FETCH_HOSTS`), checked before the first
    /// request and again before every redirect.
    ///
    /// `None` disables the address check only — used by tests against a loopback mock
    /// server, which the default policy would otherwise reject. Production always sets
    /// it.
    pub policy: Option<HostPolicy>,
    /// Whether a `policy` allowlist rejection may name the allowed hosts (see
    /// [`HostPolicy::check_disclosing`]): `true` only for a run without a tenant, whose
    /// error the operator reads. Off by default.
    pub list_allowed: bool,
    /// Redirect and body-size caps. Always enforced, independent of `policy`.
    pub limits: UrlGuard,
    /// The run's scheduled time, used for URL templating (Decision 9).
    pub scheduled_at: DateTime<Utc>,
    /// IANA timezone the templates render in.
    pub timezone: String,
    /// What is read into memory is counted here, as it arrives. Unlimited by default.
    pub memory: MemoryLease,
    /// Where a large body is kept while it arrives. `None`, the default: in memory.
    pub spool: Option<Arc<dyn Spool>>,
}

impl ResolveRuntime {
    /// Runtime with `policy` enforced and default limits.
    pub fn new(policy: HostPolicy, scheduled_at: DateTime<Utc>, timezone: String) -> Self {
        Self {
            http: Self::http_client(),
            policy: Some(policy),
            list_allowed: false,
            limits: UrlGuard::default(),
            scheduled_at,
            timezone,
            memory: MemoryLease::unlimited(),
            spool: None,
        }
    }

    /// Count what is fetched and inflated against `memory`.
    #[must_use]
    pub fn with_memory(mut self, memory: MemoryLease) -> Self {
        self.memory = memory;
        self
    }

    /// Keep a large body in `spool` while it arrives.
    #[must_use]
    pub fn with_spool(mut self, spool: Arc<dyn Spool>) -> Self {
        self.spool = Some(spool);
        self
    }

    /// Sets [`ResolveRuntime::list_allowed`]: pass `tenant_id.is_none()`.
    #[must_use]
    pub fn listing_allowed_hosts(mut self, list_allowed: bool) -> Self {
        self.list_allowed = list_allowed;
        self
    }

    /// The client a runtime needs: redirects are **not** followed automatically. A
    /// client that followed them would fetch whatever internal address a public host
    /// redirects to, without the policy ever seeing it.
    pub fn http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(crate::USER_AGENT)
            .build()
            .unwrap_or_default()
    }
}

/// Turns a location into items.
#[async_trait::async_trait]
pub trait SourceConnector: Send + Sync {
    /// The [`Location`] variant this connector handles, e.g. `"url"`.
    fn kind(&self) -> &'static str;

    /// Resolve `loc`, honouring the previous run's `state`.
    async fn resolve(
        &self,
        loc: &Location,
        auth: Option<&FetchAuth>,
        state: &IncrementalState,
        rt: &ResolveRuntime,
    ) -> Result<Resolution, SourceError>;
}
