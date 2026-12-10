//! The `SOURCE_FETCH_HOSTS` policy applied to URL refs in step inputs.
//!
//! An ingest body like `{"url": "http://127.0.0.1:8123/?query=…"}` is fetched by the
//! worker, from inside the deployment, where loopback and private services are
//! reachable. Scheduled sources were already held to `SOURCE_FETCH_HOSTS`; this holds
//! request-driven URL refs to the very same policy, re-checked on every redirect hop
//! by [`FetchGuard`].

use std::sync::Arc;

use meili_ingest_blob::{FetchGuard, UrlCheck, UrlCheckError};
use meili_ingest_source::{HostPolicy, SourceError};
use url::Url;

/// [`UrlCheck`] over a [`HostPolicy`].
#[derive(Debug, Clone)]
pub struct PolicyCheck(pub HostPolicy);

#[async_trait::async_trait]
impl UrlCheck for PolicyCheck {
    /// The refusal names the variable, not its value beyond what
    /// [`HostPolicy::check_disclosing`] says: the allowed hosts for a standalone job, and
    /// nothing for a tenant's (`list_allowed == false`). The worker logs the policy at
    /// boot for the operator.
    ///
    /// A host that does not resolve is not refused: the `public` policy resolves it to
    /// see where it points, and a lookup that fails (the worker's resolver unreachable,
    /// a transient upstream error) says nothing about the URL. It is
    /// [`UrlCheckError::Unresolved`], which the step retries.
    async fn check(&self, url: &Url, list_allowed: bool) -> Result<(), UrlCheckError> {
        self.0
            .check_disclosing(url, list_allowed)
            .await
            .map_err(|e| match e {
                SourceError::Dns(msg) => UrlCheckError::Unresolved(msg),
                other => {
                    UrlCheckError::Refused(format!("{other} (URL refs obey SOURCE_FETCH_HOSTS)"))
                }
            })
    }
}

/// The guard the worker installs on its blob store.
pub fn fetch_guard(policy: HostPolicy) -> FetchGuard {
    FetchGuard::new(Arc::new(PolicyCheck(policy)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_unresolvable_host_is_unresolved_not_refused() {
        // `.invalid` never resolves (RFC 6761): the lookup fails whatever the resolver.
        let url = Url::parse("https://no-such-host.invalid/data.json").expect("url");
        let err = PolicyCheck(HostPolicy::Public)
            .check(&url, false)
            .await
            .expect_err("does not resolve");
        let UrlCheckError::Unresolved(msg) = err else {
            panic!("a DNS failure must not be a refusal: {err:?}");
        };
        assert!(!msg.contains("SOURCE_FETCH_HOSTS"), "{msg}");
        assert!(msg.contains("no-such-host.invalid"), "{msg}");
    }

    #[tokio::test]
    async fn a_private_address_is_refused_naming_the_policy() {
        let url = Url::parse("https://127.0.0.1/admin").expect("url");
        let err = PolicyCheck(HostPolicy::Public)
            .check(&url, false)
            .await
            .expect_err("loopback");
        let UrlCheckError::Refused(msg) = err else {
            panic!("loopback must be refused: {err:?}");
        };
        assert!(msg.contains("SOURCE_FETCH_HOSTS"), "{msg}");
    }

    #[tokio::test]
    async fn an_allowlist_refusal_stays_a_refusal() {
        let policy = HostPolicy::parse("files.internal").expect("parses");
        let url = Url::parse("https://other.test/x").expect("url");
        let err = PolicyCheck(policy)
            .check(&url, false)
            .await
            .expect_err("not listed");
        assert!(matches!(err, UrlCheckError::Refused(_)), "{err:?}");
    }
}
