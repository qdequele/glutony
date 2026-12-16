//! Meilisearch Lab client (platform contract v2, spec §3).
//!
//! What the gateway and the control plane share about the Lab: the per-instance
//! credentials (`LAB_URL`, `LAB_INSTANCE_ID`, `LAB_INSTANCE_SECRET`), the headers of
//! service calls and signed event batches, `GET /internal/instances/me` (are these
//! credentials good, and which product and region is this?) and
//! `GET /internal/projects/{id}` (can this project still spend?), and the cached credit
//! check built on it ([`ProjectCreditCache`], spec §8.1). The callers decide what a
//! [`CreditDecision`] means for them (an HTTP status, a failed run). Also
//! `GET /internal/projects/{id}/ai`, the project's Gateway target for AI steps
//! ([`AiTargetCache`]).

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{Hmac, KeyInit, Mac};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

pub mod ai;
pub mod credits;
pub use ai::{AiLookup, AiTargetCache, LabAiTarget};
pub use credits::{
    CreditDecision, FAILURE_BACKOFF, FRESH_FOR, ProjectCreditCache, STALE_FOR, refusal_message,
};

/// Header naming the reporting deployment on every engine-to-Lab request.
pub const H_INSTANCE_ID: &str = "x-lab-instance-id";
/// Header carrying the unix timestamp an event batch was signed with.
pub const H_TIMESTAMP: &str = "x-lab-timestamp";
/// Header carrying `sha256=<hex HMAC>` of an event batch.
pub const H_SIGNATURE: &str = "x-lab-signature";

/// Accept a Lab base URL: `https`, or `http` when the host is loopback or private; no
/// path, query, fragment or credentials. Surrounding whitespace is ignored. Returns the
/// normalized URL without a trailing slash (`https://lab.example`), which every
/// endpoint is appended to.
pub fn validate_lab_url(url: &str) -> anyhow::Result<String> {
    let parsed =
        url::Url::parse(url.trim()).map_err(|e| anyhow::anyhow!("LAB_URL is not a URL: {e}"))?;
    if parsed.path() != "/" || parsed.query().is_some() || parsed.fragment().is_some() {
        anyhow::bail!(
            "LAB_URL must be the Lab's base URL (scheme, host and port only), without a path, \
             query or fragment"
        );
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        anyhow::bail!("LAB_URL must not carry credentials");
    }
    let private = match parsed.host() {
        Some(url::Host::Domain(d)) => d == "localhost",
        Some(url::Host::Ipv4(ip)) => ip.is_loopback() || ip.is_private(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback() || ip.is_unique_local(),
        None => false,
    };
    match parsed.scheme() {
        "https" => {}
        "http" if private => {}
        "http" => anyhow::bail!("LAB_URL must be https unless its host is loopback or private"),
        other => anyhow::bail!("LAB_URL has unsupported scheme {other:?}"),
    }
    Ok(parsed.as_str().trim_end_matches('/').to_string())
}

/// `LAB_URL` + `LAB_INSTANCE_ID` + `LAB_INSTANCE_SECRET`.
#[derive(Clone)]
pub struct LabCredentials {
    url: String,
    instance_id: String,
    secret: String,
}

impl std::fmt::Debug for LabCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LabCredentials")
            .field("url", &self.url)
            .field("instance_id", &self.instance_id)
            .field("secret", &"<redacted>")
            .finish()
    }
}

impl LabCredentials {
    /// Validate and build. The id and secret are trimmed and must be non-empty.
    pub fn new(url: &str, instance_id: &str, secret: &str) -> anyhow::Result<Self> {
        let url = validate_lab_url(url)?;
        let instance_id = instance_id.trim();
        if instance_id.is_empty() {
            anyhow::bail!("LAB_INSTANCE_ID is empty");
        }
        let secret = secret.trim();
        if secret.is_empty() {
            anyhow::bail!("LAB_INSTANCE_SECRET is empty");
        }
        Ok(Self {
            url,
            instance_id: instance_id.to_string(),
            secret: secret.to_string(),
        })
    }

    /// All three values or none.
    pub fn from_values(
        url: Option<String>,
        instance_id: Option<String>,
        secret: Option<String>,
    ) -> anyhow::Result<Option<Self>> {
        match (url, instance_id, secret) {
            (None, None, None) => Ok(None),
            (Some(u), Some(i), Some(s)) => Self::new(&u, &i, &s).map(Some),
            (u, i, s) => anyhow::bail!(
                "LAB_URL, LAB_INSTANCE_ID and LAB_INSTANCE_SECRET go together \
                 (set: LAB_URL={}, LAB_INSTANCE_ID={}, LAB_INSTANCE_SECRET={})",
                u.is_some(),
                i.is_some(),
                s.is_some()
            ),
        }
    }

    /// Read `LAB_URL`, `LAB_INSTANCE_ID` and `LAB_INSTANCE_SECRET` (blank counts as unset).
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let get = |n: &str| std::env::var(n).ok().filter(|v| !v.trim().is_empty());
        Self::from_values(
            get("LAB_URL"),
            get("LAB_INSTANCE_ID"),
            get("LAB_INSTANCE_SECRET"),
        )
    }

    /// Lab base URL, without trailing slash.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// This deployment's id in the Lab.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// `{url}{path}`.
    pub fn endpoint(&self, path: &str) -> String {
        format!("{}{path}", self.url)
    }

    /// Service-call headers (spec §3.3): `Authorization: Bearer <secret>` and the instance id.
    pub fn authorize(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        req.bearer_auth(&self.secret)
            .header(H_INSTANCE_ID, &self.instance_id)
    }

    /// Event-batch headers (spec §3.3): instance id, timestamp and signature over
    /// `"{timestamp}.{body}"`.
    pub fn sign_batch(
        &self,
        req: reqwest::RequestBuilder,
        timestamp: u64,
        body: &[u8],
    ) -> reqwest::RequestBuilder {
        req.header(H_INSTANCE_ID, &self.instance_id)
            .header(H_TIMESTAMP, timestamp.to_string())
            .header(
                H_SIGNATURE,
                sign_batch(self.secret.as_bytes(), timestamp, body),
            )
    }
}

/// `sha256=<hex HMAC-SHA256(secret, "{timestamp}.{body}")>`.
pub fn sign_batch(secret: &[u8], timestamp: u64, body: &[u8]) -> String {
    // HMAC accepts keys of any length; new_from_slice cannot fail for Hmac<Sha256>.
    let mut mac =
        <Hmac<Sha256> as KeyInit>::new_from_slice(secret).expect("HMAC takes any key length");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

/// Current unix time in seconds (0 if the clock is before 1970, which the Lab rejects
/// anyway).
pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Whether `id` is a Lab project id, the tenant a Lab caller holds: the canonical
/// lower-case hyphenated UUID form, the only spelling the Lab keys projects by. Also what makes it safe in a URL path.
pub fn is_lab_project(id: &str) -> bool {
    let b = id.as_bytes();
    b.len() == 36
        && b.iter().enumerate().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => *c == b'-',
            _ => c.is_ascii_digit() || (b'a'..=b'f').contains(c),
        })
}

/// Which kind of reporting deployment this is (spec §3.1). Engines are hosted by
/// Meilisearch only (decision A), so there is exactly one kind; the enum keeps the
/// wire shape explicit and refuses anything else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstanceKind {
    /// Meilisearch-run: reports for any active project, every job debited.
    Hosted,
}

/// `GET /internal/instances/me` (spec §3.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceInfo {
    /// This deployment's id.
    pub instance_id: String,
    /// Always `hosted`.
    pub kind: InstanceKind,
    /// `scrapix`, `lumen` or `glutony`.
    pub product: String,
    /// Region of the engine.
    #[serde(default)]
    pub region: Option<String>,
    /// The Lab's public base URL.
    #[serde(default)]
    pub lab_url: Option<String>,
}

/// `GET /internal/projects/{id}`: what the Lab says about a tenant (a Lab project).
/// An unknown project is a 404, which [`fetch_project`] reads as [`ProjectLookup::default`]
/// (inactive, cannot spend); a deleted one answers `active: false, can_spend: false`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ProjectLookup {
    /// The project id.
    #[serde(default)]
    pub project_id: Option<String>,
    /// The team (Lab account) the project belongs to.
    #[serde(default)]
    pub account_id: Option<String>,
    /// Whether the project exists, is not deleted and its team is active.
    #[serde(default)]
    pub active: bool,
    /// The team's plan tier.
    #[serde(default)]
    pub tier: Option<String>,
    /// The team's spendable balance in micro-USD. Informative only: engines branch on
    /// `can_spend`.
    #[serde(default)]
    pub balance_micro_usd: Option<i64>,
    /// Whether the Lab lets the engine bill this project: false once the team's balance
    /// is used up, once the project reached its monthly budget, for a deleted project or
    /// an inactive team.
    #[serde(default)]
    pub can_spend: bool,
    /// Why `can_spend` is false, as the Lab says it: `balance`, `budget` or `inactive`;
    /// `None` while it may spend, or from a Lab that predates the field. Informative: the
    /// decision is `can_spend`'s, this only words the refusal ([`ProjectLookup::refusal`]).
    #[serde(default)]
    pub reason: Option<String>,
    /// How long the Lab suggests caching this answer, in seconds.
    #[serde(default)]
    pub cache_ttl: Option<u64>,
}

impl ProjectLookup {
    /// May billable work start? Only when the project is active and the Lab says it can
    /// spend.
    pub fn can_spend(&self) -> bool {
        self.active && self.can_spend
    }

    /// Why billable work may not start, for the refusal's wording; `None` when it may.
    /// An inactive project is [`SpendRefusal::Inactive`] whatever `reason` says, and a
    /// missing or unknown `reason` is read as [`SpendRefusal::Balance`], the only cause
    /// a Lab that predates `reason` had.
    pub fn refusal(&self) -> Option<SpendRefusal> {
        if self.can_spend() {
            return None;
        }
        if !self.active {
            return Some(SpendRefusal::Inactive);
        }
        Some(match self.reason.as_deref() {
            Some("budget") => SpendRefusal::Budget,
            Some("inactive") => SpendRefusal::Inactive,
            _ => SpendRefusal::Balance,
        })
    }
}

/// Why the Lab refuses billable work for a project ([`ProjectLookup::refusal`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpendRefusal {
    /// The project is deleted or unknown, or its team is inactive.
    Inactive,
    /// The team's balance is used up.
    Balance,
    /// The project reached its monthly budget.
    Budget,
}

/// Why a Lab service call failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LabError {
    /// Connect, DNS, TLS or timeout.
    #[error("Lab unreachable: {0}")]
    Transport(String),
    /// The Lab refused the instance credentials.
    #[error("the Lab rejected LAB_INSTANCE_ID / LAB_INSTANCE_SECRET (401)")]
    Unauthorized,
    /// Any other non-2xx.
    #[error("the Lab answered {0}")]
    Status(u16),
    /// A 2xx whose body is not what the contract says, or an id that cannot be a path segment.
    #[error("the Lab answered with an unreadable body: {0}")]
    Malformed(String),
    /// The credentials belong to another product's engine (`GET /internal/instances/me`
    /// answered a `product` other than [`PRODUCT`]).
    #[error(
        "LAB_INSTANCE_ID / LAB_INSTANCE_SECRET belong to a {0:?} engine, not {PRODUCT:?}; \
         mint glutony credentials with `bin/rails lab:hosted_engine:create PRODUCT=glutony`"
    )]
    WrongProduct(String),
}

/// The product this engine is in the Lab.
pub const PRODUCT: &str = "glutony";

/// Refuse an identity minted for another product's engine: its events and balance
/// checks would be attributed to that product.
pub fn check_product(info: &InstanceInfo) -> Result<(), LabError> {
    if info.product == PRODUCT {
        Ok(())
    } else {
        Err(LabError::WrongProduct(info.product.clone()))
    }
}

async fn get_json<T: DeserializeOwned>(
    http: &reqwest::Client,
    creds: &LabCredentials,
    path: &str,
) -> Result<T, LabError> {
    let resp = creds
        .authorize(http.get(creds.endpoint(path)))
        .send()
        .await
        .map_err(|e| LabError::Transport(e.to_string()))?;
    let status = resp.status();
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(LabError::Unauthorized);
    }
    if !status.is_success() {
        return Err(LabError::Status(status.as_u16()));
    }
    resp.json::<T>()
        .await
        .map_err(|e| LabError::Malformed(e.to_string()))
}

/// Ask the Lab what this deployment is (spec §3.5).
pub async fn fetch_instance_info(
    http: &reqwest::Client,
    creds: &LabCredentials,
) -> Result<InstanceInfo, LabError> {
    get_json(http, creds, "/internal/instances/me").await
}

/// Look a project up (spec §8). `project_id` must be a canonical UUID: anything else
/// is refused here rather than sent as a path segment. A 404 (a project the Lab does
/// not know) is an inactive project that cannot spend, not an error.
pub async fn fetch_project(
    http: &reqwest::Client,
    creds: &LabCredentials,
    project_id: &str,
) -> Result<ProjectLookup, LabError> {
    if !is_lab_project(project_id) {
        return Err(LabError::Malformed(format!(
            "{project_id:?} is not a Lab project id"
        )));
    }
    match get_json(http, creds, &format!("/internal/projects/{project_id}")).await {
        Err(LabError::Status(404)) => Ok(ProjectLookup::default()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const ID: &str = "7b4a2c1e-5d6f-4a8b-9c0d-1e2f3a4b5c6d";

    #[test]
    fn the_batch_signature_matches_a_known_vector() {
        // printf '1700000000.{"events":[]}' | openssl dgst -sha256 -hmac secret
        assert_eq!(
            sign_batch(b"secret", 1_700_000_000, br#"{"events":[]}"#),
            "sha256=3947de27ec923573170fccda604ddfb25583ff98dc51e96cca2e11c59545026a"
        );
        // Not the v1 signature over the bare body.
        assert_ne!(
            sign_batch(b"secret", 1_700_000_000, br#"{"events":[]}"#),
            "sha256=a642b59553c93e227ec0f2f38910fbf71231a2197c00899833c00478cec86f34"
        );
    }

    #[test]
    fn credentials_go_together_and_redact_the_secret() {
        assert!(
            LabCredentials::from_values(None, None, None)
                .unwrap()
                .is_none()
        );
        for (u, i, s) in [
            (Some("https://lab.example"), None, None),
            (Some("https://lab.example"), Some(ID), None),
            (None, Some(ID), Some("s")),
            (Some("https://lab.example"), Some(" "), Some("s")),
            (Some("https://lab.example"), Some(ID), Some("")),
            (Some("http://lab.example"), Some(ID), Some("s")),
        ] {
            assert!(
                LabCredentials::from_values(
                    u.map(String::from),
                    i.map(String::from),
                    s.map(String::from)
                )
                .is_err(),
                "{u:?} {i:?} {s:?}"
            );
        }
        let c = LabCredentials::new("https://lab.example/", ID, "topsecret").unwrap();
        assert_eq!(c.url(), "https://lab.example");
        assert_eq!(
            c.endpoint("/internal/events"),
            "https://lab.example/internal/events"
        );
        assert!(!format!("{c:?}").contains("topsecret"));
        assert!(LabCredentials::new("http://127.0.0.1:8091", ID, "s").is_ok());
    }

    #[test]
    fn lab_urls_are_trimmed_and_normalized() {
        assert_eq!(
            validate_lab_url(" https://lab.example/ \n").unwrap(),
            "https://lab.example"
        );
        assert_eq!(
            validate_lab_url("https://lab.example").unwrap(),
            "https://lab.example"
        );
        assert_eq!(
            validate_lab_url("https://lab.example:8443/").unwrap(),
            "https://lab.example:8443"
        );
        // The credentials and the endpoints use the normalized form.
        let c = LabCredentials::new("https://lab.example/\n", ID, "s").unwrap();
        assert_eq!(
            c.endpoint("/internal/events"),
            "https://lab.example/internal/events"
        );
    }

    #[test]
    fn lab_urls_with_a_path_query_or_fragment_are_refused() {
        for url in [
            "https://lab.example/path",
            "https://lab.example/path/",
            "https://lab.example?x",
            "https://lab.example/?x=1",
            "https://lab.example#frag",
            "https://user:pw@lab.example",
        ] {
            assert!(validate_lab_url(url).is_err(), "{url}");
        }
    }

    #[test]
    fn http_is_only_accepted_for_loopback_and_private_hosts() {
        for url in [
            "http://localhost:3000",
            "http://127.0.0.1:8091",
            "http://10.0.0.5",
            // A VPC-private Lab address, as an AWS deployment configures it.
            "http://10.0.1.10:8091",
            "http://172.16.1.1",
            "http://192.168.1.10/",
            "http://[::1]:3000",
            "http://[fd00::1]",
        ] {
            assert!(validate_lab_url(url).is_ok(), "{url}");
        }
        assert_eq!(
            validate_lab_url("http://10.0.1.10:8091").unwrap(),
            "http://10.0.1.10:8091"
        );
        for url in [
            "http://lab.example",
            "http://8.8.8.8",
            "http://[2001:db8::1]",
            "ftp://lab.example",
        ] {
            assert!(validate_lab_url(url).is_err(), "{url}");
        }
    }

    #[test]
    fn only_canonical_lowercase_uuids_are_lab_projects() {
        assert!(is_lab_project(ID));
        assert!(!is_lab_project(&ID.to_uppercase()));
        assert!(!is_lab_project(&ID.replace('-', "")));
        assert!(!is_lab_project("hackersearch"));
        assert!(!is_lab_project(""));
        assert!(!is_lab_project("../internal/ping"));
    }

    #[tokio::test]
    async fn service_calls_carry_the_bearer_secret_and_the_instance_id() {
        let lab = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/internal/instances/me"))
            .and(header("authorization", "Bearer topsecret"))
            .and(header("x-lab-instance-id", ID))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "instance_id": ID, "kind": "hosted", "product": "glutony",
                "region": "eu-west-1", "lab_url": lab.uri()
            })))
            .expect(1)
            .mount(&lab)
            .await;
        let creds = LabCredentials::new(&lab.uri(), ID, "topsecret").unwrap();
        let info = fetch_instance_info(&reqwest::Client::new(), &creds)
            .await
            .unwrap();
        assert_eq!(info.kind, InstanceKind::Hosted);
        assert_eq!(info.region.as_deref(), Some("eu-west-1"));
        assert_eq!(info.product, "glutony");
    }

    const TEAM: &str = "0192f3c1-7c2e-7b1a-9f00-3c9d2e4a5b61";
    const DELETED: &str = "00000000-0000-0000-0000-000000000000";
    const UNKNOWN: &str = "22222222-2222-2222-2222-222222222222";
    const REFUSED: &str = "11111111-1111-1111-1111-111111111111";

    #[tokio::test]
    async fn project_lookups_parse_and_errors_are_classified() {
        let lab = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/internal/projects/{ID}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "project_id": ID, "account_id": TEAM, "active": true, "tier": "pro",
                "limits": {"concurrent_jobs": 5}, "balance_micro_usd": 42_000_000,
                "can_spend": true, "cache_ttl": 30
            })))
            .mount(&lab)
            .await;
        // A deleted project: still known, no longer active, never billed.
        Mock::given(method("GET"))
            .and(path(format!("/internal/projects/{DELETED}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "project_id": DELETED, "account_id": TEAM, "active": false, "tier": "pro",
                "limits": {}, "balance_micro_usd": 42_000_000, "can_spend": false,
                "cache_ttl": 30
            })))
            .mount(&lab)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/internal/projects/{UNKNOWN}")))
            .respond_with(
                ResponseTemplate::new(404).set_body_json(serde_json::json!({"error": "not_found"})),
            )
            .mount(&lab)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/internal/projects/{REFUSED}")))
            .respond_with(ResponseTemplate::new(401))
            .mount(&lab)
            .await;
        let creds = LabCredentials::new(&lab.uri(), ID, "s").unwrap();
        let http = reqwest::Client::new();
        let ok = fetch_project(&http, &creds, ID).await.unwrap();
        assert!(ok.can_spend());
        assert_eq!(ok.account_id.as_deref(), Some(TEAM));
        assert_eq!(ok.balance_micro_usd, Some(42_000_000));
        let deleted = fetch_project(&http, &creds, DELETED).await.unwrap();
        assert!(!deleted.can_spend());
        // An unknown project is not an error: it cannot spend.
        let unknown = fetch_project(&http, &creds, UNKNOWN).await.unwrap();
        assert_eq!(unknown, ProjectLookup::default());
        assert!(!unknown.can_spend());
        assert_eq!(
            fetch_project(&http, &creds, REFUSED).await,
            Err(LabError::Unauthorized)
        );
        assert!(matches!(
            fetch_project(&http, &creds, "not-a-project").await,
            Err(LabError::Malformed(_))
        ));
        let dead = LabCredentials::new("http://127.0.0.1:1", ID, "s").unwrap();
        assert!(matches!(
            fetch_project(&http, &dead, ID).await,
            Err(LabError::Transport(_))
        ));
    }

    #[test]
    fn only_glutony_credentials_are_accepted() {
        let mut info = InstanceInfo {
            instance_id: ID.into(),
            kind: InstanceKind::Hosted,
            product: "glutony".into(),
            region: None,
            lab_url: None,
        };
        assert_eq!(check_product(&info), Ok(()));
        info.product = "scrapix".into();
        let err = check_product(&info).unwrap_err();
        assert_eq!(err, LabError::WrongProduct("scrapix".into()));
        assert!(err.to_string().contains("scrapix"), "{err}");
        assert!(err.to_string().contains("glutony"), "{err}");
    }

    #[test]
    fn only_an_active_project_the_lab_lets_spend_can_spend() {
        let spend = |active, can_spend| {
            ProjectLookup {
                active,
                can_spend,
                ..Default::default()
            }
            .can_spend()
        };
        assert!(spend(true, true));
        assert!(!spend(true, false));
        assert!(!spend(false, true));
        assert!(!spend(false, false));
    }

    #[test]
    fn the_refusal_follows_the_labs_reason() {
        let lookup = |active, can_spend, reason: Option<&str>| ProjectLookup {
            active,
            can_spend,
            reason: reason.map(str::to_owned),
            ..Default::default()
        };
        assert_eq!(lookup(true, true, None).refusal(), None);
        assert_eq!(
            lookup(true, false, Some("budget")).refusal(),
            Some(SpendRefusal::Budget)
        );
        assert_eq!(
            lookup(true, false, Some("balance")).refusal(),
            Some(SpendRefusal::Balance)
        );
        assert_eq!(
            lookup(true, false, Some("inactive")).refusal(),
            Some(SpendRefusal::Inactive)
        );
        // A Lab without `reason`, or a reason this engine does not know: the balance.
        assert_eq!(
            lookup(true, false, None).refusal(),
            Some(SpendRefusal::Balance)
        );
        assert_eq!(
            lookup(true, false, Some("quota")).refusal(),
            Some(SpendRefusal::Balance)
        );
        // Inactive wins over any reason.
        assert_eq!(
            lookup(false, false, Some("budget")).refusal(),
            Some(SpendRefusal::Inactive)
        );
        let parsed: ProjectLookup = serde_json::from_value(serde_json::json!({
            "active": true, "can_spend": false, "reason": "budget"
        }))
        .unwrap();
        assert_eq!(parsed.refusal(), Some(SpendRefusal::Budget));
        let null: ProjectLookup = serde_json::from_value(serde_json::json!({
            "active": true, "can_spend": true, "reason": null
        }))
        .unwrap();
        assert_eq!(null.reason, None);
    }
}
