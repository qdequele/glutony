//! The HTTP client the Meilisearch SDK sends through.
//!
//! The SDK's own client follows redirects and never times out. The destination host is
//! chosen by a tenant and checked against the connection host policy once, before the
//! step runs, so following a redirect would let that host send the worker anywhere
//! inside the network. This one sends the same requests (user agent, bearer key, JSON
//! body) but never follows a redirect, bounds how long a request may take and how much
//! of an answer is read.

use std::time::Duration;

use async_trait::async_trait;
use futures::io::{AsyncRead, AsyncReadExt};
use meilisearch_sdk::errors::{Error, MeilisearchCommunicationError};
use meilisearch_sdk::request::{HttpClient, Method, parse_response};
use meilisearch_sdk::task_info::TaskInfo;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue, USER_AGENT};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// How long opening a connection may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a request without a body may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// How long Meilisearch may take to accept a body once it is uploaded. It only enqueues,
/// normally in well under a second, but an overloaded one may need minutes, and giving up
/// would send it the same batch again.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// The slowest upload a batch is given time for (2 Mbit/s): the default 50 MiB batch
/// may take over four minutes.
const MIN_UPLOAD_BYTES_PER_SEC: u64 = 256 * 1024;
/// Most bytes read of one answer. Meilisearch answers with an index, a task or an
/// error, a few KiB; only the task of a very large `prune` filter reaches megabytes.
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// An SDK [`HttpClient`] for a host the tenant chose.
#[derive(Debug, Clone)]
pub(crate) struct TenantHttpClient {
    client: reqwest::Client,
    request_timeout: Duration,
    accept_timeout: Duration,
}

impl TenantHttpClient {
    /// A client that authenticates with `api_key`.
    pub(crate) fn new(api_key: &str) -> Result<Self, Error> {
        let mut authorization = HeaderValue::from_str(&format!("Bearer {api_key}"))
            .map_err(|_| Error::InvalidRequest)?;
        authorization.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, authorization);
        if let Ok(agent) = HeaderValue::from_str(&meilisearch_sdk::reqwest::qualified_version()) {
            headers.insert(USER_AGENT, agent);
        }
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .build()?;
        Ok(Self {
            client,
            request_timeout: REQUEST_TIMEOUT,
            accept_timeout: ACCEPT_TIMEOUT,
        })
    }

    /// Send `body`, a JSON array of documents already serialized, to the documents route
    /// `url`. The SDK's `add_or_replace` sends the same request but serializes documents
    /// that must all be in memory.
    pub(crate) async fn add_documents(&self, url: &str, body: Vec<u8>) -> Result<TaskInfo, Error> {
        let body = Some((body, "application/json"));
        self.send(url, reqwest::Method::POST, &(), body, 202).await
    }

    async fn send<Query: Serialize, Output: DeserializeOwned>(
        &self,
        url: &str,
        method: reqwest::Method,
        query: &Query,
        body: Option<(Vec<u8>, &str)>,
        expected_status: u16,
    ) -> Result<Output, Error> {
        let mut request = self.client.request(method, url).query(query);
        let mut timeout = self.request_timeout;
        if let Some((body, content_type)) = body {
            timeout = self.accept_timeout + upload_time(body.len());
            request = request.header(CONTENT_TYPE, content_type).body(body);
        }
        let response = request.timeout(timeout).send().await?;
        let status = response.status();
        let refuse = |message: Option<String>| {
            Error::MeilisearchCommunication(MeilisearchCommunicationError {
                status_code: status.as_u16(),
                message,
                url: url.to_owned(),
            })
        };
        // Neither the target nor the body is reported: the host chose them.
        if status.is_redirection() {
            return Err(refuse(None));
        }
        let Some(body) = read_capped(response, MAX_RESPONSE_BYTES).await? else {
            return Err(refuse(Some(format!(
                "the answer is over {MAX_RESPONSE_BYTES} bytes"
            ))));
        };
        let body = String::from_utf8_lossy(&body);
        // As the SDK does: an empty answer reads as `null`.
        let body = if body.is_empty() { "null" } else { &*body };
        parse_response(status.as_u16(), expected_status, body, url.to_owned())
    }
}

/// How long uploading `bytes` may take.
fn upload_time(bytes: usize) -> Duration {
    Duration::from_secs(bytes as u64 / MIN_UPLOAD_BYTES_PER_SEC)
}

/// The body of `response`, or `None` once it is longer than `max` bytes.
async fn read_capped(
    mut response: reqwest::Response,
    max: usize,
) -> Result<Option<Vec<u8>>, reqwest::Error> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > max {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Some(body))
}

fn verb<Q, B>(method: &Method<Q, B>) -> reqwest::Method {
    match method {
        Method::Get { .. } => reqwest::Method::GET,
        Method::Delete { .. } => reqwest::Method::DELETE,
        Method::Post { .. } => reqwest::Method::POST,
        Method::Put { .. } => reqwest::Method::PUT,
        Method::Patch { .. } => reqwest::Method::PATCH,
    }
}

#[async_trait]
impl HttpClient for TenantHttpClient {
    async fn request<Query, Body, Output>(
        &self,
        url: &str,
        method: Method<Query, Body>,
        expected_status_code: u16,
    ) -> Result<Output, Error>
    where
        Query: Serialize + Send + Sync,
        Body: Serialize + Send + Sync,
        Output: DeserializeOwned + 'static + Send,
    {
        let body = method
            .body()
            .map(serde_json::to_vec)
            .transpose()?
            .map(|body| (body, "application/json"));
        self.send(
            url,
            verb(&method),
            method.query(),
            body,
            expected_status_code,
        )
        .await
    }

    async fn stream_request<
        Query: Serialize + Send + Sync,
        Body: AsyncRead + Send + Sync + 'static,
        Output: DeserializeOwned + 'static,
    >(
        &self,
        url: &str,
        method: Method<Query, Body>,
        content_type: &str,
        expected_status_code: u16,
    ) -> Result<Output, Error> {
        // Required by the trait; the indexer only sends JSON, through `request`.
        let verb = verb(&method);
        let (query, reader) = match method {
            Method::Get { query } | Method::Delete { query } => (query, None),
            Method::Post { query, body }
            | Method::Put { query, body }
            | Method::Patch { query, body } => (query, Some(body)),
        };
        let body = match reader {
            Some(reader) => {
                let mut bytes = Vec::new();
                Box::pin(reader)
                    .read_to_end(&mut bytes)
                    .await
                    .map_err(|e| Error::Other(Box::new(e)))?;
                Some((bytes, content_type))
            }
            None => None,
        };
        self.send(url, verb, &query, body, expected_status_code)
            .await
    }

    fn is_tokio(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use wiremock::matchers::{body_json, header, method, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn sends_what_the_sdk_client_sends() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(query_param("primaryKey", "id"))
            .and(header("authorization", "Bearer key"))
            .and(header("content-type", "application/json"))
            .and(header(
                "user-agent",
                meilisearch_sdk::reqwest::qualified_version().as_str(),
            ))
            .and(body_json(json!([{"id": "a"}])))
            .respond_with(ResponseTemplate::new(202).set_body_json(json!({"ok": true})))
            .expect(1)
            .mount(&server)
            .await;
        let client = TenantHttpClient::new("key").unwrap();
        let out: Value = client
            .request(
                &format!("{}/documents?primaryKey=id", server.uri()),
                Method::Post {
                    query: (),
                    body: json!([{"id": "a"}]),
                },
                202,
            )
            .await
            .unwrap();
        assert_eq!(out, json!({"ok": true}));
        assert!(!format!("{client:?}").contains("Bearer key"));
    }

    #[tokio::test]
    async fn a_silent_host_times_out() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
            .mount(&server)
            .await;
        let mut client = TenantHttpClient::new("key").unwrap();
        client.request_timeout = Duration::from_millis(100);
        let err = client
            .request::<(), (), Value>(&server.uri(), Method::Get { query: () }, 200)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::HttpError(e) if e.is_timeout()),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_slow_host_has_longer_to_accept_a_batch() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(202)
                    .set_body_json(json!({"ok": true}))
                    .set_delay(Duration::from_millis(400)),
            )
            .mount(&server)
            .await;
        let mut client = TenantHttpClient::new("key").unwrap();
        client.request_timeout = Duration::from_millis(50);
        let post = || Method::Post {
            query: (),
            body: json!([{"id": "a"}]),
        };
        let out: Value = client.request(&server.uri(), post(), 202).await.unwrap();
        assert_eq!(out, json!({"ok": true}));

        // Still bounded.
        client.accept_timeout = Duration::from_millis(50);
        let out: Result<Value, _> = client.request(&server.uri(), post(), 202).await;
        assert!(
            matches!(&out, Err(Error::HttpError(e)) if e.is_timeout()),
            "{out:?}"
        );
    }

    #[test]
    fn a_batch_gets_time_for_its_upload() {
        assert_eq!(upload_time(1000), Duration::ZERO);
        assert_eq!(upload_time(50 * 1024 * 1024), Duration::from_secs(200));
    }

    #[tokio::test]
    async fn an_endless_answer_is_not_read_whole() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("x".repeat(100)))
            .mount(&server)
            .await;
        let get = || async { reqwest::get(server.uri()).await.unwrap() };
        assert_eq!(read_capped(get().await, 99).await.unwrap(), None);
        let whole = read_capped(get().await, 100).await.unwrap();
        assert_eq!(whole.map(|b| b.len()), Some(100));
    }

    #[test]
    fn a_key_that_is_not_a_header_value_is_refused() {
        assert!(matches!(
            TenantHttpClient::new("a\nb"),
            Err(Error::InvalidRequest)
        ));
    }
}
