//! What an ingest request may hold of the gateway, end to end through the router: who is
//! refused before the body is read, how slow a body may be, and what its JSON may take.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::GatewayConfig;
use crate::state::{AppState, UploadBudget};
use crate::test_support::*;

const MIB: usize = 1024 * 1024;

/// A body that sends `first` and then nothing more, ever, and counts what was read.
fn stalled(first: &'static [u8]) -> (Body, Arc<AtomicUsize>) {
    let reads = Arc::new(AtomicUsize::new(0));
    let count = reads.clone();
    let body = Body::from(first)
        .with_trailers(std::future::pending())
        .map_frame(move |frame| {
            count.fetch_add(1, Ordering::SeqCst);
            frame
        });
    (Body::new(body), reads)
}

/// A router whose uploads share `budget`, on a control plane that resolves
/// `builtin.text` and lists `movies`, pinned to a connection or not.
async fn app(
    server: &MockServer,
    config: GatewayConfig,
    budget: UploadBudget,
    pinned: bool,
) -> (Router, Arc<FakeStarter>) {
    let mut movies = sample_pipeline("movies", None);
    if pinned {
        movies.steps[0].config = json!({ "connection": "prod-movies" });
    }
    for (route, body) in [
        (
            "/pipelines",
            json!([sample_pipeline("builtin.text", None), movies]),
        ),
        ("/pipelines/movies", json!(movies)),
    ] {
        Mock::given(method("GET"))
            .and(path(route))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(server)
            .await;
    }
    mount_resolve(server, "builtin.text", None).await;
    mount_jobs_ok(server).await;
    let starter = Arc::new(FakeStarter::default());
    let state = AppState::new(
        GatewayConfig {
            control_plane_url: server.uri(),
            ..config
        },
        starter.clone(),
        meili_ingest_blob::BlobStore::memory(),
        reqwest::Client::new(),
    )
    .with_upload_budget(budget);
    (crate::router(state), starter)
}

fn budget(total: usize, max_charge: usize) -> UploadBudget {
    UploadBudget::new(Some(total), max_charge, Duration::from_millis(50))
}

#[tokio::test]
async fn a_request_without_a_destination_is_refused_before_its_body_and_the_budget() {
    let server = MockServer::start().await;
    let full = budget(MIB, MIB);
    let _held = full.admit(None).await.unwrap();
    let (app, starter) = app(&server, GatewayConfig::default(), full, false).await;
    for uri in [
        "/ingest",
        "/ingest?pipeline=movies",
        "/ingest/batch",
        "/ingest/pipeline/movies",
        "/indexes/i/ingest",
        "/indexes/i/ingest/batch",
        "/indexes/i/ingest/pipeline/movies",
    ] {
        let (body, reads) = stalled(b"[");
        let req = Request::post(uri)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        // Not the 503 of the full budget.
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(json_body(resp).await["code"], "missing_context", "{uri}");
        assert_eq!(reads.load(Ordering::SeqCst), 0, "{uri} read the body");
    }
    // An unknown pipeline is still a 404.
    let req = Request::post("/ingest?pipeline=ghost")
        .body(stalled(b"x").0)
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert!(starter.inputs().is_empty());
}

#[tokio::test]
async fn a_control_plane_failure_lets_no_unidentified_body_in() {
    let server = MockServer::start().await;
    let (app, _) = test_app(&server, GatewayConfig::default()).await;
    let (body, reads) = stalled(b"x");
    let resp = app
        .oneshot(Request::post("/ingest").body(body).unwrap())
        .await
        .unwrap();
    assert!(!resp.status().is_success(), "{}", resp.status());
    assert_eq!(reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_pinned_pipeline_named_in_the_query_or_an_item_needs_no_destination() {
    let server = MockServer::start().await;
    let (app, _) = app(
        &server,
        GatewayConfig::default(),
        budget(8 * MIB, MIB),
        true,
    )
    .await;
    // `builtin.text` is what the mock resolves, so these stop after the body was read:
    // what matters is that they got there.
    for uri in ["/ingest", "/ingest?pipeline=movies", "/ingest/batch"] {
        let (body, reads) = stalled(b"[");
        let req = Request::post(uri)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .unwrap();
        let read = tokio::time::timeout(Duration::from_millis(500), app.clone().oneshot(req));
        assert!(read.await.is_err(), "{uri} waits for the rest of the body");
        assert!(reads.load(Ordering::SeqCst) > 0, "{uri}");
    }
}

#[tokio::test]
async fn a_stalled_upload_is_a_408_and_gives_its_budget_back() {
    let server = MockServer::start().await;
    let config = GatewayConfig {
        upload_idle_timeout_secs: 1,
        ..GatewayConfig::default()
    };
    // Room for one upload at a time.
    let (app, starter) = app(&server, config, budget(MIB, MIB), false).await;
    let (multipart, _) = multipart_body("file", "a.txt", "text/plain", b"x");
    for (content_type, first) in [
        ("text/plain", &b"abc"[..]),
        ("application/json", b"[{\"id\":1}"),
        (
            multipart.as_str(),
            b"------meiliTestBoundary7MA4YWxk\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\nabc",
        ),
    ] {
        let mut req = standalone_request("/ingest", content_type, vec![]);
        req.headers_mut()
            .insert(CONTENT_LENGTH, axum::http::HeaderValue::from(MIB));
        *req.body_mut() = stalled(first).0;
        let resp = tokio::time::timeout(Duration::from_secs(10), app.clone().oneshot(req))
            .await
            .expect("the upload is given up")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::REQUEST_TIMEOUT, "{content_type}");
        let body = json_body(resp).await;
        assert_eq!(body["code"], "request_timeout", "{body}");
    }
    let resp = app
        .oneshot(standalone_request(
            "/ingest",
            "text/plain",
            b"hello".to_vec(),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED, "the budget is free");
    assert_eq!(starter.inputs().len(), 1);
}

/// `n` elements of 3 bytes each, which take over 400 once they are documents.
fn tiny_elements(n: usize) -> String {
    let mut docs = "{},".repeat(n);
    docs.pop();
    format!("[{docs}]")
}

#[tokio::test]
async fn json_that_grows_past_the_decoded_cap_is_a_413_whatever_its_shape() {
    let server = MockServer::start().await;
    let config = GatewayConfig {
        max_json_decoded_mb: 1,
        ..GatewayConfig::default()
    };
    let (app, starter) = app(&server, config, budget(64 * MIB, 8 * MIB), false).await;
    let docs = tiny_elements(20_000); // 60 kB
    let (form_type, form) = multipart_body("documents", "d", "text/plain", docs.as_bytes());
    let json = "application/json".to_string();
    for (uri, content_type, body) in [
        ("/ingest", &json, docs.clone().into_bytes()),
        ("/ingest", &json, format!("{{\"documents\":{docs}}}").into()),
        (
            "/ingest/batch",
            &json,
            format!("{{\"items\":{docs}}}").into(),
        ),
        (
            "/ingest/batch",
            &json,
            format!("{{\"items\":[{{\"documents\":{docs}}}]}}").into(),
        ),
        ("/ingest", &form_type, form),
    ] {
        let resp = app
            .clone()
            .oneshot(standalone_request(uri, content_type, body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE, "{uri}");
        let body = json_body(resp).await;
        assert_eq!(body["code"], "payload_too_large", "{body}");
        let error = body["error"].as_str().unwrap();
        assert!(error.contains("MAX_JSON_DECODED_MB"), "{error}");
    }
    assert!(starter.inputs().is_empty());

    // The same bytes as a file are not parsed here.
    let (content_type, form) =
        multipart_body("file", "d.json", "application/json", docs.as_bytes());
    let resp = app
        .oneshot(standalone_request("/ingest", content_type, form))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn parsed_json_is_charged_to_the_shared_budget_and_given_back() {
    let server = MockServer::start().await;
    let shared = budget(16 * MIB, MIB);
    let (app, _) = app(&server, GatewayConfig::default(), shared.clone(), false).await;
    let send = |n: usize| {
        let mut req = standalone_request("/ingest", "application/json", tiny_elements(n).into());
        let len = 3 * n + 1;
        req.headers_mut()
            .insert(CONTENT_LENGTH, axum::http::HeaderValue::from(len));
        app.clone().oneshot(req)
    };
    // 36 kB of text, about 5 MiB as documents.
    assert_eq!(send(12_000).await.unwrap().status(), StatusCode::ACCEPTED);

    // The same while others leave 4 MiB of the budget: the text fits, the values do not.
    let mut held = Vec::new();
    for _ in 0..12 {
        held.push(shared.admit(None).await.unwrap());
    }
    let resp = send(12_000).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_body(resp).await["code"], "overloaded");
    drop(held);

    // What could never fit is not a retryable 503.
    let resp = send(100_000).await.unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body = json_body(resp).await;
    let error = body["error"].as_str().unwrap();
    assert!(error.contains("MAX_INFLIGHT_UPLOAD_MB"), "{error}");

    // Nothing leaked: the whole budget is free again.
    let mut all = Vec::new();
    for _ in 0..16 {
        all.push(shared.admit(None).await.expect("the budget is free"));
    }
}
