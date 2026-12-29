//! HTTP tests for who may use a session, and for refusals during shutdown.

use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderName, Request, StatusCode};
use headless_chicken::{Browser, BrowserConfig};
use headless_chicken_testkit::FixtureServer;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::sessions::SESSIONS_PER_CLIENT;
use crate::shutdown::ShutdownCoordinator;
use crate::{ServerOptions, build_router, router_with};

fn new_browser() -> Browser {
    match Browser::new(BrowserConfig::default()) {
        Ok(browser) => browser,
        Err(browser_error) => panic!("failed to create browser: {browser_error}"),
    }
}

fn header_name(raw_name: &str) -> HeaderName {
    match raw_name.parse() {
        Ok(parsed) => parsed,
        Err(parse_error) => panic!("invalid header name `{raw_name}`: {parse_error}"),
    }
}

async fn send_json(
    app: &Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    payload: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let (builder, body) = match payload {
        Some(json_body) => (
            builder.header("content-type", "application/json"),
            Body::from(json_body.to_string()),
        ),
        None => (builder, Body::empty()),
    };
    let request = match builder.body(body) {
        Ok(built) => built,
        Err(build_error) => panic!("invalid test request: {build_error}"),
    };
    let response = match app.clone().oneshot(request).await {
        Ok(response) => response,
        Err(service_error) => panic!("router failed: {service_error}"),
    };
    let status = response.status();
    let raw_bytes = match to_bytes(response.into_body(), usize::MAX).await {
        Ok(bytes) => bytes,
        Err(body_error) => panic!("reading response body failed: {body_error}"),
    };
    let parsed = if raw_bytes.is_empty() {
        json!(null)
    } else {
        serde_json::from_slice(&raw_bytes).unwrap_or_default()
    };
    (status, parsed)
}

/// Visitors move between IPv4 and IPv6, and between Wi-Fi and mobile data.
#[tokio::test(flavor = "multi_thread")]
async fn should_keep_session_when_client_address_changes() {
    let fixture = FixtureServer::start().await;
    for rate_limit in [None, Some(30)] {
        let app = router_with(
            new_browser(),
            ServerOptions {
                rate_limit,
                client_ip_header: Some(header_name("x-client")),
                ..Default::default()
            },
        );
        let (status, created) = send_json(
            &app,
            "POST",
            "/v1/sessions",
            &[("x-client", "10.0.0.1")],
            Some(json!({ "url": fixture.url("/app").as_str(), "wait_for": "#add" })),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let session_path = format!(
            "/v1/sessions/{}",
            created["id"].as_str().unwrap_or_default()
        );

        for address in ["10.0.0.1", "2001:db8:1::1", "2001:db8:2::1", "10.0.0.2"] {
            let (step_status, extracted) = send_json(
                &app,
                "POST",
                &format!("{session_path}/steps"),
                &[("x-client", address)],
                Some(json!({ "action": "extract", "selectors": ["li.todo"] })),
            )
            .await;
            assert_eq!(step_status, StatusCode::OK, "{rate_limit:?} {address}");
            let todo_count = extracted["matches"]["li.todo"]
                .as_array()
                .map_or(0, Vec::len);
            assert_eq!(todo_count, 1, "{rate_limit:?} {address}");
        }

        let moved = [("x-client", "2001:db8:3::1")];
        let (delete_status, _) = send_json(&app, "DELETE", &session_path, &moved, None).await;
        assert_eq!(delete_status, StatusCode::NO_CONTENT, "{rate_limit:?}");
        let (gone_status, body) = send_json(&app, "DELETE", &session_path, &moved, None).await;
        assert_eq!(gone_status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["code"], "session_not_found");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn should_count_session_for_its_creator_after_use_from_another_address() {
    let app = router_with(
        new_browser(),
        ServerOptions {
            rate_limit: Some(30),
            client_ip_header: Some(header_name("x-client")),
            ..Default::default()
        },
    );
    let creator = [("x-client", "10.0.0.1")];
    let other = [("x-client", "10.0.0.2")];
    let mut last_id = String::new();
    for _ in 0..SESSIONS_PER_CLIENT {
        let (status, created) =
            send_json(&app, "POST", "/v1/sessions", &creator, Some(json!({}))).await;
        assert_eq!(status, StatusCode::CREATED);
        last_id = created["id"].as_str().unwrap_or_default().to_owned();
    }
    let session_path = format!("/v1/sessions/{last_id}");
    let (step_status, _) = send_json(
        &app,
        "POST",
        &format!("{session_path}/steps"),
        &other,
        Some(json!({ "action": "scroll" })),
    )
    .await;
    assert_eq!(step_status, StatusCode::OK);

    // Using a session from elsewhere does not free a place for its creator.
    let (refused, body) = send_json(&app, "POST", "/v1/sessions", &creator, Some(json!({}))).await;
    assert_eq!(refused, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"]["code"], "too_many_sessions");

    let (delete_status, _) = send_json(&app, "DELETE", &session_path, &other, None).await;
    assert_eq!(delete_status, StatusCode::NO_CONTENT);
    let (status, _) = send_json(&app, "POST", "/v1/sessions", &creator, Some(json!({}))).await;
    assert_eq!(status, StatusCode::CREATED);
}

#[tokio::test(flavor = "multi_thread")]
async fn should_reject_new_sessions_and_streams_once_shutdown_is_triggered() {
    let coordinator = ShutdownCoordinator::new();
    coordinator.trigger();
    let app = build_router(
        new_browser(),
        ServerOptions::default(),
        Arc::default(),
        coordinator.signal(),
    );

    let (session_status, session_body) =
        send_json(&app, "POST", "/v1/sessions", &[], Some(json!({}))).await;
    assert_eq!(session_status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(session_body["error"]["code"], "shutting_down");

    let (stream_status, stream_body) = send_json(
        &app,
        "POST",
        "/v1/stream",
        &[],
        Some(json!({ "url": "http://127.0.0.1:1/" })),
    )
    .await;
    assert_eq!(stream_status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(stream_body["error"]["code"], "shutting_down");
}
