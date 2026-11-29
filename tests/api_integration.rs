// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use kafkaloom::api::{AppState, build_router};
use kafkaloom::config_store::ConfigStore;
use kafkaloom::demo::DemoCluster;
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

fn test_app(read_only: bool) -> axum::Router {
    let tmp = std::env::temp_dir().join(format!("kafkaloom-test-{}.json", uuid::Uuid::new_v4()));
    let store = ConfigStore::load_or_init(Some(tmp), true).expect("init store");
    let state = Arc::new(AppState {
        store,
        demo: DemoCluster::new(),
        global_read_only: read_only,
    });
    build_router(state)
}

async fn json_req(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let builder = Request::builder().method(method).uri(uri);
    let req = if let Some(b) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

#[tokio::test]
async fn test_health_providers_and_embedded_ui() {
    let app = test_app(false);

    let (st, health) = json_req(&app, "GET", "/api/health", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(health["app"], "Kafkaloom");

    let (st, providers) = json_req(&app, "GET", "/api/providers", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(providers.as_array().unwrap().len() >= 10);

    // Verify embedded HTML UI is served at root
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html = String::from_utf8(resp.into_body().collect().await.unwrap().to_bytes().to_vec())
        .unwrap();
    assert!(html.contains("Kafkaloom"));
}

#[tokio::test]
async fn test_demo_cluster_full_lifecycle() {
    let app = test_app(false);

    // 1. Overview
    let (st, ov) = json_req(&app, "GET", "/api/clusters/demo-sandbox/overview", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ov["broker_count"], 3);
    assert!(ov["topic_count"].as_u64().unwrap() >= 6);

    // 2. Create Topic, Produce & Fetch Message
    let (st, _) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/topics",
        Some(json!({
            "name": "integration.events",
            "num_partitions": 3,
            "replication_factor": 2,
            "configs": { "cleanup.policy": "delete" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, prod) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/topics/integration.events/messages",
        Some(json!({
            "partition": 1,
            "key": "order-99",
            "value": "{\"amount\":42.50}",
            "headers": [{"key": "x-test", "value": "true"}],
            "repeat": 2
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(prod["produced_count"], 2);
    assert_eq!(prod["partition"], 1);

    let (st, msgs) = json_req(
        &app,
        "GET",
        "/api/clusters/demo-sandbox/topics/integration.events/messages?partition=1&filter=42.50",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(msgs.as_array().unwrap().len(), 2);

    // 2b. Clear / Purge topic messages (keep topic & partitions intact)
    let (st, purge) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/topics/integration.events/purge",
        Some(json!({ "mode": "all", "partitions": [] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(purge["estimated_deleted_records"], 2);
    assert_eq!(purge["cleared_partitions"].as_array().unwrap().len(), 3);

    let (st, after_purge) = json_req(
        &app,
        "GET",
        "/api/clusters/demo-sandbox/topics/integration.events/messages",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(after_purge.as_array().unwrap().len(), 0);

    // 3. Consumer Groups & Offset Reset
    let (st, groups) = json_req(&app, "GET", "/api/clusters/demo-sandbox/consumer-groups", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(groups.as_array().unwrap().len() >= 3);

    let (st, reset) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/consumer-groups/analytics-lakehouse-sink/reset-offsets",
        Some(json!({
            "topic": "telemetry.metrics",
            "partitions": [0, 1],
            "strategy": "latest"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(reset["updated_partitions"].as_array().unwrap().len(), 2);

    // 4. ACLs & Quotas
    let (st, acls) = json_req(&app, "GET", "/api/clusters/demo-sandbox/acls", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!acls.as_array().unwrap().is_empty());

    let (st, quotas) = json_req(&app, "GET", "/api/clusters/demo-sandbox/quotas", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!quotas.as_array().unwrap().is_empty());

    // 5. Schema Registry CRUD & Compat Check
    let (st, sr) = json_req(&app, "GET", "/api/clusters/demo-sandbox/schemas", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(sr["subject_count"].as_u64().unwrap() >= 3);

    let (st, reg) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/schemas",
        Some(json!({
            "subject": "integration.events-value",
            "schema_type": "JSON",
            "schema": "{\"type\":\"object\"}"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(reg["id"].as_i64().unwrap() > 0);

    // 6. Kafka Connect & Task Restart
    let (st, kc) = json_req(
        &app,
        "GET",
        "/api/clusters/demo-sandbox/connect/demo-connect/overview",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(kc["failed_tasks"], 1);

    let (st, _) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/connect/demo-connect/connectors/s3-events-archive-sink/tasks/1/restart",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (_, kc_after) = json_req(
        &app,
        "GET",
        "/api/clusters/demo-sandbox/connect/demo-connect/overview",
        None,
    )
    .await;
    assert_eq!(kc_after["failed_tasks"], 0);
}

#[tokio::test]
async fn test_read_only_mode_blocks_mutations() {
    let app = test_app(true);
    let (st, body) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/topics",
        Some(json!({
            "name": "blocked.topic",
            "num_partitions": 1,
            "replication_factor": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(body["code"], "READ_ONLY");

    let (st_purge, purge_body) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/topics/orders.events/purge",
        Some(json!({ "mode": "all", "partitions": [] })),
    )
    .await;
    assert_eq!(st_purge, StatusCode::FORBIDDEN);
    assert_eq!(purge_body["code"], "READ_ONLY");
}
