// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use kafkaloom::api::{AppState, build_router};
use kafkaloom::audit::AuditLogger;
use kafkaloom::auth::AuthManager;
use kafkaloom::config_store::ConfigStore;
use kafkaloom::demo::DemoCluster;
use kafkaloom::oidc::OidcManager;
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

fn test_app_with_auth(read_only: bool, auth_enabled: bool) -> axum::Router {
    let tmp = std::env::temp_dir().join(format!("kafkaloom-test-{}.json", uuid::Uuid::new_v4()));
    let tmp_users =
        std::env::temp_dir().join(format!("kafkaloom-users-{}.json", uuid::Uuid::new_v4()));
    let tmp_audit =
        std::env::temp_dir().join(format!("kafkaloom-audit-{}.jsonl", uuid::Uuid::new_v4()));
    let store = ConfigStore::load_or_init(Some(tmp), true).expect("init store");
    let auth = AuthManager::load_or_init(auth_enabled, Some(tmp_users), None).expect("init auth");
    let audit = AuditLogger::load_or_init(Some(tmp_audit)).expect("init audit");
    let state = Arc::new(AppState {
        store,
        auth,
        audit,
        oidc: OidcManager::new(None),
        demo: DemoCluster::new(),
        global_read_only: read_only,
    });
    build_router(state)
}

fn test_app(read_only: bool) -> axum::Router {
    test_app_with_auth(read_only, false)
}

async fn json_req_auth(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    bearer: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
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

async fn json_req(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    json_req_auth(app, method, uri, body, None).await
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

#[tokio::test]
async fn test_user_auth_setup_login_rbac_and_logout() {
    let app = test_app_with_auth(false, true);

    // 1. Unauthenticated requests to protected routes return 401
    let (st, _) = json_req(&app, "GET", "/api/clusters", None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // 2. Auth status reports setup_required = true
    let (st, status) = json_req(&app, "GET", "/api/auth/status", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(status["auth_enabled"], true);
    assert_eq!(status["setup_required"], true);
    assert_eq!(status["authenticated"], false);

    // 3. Initial Admin setup succeeds and returns a valid session token
    let (st, setup) = json_req(
        &app,
        "POST",
        "/api/auth/setup",
        Some(json!({
            "username": "admin",
            "display_name": "Super Admin",
            "password": "AdminPassword123!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["token"].as_str().unwrap().to_string();
    assert_eq!(setup["user"]["role"], "admin");

    // Second setup attempt is rejected with 409 Conflict
    let (st, _) = json_req(
        &app,
        "POST",
        "/api/auth/setup",
        Some(json!({ "username": "hacker", "password": "Password123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // 4. Admin can access protected routes and create a Viewer & Operator user
    let (st, clusters) = json_req_auth(&app, "GET", "/api/clusters", None, Some(&admin_tok)).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!clusters.as_array().unwrap().is_empty());

    let (st, viewer_u) = json_req_auth(
        &app,
        "POST",
        "/api/users",
        Some(json!({
            "username": "readonly_user",
            "display_name": "Viewer User",
            "password": "ViewerPassword1!",
            "role": "viewer"
        })),
        Some(&admin_tok),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(viewer_u["role"], "viewer");

    let (st, op_u) = json_req_auth(
        &app,
        "POST",
        "/api/users",
        Some(json!({
            "username": "ops_user",
            "display_name": "Ops Engineer",
            "password": "OperatorPassword1!",
            "role": "operator"
        })),
        Some(&admin_tok),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(op_u["role"], "operator");

    // 5. Viewer can read cluster data, CANNOT mutate topics or manage users
    let (st, login_v) = json_req(
        &app,
        "POST",
        "/api/auth/login",
        Some(json!({ "username": "readonly_user", "password": "ViewerPassword1!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let viewer_tok = login_v["token"].as_str().unwrap().to_string();

    let (st, _) = json_req_auth(
        &app,
        "GET",
        "/api/clusters/demo-sandbox/topics",
        None,
        Some(&viewer_tok),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_req_auth(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/topics/orders.events/purge",
        Some(json!({ "mode": "all", "partitions": [] })),
        Some(&viewer_tok),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = json_req_auth(&app, "GET", "/api/users", None, Some(&viewer_tok)).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 6. Operator can create topics, CANNOT manage app users or create cluster profiles
    let (st, login_o) = json_req(
        &app,
        "POST",
        "/api/auth/login",
        Some(json!({ "username": "ops_user", "password": "OperatorPassword1!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let op_tok = login_o["token"].as_str().unwrap().to_string();

    let (st, _) = json_req_auth(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/topics",
        Some(json!({ "name": "ops.created", "num_partitions": 2, "replication_factor": 1 })),
        Some(&op_tok),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_req_auth(&app, "GET", "/api/users", None, Some(&op_tok)).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 7. Logout invalidates the session token
    let (st, _) = json_req_auth(&app, "POST", "/api/auth/logout", None, Some(&op_tok)).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = json_req_auth(&app, "GET", "/api/clusters", None, Some(&op_tok)).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // 8. Per-Cluster RBAC: user restricted to 'local-docker' cannot access 'demo-sandbox'
    let (st, _) = json_req_auth(
        &app,
        "POST",
        "/api/users",
        Some(json!({
            "username": "scoped_user",
            "password": "ScopedPassword1!",
            "role": "operator",
            "allowed_clusters": ["local-docker"]
        })),
        Some(&admin_tok),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (_, login_scoped) = json_req(
        &app,
        "POST",
        "/api/auth/login",
        Some(json!({ "username": "scoped_user", "password": "ScopedPassword1!" })),
    )
    .await;
    let scoped_tok = login_scoped["token"].as_str().unwrap();

    let (st, scoped_clusters) =
        json_req_auth(&app, "GET", "/api/clusters", None, Some(scoped_tok)).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(scoped_clusters.as_array().unwrap().len(), 1);
    assert_eq!(scoped_clusters[0]["id"], "local-docker");

    let (st, _) = json_req_auth(
        &app,
        "GET",
        "/api/clusters/demo-sandbox/overview",
        None,
        Some(scoped_tok),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 9. Audit Log captured logins, creations, and denied access attempts
    let (st, audit_events) =
        json_req_auth(&app, "GET", "/api/audit?limit=100", None, Some(&admin_tok)).await;
    assert_eq!(st, StatusCode::OK);
    let arr = audit_events.as_array().unwrap();
    assert!(arr.len() >= 5);
    assert!(arr.iter().any(|e| e["outcome"] == "denied"));
    assert!(arr.iter().any(|e| e["action"] == "topic.create"));

    // Non-admin cannot read Audit Log
    let (st, _) = json_req_auth(&app, "GET", "/api/audit", None, Some(scoped_tok)).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn test_pii_masking_on_cluster_messages() {
    let app = test_app(false);

    // Enable PII masking on demo-sandbox
    let (st, mut prof) = json_req(&app, "GET", "/api/clusters/demo-sandbox", None).await;
    assert_eq!(st, StatusCode::OK);
    prof["pii_masking"] = json!({
        "enabled": true,
        "mode": "partial",
        "field_names": ["email", "customer_id"],
        "mask_common_patterns": true
    });
    let (st, _) = json_req(&app, "PUT", "/api/clusters/demo-sandbox", Some(prof)).await;
    assert_eq!(st, StatusCode::OK);

    // Produce a message with sensitive email and customer_id
    let (st, _) = json_req(
        &app,
        "POST",
        "/api/clusters/demo-sandbox/topics/users.profiles/messages",
        Some(json!({
            "partition": 0,
            "key": "pii-1",
            "value": "{\"customer_id\":\"cust-secret-9988\",\"email\":\"alice@example.com\",\"note\":\"ssn 123-45-6789\"}"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, msgs) = json_req(
        &app,
        "GET",
        "/api/clusters/demo-sandbox/topics/users.profiles/messages?partition=0&key_filter=pii-1",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let v = msgs[0]["value"].as_str().unwrap();
    assert!(!v.contains("alice@example.com"));
    assert!(!v.contains("cust-secret-9988"));
    assert!(!v.contains("123-45-6789"));
}
