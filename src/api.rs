// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::audit::{AuditEvent, AuditLogger, AuditQuery, infer_audit_action};
use crate::auth::{
    AuthManager, ChangePasswordRequest, CreateUserRequest, LoginRequest, PublicUser,
    SetupAdminRequest, UpdateUserRequest, build_session_cookie, clear_session_cookie,
    extract_token_from_headers,
};
use crate::avro_decode::enrich_avro_messages;
use crate::config_store::{ConfigStore, provider_presets};
use crate::demo::DemoCluster;
use crate::error::{AppError, AppResult};
use crate::integrations::kafka_connect::KafkaConnectClient;
use crate::integrations::schema_registry::SchemaRegistryClient;
use crate::kafka::KafkaClient;
use crate::masking::mask_messages;
use crate::models::{
    AclEntry, AlterConfigRequest, AlterQuotaRequest, AlterReassignmentsRequest, ClusterProfile,
    CompatibilityCheckRequest, ConnectionTestResult, CreateConnectorRequest,
    CreatePartitionsRequest, CreateTopicRequest, DeleteRecordsRequest, ElectLeadersRequest,
    FetchMessagesQuery, KafkaConnectConfig, ProduceMessageRequest, ProviderKind, PurgeTopicRequest,
    RegisterSchemaRequest, ResetOffsetsRequest, UpdateCompatibilityRequest,
    UpdateConnectorConfigRequest,
};
use crate::oidc::OidcManager;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, Path, Query, Request, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use rust_embed::Embed;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tower_http::compression::CompressionLayer;
use tower_http::cors::CorsLayer;

#[derive(Embed)]
#[folder = "web/"]
struct WebAssets;

pub struct AppState {
    pub store: ConfigStore,
    pub auth: AuthManager,
    pub audit: AuditLogger,
    pub oidc: OidcManager,
    pub demo: DemoCluster,
    pub global_read_only: bool,
}

#[derive(Debug, Clone)]
pub struct CurrentUser(pub Option<PublicUser>);

impl AppState {
    async fn resolve_profile(&self, id: &str) -> AppResult<ClusterProfile> {
        self.store.get(id).await
    }

    fn ensure_writable(&self, profile: &ClusterProfile, action: &str) -> AppResult<()> {
        if self.global_read_only || profile.read_only {
            return Err(AppError::ReadOnly(format!(
                "Cannot {action}: cluster '{}' is in read-only mode",
                profile.name
            )));
        }
        Ok(())
    }

    fn schema_client(&self, profile: &ClusterProfile) -> AppResult<SchemaRegistryClient> {
        let cfg = profile.schema_registry.clone().ok_or_else(|| {
            AppError::BadRequest(format!(
                "No Schema Registry configured for cluster '{}'",
                profile.name
            ))
        })?;
        SchemaRegistryClient::new(cfg)
    }

    fn connect_client(
        &self,
        profile: &ClusterProfile,
        connect_name: &str,
    ) -> AppResult<KafkaConnectClient> {
        let cfg = profile
            .kafka_connect
            .iter()
            .find(|c| c.name == connect_name)
            .cloned()
            .ok_or_else(|| {
                AppError::NotFound(format!(
                    "Kafka Connect cluster '{connect_name}' not found on '{}'",
                    profile.name
                ))
            })?;
        KafkaConnectClient::new(cfg)
    }
}

pub fn build_router(state: Arc<AppState>) -> Router {
    let public_api = Router::new()
        .route("/health", get(health))
        .route("/auth/status", get(auth_status))
        .route("/auth/setup", post(auth_setup))
        .route("/auth/login", post(auth_login))
        .route("/auth/logout", post(auth_logout))
        .route("/auth/oidc/login", get(auth_oidc_login))
        .route("/auth/oidc/callback", get(auth_oidc_callback));

    let protected_api = Router::new()
        // Authenticated User, Admin User Management & Audit Log
        .route("/auth/me", get(auth_me))
        .route("/auth/change-password", post(auth_change_password))
        .route("/users", get(list_users).post(create_user))
        .route("/users/{id}", put(update_user).delete(delete_user))
        .route("/audit", get(get_audit_log).delete(clear_audit_log))
        // Presets & Cluster Profiles
        .route("/providers", get(get_providers))
        .route("/clusters", get(list_clusters).post(save_cluster))
        .route("/clusters/test", post(test_cluster_connection))
        .route(
            "/clusters/{id}",
            get(get_cluster).put(update_cluster).delete(delete_cluster),
        )
        // Cluster Overview, Brokers & Maintenance
        .route("/clusters/{id}/overview", get(cluster_overview))
        .route(
            "/clusters/{id}/brokers/{broker_id}/configs",
            get(get_broker_configs).put(alter_broker_configs),
        )
        .route("/clusters/{id}/log-dirs", get(get_log_dirs))
        .route(
            "/clusters/{id}/reassignments",
            get(list_reassignments).post(alter_reassignments),
        )
        .route("/clusters/{id}/elect-leaders", post(elect_leaders))
        // Topics & Messages
        .route("/clusters/{id}/topics", get(list_topics).post(create_topic))
        .route(
            "/clusters/{id}/topics/{topic}",
            get(get_topic_detail).delete(delete_topic),
        )
        .route(
            "/clusters/{id}/topics/{topic}/partitions",
            post(create_partitions),
        )
        .route(
            "/clusters/{id}/topics/{topic}/configs",
            put(alter_topic_configs),
        )
        .route(
            "/clusters/{id}/topics/{topic}/records",
            delete(delete_records),
        )
        .route("/clusters/{id}/topics/{topic}/purge", post(purge_topic))
        .route(
            "/clusters/{id}/topics/{topic}/messages",
            get(fetch_messages).post(produce_message),
        )
        .route("/clusters/{id}/topics/{topic}/tail", get(tail_messages_ws))
        // Consumer Groups
        .route("/clusters/{id}/consumer-groups", get(list_consumer_groups))
        .route(
            "/clusters/{id}/consumer-groups/{group_id}",
            get(get_consumer_group).delete(delete_consumer_group),
        )
        .route(
            "/clusters/{id}/consumer-groups/{group_id}/reset-offsets",
            post(reset_consumer_group_offsets),
        )
        // ACLs & Quotas
        .route(
            "/clusters/{id}/acls",
            get(list_acls).post(create_acl).delete(delete_acl),
        )
        .route("/clusters/{id}/quotas", get(list_quotas).put(alter_quota))
        // Schema Registry
        .route(
            "/clusters/{id}/schemas",
            get(schema_overview).post(register_schema),
        )
        .route(
            "/clusters/{id}/schemas/compatibility",
            put(update_global_compat),
        )
        .route(
            "/clusters/{id}/schemas/ids/{schema_id}",
            get(get_schema_by_id),
        )
        .route(
            "/clusters/{id}/schemas/subjects/{subject}",
            delete(delete_schema_subject),
        )
        .route(
            "/clusters/{id}/schemas/subjects/{subject}/versions/{version}",
            get(get_schema_version).delete(delete_schema_version),
        )
        .route(
            "/clusters/{id}/schemas/subjects/{subject}/compatibility",
            post(check_schema_compat).put(update_subject_compat),
        )
        // Kafka Connect
        .route("/clusters/{id}/connect", get(list_connect_clusters))
        .route(
            "/clusters/{id}/connect/{connect_name}/overview",
            get(connect_overview),
        )
        .route(
            "/clusters/{id}/connect/{connect_name}/connectors",
            post(connect_create),
        )
        .route(
            "/clusters/{id}/connect/{connect_name}/connectors/{name}",
            put(connect_update).delete(connect_delete),
        )
        .route(
            "/clusters/{id}/connect/{connect_name}/connectors/{name}/pause",
            post(connect_pause),
        )
        .route(
            "/clusters/{id}/connect/{connect_name}/connectors/{name}/resume",
            post(connect_resume),
        )
        .route(
            "/clusters/{id}/connect/{connect_name}/connectors/{name}/restart",
            post(connect_restart),
        )
        .route(
            "/clusters/{id}/connect/{connect_name}/connectors/{name}/tasks/{task_id}/restart",
            post(connect_restart_task),
        )
        .layer(middleware::from_fn_with_state(state.clone(), require_auth));

    let api = public_api.merge(protected_api);

    Router::new()
        .nest("/api", api)
        .fallback(serve_static)
        .layer(CorsLayer::permissive())
        .layer(CompressionLayer::new())
        .with_state(state)
}

async fn require_auth(
    State(st): State<Arc<AppState>>,
    mut req: Request,
    next: Next,
) -> Result<Response, AppError> {
    let raw_path = req.uri().path().to_string();
    let path = raw_path
        .strip_prefix("/api")
        .unwrap_or(&raw_path)
        .to_string();
    let method_str = req.method().to_string();
    let is_mutating = matches!(
        *req.method(),
        Method::POST | Method::PUT | Method::DELETE | Method::PATCH
    );

    if !st.auth.enabled {
        req.extensions_mut().insert(CurrentUser(None));
        let resp = next.run(req).await;
        if is_mutating && path != "/clusters/test" {
            let (action, cluster_id) = infer_audit_action(&method_str, &path);
            let status = resp.status().as_u16();
            st.audit
                .record(AuditEvent {
                    id: uuid::Uuid::new_v4().to_string(),
                    timestamp: chrono::Utc::now(),
                    username: "anonymous".into(),
                    role: "local".into(),
                    action,
                    method: method_str,
                    path,
                    cluster_id,
                    status_code: status,
                    outcome: if status < 400 { "success" } else { "error" }.into(),
                    details: None,
                })
                .await;
        }
        return Ok(resp);
    }

    let token = extract_token_from_headers(req.headers())
        .ok_or_else(|| AppError::Auth("Authentication required. Please sign in.".into()))?;
    let user = st
        .auth
        .resolve_session(&token)
        .await
        .ok_or_else(|| AppError::Auth("Session expired or invalid. Please sign in again.".into()))?;

    let method = req.method().clone();
    let role_str = format!("{:?}", user.role).to_lowercase();

    // Helper to record denied access attempts
    let record_denied = |action: &str, cluster_id: Option<String>, reason: &str| {
        let ev = AuditEvent {
            id: uuid::Uuid::new_v4().to_string(),
            timestamp: chrono::Utc::now(),
            username: user.username.clone(),
            role: role_str.clone(),
            action: action.to_string(),
            method: method_str.clone(),
            path: path.clone(),
            cluster_id,
            status_code: 403,
            outcome: "denied".into(),
            details: Some(reason.to_string()),
        };
        ev
    };

    // Admin-only routes: User management, Audit Log & cluster connection mutations
    if path.starts_with("/users") || path.starts_with("/audit") {
        if !user.role.is_admin() {
            let (act, cid) = infer_audit_action(&method_str, &path);
            st.audit
                .record(record_denied(&act, cid, "Admin role required"))
                .await;
            return Err(AppError::Forbidden(
                "Administrator role is required for this endpoint".into(),
            ));
        }
    }
    if (path == "/clusters" && method == Method::POST)
        || (path.starts_with("/clusters/")
            && !path.starts_with("/clusters/test")
            && path.matches('/').count() == 2
            && matches!(method, Method::PUT | Method::DELETE))
    {
        if !user.role.is_admin() {
            let (act, cid) = infer_audit_action(&method_str, &path);
            st.audit
                .record(record_denied(&act, cid, "Admin role required"))
                .await;
            return Err(AppError::Forbidden(
                "Administrator role is required to modify cluster connections".into(),
            ));
        }
    }

    // Per-cluster RBAC enforcement
    if let Some(rest) = path.strip_prefix("/clusters/") {
        if let Some(cid) = rest.split('/').next() {
            if !cid.is_empty() && cid != "test" && !user.can_access_cluster(cid) {
                let (act, _) = infer_audit_action(&method_str, &path);
                st.audit
                    .record(record_denied(
                        &act,
                        Some(cid.to_string()),
                        "Cluster not in user's allowed_clusters",
                    ))
                    .await;
                return Err(AppError::Forbidden(format!(
                    "Your account does not have permission to access cluster '{cid}'"
                )));
            }
        }
    }

    // Viewer role is strictly read-only across all cluster operations
    if is_mutating
        && path != "/auth/change-password"
        && path != "/clusters/test"
        && !user.role.can_write()
    {
        let (act, cid) = infer_audit_action(&method_str, &path);
        st.audit
            .record(record_denied(&act, cid, "Viewer role is read-only"))
            .await;
        return Err(AppError::Forbidden(
            "Viewer role is read-only; Operator or Admin role is required for write operations"
                .into(),
        ));
    }

    let uname = user.username.clone();
    req.extensions_mut().insert(CurrentUser(Some(user)));
    let resp = next.run(req).await;

    if is_mutating && path != "/clusters/test" {
        let (action, cluster_id) = infer_audit_action(&method_str, &path);
        let status = resp.status().as_u16();
        st.audit
            .record(AuditEvent {
                id: uuid::Uuid::new_v4().to_string(),
                timestamp: chrono::Utc::now(),
                username: uname,
                role: role_str,
                action,
                method: method_str,
                path,
                cluster_id,
                status_code: status,
                outcome: if status < 400 {
                    "success"
                } else if status == 403 {
                    "denied"
                } else {
                    "error"
                }
                .into(),
                details: None,
            })
            .await;
    }

    Ok(resp)
}

async fn serve_static(uri: Uri) -> Response {
    let raw_path = uri.path().trim_start_matches('/');
    let path = if raw_path.is_empty() {
        "index.html"
    } else {
        raw_path
    };

    if let Some(file) = WebAssets::get(path) {
        let mime = mime_guess::from_path(path).first_or_octet_stream();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, mime.as_ref())],
            file.data.into_owned(),
        )
            .into_response();
    }

    // SPA fallback to index.html
    if let Some(index) = WebAssets::get("index.html") {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            index.data.into_owned(),
        )
            .into_response();
    }

    (StatusCode::NOT_FOUND, "Web assets not found").into_response()
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn health(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!({
        "status": "ok",
        "app": "Kafkaloom",
        "version": env!("CARGO_PKG_VERSION"),
        "read_only": st.global_read_only,
        "auth_enabled": st.auth.enabled,
        "setup_required": st.auth.setup_required().await,
        "config_path": st.store.config_path().display().to_string(),
    }))
}

// ---------------------------------------------------------------------------
// App Authentication & User Management Handlers
// ---------------------------------------------------------------------------

async fn auth_status(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Json<Value> {
    if !st.auth.enabled {
        return Json(json!({
            "auth_enabled": false,
            "setup_required": false,
            "authenticated": true,
            "user": null,
        }));
    }

    let setup_required = st.auth.setup_required().await;
    let user = match extract_token_from_headers(&headers) {
        Some(tok) => st.auth.resolve_session(&tok).await,
        None => None,
    };

    Json(json!({
        "auth_enabled": true,
        "setup_required": setup_required,
        "authenticated": user.is_some(),
        "user": user,
        "oidc": st.oidc.public_info(),
    }))
}

async fn auth_oidc_login(State(st): State<Arc<AppState>>) -> AppResult<Redirect> {
    let url = st.oidc.start_authorize_url().await?;
    Ok(Redirect::temporary(&url))
}

#[derive(Deserialize)]
struct OidcCallbackQuery {
    code: String,
    state: String,
}

async fn auth_oidc_callback(
    State(st): State<Arc<AppState>>,
    Query(q): Query<OidcCallbackQuery>,
) -> AppResult<Response> {
    let identity = st.oidc.exchange_code(&q.code, &q.state).await?;
    let (user, token) = st
        .auth
        .login_or_provision_oidc(identity.username, identity.display_name, identity.role)
        .await?;
    st.audit
        .record(AuditEvent {
            id: uuid::Uuid::new_v4().to_string(),
            timestamp: chrono::Utc::now(),
            username: user.username.clone(),
            role: format!("{:?}", user.role).to_lowercase(),
            action: "auth.oidc_login".into(),
            method: "GET".into(),
            path: "/auth/oidc/callback".into(),
            cluster_id: None,
            status_code: 302,
            outcome: "success".into(),
            details: Some(st.oidc.public_info().provider_name),
        })
        .await;
    let mut resp = Redirect::temporary("/").into_response();
    resp.headers_mut().insert(
        header::SET_COOKIE,
        build_session_cookie(&token).parse().unwrap(),
    );
    Ok(resp)
}

async fn get_audit_log(
    State(st): State<Arc<AppState>>,
    Query(q): Query<AuditQuery>,
) -> Json<Vec<AuditEvent>> {
    Json(st.audit.query(&q).await)
}

async fn clear_audit_log(State(st): State<Arc<AppState>>) -> AppResult<Json<Value>> {
    st.audit.clear().await?;
    Ok(Json(json!({ "ok": true })))
}

async fn auth_setup(
    State(st): State<Arc<AppState>>,
    Json(req): Json<SetupAdminRequest>,
) -> AppResult<Response> {
    if !st.auth.enabled {
        return Err(AppError::BadRequest(
            "Authentication is disabled on this server".into(),
        ));
    }
    let (user, token) = st.auth.setup_initial_admin(req).await?;
    st.audit
        .record(AuditEvent {
            id: uuid::Uuid::new_v4().to_string(),
            timestamp: chrono::Utc::now(),
            username: user.username.clone(),
            role: "admin".into(),
            action: "auth.setup_admin".into(),
            method: "POST".into(),
            path: "/auth/setup".into(),
            cluster_id: None,
            status_code: 200,
            outcome: "success".into(),
            details: None,
        })
        .await;
    let mut resp = Json(json!({
        "authenticated": true,
        "user": user,
        "token": token,
    }))
    .into_response();
    resp.headers_mut().insert(
        header::SET_COOKIE,
        build_session_cookie(&token).parse().unwrap(),
    );
    Ok(resp)
}

async fn auth_login(
    State(st): State<Arc<AppState>>,
    Json(req): Json<LoginRequest>,
) -> AppResult<Response> {
    if !st.auth.enabled {
        return Err(AppError::BadRequest(
            "Authentication is disabled on this server".into(),
        ));
    }
    let attempted_user = req.username.clone();
    let (user, token) = match st.auth.login(req).await {
        Ok(ok) => ok,
        Err(e) => {
            st.audit
                .record(AuditEvent {
                    id: uuid::Uuid::new_v4().to_string(),
                    timestamp: chrono::Utc::now(),
                    username: attempted_user,
                    role: "unknown".into(),
                    action: "auth.login".into(),
                    method: "POST".into(),
                    path: "/auth/login".into(),
                    cluster_id: None,
                    status_code: 401,
                    outcome: "denied".into(),
                    details: Some(e.to_string()),
                })
                .await;
            return Err(e);
        }
    };
    st.audit
        .record(AuditEvent {
            id: uuid::Uuid::new_v4().to_string(),
            timestamp: chrono::Utc::now(),
            username: user.username.clone(),
            role: format!("{:?}", user.role).to_lowercase(),
            action: "auth.login".into(),
            method: "POST".into(),
            path: "/auth/login".into(),
            cluster_id: None,
            status_code: 200,
            outcome: "success".into(),
            details: None,
        })
        .await;
    let mut resp = Json(json!({
        "authenticated": true,
        "user": user,
        "token": token,
    }))
    .into_response();
    resp.headers_mut().insert(
        header::SET_COOKIE,
        build_session_cookie(&token).parse().unwrap(),
    );
    Ok(resp)
}

async fn auth_logout(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Some(tok) = extract_token_from_headers(&headers) {
        st.auth.logout(&tok).await;
    }
    let mut resp = Json(json!({ "ok": true })).into_response();
    resp.headers_mut()
        .insert(header::SET_COOKIE, clear_session_cookie().parse().unwrap());
    resp
}

async fn auth_me(Extension(CurrentUser(user)): Extension<CurrentUser>) -> Json<Value> {
    Json(json!({ "user": user }))
}

async fn auth_change_password(
    State(st): State<Arc<AppState>>,
    Extension(CurrentUser(user)): Extension<CurrentUser>,
    headers: HeaderMap,
    Json(req): Json<ChangePasswordRequest>,
) -> AppResult<Json<Value>> {
    let u = user.ok_or_else(|| AppError::BadRequest("Authentication is disabled".into()))?;
    let cur_tok = extract_token_from_headers(&headers);
    st.auth
        .change_own_password(&u.id, cur_tok.as_deref(), req)
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn list_users(State(st): State<Arc<AppState>>) -> Json<Vec<PublicUser>> {
    Json(st.auth.list_users().await)
}

async fn create_user(
    State(st): State<Arc<AppState>>,
    Json(req): Json<CreateUserRequest>,
) -> AppResult<Json<PublicUser>> {
    Ok(Json(st.auth.create_user(req).await?))
}

async fn update_user(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<UpdateUserRequest>,
) -> AppResult<Json<PublicUser>> {
    Ok(Json(st.auth.update_user(&id, req).await?))
}

async fn delete_user(
    State(st): State<Arc<AppState>>,
    Extension(CurrentUser(acting)): Extension<CurrentUser>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let acting_id = acting.map(|u| u.id).unwrap_or_default();
    st.auth.delete_user(&id, &acting_id).await?;
    Ok(Json(json!({ "deleted": id })))
}

async fn get_providers() -> Json<Value> {
    Json(json!(provider_presets()))
}

async fn list_clusters(
    State(st): State<Arc<AppState>>,
    Extension(CurrentUser(user)): Extension<CurrentUser>,
) -> Json<Vec<ClusterProfile>> {
    let all = st.store.list().await;
    let filtered = match user {
        Some(u) => all
            .into_iter()
            .filter(|c| u.can_access_cluster(&c.id))
            .collect(),
        None => all,
    };
    Json(filtered)
}

async fn get_cluster(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<ClusterProfile>> {
    Ok(Json(st.resolve_profile(&id).await?))
}

async fn save_cluster(
    State(st): State<Arc<AppState>>,
    Json(profile): Json<ClusterProfile>,
) -> AppResult<Json<ClusterProfile>> {
    Ok(Json(st.store.upsert(profile).await?))
}

async fn update_cluster(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(mut profile): Json<ClusterProfile>,
) -> AppResult<Json<ClusterProfile>> {
    profile.id = id;
    Ok(Json(st.store.upsert(profile).await?))
}

async fn delete_cluster(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    st.store.delete(&id).await?;
    Ok(Json(json!({ "deleted": id })))
}

async fn test_cluster_connection(
    State(st): State<Arc<AppState>>,
    Json(profile): Json<ClusterProfile>,
) -> Json<ConnectionTestResult> {
    if profile.provider == ProviderKind::Demo {
        return Json(st.demo.test_connection().await);
    }
    let client = KafkaClient::new(profile.clone());
    let mut res = client.test_connection().await;

    if let Some(sr_cfg) = &profile.schema_registry {
        if !sr_cfg.url.trim().is_empty() {
            let ok = match SchemaRegistryClient::new(sr_cfg.clone()) {
                Ok(c) => c.ping().await,
                Err(_) => false,
            };
            res.schema_registry_ok = Some(ok);
        }
    }
    for kc in &profile.kafka_connect {
        if !kc.url.trim().is_empty() {
            let ok = match KafkaConnectClient::new(kc.clone()) {
                Ok(c) => c.ping().await,
                Err(_) => false,
            };
            res.connect_clusters_ok.push((kc.name.clone(), ok));
        }
    }
    Json(res)
}

async fn cluster_overview(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(
            st.demo
                .overview(st.global_read_only || profile.read_only)
                .await
        )));
    }
    let mut ov = KafkaClient::new(profile.clone()).cluster_overview().await?;
    ov.read_only = st.global_read_only || profile.read_only;
    Ok(Json(json!(ov)))
}

async fn get_broker_configs(
    State(st): State<Arc<AppState>>,
    Path((id, broker_id)): Path<(String, i32)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.get_broker_configs(broker_id).await?)));
    }
    Ok(Json(json!(
        KafkaClient::new(profile).get_broker_configs(broker_id).await?
    )))
}

async fn alter_broker_configs(
    State(st): State<Arc<AppState>>,
    Path((id, broker_id)): Path<(String, i32)>,
    Json(req): Json<AlterConfigRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "alter broker configs")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.alter_broker_configs(broker_id, &req).await?;
    } else {
        KafkaClient::new(profile)
            .alter_broker_configs(broker_id, &req)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn get_log_dirs(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.describe_log_dirs().await)));
    }
    Ok(Json(json!(
        KafkaClient::new(profile).describe_log_dirs().await?
    )))
}

async fn list_reassignments(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.list_reassignments().await)));
    }
    Ok(Json(json!(
        KafkaClient::new(profile).list_reassignments().await?
    )))
}

async fn alter_reassignments(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<AlterReassignmentsRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "reassign partitions")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.alter_reassignments(&req).await?;
    } else {
        KafkaClient::new(profile).alter_reassignments(&req).await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn elect_leaders(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ElectLeadersRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "elect leaders")?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.elect_leaders(&req).await)));
    }
    Ok(Json(json!(
        KafkaClient::new(profile).elect_leaders(&req).await?
    )))
}

// ---------------------------------------------------------------------------
// Topics & Messages
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
struct ListTopicsQuery {
    #[serde(default)]
    include_internal: bool,
}

async fn list_topics(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ListTopicsQuery>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.list_topics(q.include_internal).await)));
    }
    Ok(Json(json!(
        KafkaClient::new(profile).list_topics(q.include_internal).await?
    )))
}

async fn get_topic_detail(
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.get_topic_detail(&topic).await?)));
    }
    Ok(Json(json!(
        KafkaClient::new(profile).get_topic_detail(&topic).await?
    )))
}

async fn create_topic(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<CreateTopicRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "create topic")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.create_topic(&req).await?;
    } else {
        KafkaClient::new(profile).create_topic(&req).await?;
    }
    Ok(Json(json!({ "ok": true, "name": req.name })))
}

async fn delete_topic(
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "delete topic")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.delete_topic(&topic).await?;
    } else {
        KafkaClient::new(profile).delete_topic(&topic).await?;
    }
    Ok(Json(json!({ "ok": true, "deleted": topic })))
}

async fn create_partitions(
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
    Json(req): Json<CreatePartitionsRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "add partitions")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.create_partitions(&topic, &req).await?;
    } else {
        KafkaClient::new(profile)
            .create_partitions(&topic, &req)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn alter_topic_configs(
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
    Json(req): Json<AlterConfigRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "alter topic configs")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.alter_topic_configs(&topic, &req).await?;
    } else {
        KafkaClient::new(profile)
            .alter_topic_configs(&topic, &req)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn delete_records(
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
    Json(req): Json<DeleteRecordsRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "delete records")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.delete_records(&topic, &req).await?;
    } else {
        KafkaClient::new(profile)
            .delete_records(&topic, &req)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn purge_topic(
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
    Json(req): Json<PurgeTopicRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "clear topic messages")?;
    let res = if profile.provider == ProviderKind::Demo {
        st.demo.purge_topic(&topic, &req).await?
    } else {
        KafkaClient::new(profile).purge_topic(&topic, &req).await?
    };
    Ok(Json(json!(res)))
}

async fn fetch_messages(
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
    Query(query): Query<FetchMessagesQuery>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    let mut messages = if profile.provider == ProviderKind::Demo {
        st.demo.fetch_messages(&topic, &query).await?
    } else {
        let mut msgs = KafkaClient::new(profile.clone())
            .fetch_messages(&topic, &query)
            .await?;
        if let Ok(sr) = st.schema_client(&profile) {
            enrich_avro_messages(&mut msgs, &sr).await;
        }
        msgs
    };
    mask_messages(&mut messages, &profile.pii_masking);
    Ok(Json(json!(messages)))
}

async fn produce_message(
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
    Json(req): Json<ProduceMessageRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "produce messages")?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(
            st.demo.produce_message(&topic, &req).await?
        )));
    }
    Ok(Json(json!(
        KafkaClient::new(profile)
            .produce_message(&topic, &req)
            .await?
    )))
}

#[derive(Deserialize, Default)]
struct TailQuery {
    partition: Option<i32>,
    filter: Option<String>,
}

async fn tail_messages_ws(
    ws: WebSocketUpgrade,
    State(st): State<Arc<AppState>>,
    Path((id, topic)): Path<(String, String)>,
    Query(q): Query<TailQuery>,
) -> Response {
    ws.on_upgrade(move |socket| handle_tail_ws(socket, st, id, topic, q))
}

async fn handle_tail_ws(
    socket: WebSocket,
    st: Arc<AppState>,
    cluster_id: String,
    topic: String,
    q: TailQuery,
) {
    let (mut sender, mut receiver) = socket.split();
    let Ok(profile) = st.resolve_profile(&cluster_id).await else {
        let _ = sender
            .send(WsMessage::Text(
                json!({ "type": "error", "message": "Cluster not found" })
                    .to_string()
                    .into(),
            ))
            .await;
        return;
    };

    let _ = sender
        .send(WsMessage::Text(
            json!({ "type": "connected", "topic": topic })
                .to_string()
                .into(),
        ))
        .await;

    let mut seen_offsets: HashMap<i32, i64> = HashMap::new();
    let is_demo = profile.provider == ProviderKind::Demo;

    // Initialize high watermarks for live cluster so we only stream new records
    if !is_demo {
        if let Ok(detail) = KafkaClient::new(profile.clone())
            .get_topic_detail(&topic)
            .await
        {
            for p in detail.partitions {
                seen_offsets.insert(p.partition_id, p.latest_offset);
            }
        }
    }

    let mut interval = tokio::time::interval(Duration::from_millis(1200));

    loop {
        tokio::select! {
            incoming = receiver.next() => {
                match incoming {
                    Some(Ok(WsMessage::Close(_))) | None => break,
                    _ => {}
                }
            }
            _ = interval.tick() => {
                if is_demo {
                    if let Ok(mut msg) = st.demo.emit_live_message(&topic).await {
                        if q.partition.map(|p| p != msg.partition).unwrap_or(false) {
                            continue;
                        }
                        if let Some(ref flt) = q.filter {
                            let fl = flt.to_lowercase();
                            if !fl.is_empty()
                                && !msg.value.as_deref().unwrap_or("").to_lowercase().contains(&fl)
                                && !msg.key.as_deref().unwrap_or("").to_lowercase().contains(&fl)
                            {
                                continue;
                            }
                        }
                        mask_messages(std::slice::from_mut(&mut msg), &profile.pii_masking);
                        let payload = json!({ "type": "message", "data": msg }).to_string();
                        if sender.send(WsMessage::Text(payload.into())).await.is_err() {
                            break;
                        }
                    }
                } else {
                    let client = KafkaClient::new(profile.clone());
                    let query = FetchMessagesQuery {
                        seek: "latest".into(),
                        partition: q.partition,
                        offset: None,
                        timestamp_ms: None,
                        limit: 50,
                        filter: q.filter.clone(),
                        key_filter: None,
                    };
                    if let Ok(mut msgs) = client.fetch_messages(&topic, &query).await {
                        if let Ok(sr) = st.schema_client(&profile) {
                            enrich_avro_messages(&mut msgs, &sr).await;
                        }
                        mask_messages(&mut msgs, &profile.pii_masking);
                        msgs.sort_by_key(|m| (m.partition, m.offset));
                        for msg in msgs {
                            let last = *seen_offsets.get(&msg.partition).unwrap_or(&-1);
                            if msg.offset >= last {
                                seen_offsets.insert(msg.partition, msg.offset + 1);
                                let payload = json!({ "type": "message", "data": msg }).to_string();
                                if sender.send(WsMessage::Text(payload.into())).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Consumer Groups
// ---------------------------------------------------------------------------

async fn list_consumer_groups(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.list_consumer_groups().await)));
    }
    Ok(Json(json!(
        KafkaClient::new(profile).list_consumer_groups().await?
    )))
}

async fn get_consumer_group(
    State(st): State<Arc<AppState>>,
    Path((id, group_id)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(
            st.demo.get_consumer_group_detail(&group_id).await?
        )));
    }
    Ok(Json(json!(
        KafkaClient::new(profile)
            .get_consumer_group_detail(&group_id)
            .await?
    )))
}

async fn reset_consumer_group_offsets(
    State(st): State<Arc<AppState>>,
    Path((id, group_id)): Path<(String, String)>,
    Json(req): Json<ResetOffsetsRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "reset consumer group offsets")?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.reset_offsets(&group_id, &req).await?)));
    }
    Ok(Json(json!(
        KafkaClient::new(profile)
            .reset_consumer_group_offsets(&group_id, &req)
            .await?
    )))
}

async fn delete_consumer_group(
    State(st): State<Arc<AppState>>,
    Path((id, group_id)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "delete consumer group")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.delete_group(&group_id).await?;
    } else {
        KafkaClient::new(profile)
            .delete_consumer_group(&group_id)
            .await?;
    }
    Ok(Json(json!({ "ok": true, "deleted": group_id })))
}

// ---------------------------------------------------------------------------
// ACLs & Quotas
// ---------------------------------------------------------------------------

async fn list_acls(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.list_acls().await)));
    }
    Ok(Json(json!(KafkaClient::new(profile).list_acls().await?)))
}

async fn create_acl(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(entry): Json<AclEntry>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "create ACL")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.create_acl(entry).await;
    } else {
        KafkaClient::new(profile).create_acl(&entry).await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn delete_acl(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(entry): Json<AclEntry>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "delete ACL")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.delete_acl(&entry).await;
    } else {
        KafkaClient::new(profile).delete_acl(&entry).await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn list_quotas(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.list_quotas().await)));
    }
    Ok(Json(json!(KafkaClient::new(profile).list_quotas().await?)))
}

async fn alter_quota(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<AlterQuotaRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "alter client quotas")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.alter_quota(&req).await;
    } else {
        KafkaClient::new(profile).alter_quota(&req).await?;
    }
    Ok(Json(json!({ "ok": true })))
}

// ---------------------------------------------------------------------------
// Schema Registry
// ---------------------------------------------------------------------------

async fn schema_overview(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.schema_overview().await)));
    }
    Ok(Json(json!(st.schema_client(&profile)?.overview().await?)))
}

async fn get_schema_version(
    State(st): State<Arc<AppState>>,
    Path((id, subject, version)): Path<(String, String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(
            st.demo.schema_version(&subject, &version).await?
        )));
    }
    Ok(Json(json!(
        st.schema_client(&profile)?
            .get_version(&subject, &version)
            .await?
    )))
}

async fn get_schema_by_id(
    State(st): State<Arc<AppState>>,
    Path((id, schema_id)): Path<(String, i32)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(st.demo.schema_by_id(schema_id).await?));
    }
    Ok(Json(
        st.schema_client(&profile)?
            .get_schema_by_id(schema_id)
            .await?,
    ))
}

async fn register_schema(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<RegisterSchemaRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "register schema")?;
    let schema_id = if profile.provider == ProviderKind::Demo {
        st.demo.register_schema(&req).await?
    } else {
        st.schema_client(&profile)?.register_schema(&req).await?
    };
    Ok(Json(json!({ "id": schema_id })))
}

async fn check_schema_compat(
    State(st): State<Arc<AppState>>,
    Path((id, subject)): Path<(String, String)>,
    Json(req): Json<CompatibilityCheckRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.check_compat(&subject, &req).await)));
    }
    Ok(Json(json!(
        st.schema_client(&profile)?
            .check_compatibility(&subject, &req)
            .await?
    )))
}

async fn update_global_compat(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<UpdateCompatibilityRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "update schema compatibility")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.set_global_compat(&req.compatibility).await;
    } else {
        st.schema_client(&profile)?
            .update_global_compatibility(&req.compatibility)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn update_subject_compat(
    State(st): State<Arc<AppState>>,
    Path((id, subject)): Path<(String, String)>,
    Json(req): Json<UpdateCompatibilityRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "update subject compatibility")?;
    if profile.provider == ProviderKind::Demo {
        st.demo
            .set_subject_compat(&subject, &req.compatibility)
            .await;
    } else {
        st.schema_client(&profile)?
            .update_subject_compatibility(&subject, &req.compatibility)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn delete_schema_subject(
    State(st): State<Arc<AppState>>,
    Path((id, subject)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "delete schema subject")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.delete_schema_subject(&subject).await?;
    } else {
        st.schema_client(&profile)?.delete_subject(&subject).await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn delete_schema_version(
    State(st): State<Arc<AppState>>,
    Path((id, subject, version)): Path<(String, String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "delete schema version")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.delete_schema_version(&subject, &version).await?;
    } else {
        st.schema_client(&profile)?
            .delete_version(&subject, &version)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

// ---------------------------------------------------------------------------
// Kafka Connect
// ---------------------------------------------------------------------------

async fn list_connect_clusters(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> AppResult<Json<Vec<KafkaConnectConfig>>> {
    let profile = st.resolve_profile(&id).await?;
    Ok(Json(profile.kafka_connect))
}

async fn connect_overview(
    State(st): State<Arc<AppState>>,
    Path((id, connect_name)): Path<(String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(json!(st.demo.connect_overview().await)));
    }
    Ok(Json(json!(
        st.connect_client(&profile, &connect_name)?
            .overview()
            .await?
    )))
}

async fn connect_create(
    State(st): State<Arc<AppState>>,
    Path((id, connect_name)): Path<(String, String)>,
    Json(req): Json<CreateConnectorRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "create connector")?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(st.demo.connect_create(&req).await?));
    }
    Ok(Json(
        st.connect_client(&profile, &connect_name)?
            .create_connector(&req)
            .await?,
    ))
}

async fn connect_update(
    State(st): State<Arc<AppState>>,
    Path((id, connect_name, name)): Path<(String, String, String)>,
    Json(req): Json<UpdateConnectorConfigRequest>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "update connector")?;
    if profile.provider == ProviderKind::Demo {
        return Ok(Json(st.demo.connect_update(&name, &req.config).await?));
    }
    Ok(Json(
        st.connect_client(&profile, &connect_name)?
            .update_connector_config(&name, &req.config)
            .await?,
    ))
}

async fn connect_delete(
    State(st): State<Arc<AppState>>,
    Path((id, connect_name, name)): Path<(String, String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "delete connector")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.connect_action(&name, "delete", None).await?;
    } else {
        st.connect_client(&profile, &connect_name)?
            .delete_connector(&name)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn connect_pause(
    State(st): State<Arc<AppState>>,
    Path((id, connect_name, name)): Path<(String, String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "pause connector")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.connect_action(&name, "pause", None).await?;
    } else {
        st.connect_client(&profile, &connect_name)?
            .pause_connector(&name)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn connect_resume(
    State(st): State<Arc<AppState>>,
    Path((id, connect_name, name)): Path<(String, String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "resume connector")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.connect_action(&name, "resume", None).await?;
    } else {
        st.connect_client(&profile, &connect_name)?
            .resume_connector(&name)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn connect_restart(
    State(st): State<Arc<AppState>>,
    Path((id, connect_name, name)): Path<(String, String, String)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "restart connector")?;
    if profile.provider == ProviderKind::Demo {
        st.demo.connect_action(&name, "restart", None).await?;
    } else {
        st.connect_client(&profile, &connect_name)?
            .restart_connector(&name)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn connect_restart_task(
    State(st): State<Arc<AppState>>,
    Path((id, connect_name, name, task_id)): Path<(String, String, String, i32)>,
) -> AppResult<Json<Value>> {
    let profile = st.resolve_profile(&id).await?;
    st.ensure_writable(&profile, "restart connector task")?;
    if profile.provider == ProviderKind::Demo {
        st.demo
            .connect_action(&name, "restart_task", Some(task_id))
            .await?;
    } else {
        st.connect_client(&profile, &connect_name)?
            .restart_task(&name, task_id)
            .await?;
    }
    Ok(Json(json!({ "ok": true })))
}
