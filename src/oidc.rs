// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::auth::UserRole;
use crate::error::{AppError, AppResult};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
use chrono::{DateTime, Duration, Utc};
use rand::RngCore;
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub struct OidcConfig {
    pub provider_name: String,
    pub issuer_url: String,
    pub client_id: String,
    pub client_secret: String,
    pub redirect_url: String,
    pub scopes: String,
    pub default_role: UserRole,
    pub admin_groups: Vec<String>,
    pub operator_groups: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OidcPublicInfo {
    pub enabled: bool,
    pub provider_name: String,
}

#[derive(Debug, Clone)]
struct DiscoveryDoc {
    authorization_endpoint: String,
    token_endpoint: String,
    userinfo_endpoint: Option<String>,
}

#[derive(Debug, Clone)]
pub struct OidcIdentity {
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
}

pub struct OidcManager {
    config: Option<OidcConfig>,
    http: Client,
    discovery: RwLock<Option<DiscoveryDoc>>,
    pending_states: RwLock<HashMap<String, DateTime<Utc>>>,
}

impl OidcManager {
    pub fn new(config: Option<OidcConfig>) -> Self {
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(12))
            .build()
            .unwrap_or_default();
        Self {
            config,
            http,
            discovery: RwLock::new(None),
            pending_states: RwLock::new(HashMap::new()),
        }
    }

    pub fn public_info(&self) -> OidcPublicInfo {
        match &self.config {
            Some(c) => OidcPublicInfo {
                enabled: true,
                provider_name: c.provider_name.clone(),
            },
            None => OidcPublicInfo {
                enabled: false,
                provider_name: String::new(),
            },
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.config.is_some()
    }

    async fn discover(&self, cfg: &OidcConfig) -> AppResult<DiscoveryDoc> {
        if let Some(doc) = self.discovery.read().await.clone() {
            return Ok(doc);
        }
        let well_known = format!(
            "{}/.well-known/openid-configuration",
            cfg.issuer_url.trim_end_matches('/')
        );
        let resp = self
            .http
            .get(&well_known)
            .send()
            .await
            .map_err(|e| AppError::Auth(format!("OIDC discovery failed ({well_known}): {e}")))?;
        if !resp.status().is_success() {
            return Err(AppError::Auth(format!(
                "OIDC discovery returned HTTP {}",
                resp.status()
            )));
        }
        let json: Value = resp
            .json()
            .await
            .map_err(|e| AppError::Auth(format!("Invalid OIDC discovery JSON: {e}")))?;

        let authorization_endpoint = json
            .get("authorization_endpoint")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Auth("OIDC discovery missing authorization_endpoint".into()))?
            .to_string();
        let token_endpoint = json
            .get("token_endpoint")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Auth("OIDC discovery missing token_endpoint".into()))?
            .to_string();
        let userinfo_endpoint = json
            .get("userinfo_endpoint")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());

        let doc = DiscoveryDoc {
            authorization_endpoint,
            token_endpoint,
            userinfo_endpoint,
        };
        *self.discovery.write().await = Some(doc.clone());
        Ok(doc)
    }

    pub async fn start_authorize_url(&self) -> AppResult<String> {
        let cfg = self
            .config
            .as_ref()
            .ok_or_else(|| AppError::BadRequest("OIDC SSO is not configured".into()))?;
        let doc = self.discover(cfg).await?;

        let mut raw = [0u8; 24];
        rand::rng().fill_bytes(&mut raw);
        let state = B64URL.encode(raw);
        {
            let mut map = self.pending_states.write().await;
            let now = Utc::now();
            map.retain(|_, exp| *exp > now);
            map.insert(state.clone(), now + Duration::minutes(10));
        }

        let mut url = url::Url::parse(&doc.authorization_endpoint)
            .map_err(|e| AppError::Auth(format!("Invalid authorization_endpoint: {e}")))?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &cfg.client_id)
            .append_pair("redirect_uri", &cfg.redirect_url)
            .append_pair("scope", &cfg.scopes)
            .append_pair("state", &state);
        Ok(url.to_string())
    }

    pub async fn exchange_code(&self, code: &str, state: &str) -> AppResult<OidcIdentity> {
        let cfg = self
            .config
            .as_ref()
            .ok_or_else(|| AppError::BadRequest("OIDC SSO is not configured".into()))?;

        // Verify CSRF state
        let valid_state = {
            let mut map = self.pending_states.write().await;
            map.remove(state).map(|exp| exp > Utc::now()).unwrap_or(false)
        };
        if !valid_state {
            return Err(AppError::Auth(
                "Invalid or expired OIDC state parameter".into(),
            ));
        }

        let doc = self.discover(cfg).await?;
        let token_resp = self
            .http
            .post(&doc.token_endpoint)
            .form(&[
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", cfg.redirect_url.as_str()),
                ("client_id", cfg.client_id.as_str()),
                ("client_secret", cfg.client_secret.as_str()),
            ])
            .send()
            .await
            .map_err(|e| AppError::Auth(format!("OIDC token exchange failed: {e}")))?;

        if !token_resp.status().is_success() {
            let txt = token_resp.text().await.unwrap_or_default();
            return Err(AppError::Auth(format!("OIDC token exchange rejected: {txt}")));
        }

        let tok_json: Value = token_resp
            .json()
            .await
            .map_err(|e| AppError::Auth(format!("Invalid OIDC token response: {e}")))?;

        // Extract claims from userinfo endpoint if available, falling back to id_token payload
        let mut claims = tok_json
            .get("id_token")
            .and_then(|v| v.as_str())
            .and_then(decode_jwt_payload)
            .unwrap_or(Value::Null);

        if let (Some(ui_url), Some(access_tok)) = (
            doc.userinfo_endpoint.as_deref(),
            tok_json.get("access_token").and_then(|v| v.as_str()),
        ) {
            if let Ok(r) = self.http.get(ui_url).bearer_auth(access_tok).send().await {
                if r.status().is_success() {
                    if let Ok(ui_claims) = r.json::<Value>().await {
                        if let (Some(base), Some(extra)) =
                            (claims.as_object_mut(), ui_claims.as_object())
                        {
                            for (k, v) in extra {
                                base.insert(k.clone(), v.clone());
                            }
                        } else {
                            claims = ui_claims;
                        }
                    }
                }
            }
        }

        let username = claims
            .get("preferred_username")
            .or_else(|| claims.get("email"))
            .or_else(|| claims.get("sub"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AppError::Auth("OIDC claims missing preferred_username/email/sub".into()))?;

        let display_name = claims
            .get("name")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| username.clone());

        let groups: Vec<String> = claims
            .get("groups")
            .or_else(|| claims.get("roles"))
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();

        let role = if groups.iter().any(|g| cfg.admin_groups.contains(g)) {
            UserRole::Admin
        } else if groups.iter().any(|g| cfg.operator_groups.contains(g)) {
            UserRole::Operator
        } else {
            cfg.default_role
        };

        Ok(OidcIdentity {
            username,
            display_name,
            role,
        })
    }
}

fn decode_jwt_payload(jwt: &str) -> Option<Value> {
    let payload_b64 = jwt.split('.').nth(1)?;
    let bytes = B64URL.decode(payload_b64).ok()?;
    serde_json::from_slice(&bytes).ok()
}
