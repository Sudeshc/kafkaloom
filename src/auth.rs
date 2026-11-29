// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
use chrono::{DateTime, Duration, Utc};
use pbkdf2::pbkdf2_hmac;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::sync::RwLock;

pub const SESSION_COOKIE_NAME: &str = "kafkaloom_session";
const PBKDF2_ITERATIONS: u32 = 210_000;
const SESSION_TTL_HOURS: i64 = 24;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UserRole {
    Admin,
    Operator,
    Viewer,
}

impl UserRole {
    pub fn can_write(&self) -> bool {
        matches!(self, UserRole::Admin | UserRole::Operator)
    }

    pub fn is_admin(&self) -> bool {
        matches!(self, UserRole::Admin)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredUser {
    pub id: String,
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub password_salt: String,
    pub password_hash: String,
    pub enabled: bool,
    /// Optional per-cluster RBAC allowlist; empty means access to all clusters.
    #[serde(default)]
    pub allowed_clusters: Vec<String>,
    /// Auth provider source: "local" or "oidc".
    #[serde(default = "default_auth_source")]
    pub auth_source: String,
    pub created_at: DateTime<Utc>,
    pub last_login_at: Option<DateTime<Utc>>,
}

fn default_auth_source() -> String {
    "local".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicUser {
    pub id: String,
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub enabled: bool,
    #[serde(default)]
    pub allowed_clusters: Vec<String>,
    #[serde(default = "default_auth_source")]
    pub auth_source: String,
    pub created_at: DateTime<Utc>,
    pub last_login_at: Option<DateTime<Utc>>,
}

impl PublicUser {
    pub fn can_access_cluster(&self, cluster_id: &str) -> bool {
        if self.role.is_admin() || self.allowed_clusters.is_empty() {
            return true;
        }
        self.allowed_clusters.iter().any(|c| c == cluster_id)
    }
}

impl From<&StoredUser> for PublicUser {
    fn from(u: &StoredUser) -> Self {
        Self {
            id: u.id.clone(),
            username: u.username.clone(),
            display_name: u.display_name.clone(),
            role: u.role,
            enabled: u.enabled,
            allowed_clusters: u.allowed_clusters.clone(),
            auth_source: u.auth_source.clone(),
            created_at: u.created_at,
            last_login_at: u.last_login_at,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SessionInfo {
    pub user_id: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SetupAdminRequest {
    pub username: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub password: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LoginRequest {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateUserRequest {
    pub username: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub password: String,
    pub role: UserRole,
    #[serde(default)]
    pub allowed_clusters: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateUserRequest {
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub role: Option<UserRole>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub allowed_clusters: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChangePasswordRequest {
    pub current_password: String,
    pub new_password: String,
}

pub struct AuthManager {
    pub enabled: bool,
    users_path: PathBuf,
    users: RwLock<Vec<StoredUser>>,
    sessions: RwLock<HashMap<String, SessionInfo>>,
}

impl AuthManager {
    pub fn load_or_init(
        enabled: bool,
        users_path: Option<PathBuf>,
        bootstrap_admin: Option<(String, String)>,
    ) -> AppResult<Self> {
        let path = users_path.unwrap_or_else(default_users_path);

        let mut users: Vec<StoredUser> = if path.exists() {
            let raw = std::fs::read_to_string(&path).map_err(|e| {
                AppError::Internal(format!("Failed to read users file {}: {e}", path.display()))
            })?;
            serde_json::from_str(&raw).map_err(|e| {
                AppError::Internal(format!("Failed to parse users file {}: {e}", path.display()))
            })?
        } else {
            vec![]
        };

        // Optional headless bootstrap via CLI/ENV (--admin-user / --admin-password)
        if users.is_empty() {
            if let Some((username, password)) = bootstrap_admin {
                validate_username(&username)?;
                validate_password(&password)?;
                let user = make_stored_user(
                    username.trim().to_string(),
                    "Administrator".to_string(),
                    UserRole::Admin,
                    &password,
                );
                users.push(user);
                persist_users(&path, &users)?;
            }
        }

        Ok(Self {
            enabled,
            users_path: path,
            users: RwLock::new(users),
            sessions: RwLock::new(HashMap::new()),
        })
    }

    pub fn users_path(&self) -> &Path {
        &self.users_path
    }

    pub async fn setup_required(&self) -> bool {
        self.enabled && self.users.read().await.is_empty()
    }

    pub async fn setup_initial_admin(&self, req: SetupAdminRequest) -> AppResult<(PublicUser, String)> {
        validate_username(&req.username)?;
        validate_password(&req.password)?;

        let mut guard = self.users.write().await;
        if !guard.is_empty() {
            return Err(AppError::Conflict(
                "Initial administrator account has already been configured".into(),
            ));
        }

        let display = req
            .display_name
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| req.username.trim().to_string());
        let mut user = make_stored_user(
            req.username.trim().to_string(),
            display,
            UserRole::Admin,
            &req.password,
        );
        user.last_login_at = Some(Utc::now());
        let pub_user = PublicUser::from(&user);
        guard.push(user);
        persist_users(&self.users_path, &guard)?;
        drop(guard);

        let token = self.create_session(&pub_user.id).await;
        Ok((pub_user, token))
    }

    pub async fn login(&self, req: LoginRequest) -> AppResult<(PublicUser, String)> {
        let uname = req.username.trim();
        let mut guard = self.users.write().await;
        let user = guard
            .iter_mut()
            .find(|u| u.username.eq_ignore_ascii_case(uname))
            .ok_or_else(|| AppError::Auth("Invalid username or password".into()))?;

        if !user.enabled {
            return Err(AppError::Auth("This user account has been disabled".into()));
        }

        if !verify_password(&req.password, &user.password_salt, &user.password_hash) {
            return Err(AppError::Auth("Invalid username or password".into()));
        }

        user.last_login_at = Some(Utc::now());
        let pub_user = PublicUser::from(&*user);
        persist_users(&self.users_path, &guard)?;
        drop(guard);

        let token = self.create_session(&pub_user.id).await;
        Ok((pub_user, token))
    }

    pub async fn logout(&self, token: &str) {
        self.sessions.write().await.remove(token);
    }

    pub async fn resolve_session(&self, token: &str) -> Option<PublicUser> {
        let now = Utc::now();
        let user_id = {
            let mut sessions = self.sessions.write().await;
            let info = sessions.get_mut(token)?;
            if info.expires_at < now {
                sessions.remove(token);
                return None;
            }
            // Sliding expiration refresh
            info.expires_at = now + Duration::hours(SESSION_TTL_HOURS);
            info.user_id.clone()
        };

        let users = self.users.read().await;
        users
            .iter()
            .find(|u| u.id == user_id && u.enabled)
            .map(PublicUser::from)
    }

    pub async fn list_users(&self) -> Vec<PublicUser> {
        let mut list: Vec<PublicUser> = self
            .users
            .read()
            .await
            .iter()
            .map(PublicUser::from)
            .collect();
        list.sort_by(|a, b| a.username.cmp(&b.username));
        list
    }

    pub async fn create_user(&self, req: CreateUserRequest) -> AppResult<PublicUser> {
        validate_username(&req.username)?;
        validate_password(&req.password)?;

        let mut guard = self.users.write().await;
        let uname = req.username.trim();
        if guard.iter().any(|u| u.username.eq_ignore_ascii_case(uname)) {
            return Err(AppError::Conflict(format!(
                "Username '{uname}' already exists"
            )));
        }

        let display = req
            .display_name
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| uname.to_string());
        let mut user = make_stored_user(uname.to_string(), display, req.role, &req.password);
        user.allowed_clusters = req.allowed_clusters;
        let pub_user = PublicUser::from(&user);
        guard.push(user);
        persist_users(&self.users_path, &guard)?;
        Ok(pub_user)
    }

    pub async fn login_or_provision_oidc(
        &self,
        username: String,
        display_name: String,
        role: UserRole,
    ) -> AppResult<(PublicUser, String)> {
        let mut guard = self.users.write().await;
        let pub_user = if let Some(existing) = guard
            .iter_mut()
            .find(|u| u.username.eq_ignore_ascii_case(&username))
        {
            if !existing.enabled {
                return Err(AppError::Auth("This user account has been disabled".into()));
            }
            existing.display_name = display_name;
            existing.last_login_at = Some(Utc::now());
            PublicUser::from(&*existing)
        } else {
            let mut rnd = [0u8; 24];
            rand::rng().fill_bytes(&mut rnd);
            let mut user = make_stored_user(username, display_name, role, &B64URL.encode(rnd));
            user.auth_source = "oidc".to_string();
            user.last_login_at = Some(Utc::now());
            let pu = PublicUser::from(&user);
            guard.push(user);
            pu
        };
        persist_users(&self.users_path, &guard)?;
        drop(guard);
        let token = self.create_session(&pub_user.id).await;
        Ok((pub_user, token))
    }

    pub async fn update_user(
        &self,
        user_id: &str,
        req: UpdateUserRequest,
    ) -> AppResult<PublicUser> {
        let mut guard = self.users.write().await;
        let active_admins = guard
            .iter()
            .filter(|u| u.enabled && u.role == UserRole::Admin)
            .count();

        let target = guard
            .iter_mut()
            .find(|u| u.id == user_id)
            .ok_or_else(|| AppError::NotFound(format!("User '{user_id}' not found")))?;

        let was_active_admin = target.enabled && target.role == UserRole::Admin;
        let next_role = req.role.unwrap_or(target.role);
        let next_enabled = req.enabled.unwrap_or(target.enabled);
        let remains_active_admin = next_enabled && next_role == UserRole::Admin;

        if was_active_admin && !remains_active_admin && active_admins <= 1 {
            return Err(AppError::BadRequest(
                "Cannot disable or demote the last active administrator".into(),
            ));
        }

        if let Some(name) = req.display_name {
            if !name.trim().is_empty() {
                target.display_name = name.trim().to_string();
            }
        }
        target.role = next_role;
        target.enabled = next_enabled;
        if let Some(clusters) = req.allowed_clusters {
            target.allowed_clusters = clusters;
        }

        let mut revoke_sessions = !next_enabled;
        if let Some(new_pw) = req.password.filter(|p| !p.is_empty()) {
            validate_password(&new_pw)?;
            let (salt, hash) = hash_password(&new_pw);
            target.password_salt = salt;
            target.password_hash = hash;
            revoke_sessions = true;
        }

        let pub_user = PublicUser::from(&*target);
        persist_users(&self.users_path, &guard)?;
        drop(guard);

        if revoke_sessions {
            self.revoke_user_sessions(user_id).await;
        }
        Ok(pub_user)
    }

    pub async fn delete_user(&self, user_id: &str, acting_user_id: &str) -> AppResult<()> {
        if user_id == acting_user_id {
            return Err(AppError::BadRequest(
                "You cannot delete your own currently signed-in account".into(),
            ));
        }
        let mut guard = self.users.write().await;
        let active_admins = guard
            .iter()
            .filter(|u| u.enabled && u.role == UserRole::Admin)
            .count();
        let target = guard
            .iter()
            .find(|u| u.id == user_id)
            .ok_or_else(|| AppError::NotFound(format!("User '{user_id}' not found")))?;

        if target.enabled && target.role == UserRole::Admin && active_admins <= 1 {
            return Err(AppError::BadRequest(
                "Cannot delete the last active administrator".into(),
            ));
        }

        guard.retain(|u| u.id != user_id);
        persist_users(&self.users_path, &guard)?;
        drop(guard);
        self.revoke_user_sessions(user_id).await;
        Ok(())
    }

    pub async fn change_own_password(
        &self,
        user_id: &str,
        current_token: Option<&str>,
        req: ChangePasswordRequest,
    ) -> AppResult<()> {
        validate_password(&req.new_password)?;
        let mut guard = self.users.write().await;
        let target = guard
            .iter_mut()
            .find(|u| u.id == user_id)
            .ok_or_else(|| AppError::NotFound("User not found".into()))?;

        if !verify_password(
            &req.current_password,
            &target.password_salt,
            &target.password_hash,
        ) {
            return Err(AppError::Auth("Current password is incorrect".into()));
        }

        let (salt, hash) = hash_password(&req.new_password);
        target.password_salt = salt;
        target.password_hash = hash;
        persist_users(&self.users_path, &guard)?;
        drop(guard);

        // Revoke all other sessions for this user
        let mut sessions = self.sessions.write().await;
        sessions.retain(|tok, info| {
            info.user_id != user_id || current_token.map(|ct| ct == tok).unwrap_or(false)
        });
        Ok(())
    }

    async fn create_session(&self, user_id: &str) -> String {
        let mut bytes = [0u8; 32];
        rand::rng().fill_bytes(&mut bytes);
        let token = B64URL.encode(bytes);
        let info = SessionInfo {
            user_id: user_id.to_string(),
            expires_at: Utc::now() + Duration::hours(SESSION_TTL_HOURS),
        };
        let mut sessions = self.sessions.write().await;
        // Opportunistic expired session cleanup
        let now = Utc::now();
        sessions.retain(|_, v| v.expires_at > now);
        sessions.insert(token.clone(), info);
        token
    }

    async fn revoke_user_sessions(&self, user_id: &str) {
        self.sessions
            .write()
            .await
            .retain(|_, v| v.user_id != user_id);
    }
}

/// Extract session token from `Authorization: Bearer <tok>` or `Cookie: kafkaloom_session=<tok>`.
pub fn extract_token_from_headers(headers: &axum::http::HeaderMap) -> Option<String> {
    if let Some(auth_val) = headers.get(axum::http::header::AUTHORIZATION) {
        if let Ok(s) = auth_val.to_str() {
            if let Some(tok) = s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")) {
                let trimmed = tok.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
    }
    if let Some(cookie_val) = headers.get(axum::http::header::COOKIE) {
        if let Ok(s) = cookie_val.to_str() {
            for part in s.split(';') {
                let kv = part.trim();
                if let Some(val) = kv.strip_prefix(&format!("{SESSION_COOKIE_NAME}=")) {
                    let trimmed = val.trim();
                    if !trimmed.is_empty() {
                        return Some(trimmed.to_string());
                    }
                }
            }
        }
    }
    None
}

pub fn build_session_cookie(token: &str) -> String {
    format!(
        "{SESSION_COOKIE_NAME}={token}; HttpOnly; SameSite=Lax; Path=/; Max-Age={}",
        SESSION_TTL_HOURS * 3600
    )
}

pub fn clear_session_cookie() -> String {
    format!("{SESSION_COOKIE_NAME}=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0")
}

fn default_users_path() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("kafkaloom")
        .join("users.json")
}

fn persist_users(path: &Path, users: &[StoredUser]) -> AppResult<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| AppError::Internal(format!("Failed to create users dir: {e}")))?;
    }
    let json = serde_json::to_string_pretty(users)
        .map_err(|e| AppError::Internal(format!("Failed to serialize users: {e}")))?;
    std::fs::write(path, json)
        .map_err(|e| AppError::Internal(format!("Failed to write users file: {e}")))?;
    Ok(())
}

fn make_stored_user(
    username: String,
    display_name: String,
    role: UserRole,
    password: &str,
) -> StoredUser {
    let (salt, hash) = hash_password(password);
    StoredUser {
        id: uuid::Uuid::new_v4().to_string(),
        username,
        display_name,
        role,
        password_salt: salt,
        password_hash: hash,
        enabled: true,
        allowed_clusters: vec![],
        auth_source: "local".to_string(),
        created_at: Utc::now(),
        last_login_at: None,
    }
}

fn hash_password(password: &str) -> (String, String) {
    let mut salt = [0u8; 16];
    rand::rng().fill_bytes(&mut salt);
    let mut dk = [0u8; 32];
    pbkdf2_hmac::<Sha256>(password.as_bytes(), &salt, PBKDF2_ITERATIONS, &mut dk);
    (B64URL.encode(salt), B64URL.encode(dk))
}

fn verify_password(password: &str, salt_b64: &str, expected_hash_b64: &str) -> bool {
    let Ok(salt) = B64URL.decode(salt_b64) else {
        return false;
    };
    let Ok(expected) = B64URL.decode(expected_hash_b64) else {
        return false;
    };
    let mut actual = [0u8; 32];
    pbkdf2_hmac::<Sha256>(password.as_bytes(), &salt, PBKDF2_ITERATIONS, &mut actual);
    constant_time_eq(&actual, &expected)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn validate_username(username: &str) -> AppResult<()> {
    let u = username.trim();
    if u.len() < 3 || u.len() > 64 {
        return Err(AppError::BadRequest(
            "Username must be between 3 and 64 characters".into(),
        ));
    }
    if !u
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '@'))
    {
        return Err(AppError::BadRequest(
            "Username may only contain letters, digits, '.', '_', '-', or '@'".into(),
        ));
    }
    Ok(())
}

fn validate_password(password: &str) -> AppResult<()> {
    if password.len() < 8 {
        return Err(AppError::BadRequest(
            "Password must be at least 8 characters long".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_password_hash_and_verify() {
        let (salt, hash) = hash_password("Sup3rS3cret!");
        assert!(verify_password("Sup3rS3cret!", &salt, &hash));
        assert!(!verify_password("wrong-password", &salt, &hash));
    }
}
