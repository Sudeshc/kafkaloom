// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use tokio::sync::RwLock;

const MAX_IN_MEMORY_EVENTS: usize = 5_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEvent {
    pub id: String,
    pub timestamp: DateTime<Utc>,
    pub username: String,
    pub role: String,
    pub action: String,
    pub method: String,
    pub path: String,
    pub cluster_id: Option<String>,
    pub status_code: u16,
    pub outcome: String,
    #[serde(default)]
    pub details: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct AuditQuery {
    pub username: Option<String>,
    pub cluster_id: Option<String>,
    pub action: Option<String>,
    pub outcome: Option<String>,
    #[serde(default = "default_audit_limit")]
    pub limit: usize,
}

fn default_audit_limit() -> usize {
    200
}

pub struct AuditLogger {
    path: PathBuf,
    events: RwLock<VecDeque<AuditEvent>>,
}

impl AuditLogger {
    pub fn load_or_init(custom_path: Option<PathBuf>) -> AppResult<Self> {
        let path = custom_path.unwrap_or_else(default_audit_path);
        let mut events = VecDeque::new();

        if path.exists() {
            if let Ok(raw) = std::fs::read_to_string(&path) {
                for line in raw.lines() {
                    if let Ok(ev) = serde_json::from_str::<AuditEvent>(line) {
                        if events.len() >= MAX_IN_MEMORY_EVENTS {
                            events.pop_front();
                        }
                        events.push_back(ev);
                    }
                }
            }
        } else if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }

        Ok(Self {
            path,
            events: RwLock::new(events),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn record(&self, event: AuditEvent) {
        if let Ok(line) = serde_json::to_string(&event) {
            if let Some(parent) = self.path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(mut f) = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)
            {
                let _ = writeln!(f, "{line}");
            }
        }
        let mut guard = self.events.write().await;
        if guard.len() >= MAX_IN_MEMORY_EVENTS {
            guard.pop_front();
        }
        guard.push_back(event);
    }

    pub async fn query(&self, q: &AuditQuery) -> Vec<AuditEvent> {
        let limit = q.limit.clamp(1, 2000);
        let u_flt = q.username.as_deref().map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty());
        let c_flt = q.cluster_id.as_deref().map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty());
        let a_flt = q.action.as_deref().map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty());
        let o_flt = q.outcome.as_deref().map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty());

        let guard = self.events.read().await;
        guard
            .iter()
            .rev()
            .filter(|e| {
                if let Some(ref u) = u_flt {
                    if !e.username.to_lowercase().contains(u) {
                        return false;
                    }
                }
                if let Some(ref c) = c_flt {
                    if !e.cluster_id.as_deref().unwrap_or("").to_lowercase().contains(c) {
                        return false;
                    }
                }
                if let Some(ref a) = a_flt {
                    if !e.action.to_lowercase().contains(a) && !e.path.to_lowercase().contains(a) {
                        return false;
                    }
                }
                if let Some(ref o) = o_flt {
                    if e.outcome.to_lowercase() != *o {
                        return false;
                    }
                }
                true
            })
            .take(limit)
            .cloned()
            .collect()
    }

    pub async fn clear(&self) -> AppResult<()> {
        self.events.write().await.clear();
        std::fs::write(&self.path, "")
            .map_err(|e| AppError::Internal(format!("Failed to clear audit log: {e}")))?;
        Ok(())
    }
}

pub fn infer_audit_action(method: &str, path: &str) -> (String, Option<String>) {
    let cluster_id = path
        .strip_prefix("/clusters/")
        .and_then(|rest| rest.split('/').next())
        .filter(|seg| !seg.is_empty() && *seg != "test")
        .map(|s| s.to_string());

    let action = if path.contains("/purge") {
        "topic.purge_messages"
    } else if path.contains("/records") && method == "DELETE" {
        "topic.delete_records"
    } else if path.contains("/messages") && method == "POST" {
        "topic.produce_message"
    } else if path.contains("/partitions") && method == "POST" {
        "topic.add_partitions"
    } else if path.contains("/topics/") && path.ends_with("/configs") {
        "topic.alter_configs"
    } else if path.ends_with("/topics") && method == "POST" {
        "topic.create"
    } else if path.contains("/topics/") && method == "DELETE" {
        "topic.delete"
    } else if path.contains("/reset-offsets") {
        "consumer_group.reset_offsets"
    } else if path.contains("/consumer-groups/") && method == "DELETE" {
        "consumer_group.delete"
    } else if path.contains("/brokers/") && path.ends_with("/configs") {
        "broker.alter_configs"
    } else if path.ends_with("/reassignments") && method == "POST" {
        "cluster.reassign_partitions"
    } else if path.ends_with("/elect-leaders") {
        "cluster.elect_leaders"
    } else if path.ends_with("/acls") && method == "POST" {
        "security.create_acl"
    } else if path.ends_with("/acls") && method == "DELETE" {
        "security.delete_acl"
    } else if path.ends_with("/quotas") && method == "PUT" {
        "security.alter_quota"
    } else if path.contains("/schemas") && method == "POST" {
        "schema.register_or_check"
    } else if path.contains("/schemas") && method == "PUT" {
        "schema.update_compatibility"
    } else if path.contains("/schemas") && method == "DELETE" {
        "schema.delete"
    } else if path.contains("/connect/") && path.ends_with("/pause") {
        "connect.pause"
    } else if path.contains("/connect/") && path.ends_with("/resume") {
        "connect.resume"
    } else if path.contains("/connect/") && path.ends_with("/restart") {
        "connect.restart"
    } else if path.contains("/connect/") && method == "POST" {
        "connect.create"
    } else if path.contains("/connect/") && method == "PUT" {
        "connect.update_config"
    } else if path.contains("/connect/") && method == "DELETE" {
        "connect.delete"
    } else if path.starts_with("/users") {
        match method {
            "POST" => "user.create",
            "PUT" => "user.update",
            "DELETE" => "user.delete",
            _ => "user.manage",
        }
    } else if path == "/clusters" && method == "POST" {
        "cluster.profile_create"
    } else if path.starts_with("/clusters/") && method == "PUT" {
        "cluster.profile_update"
    } else if path.starts_with("/clusters/") && method == "DELETE" {
        "cluster.profile_delete"
    } else if path == "/auth/change-password" {
        "auth.change_password"
    } else {
        "api.mutation"
    };

    (action.to_string(), cluster_id)
}

fn default_audit_path() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("kafkaloom")
        .join("audit.jsonl")
}
