// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use crate::models::{
    ConnectClusterOverview, ConnectorDetail, ConnectorPlugin, ConnectorTaskStatus,
    CreateConnectorRequest, KafkaConnectConfig,
};
use reqwest::{Client, RequestBuilder};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

pub struct KafkaConnectClient {
    cfg: KafkaConnectConfig,
    http: Client,
}

impl KafkaConnectClient {
    pub fn new(cfg: KafkaConnectConfig) -> AppResult<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(12))
            .danger_accept_invalid_certs(cfg.skip_tls_verify)
            .build()
            .map_err(|e| AppError::Upstream(format!("Failed to build Connect HTTP client: {e}")))?;
        Ok(Self { cfg, http })
    }

    fn base_url(&self) -> &str {
        self.cfg.url.trim_end_matches('/')
    }

    fn apply_auth(&self, req: RequestBuilder) -> RequestBuilder {
        if let Some(tok) = self
            .cfg
            .bearer_token
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            req.bearer_auth(tok)
        } else if let Some(user) = self
            .cfg
            .username
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            req.basic_auth(user, self.cfg.password.as_deref())
        } else {
            req
        }
    }

    async fn check_json(resp: reqwest::Response) -> AppResult<Value> {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(AppError::Upstream(format!(
                "Kafka Connect returned {status}: {text}"
            )));
        }
        if text.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&text)
            .map_err(|e| AppError::Upstream(format!("Invalid Kafka Connect JSON: {e}")))
    }

    pub async fn ping(&self) -> bool {
        let url = format!("{}/", self.base_url());
        match self.apply_auth(self.http.get(&url)).send().await {
            Ok(r) => r.status().is_success(),
            Err(_) => false,
        }
    }

    pub async fn overview(&self) -> AppResult<ConnectClusterOverview> {
        let info_url = format!("{}/", self.base_url());
        let info = Self::check_json(self.apply_auth(self.http.get(&info_url)).send().await?).await?;

        let plugins_url = format!("{}/connector-plugins", self.base_url());
        let plugins: Vec<ConnectorPlugin> =
            match self.apply_auth(self.http.get(&plugins_url)).send().await {
                Ok(r) if r.status().is_success() => r.json().await.unwrap_or_default(),
                _ => vec![],
            };

        let list_url = format!("{}/connectors?expand=status&expand=info", self.base_url());
        let raw_connectors =
            Self::check_json(self.apply_auth(self.http.get(&list_url)).send().await?).await?;

        let mut connectors = Vec::new();
        let mut running_tasks = 0usize;
        let mut failed_tasks = 0usize;

        if let Some(obj) = raw_connectors.as_object() {
            for (name, val) in obj {
                let status = val.get("status").unwrap_or(&Value::Null);
                let info_node = val.get("info").unwrap_or(&Value::Null);
                let conn_state = status
                    .pointer("/connector/state")
                    .and_then(|v| v.as_str())
                    .unwrap_or("UNKNOWN")
                    .to_string();
                let worker_id = status
                    .pointer("/connector/worker_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                let trace = status
                    .pointer("/connector/trace")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let connector_type = status
                    .get("type")
                    .or_else(|| info_node.get("type"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown")
                    .to_string();

                let mut config = BTreeMap::new();
                if let Some(cfg_obj) = info_node.get("config").and_then(|v| v.as_object()) {
                    for (k, v) in cfg_obj {
                        config.insert(k.clone(), v.as_str().unwrap_or_default().to_string());
                    }
                }

                let mut tasks = Vec::new();
                if let Some(arr) = status.get("tasks").and_then(|v| v.as_array()) {
                    for t in arr {
                        let st = t
                            .get("state")
                            .and_then(|v| v.as_str())
                            .unwrap_or("UNKNOWN")
                            .to_string();
                        if st == "RUNNING" {
                            running_tasks += 1;
                        } else if st == "FAILED" {
                            failed_tasks += 1;
                        }
                        tasks.push(ConnectorTaskStatus {
                            id: t.get("id").and_then(|v| v.as_i64()).unwrap_or(0) as i32,
                            state: st,
                            worker_id: t
                                .get("worker_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or_default()
                                .to_string(),
                            trace: t
                                .get("trace")
                                .and_then(|v| v.as_str())
                                .map(|s| s.to_string()),
                        });
                    }
                }

                connectors.push(ConnectorDetail {
                    name: name.clone(),
                    connector_type,
                    state: conn_state,
                    worker_id,
                    trace,
                    config,
                    tasks,
                });
            }
        }
        connectors.sort_by(|a, b| a.name.cmp(&b.name));

        Ok(ConnectClusterOverview {
            name: self.cfg.name.clone(),
            url: self.cfg.url.clone(),
            version: info
                .get("version")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string(),
            commit: info
                .get("commit")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            kafka_cluster_id: info
                .get("kafka_cluster_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            connector_count: connectors.len(),
            running_tasks,
            failed_tasks,
            connectors,
            plugins,
        })
    }

    pub async fn create_connector(&self, req: &CreateConnectorRequest) -> AppResult<Value> {
        let url = format!("{}/connectors", self.base_url());
        Self::check_json(
            self.apply_auth(self.http.post(&url))
                .json(req)
                .send()
                .await?,
        )
        .await
    }

    pub async fn update_connector_config(
        &self,
        name: &str,
        config: &BTreeMap<String, String>,
    ) -> AppResult<Value> {
        let enc = url_encode(name);
        let url = format!("{}/connectors/{enc}/config", self.base_url());
        Self::check_json(
            self.apply_auth(self.http.put(&url))
                .json(config)
                .send()
                .await?,
        )
        .await
    }

    pub async fn pause_connector(&self, name: &str) -> AppResult<()> {
        let enc = url_encode(name);
        let url = format!("{}/connectors/{enc}/pause", self.base_url());
        Self::check_json(self.apply_auth(self.http.put(&url)).send().await?).await?;
        Ok(())
    }

    pub async fn resume_connector(&self, name: &str) -> AppResult<()> {
        let enc = url_encode(name);
        let url = format!("{}/connectors/{enc}/resume", self.base_url());
        Self::check_json(self.apply_auth(self.http.put(&url)).send().await?).await?;
        Ok(())
    }

    pub async fn restart_connector(&self, name: &str) -> AppResult<()> {
        let enc = url_encode(name);
        let url = format!(
            "{}/connectors/{enc}/restart?includeTasks=true&onlyFailed=false",
            self.base_url()
        );
        Self::check_json(self.apply_auth(self.http.post(&url)).send().await?).await?;
        Ok(())
    }

    pub async fn restart_task(&self, name: &str, task_id: i32) -> AppResult<()> {
        let enc = url_encode(name);
        let url = format!(
            "{}/connectors/{enc}/tasks/{task_id}/restart",
            self.base_url()
        );
        Self::check_json(self.apply_auth(self.http.post(&url)).send().await?).await?;
        Ok(())
    }

    pub async fn delete_connector(&self, name: &str) -> AppResult<()> {
        let enc = url_encode(name);
        let url = format!("{}/connectors/{enc}", self.base_url());
        Self::check_json(self.apply_auth(self.http.delete(&url)).send().await?).await?;
        Ok(())
    }
}

fn url_encode(input: &str) -> String {
    url::form_urlencoded::byte_serialize(input.as_bytes()).collect()
}
