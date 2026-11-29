// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use crate::models::{
    CompatibilityCheckRequest, CompatibilityCheckResult, RegisterSchemaRequest,
    SchemaRegistryConfig, SchemaRegistryOverview, SchemaSubjectSummary, SchemaVersionDetail,
};
use reqwest::{Client, RequestBuilder};
use serde_json::{Value, json};
use std::time::Duration;

pub struct SchemaRegistryClient {
    cfg: SchemaRegistryConfig,
    http: Client,
}

impl SchemaRegistryClient {
    pub fn new(cfg: SchemaRegistryConfig) -> AppResult<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(12))
            .danger_accept_invalid_certs(cfg.skip_tls_verify)
            .build()
            .map_err(|e| AppError::Upstream(format!("Failed to build HTTP client: {e}")))?;
        Ok(Self { cfg, http })
    }

    fn base_url(&self) -> &str {
        self.cfg.url.trim_end_matches('/')
    }

    fn apply_auth(&self, req: RequestBuilder) -> RequestBuilder {
        let req = req.header(
            "Accept",
            "application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json, application/json",
        );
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
                "Schema Registry returned {status}: {text}"
            )));
        }
        serde_json::from_str(&text)
            .map_err(|e| AppError::Upstream(format!("Invalid Schema Registry JSON: {e}")))
    }

    pub async fn ping(&self) -> bool {
        let url = format!("{}/config", self.base_url());
        match self.apply_auth(self.http.get(&url)).send().await {
            Ok(r) => r.status().is_success(),
            Err(_) => false,
        }
    }

    pub async fn overview(&self) -> AppResult<SchemaRegistryOverview> {
        let cfg_url = format!("{}/config", self.base_url());
        let cfg_json = Self::check_json(self.apply_auth(self.http.get(&cfg_url)).send().await?)
            .await
            .unwrap_or_else(|_| json!({}));
        let compatibility_level = cfg_json
            .get("compatibilityLevel")
            .and_then(|v| v.as_str())
            .unwrap_or("BACKWARD")
            .to_string();

        let mode_url = format!("{}/mode", self.base_url());
        let mode = match self.apply_auth(self.http.get(&mode_url)).send().await {
            Ok(r) if r.status().is_success() => r
                .json::<Value>()
                .await
                .ok()
                .and_then(|v| v.get("mode").and_then(|m| m.as_str()).map(|s| s.to_string())),
            _ => None,
        };

        let subjects_url = format!("{}/subjects", self.base_url());
        let subjects_val =
            Self::check_json(self.apply_auth(self.http.get(&subjects_url)).send().await?).await?;
        let mut subject_names: Vec<String> = subjects_val
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        subject_names.sort();

        let mut summaries = Vec::with_capacity(subject_names.len());
        for subject in subject_names {
            let enc = url_encode(&subject);
            let latest_url = format!("{}/subjects/{enc}/versions/latest", self.base_url());
            let versions_url = format!("{}/subjects/{enc}/versions", self.base_url());
            let subj_cfg_url = format!("{}/config/{enc}", self.base_url());

            let latest = match self.apply_auth(self.http.get(&latest_url)).send().await {
                Ok(r) if r.status().is_success() => r.json::<Value>().await.ok(),
                _ => None,
            };
            let versions: Vec<i32> = match self.apply_auth(self.http.get(&versions_url)).send().await
            {
                Ok(r) if r.status().is_success() => r.json().await.unwrap_or_default(),
                _ => vec![],
            };
            let subj_compat = match self.apply_auth(self.http.get(&subj_cfg_url)).send().await {
                Ok(r) if r.status().is_success() => r.json::<Value>().await.ok().and_then(|v| {
                    v.get("compatibilityLevel")
                        .and_then(|c| c.as_str())
                        .map(|s| s.to_string())
                }),
                _ => None,
            };

            let latest_version = latest
                .as_ref()
                .and_then(|v| v.get("version").and_then(|n| n.as_i64()))
                .unwrap_or(1) as i32;
            let schema_id = latest
                .as_ref()
                .and_then(|v| v.get("id").and_then(|n| n.as_i64()))
                .unwrap_or(0) as i32;
            let schema_type = latest
                .as_ref()
                .and_then(|v| v.get("schemaType").and_then(|s| s.as_str()))
                .unwrap_or("AVRO")
                .to_string();

            summaries.push(SchemaSubjectSummary {
                subject,
                latest_version,
                version_count: versions.len().max(1),
                schema_type,
                schema_id,
                compatibility: subj_compat,
            });
        }

        Ok(SchemaRegistryOverview {
            url: self.cfg.url.clone(),
            compatibility_level,
            mode,
            subject_count: summaries.len(),
            subjects: summaries,
        })
    }

    pub async fn get_version(
        &self,
        subject: &str,
        version: &str,
    ) -> AppResult<SchemaVersionDetail> {
        let enc = url_encode(subject);
        let url = format!("{}/subjects/{enc}/versions/{version}", self.base_url());
        let val = Self::check_json(self.apply_auth(self.http.get(&url)).send().await?).await?;

        let versions_url = format!("{}/subjects/{enc}/versions", self.base_url());
        let mut versions: Vec<i32> =
            match self.apply_auth(self.http.get(&versions_url)).send().await {
                Ok(r) if r.status().is_success() => r.json().await.unwrap_or_default(),
                _ => vec![],
            };
        versions.sort();

        let subj_cfg_url = format!("{}/config/{enc}", self.base_url());
        let compatibility = match self.apply_auth(self.http.get(&subj_cfg_url)).send().await {
            Ok(r) if r.status().is_success() => r.json::<Value>().await.ok().and_then(|v| {
                v.get("compatibilityLevel")
                    .and_then(|c| c.as_str())
                    .map(|s| s.to_string())
            }),
            _ => None,
        };

        Ok(SchemaVersionDetail {
            subject: subject.to_string(),
            version: val.get("version").and_then(|v| v.as_i64()).unwrap_or(1) as i32,
            id: val.get("id").and_then(|v| v.as_i64()).unwrap_or(0) as i32,
            schema_type: val
                .get("schemaType")
                .and_then(|v| v.as_str())
                .unwrap_or("AVRO")
                .to_string(),
            schema: val
                .get("schema")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string(),
            versions,
            compatibility,
        })
    }

    pub async fn get_schema_by_id(&self, id: i32) -> AppResult<Value> {
        let url = format!("{}/schemas/ids/{id}", self.base_url());
        Self::check_json(self.apply_auth(self.http.get(&url)).send().await?).await
    }

    pub async fn register_schema(&self, req: &RegisterSchemaRequest) -> AppResult<i32> {
        let enc = url_encode(&req.subject);
        let url = format!("{}/subjects/{enc}/versions", self.base_url());
        let mut body = json!({ "schema": req.schema });
        if !req.schema_type.eq_ignore_ascii_case("AVRO") {
            body["schemaType"] = json!(req.schema_type.to_uppercase());
        }
        let val = Self::check_json(
            self.apply_auth(self.http.post(&url))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .json(&body)
                .send()
                .await?,
        )
        .await?;
        Ok(val.get("id").and_then(|v| v.as_i64()).unwrap_or(0) as i32)
    }

    pub async fn check_compatibility(
        &self,
        subject: &str,
        req: &CompatibilityCheckRequest,
    ) -> AppResult<CompatibilityCheckResult> {
        let enc = url_encode(subject);
        let url = format!(
            "{}/compatibility/subjects/{enc}/versions/latest?verbose=true",
            self.base_url()
        );
        let mut body = json!({ "schema": req.schema });
        if !req.schema_type.eq_ignore_ascii_case("AVRO") {
            body["schemaType"] = json!(req.schema_type.to_uppercase());
        }
        let val = Self::check_json(
            self.apply_auth(self.http.post(&url))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .json(&body)
                .send()
                .await?,
        )
        .await?;

        let is_compatible = val
            .get("is_compatible")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let messages = val
            .get("messages")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        Ok(CompatibilityCheckResult {
            is_compatible,
            messages,
        })
    }

    pub async fn update_global_compatibility(&self, compatibility: &str) -> AppResult<()> {
        let url = format!("{}/config", self.base_url());
        Self::check_json(
            self.apply_auth(self.http.put(&url))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .json(&json!({ "compatibility": compatibility.to_uppercase() }))
                .send()
                .await?,
        )
        .await?;
        Ok(())
    }

    pub async fn update_subject_compatibility(
        &self,
        subject: &str,
        compatibility: &str,
    ) -> AppResult<()> {
        let enc = url_encode(subject);
        let url = format!("{}/config/{enc}", self.base_url());
        Self::check_json(
            self.apply_auth(self.http.put(&url))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .json(&json!({ "compatibility": compatibility.to_uppercase() }))
                .send()
                .await?,
        )
        .await?;
        Ok(())
    }

    pub async fn delete_version(&self, subject: &str, version: &str) -> AppResult<()> {
        let enc = url_encode(subject);
        let url = format!("{}/subjects/{enc}/versions/{version}", self.base_url());
        Self::check_json(self.apply_auth(self.http.delete(&url)).send().await?).await?;
        Ok(())
    }

    pub async fn delete_subject(&self, subject: &str) -> AppResult<()> {
        let enc = url_encode(subject);
        let url = format!("{}/subjects/{enc}", self.base_url());
        Self::check_json(self.apply_auth(self.http.delete(&url)).send().await?).await?;
        Ok(())
    }
}

fn url_encode(input: &str) -> String {
    url::form_urlencoded::byte_serialize(input.as_bytes()).collect()
}
