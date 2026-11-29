// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use crate::models::{
    ClusterProfile, KafkaConnectConfig, ProviderKind, ProviderPreset, SaslConfig, SaslMechanism,
    SchemaRegistryConfig, SecurityProtocol, TlsConfig,
};
use std::path::{Path, PathBuf};
use tokio::sync::RwLock;

pub struct ConfigStore {
    path: PathBuf,
    profiles: RwLock<Vec<ClusterProfile>>,
}

impl ConfigStore {
    pub fn load_or_init(custom_path: Option<PathBuf>, include_demo: bool) -> AppResult<Self> {
        let path = match custom_path {
            Some(p) => p,
            None => default_config_path(),
        };

        let profiles = if path.exists() {
            let raw = std::fs::read_to_string(&path).map_err(|e| {
                AppError::Internal(format!("Failed to read config file {}: {e}", path.display()))
            })?;
            let parsed: Vec<ClusterProfile> = serde_json::from_str(&raw).map_err(|e| {
                AppError::Internal(format!("Failed to parse config file {}: {e}", path.display()))
            })?;
            parsed
        } else {
            let mut initial = Vec::new();
            if include_demo {
                initial.push(default_demo_profile());
            }
            initial.push(default_local_docker_profile());
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(json) = serde_json::to_string_pretty(&initial) {
                let _ = std::fs::write(&path, json);
            }
            initial
        };

        Ok(Self {
            path,
            profiles: RwLock::new(profiles),
        })
    }

    pub fn config_path(&self) -> &Path {
        &self.path
    }

    pub async fn list(&self) -> Vec<ClusterProfile> {
        self.profiles.read().await.clone()
    }

    pub async fn get(&self, id: &str) -> AppResult<ClusterProfile> {
        self.profiles
            .read()
            .await
            .iter()
            .find(|p| p.id == id)
            .cloned()
            .ok_or_else(|| AppError::NotFound(format!("Cluster profile '{id}' not found")))
    }

    pub async fn upsert(&self, mut profile: ClusterProfile) -> AppResult<ClusterProfile> {
        if profile.name.trim().is_empty() {
            return Err(AppError::BadRequest("Cluster name is required".into()));
        }
        if profile.provider != ProviderKind::Demo && profile.bootstrap_servers.is_empty() {
            return Err(AppError::BadRequest(
                "At least one bootstrap server (host:port) is required".into(),
            ));
        }
        if profile.id.trim().is_empty() {
            profile.id = slugify_id(&profile.name);
        }

        let mut guard = self.profiles.write().await;
        if let Some(existing) = guard.iter_mut().find(|p| p.id == profile.id) {
            *existing = profile.clone();
        } else {
            guard.push(profile.clone());
        }
        persist(&self.path, &guard)?;
        Ok(profile)
    }

    pub async fn delete(&self, id: &str) -> AppResult<()> {
        let mut guard = self.profiles.write().await;
        let before = guard.len();
        guard.retain(|p| p.id != id);
        if guard.len() == before {
            return Err(AppError::NotFound(format!(
                "Cluster profile '{id}' not found"
            )));
        }
        persist(&self.path, &guard)?;
        Ok(())
    }
}

fn persist(path: &Path, profiles: &[ClusterProfile]) -> AppResult<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| AppError::Internal(format!("Failed to create config dir: {e}")))?;
    }
    let json = serde_json::to_string_pretty(profiles)
        .map_err(|e| AppError::Internal(format!("Failed to serialize profiles: {e}")))?;
    std::fs::write(path, json)
        .map_err(|e| AppError::Internal(format!("Failed to write config file: {e}")))?;
    Ok(())
}

fn default_config_path() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("kafkaloom")
        .join("clusters.json")
}

fn slugify_id(name: &str) -> String {
    let base: String = name
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let trimmed = base.trim_matches('-');
    let suffix = &uuid::Uuid::new_v4().to_string()[..6];
    if trimmed.is_empty() {
        format!("cluster-{suffix}")
    } else {
        format!("{trimmed}-{suffix}")
    }
}

pub fn default_demo_profile() -> ClusterProfile {
    ClusterProfile {
        id: "demo-sandbox".to_string(),
        name: "Demo Sandbox (KRaft)".to_string(),
        provider: ProviderKind::Demo,
        color: Some("#6366f1".to_string()),
        bootstrap_servers: vec!["demo-broker-1:9092".to_string()],
        security_protocol: SecurityProtocol::Plaintext,
        tls: TlsConfig::default(),
        sasl: SaslConfig::default(),
        schema_registry: Some(SchemaRegistryConfig {
            url: "http://demo-schema-registry:8081".to_string(),
            ..Default::default()
        }),
        kafka_connect: vec![KafkaConnectConfig {
            name: "demo-connect".to_string(),
            url: "http://demo-connect:8083".to_string(),
            ..Default::default()
        }],
        read_only: false,
        request_timeout_ms: 10_000,
        tags: vec!["sandbox".to_string(), "kraft".to_string()],
        pii_masking: Default::default(),
    }
}

pub fn default_local_docker_profile() -> ClusterProfile {
    ClusterProfile {
        id: "local-docker".to_string(),
        name: "Local Docker Kafka".to_string(),
        provider: ProviderKind::ApacheKafka,
        color: Some("#10b981".to_string()),
        bootstrap_servers: vec!["127.0.0.1:9092".to_string()],
        security_protocol: SecurityProtocol::Plaintext,
        tls: TlsConfig::default(),
        sasl: SaslConfig::default(),
        schema_registry: Some(SchemaRegistryConfig {
            url: "http://127.0.0.1:8081".to_string(),
            ..Default::default()
        }),
        kafka_connect: vec![KafkaConnectConfig {
            name: "local-connect".to_string(),
            url: "http://127.0.0.1:8083".to_string(),
            ..Default::default()
        }],
        read_only: false,
        request_timeout_ms: 10_000,
        tags: vec!["local".to_string(), "docker".to_string()],
        pii_masking: Default::default(),
    }
}

pub fn provider_presets() -> Vec<ProviderPreset> {
    vec![
        ProviderPreset {
            provider: ProviderKind::ApacheKafka,
            name: "Apache Kafka".into(),
            badge: "OSS".into(),
            description: "Self-managed Apache Kafka (KRaft or ZooKeeper) with Plaintext, SSL/mTLS, or SASL.".into(),
            default_port: 9092,
            default_security_protocol: SecurityProtocol::Plaintext,
            default_sasl_mechanism: SaslMechanism::None,
            bootstrap_placeholder: "localhost:9092,kafka-2:9092".into(),
            auth_hint: "Supports Plaintext, SSL/mTLS, SASL PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, and OAuthBearer.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::ConfluentCloud,
            name: "Confluent Cloud".into(),
            badge: "Cloud".into(),
            description: "Confluent Cloud managed clusters with API Key/Secret, OAuthBearer, and Confluent Schema Registry.".into(),
            default_port: 9092,
            default_security_protocol: SecurityProtocol::SaslSsl,
            default_sasl_mechanism: SaslMechanism::Plain,
            bootstrap_placeholder: "pkc-xxxxx.us-east-1.aws.confluent.cloud:9092".into(),
            auth_hint: "Use SASL_SSL + PLAIN with your Cluster API Key as Username and API Secret as Password.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::ConfluentPlatform,
            name: "Confluent Platform".into(),
            badge: "Enterprise".into(),
            description: "Self-hosted Confluent Platform with Schema Registry, Kafka Connect, and RBAC/mTLS.".into(),
            default_port: 9092,
            default_security_protocol: SecurityProtocol::SaslSsl,
            default_sasl_mechanism: SaslMechanism::ScramSha512,
            bootstrap_placeholder: "broker-1.internal:9092".into(),
            auth_hint: "Configure SASL/SCRAM, PLAIN, or mTLS plus your Schema Registry and Connect URLs.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::AwsMsk,
            name: "AWS MSK".into(),
            badge: "AWS".into(),
            description: "Amazon Managed Streaming for Apache Kafka with native SigV4 AWS_MSK_IAM, SCRAM, or mTLS.".into(),
            default_port: 9098,
            default_security_protocol: SecurityProtocol::SaslSsl,
            default_sasl_mechanism: SaslMechanism::AwsMskIam,
            bootstrap_placeholder: "b-1.mycluster.abc123.c2.kafka.us-east-1.amazonaws.com:9098".into(),
            auth_hint: "Native AWS_MSK_IAM SigV4 built in (port 9098). Provide AWS Region + Access Key/Secret (or env AWS_* vars).".into(),
        },
        ProviderPreset {
            provider: ProviderKind::Redpanda,
            name: "Redpanda".into(),
            badge: "C++".into(),
            description: "Redpanda Cloud or self-hosted clusters with built-in Schema Registry and Kafka API compatibility.".into(),
            default_port: 9092,
            default_security_protocol: SecurityProtocol::SaslSsl,
            default_sasl_mechanism: SaslMechanism::ScramSha256,
            bootstrap_placeholder: "seed-xxxxx.fmc.prd.cloud.redpanda.com:9092".into(),
            auth_hint: "Redpanda Cloud typically uses SASL_SSL + SCRAM-SHA-256 or SCRAM-SHA-512 with Schema Registry on port 8081/30081.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::Aiven,
            name: "Aiven for Kafka".into(),
            badge: "Managed".into(),
            description: "Aiven managed Apache Kafka with mTLS client certificates and Karapace Schema Registry.".into(),
            default_port: 19092,
            default_security_protocol: SecurityProtocol::Ssl,
            default_sasl_mechanism: SaslMechanism::None,
            bootstrap_placeholder: "kafka-myproject.aivencloud.com:19092".into(),
            auth_hint: "Paste your Aiven CA Certificate, Service Cert, and Service Key in the TLS / mTLS section.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::AzureEventHubs,
            name: "Azure Event Hubs".into(),
            badge: "Azure".into(),
            description: "Azure Event Hubs Kafka endpoint with $ConnectionString SASL PLAIN or Entra ID OAuthBearer.".into(),
            default_port: 9093,
            default_security_protocol: SecurityProtocol::SaslSsl,
            default_sasl_mechanism: SaslMechanism::Plain,
            bootstrap_placeholder: "mynamespace.servicebus.windows.net:9093".into(),
            auth_hint: "Set Username to '$ConnectionString' and Password to your full Event Hubs SAS connection string.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::Upstash,
            name: "Upstash Kafka".into(),
            badge: "Serverless".into(),
            description: "Serverless Upstash Kafka with SASL_SSL SCRAM-SHA-256 authentication.".into(),
            default_port: 9092,
            default_security_protocol: SecurityProtocol::SaslSsl,
            default_sasl_mechanism: SaslMechanism::ScramSha256,
            bootstrap_placeholder: "my-cluster.upstash.io:9092".into(),
            auth_hint: "Use SASL_SSL + SCRAM-SHA-256 with the credentials from your Upstash console.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::Strimzi,
            name: "Strimzi (Kubernetes)".into(),
            badge: "K8s".into(),
            description: "Kubernetes-native Apache Kafka managed by Strimzi Operator with SCRAM or TLS auth.".into(),
            default_port: 9094,
            default_security_protocol: SecurityProtocol::SaslSsl,
            default_sasl_mechanism: SaslMechanism::ScramSha512,
            bootstrap_placeholder: "my-cluster-kafka-bootstrap.kafka.svc:9093".into(),
            auth_hint: "Attach your Strimzi cluster CA PEM certificate and SCRAM-SHA-512 user secret or mTLS cert.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::Demo,
            name: "Demo Sandbox".into(),
            badge: "Built-in".into(),
            description: "Built-in realistic KRaft cluster simulator with streaming events, Schema Registry, and Kafka Connect.".into(),
            default_port: 9092,
            default_security_protocol: SecurityProtocol::Plaintext,
            default_sasl_mechanism: SaslMechanism::None,
            bootstrap_placeholder: "demo-broker-1:9092".into(),
            auth_hint: "No external Kafka server needed — great for exploring Kafkaloom features immediately.".into(),
        },
        ProviderPreset {
            provider: ProviderKind::Custom,
            name: "Custom Kafka".into(),
            badge: "Custom".into(),
            description: "Connect to any Kafka wire-protocol compatible broker (WarpStream, AutoMQ, Instaclustr, MSK Express, etc.).".into(),
            default_port: 9092,
            default_security_protocol: SecurityProtocol::Plaintext,
            default_sasl_mechanism: SaslMechanism::None,
            bootstrap_placeholder: "broker1.example.com:9092".into(),
            auth_hint: "Configure any combination of Plaintext/TLS/mTLS and PLAIN/SCRAM/OAUTHBEARER/AWS_MSK_IAM.".into(),
        },
    ]
}
