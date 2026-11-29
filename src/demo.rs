// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use crate::kafka::client::matches_filters;
use crate::models::{
    AclEntry, AlterConfigRequest, AlterQuotaRequest, AlterReassignmentsRequest, BrokerInfo,
    BrokerLogDir, ClientQuotaEntry, ClusterOverview, CompatibilityCheckRequest,
    CompatibilityCheckResult, ConfigEntry, ConnectClusterOverview, ConnectionTestResult,
    ConnectorDetail, ConnectorPlugin, ConnectorTaskStatus, ConsumerGroupDetail,
    ConsumerGroupMember, ConsumerGroupSummary, CreateConnectorRequest, CreatePartitionsRequest,
    CreateTopicRequest, DeleteRecordsRequest, ElectLeadersRequest, ElectLeadersResult,
    FetchMessagesQuery, KafkaMessage, MessageHeader, PartitionInfo, PartitionLag,
    PartitionReassignment, ProduceMessageRequest, ProduceResult, ProviderKind, PurgeTopicMode,
    PurgeTopicRequest, PurgeTopicResult, QuotaEntityComponent, RegisterSchemaRequest,
    ResetOffsetsRequest, ResetOffsetsResult, ResetOffsetsStrategy, SchemaRegistryOverview,
    SchemaSubjectSummary, SchemaVersionDetail, TopicDetail, TopicLogDirSize,
    TopicPartitionAssignment, TopicSummary,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::RwLock;

struct DemoTopic {
    name: String,
    is_internal: bool,
    replication_factor: usize,
    configs: BTreeMap<String, String>,
    partitions: Vec<DemoPartition>,
}

struct DemoPartition {
    id: i32,
    leader: i32,
    replicas: Vec<i32>,
    isr: Vec<i32>,
    earliest_offset: i64,
    messages: Vec<KafkaMessage>,
}

struct DemoGroup {
    group_id: String,
    state: String,
    protocol_type: String,
    protocol: String,
    coordinator_id: i32,
    members: Vec<ConsumerGroupMember>,
    offsets: BTreeMap<(String, i32), i64>,
}

struct DemoSchemaVersion {
    version: i32,
    id: i32,
    schema_type: String,
    schema: String,
}

struct DemoState {
    cluster_id: String,
    brokers: Vec<(i32, String, i32, String)>,
    broker_configs: BTreeMap<i32, BTreeMap<String, String>>,
    topics: BTreeMap<String, DemoTopic>,
    groups: BTreeMap<String, DemoGroup>,
    acls: Vec<AclEntry>,
    quotas: Vec<ClientQuotaEntry>,
    reassignments: Vec<PartitionReassignment>,
    global_compat: String,
    subject_compat: BTreeMap<String, String>,
    next_schema_id: i32,
    schemas: BTreeMap<String, Vec<DemoSchemaVersion>>,
    connectors: BTreeMap<String, ConnectorDetail>,
}

pub struct DemoCluster {
    state: RwLock<DemoState>,
}

impl DemoCluster {
    pub fn new() -> Self {
        let now = Utc::now().timestamp_millis();
        let brokers: Vec<(i32, String, i32, String)> = vec![
            (1, "demo-broker-1.kafkaloom.local".into(), 9092, "us-east-1a".into()),
            (2, "demo-broker-2.kafkaloom.local".into(), 9092, "us-east-1b".into()),
            (3, "demo-broker-3.kafkaloom.local".into(), 9092, "us-east-1c".into()),
        ];

        let mut broker_configs = BTreeMap::new();
        for &(id, _, _, ref rack) in &brokers {
            let mut m = BTreeMap::new();
            m.insert("broker.rack".into(), rack.clone());
            m.insert("log.retention.hours".into(), "168".into());
            m.insert("num.io.threads".into(), "8".into());
            m.insert("num.network.threads".into(), "3".into());
            m.insert("message.max.bytes".into(), "1048588".into());
            m.insert("compression.type".into(), "producer".into());
            m.insert("min.insync.replicas".into(), "2".into());
            m.insert("auto.create.topics.enable".into(), "false".into());
            m.insert("unclean.leader.election.enable".into(), "false".into());
            m.insert("log.segment.bytes".into(), "1073741824".into());
            broker_configs.insert(id, m);
        }

        let mut topics = BTreeMap::new();
        let specs = [
            ("orders.events", false, 6, 3, "delete", "604800000"),
            ("payments.transactions", false, 6, 3, "delete", "2592000000"),
            ("users.profiles", false, 3, 3, "compact", "-1"),
            ("telemetry.metrics", false, 8, 2, "delete", "86400000"),
            ("notifications.dlq", false, 3, 3, "delete", "1209600000"),
            ("audit.security.logs", false, 3, 3, "compact,delete", "7776000000"),
            ("__consumer_offsets", true, 12, 3, "compact", "-1"),
        ];

        for (name, is_internal, parts, rf, policy, retention) in specs {
            let mut configs = BTreeMap::new();
            configs.insert("cleanup.policy".into(), policy.into());
            configs.insert("retention.ms".into(), retention.into());
            configs.insert("compression.type".into(), "snappy".into());
            configs.insert("min.insync.replicas".into(), if rf >= 3 { "2" } else { "1" }.into());
            configs.insert("segment.bytes".into(), "1073741824".into());
            configs.insert("max.message.bytes".into(), "1048588".into());

            let mut partitions = Vec::new();
            for p in 0..parts {
                let leader = (p % 3) + 1;
                let mut replicas = Vec::new();
                for r in 0..rf {
                    replicas.push(((p + r as i32) % 3) + 1);
                }
                let isr = replicas.clone();
                let mut messages = Vec::new();
                if !is_internal {
                    let seed_count = match name {
                        "orders.events" => 18,
                        "payments.transactions" => 14,
                        "telemetry.metrics" => 12,
                        _ => 8,
                    };
                    for i in 0..seed_count {
                        let offset = 1000 + i as i64;
                        let ts = now - ((seed_count - i) as i64 * 42_000) - (p as i64 * 1_500);
                        messages.push(generate_demo_message(name, p, offset, ts));
                    }
                }
                partitions.push(DemoPartition {
                    id: p,
                    leader,
                    replicas,
                    isr,
                    earliest_offset: if is_internal { 0 } else { 1000 },
                    messages,
                });
            }
            topics.insert(
                name.to_string(),
                DemoTopic {
                    name: name.to_string(),
                    is_internal,
                    replication_factor: rf,
                    configs,
                    partitions,
                },
            );
        }

        let mut groups = BTreeMap::new();
        groups.insert(
            "order-fulfillment-svc".into(),
            DemoGroup {
                group_id: "order-fulfillment-svc".into(),
                state: "Stable".into(),
                protocol_type: "consumer".into(),
                protocol: "cooperative-sticky".into(),
                coordinator_id: 1,
                members: vec![
                    ConsumerGroupMember {
                        member_id: "fulfillment-pod-a-1f90".into(),
                        client_id: "order-fulfillment-1".into(),
                        client_host: "/10.42.1.18".into(),
                        assignments: vec![TopicPartitionAssignment {
                            topic: "orders.events".into(),
                            partitions: vec![0, 1, 2],
                        }],
                    },
                    ConsumerGroupMember {
                        member_id: "fulfillment-pod-b-4a2c".into(),
                        client_id: "order-fulfillment-2".into(),
                        client_host: "/10.42.1.24".into(),
                        assignments: vec![TopicPartitionAssignment {
                            topic: "orders.events".into(),
                            partitions: vec![3, 4, 5],
                        }],
                    },
                ],
                offsets: (0..6)
                    .map(|p| (("orders.events".into(), p), 1016 - (p % 3) as i64))
                    .collect(),
            },
        );
        groups.insert(
            "fraud-scoring-engine".into(),
            DemoGroup {
                group_id: "fraud-scoring-engine".into(),
                state: "Stable".into(),
                protocol_type: "consumer".into(),
                protocol: "range".into(),
                coordinator_id: 2,
                members: vec![ConsumerGroupMember {
                    member_id: "fraud-worker-01-9e12".into(),
                    client_id: "fraud-scorer".into(),
                    client_host: "/10.42.4.77".into(),
                    assignments: vec![TopicPartitionAssignment {
                        topic: "payments.transactions".into(),
                        partitions: vec![0, 1, 2, 3, 4, 5],
                    }],
                }],
                offsets: (0..6)
                    .map(|p| (("payments.transactions".into(), p), 1009 + (p % 2) as i64))
                    .collect(),
            },
        );
        groups.insert(
            "analytics-lakehouse-sink".into(),
            DemoGroup {
                group_id: "analytics-lakehouse-sink".into(),
                state: "Empty".into(),
                protocol_type: "consumer".into(),
                protocol: "sticky".into(),
                coordinator_id: 3,
                members: vec![],
                offsets: (0..8)
                    .map(|p| (("telemetry.metrics".into(), p), 1004))
                    .collect(),
            },
        );

        let acls = vec![
            AclEntry {
                resource_type: "TOPIC".into(),
                resource_name: "orders.".into(),
                pattern_type: "PREFIXED".into(),
                principal: "User:svc-checkout".into(),
                host: "*".into(),
                operation: "WRITE".into(),
                permission_type: "ALLOW".into(),
            },
            AclEntry {
                resource_type: "TOPIC".into(),
                resource_name: "orders.events".into(),
                pattern_type: "LITERAL".into(),
                principal: "User:svc-fulfillment".into(),
                host: "*".into(),
                operation: "READ".into(),
                permission_type: "ALLOW".into(),
            },
            AclEntry {
                resource_type: "GROUP".into(),
                resource_name: "order-fulfillment-svc".into(),
                pattern_type: "LITERAL".into(),
                principal: "User:svc-fulfillment".into(),
                host: "*".into(),
                operation: "READ".into(),
                permission_type: "ALLOW".into(),
            },
            AclEntry {
                resource_type: "TOPIC".into(),
                resource_name: "audit.security.logs".into(),
                pattern_type: "LITERAL".into(),
                principal: "User:guest".into(),
                host: "*".into(),
                operation: "DELETE".into(),
                permission_type: "DENY".into(),
            },
        ];

        let quotas = vec![
            ClientQuotaEntry {
                entities: vec![QuotaEntityComponent {
                    entity_type: "user".into(),
                    entity_name: Some("svc-checkout".into()),
                }],
                values: BTreeMap::from([
                    ("producer_byte_rate".into(), 10_485_760.0),
                    ("consumer_byte_rate".into(), 20_971_520.0),
                ]),
            },
            ClientQuotaEntry {
                entities: vec![QuotaEntityComponent {
                    entity_type: "client-id".into(),
                    entity_name: Some("analytics-batch".into()),
                }],
                values: BTreeMap::from([
                    ("consumer_byte_rate".into(), 5_242_880.0),
                    ("request_percentage".into(), 50.0),
                ]),
            },
        ];

        let mut schemas = BTreeMap::new();
        schemas.insert(
            "orders.events-value".into(),
            vec![
                DemoSchemaVersion {
                    version: 1,
                    id: 1,
                    schema_type: "AVRO".into(),
                    schema: serde_json::to_string_pretty(&json!({
                        "type": "record",
                        "name": "OrderEvent",
                        "namespace": "com.kafkaloom.orders",
                        "fields": [
                            {"name": "order_id", "type": "string"},
                            {"name": "customer_id", "type": "string"},
                            {"name": "total_cents", "type": "long"},
                            {"name": "currency", "type": "string"},
                            {"name": "status", "type": "string"}
                        ]
                    }))
                    .unwrap(),
                },
                DemoSchemaVersion {
                    version: 2,
                    id: 2,
                    schema_type: "AVRO".into(),
                    schema: serde_json::to_string_pretty(&json!({
                        "type": "record",
                        "name": "OrderEvent",
                        "namespace": "com.kafkaloom.orders",
                        "fields": [
                            {"name": "order_id", "type": "string"},
                            {"name": "customer_id", "type": "string"},
                            {"name": "total_cents", "type": "long"},
                            {"name": "currency", "type": "string"},
                            {"name": "status", "type": "string"},
                            {"name": "region", "type": ["null", "string"], "default": null},
                            {"name": "priority", "type": "int", "default": 1}
                        ]
                    }))
                    .unwrap(),
                },
            ],
        );
        schemas.insert(
            "payments.transactions-value".into(),
            vec![DemoSchemaVersion {
                version: 1,
                id: 3,
                schema_type: "JSON".into(),
                schema: serde_json::to_string_pretty(&json!({
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "title": "PaymentTransaction",
                    "type": "object",
                    "properties": {
                        "tx_id": {"type": "string"},
                        "amount": {"type": "number"},
                        "provider": {"type": "string", "enum": ["stripe", "adyen", "braintree"]},
                        "approved": {"type": "boolean"}
                    },
                    "required": ["tx_id", "amount", "approved"]
                }))
                .unwrap(),
            }],
        );
        schemas.insert(
            "telemetry.metrics-value".into(),
            vec![DemoSchemaVersion {
                version: 1,
                id: 4,
                schema_type: "PROTOBUF".into(),
                schema: "syntax = \"proto3\";\npackage kafkaloom.telemetry;\n\nmessage MetricSample {\n  string service = 1;\n  string metric_name = 2;\n  double value = 3;\n  int64 timestamp_ms = 4;\n  map<string, string> labels = 5;\n}\n".into(),
            }],
        );

        let mut connectors = BTreeMap::new();
        connectors.insert(
            "pg-orders-cdc-source".into(),
            ConnectorDetail {
                name: "pg-orders-cdc-source".into(),
                connector_type: "source".into(),
                state: "RUNNING".into(),
                worker_id: "connect-worker-1:8083".into(),
                trace: None,
                config: BTreeMap::from([
                    ("connector.class".into(), "io.debezium.connector.postgresql.PostgresConnector".into()),
                    ("tasks.max".into(), "1".into()),
                    ("database.hostname".into(), "pg-primary.internal".into()),
                    ("database.dbname".into(), "commerce".into()),
                    ("topic.prefix".into(), "orders".into()),
                ]),
                tasks: vec![ConnectorTaskStatus {
                    id: 0,
                    state: "RUNNING".into(),
                    worker_id: "connect-worker-1:8083".into(),
                    trace: None,
                }],
            },
        );
        connectors.insert(
            "s3-events-archive-sink".into(),
            ConnectorDetail {
                name: "s3-events-archive-sink".into(),
                connector_type: "sink".into(),
                state: "RUNNING".into(),
                worker_id: "connect-worker-2:8083".into(),
                trace: None,
                config: BTreeMap::from([
                    ("connector.class".into(), "io.confluent.connect.s3.S3SinkConnector".into()),
                    ("tasks.max".into(), "2".into()),
                    ("topics".into(), "orders.events,payments.transactions".into()),
                    ("s3.bucket.name".into(), "prod-kafka-lakehouse".into()),
                    ("flush.size".into(), "1000".into()),
                ]),
                tasks: vec![
                    ConnectorTaskStatus {
                        id: 0,
                        state: "RUNNING".into(),
                        worker_id: "connect-worker-1:8083".into(),
                        trace: None,
                    },
                    ConnectorTaskStatus {
                        id: 1,
                        state: "FAILED".into(),
                        worker_id: "connect-worker-2:8083".into(),
                        trace: Some(
                            "org.apache.kafka.connect.errors.RetriableException: S3 PutObject throttled (SlowDown 503)\n\tat io.confluent.connect.s3.storage.S3Storage.commit(S3Storage.java:214)\n\tat io.confluent.connect.s3.TopicPartitionWriter.commitFile(TopicPartitionWriter.java:538)".into(),
                        ),
                    },
                ],
            },
        );
        connectors.insert(
            "opensearch-audit-sink".into(),
            ConnectorDetail {
                name: "opensearch-audit-sink".into(),
                connector_type: "sink".into(),
                state: "PAUSED".into(),
                worker_id: "connect-worker-1:8083".into(),
                trace: None,
                config: BTreeMap::from([
                    ("connector.class".into(), "io.aiven.kafka.connect.opensearch.OpensearchSinkConnector".into()),
                    ("tasks.max".into(), "1".into()),
                    ("topics".into(), "audit.security.logs".into()),
                    ("connection.url".into(), "https://opensearch.internal:9200".into()),
                ]),
                tasks: vec![ConnectorTaskStatus {
                    id: 0,
                    state: "PAUSED".into(),
                    worker_id: "connect-worker-1:8083".into(),
                    trace: None,
                }],
            },
        );

        Self {
            state: RwLock::new(DemoState {
                cluster_id: "KL-DEMO-KRAFT-9F4A2B".into(),
                brokers,
                broker_configs,
                topics,
                groups,
                acls,
                quotas,
                reassignments: vec![],
                global_compat: "BACKWARD".into(),
                subject_compat: BTreeMap::from([("orders.events-value".into(), "FULL_TRANSITIVE".into())]),
                next_schema_id: 5,
                schemas,
                connectors,
            }),
        }
    }

    pub async fn test_connection(&self) -> ConnectionTestResult {
        let s = self.state.read().await;
        ConnectionTestResult {
            ok: true,
            latency_ms: 4,
            cluster_id: Some(s.cluster_id.clone()),
            broker_count: s.brokers.len(),
            controller_id: Some(1),
            api_count: 68,
            message: "Connected to Built-in Demo Sandbox (3 KRaft brokers)".into(),
            schema_registry_ok: Some(true),
            connect_clusters_ok: vec![("demo-connect".into(), true)],
        }
    }

    pub async fn overview(&self, read_only: bool) -> ClusterOverview {
        let s = self.state.read().await;
        let mut leader_counts: BTreeMap<i32, usize> = BTreeMap::new();
        let mut replica_counts: BTreeMap<i32, usize> = BTreeMap::new();
        let mut isr_counts: BTreeMap<i32, usize> = BTreeMap::new();
        let mut topic_count = 0;
        let mut internal_topic_count = 0;
        let mut partition_count = 0;
        let mut urp = 0;
        let mut total_msgs = 0i64;
        let mut total_disk = 0i64;

        for t in s.topics.values() {
            if t.is_internal {
                internal_topic_count += 1;
            } else {
                topic_count += 1;
            }
            for p in &t.partitions {
                partition_count += 1;
                *leader_counts.entry(p.leader).or_default() += 1;
                for &r in &p.replicas {
                    *replica_counts.entry(r).or_default() += 1;
                }
                for &i in &p.isr {
                    *isr_counts.entry(i).or_default() += 1;
                }
                if p.isr.len() < p.replicas.len() {
                    urp += 1;
                }
                total_msgs += p.messages.len() as i64;
                total_disk += (p.messages.len() as i64 * 1450) + 128_000;
            }
        }

        let brokers: Vec<BrokerInfo> = s
            .brokers
            .iter()
            .map(|(id, host, port, rack)| BrokerInfo {
                node_id: *id,
                host: host.clone(),
                port: *port,
                rack: Some(rack.clone()),
                is_controller: *id == 1,
                leader_partitions: *leader_counts.get(id).unwrap_or(&0),
                replica_partitions: *replica_counts.get(id).unwrap_or(&0),
                in_sync_partitions: *isr_counts.get(id).unwrap_or(&0),
                disk_bytes: Some(total_disk / 3 + (*id as i64 * 82_000)),
            })
            .collect();

        ClusterOverview {
            cluster_id: s.cluster_id.clone(),
            provider: ProviderKind::Demo,
            controller_id: 1,
            broker_count: brokers.len(),
            topic_count,
            internal_topic_count,
            partition_count,
            under_replicated_partitions: urp,
            offline_partitions: 0,
            in_sync_replicas_pct: 100.0,
            consumer_group_count: s.groups.len(),
            total_messages_estimate: total_msgs,
            total_disk_bytes: Some(total_disk),
            brokers,
            api_versions_count: 68,
            cluster_mode: "KRaft (Simulated)".into(),
            read_only,
            schema_registry_configured: true,
            kafka_connect_count: 1,
        }
    }

    pub async fn get_broker_configs(&self, broker_id: i32) -> AppResult<Vec<ConfigEntry>> {
        let s = self.state.read().await;
        let map = s
            .broker_configs
            .get(&broker_id)
            .ok_or_else(|| AppError::NotFound(format!("Broker {broker_id} not found")))?;
        Ok(map
            .iter()
            .map(|(k, v)| ConfigEntry {
                name: k.clone(),
                value: Some(v.clone()),
                read_only: k == "broker.rack",
                is_default: false,
                is_sensitive: false,
                source: "DYNAMIC_BROKER_CONFIG".into(),
                documentation: None,
            })
            .collect())
    }

    pub async fn alter_broker_configs(
        &self,
        broker_id: i32,
        req: &AlterConfigRequest,
    ) -> AppResult<()> {
        let mut s = self.state.write().await;
        let map = s
            .broker_configs
            .get_mut(&broker_id)
            .ok_or_else(|| AppError::NotFound(format!("Broker {broker_id} not found")))?;
        for (k, v) in &req.configs {
            match v {
                Some(val) => {
                    map.insert(k.clone(), val.clone());
                }
                None => {
                    map.remove(k);
                }
            }
        }
        Ok(())
    }

    pub async fn describe_log_dirs(&self) -> Vec<BrokerLogDir> {
        let s = self.state.read().await;
        s.brokers
            .iter()
            .map(|(bid, _, _, _)| {
                let mut topics = Vec::new();
                let mut total = 0i64;
                for t in s.topics.values() {
                    for p in &t.partitions {
                        if p.replicas.contains(bid) {
                            let sz = (p.messages.len() as i64 * 1450) + 65_536;
                            total += sz;
                            topics.push(TopicLogDirSize {
                                topic: t.name.clone(),
                                partition: p.id,
                                size_bytes: sz,
                                offset_lag: 0,
                                is_future: false,
                            });
                        }
                    }
                }
                BrokerLogDir {
                    broker_id: *bid,
                    path: format!("/var/lib/kafka/data-broker-{bid}"),
                    error: None,
                    total_bytes: total,
                    topics,
                }
            })
            .collect()
    }

    pub async fn list_reassignments(&self) -> Vec<PartitionReassignment> {
        self.state.read().await.reassignments.clone()
    }

    pub async fn alter_reassignments(&self, req: &AlterReassignmentsRequest) -> AppResult<()> {
        let mut s = self.state.write().await;
        for a in &req.assignments {
            if let Some(topic) = s.topics.get_mut(&a.topic) {
                if let Some(part) = topic.partitions.iter_mut().find(|p| p.id == a.partition) {
                    if let Some(new_reps) = &a.replicas {
                        if !new_reps.is_empty() {
                            part.replicas = new_reps.clone();
                            part.isr = new_reps.clone();
                            part.leader = new_reps[0];
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn elect_leaders(&self, req: &ElectLeadersRequest) -> Vec<ElectLeadersResult> {
        let mut s = self.state.write().await;
        let mut out = Vec::new();
        for t in s.topics.values_mut() {
            for p in &mut t.partitions {
                if req.partitions.is_empty()
                    || req
                        .partitions
                        .iter()
                        .any(|r| r.topic == t.name && r.partition == p.id)
                {
                    if let Some(&pref) = p.replicas.first() {
                        p.leader = pref;
                    }
                    out.push(ElectLeadersResult {
                        topic: t.name.clone(),
                        partition: p.id,
                        error_code: 0,
                        error_message: None,
                    });
                }
            }
        }
        out
    }

    pub async fn list_topics(&self, include_internal: bool) -> Vec<TopicSummary> {
        let s = self.state.read().await;
        s.topics
            .values()
            .filter(|t| include_internal || !t.is_internal)
            .map(|t| {
                let total: i64 = t.partitions.iter().map(|p| p.messages.len() as i64).sum();
                let sz = total * 1450 + (t.partitions.len() as i64 * 65_536);
                TopicSummary {
                    name: t.name.clone(),
                    is_internal: t.is_internal,
                    partition_count: t.partitions.len(),
                    replication_factor: t.replication_factor,
                    under_replicated_partitions: 0,
                    offline_partitions: 0,
                    cleanup_policy: t.configs.get("cleanup.policy").cloned(),
                    retention_ms: t.configs.get("retention.ms").cloned(),
                    total_messages: Some(total),
                    size_bytes: Some(sz),
                }
            })
            .collect()
    }

    pub async fn get_topic_detail(&self, topic_name: &str) -> AppResult<TopicDetail> {
        let s = self.state.read().await;
        let t = s
            .topics
            .get(topic_name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;
        let partitions: Vec<PartitionInfo> = t
            .partitions
            .iter()
            .map(|p| {
                let latest = p.earliest_offset + p.messages.len() as i64;
                PartitionInfo {
                    partition_id: p.id,
                    leader: p.leader,
                    replicas: p.replicas.clone(),
                    isr: p.isr.clone(),
                    offline_replicas: vec![],
                    earliest_offset: p.earliest_offset,
                    latest_offset: latest,
                    message_count: p.messages.len() as i64,
                }
            })
            .collect();
        let total_messages: i64 = partitions.iter().map(|p| p.message_count).sum();
        let configs = t
            .configs
            .iter()
            .map(|(k, v)| ConfigEntry {
                name: k.clone(),
                value: Some(v.clone()),
                read_only: false,
                is_default: false,
                is_sensitive: false,
                source: "DYNAMIC_TOPIC_CONFIG".into(),
                documentation: None,
            })
            .collect();
        Ok(TopicDetail {
            name: t.name.clone(),
            is_internal: t.is_internal,
            partition_count: partitions.len(),
            replication_factor: t.replication_factor,
            under_replicated_partitions: 0,
            offline_partitions: 0,
            total_messages,
            size_bytes: Some(total_messages * 1450 + partitions.len() as i64 * 65_536),
            partitions,
            configs,
        })
    }

    pub async fn create_topic(&self, req: &CreateTopicRequest) -> AppResult<()> {
        let mut s = self.state.write().await;
        if s.topics.contains_key(&req.name) {
            return Err(AppError::BadRequest(format!(
                "Topic '{}' already exists",
                req.name
            )));
        }
        let rf = (req.replication_factor as usize).clamp(1, 3);
        let parts = req.num_partitions.clamp(1, 128);
        let mut configs = BTreeMap::from([
            ("cleanup.policy".into(), "delete".into()),
            ("retention.ms".into(), "604800000".into()),
            ("compression.type".into(), "producer".into()),
        ]);
        for (k, v) in &req.configs {
            configs.insert(k.clone(), v.clone());
        }
        let partitions = (0..parts)
            .map(|p| {
                let leader = (p % 3) + 1;
                let replicas: Vec<i32> = (0..rf).map(|r| ((p + r as i32) % 3) + 1).collect();
                DemoPartition {
                    id: p,
                    leader,
                    isr: replicas.clone(),
                    replicas,
                    earliest_offset: 0,
                    messages: vec![],
                }
            })
            .collect();
        s.topics.insert(
            req.name.clone(),
            DemoTopic {
                name: req.name.clone(),
                is_internal: req.name.starts_with("__"),
                replication_factor: rf,
                configs,
                partitions,
            },
        );
        Ok(())
    }

    pub async fn delete_topic(&self, name: &str) -> AppResult<()> {
        let mut s = self.state.write().await;
        s.topics
            .remove(name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{name}' not found")))?;
        Ok(())
    }

    pub async fn create_partitions(
        &self,
        topic_name: &str,
        req: &CreatePartitionsRequest,
    ) -> AppResult<()> {
        let mut s = self.state.write().await;
        let t = s
            .topics
            .get_mut(topic_name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;
        let current = t.partitions.len() as i32;
        if req.new_total_count <= current {
            return Err(AppError::BadRequest(format!(
                "new_total_count ({}) must exceed current partition count ({current})",
                req.new_total_count
            )));
        }
        for p in current..req.new_total_count {
            let leader = (p % 3) + 1;
            let replicas: Vec<i32> = (0..t.replication_factor)
                .map(|r| ((p + r as i32) % 3) + 1)
                .collect();
            t.partitions.push(DemoPartition {
                id: p,
                leader,
                isr: replicas.clone(),
                replicas,
                earliest_offset: 0,
                messages: vec![],
            });
        }
        Ok(())
    }

    pub async fn alter_topic_configs(
        &self,
        topic_name: &str,
        req: &AlterConfigRequest,
    ) -> AppResult<()> {
        let mut s = self.state.write().await;
        let t = s
            .topics
            .get_mut(topic_name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;
        for (k, v) in &req.configs {
            match v {
                Some(val) => {
                    t.configs.insert(k.clone(), val.clone());
                }
                None => {
                    t.configs.remove(k);
                }
            }
        }
        Ok(())
    }

    pub async fn delete_records(
        &self,
        topic_name: &str,
        req: &DeleteRecordsRequest,
    ) -> AppResult<()> {
        let mut s = self.state.write().await;
        let t = s
            .topics
            .get_mut(topic_name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;
        for (&pid, &off) in &req.partition_offsets {
            if let Some(p) = t.partitions.iter_mut().find(|p| p.id == pid) {
                let high = p.earliest_offset + p.messages.len() as i64;
                let cut = if off < 0 { high } else { off.min(high) };
                p.messages.retain(|m| m.offset >= cut);
                p.earliest_offset = cut;
            }
        }
        Ok(())
    }

    pub async fn purge_topic(
        &self,
        topic_name: &str,
        req: &PurgeTopicRequest,
    ) -> AppResult<PurgeTopicResult> {
        let mut s = self.state.write().await;
        let t = s
            .topics
            .get_mut(topic_name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;

        let mut cleared = Vec::new();
        let mut deleted = 0i64;

        for p in &mut t.partitions {
            if !req.partitions.is_empty() && !req.partitions.contains(&p.id) {
                continue;
            }
            let high = p.earliest_offset + p.messages.len() as i64;
            let before_len = p.messages.len() as i64;
            let cut = match req.mode {
                PurgeTopicMode::All => high,
                PurgeTopicMode::BeforeOffset => {
                    let off = req.before_offset.ok_or_else(|| {
                        AppError::BadRequest("before_offset is required".into())
                    })?;
                    off.clamp(p.earliest_offset, high)
                }
                PurgeTopicMode::BeforeTimestamp => {
                    let ts = req.before_timestamp_ms.ok_or_else(|| {
                        AppError::BadRequest("before_timestamp_ms is required".into())
                    })?;
                    p.messages
                        .iter()
                        .find(|m| m.timestamp_ms >= ts)
                        .map(|m| m.offset)
                        .unwrap_or(high)
                }
            };
            p.messages.retain(|m| m.offset >= cut);
            let after_len = p.messages.len() as i64;
            p.earliest_offset = cut;
            deleted += (before_len - after_len).max(0);
            cleared.push((p.id, cut));
        }

        Ok(PurgeTopicResult {
            topic: topic_name.to_string(),
            cleared_partitions: cleared,
            estimated_deleted_records: deleted,
        })
    }

    pub async fn fetch_messages(
        &self,
        topic_name: &str,
        query: &FetchMessagesQuery,
    ) -> AppResult<Vec<KafkaMessage>> {
        let s = self.state.read().await;
        let t = s
            .topics
            .get(topic_name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;
        let filter_lower = query
            .filter
            .as_deref()
            .map(|x| x.trim().to_lowercase())
            .filter(|x| !x.is_empty());
        let key_filter_lower = query
            .key_filter
            .as_deref()
            .map(|x| x.trim().to_lowercase())
            .filter(|x| !x.is_empty());

        let mut msgs = Vec::new();
        for p in &t.partitions {
            if query.partition.map(|id| id != p.id).unwrap_or(false) {
                continue;
            }
            for m in &p.messages {
                if query.seek == "offset" {
                    if let Some(off) = query.offset {
                        if m.offset < off {
                            continue;
                        }
                    }
                } else if query.seek == "timestamp" {
                    if let Some(ts) = query.timestamp_ms {
                        if m.timestamp_ms < ts {
                            continue;
                        }
                    }
                }
                if matches_filters(m, filter_lower.as_deref(), key_filter_lower.as_deref()) {
                    msgs.push(m.clone());
                }
            }
        }
        if query.seek == "latest" {
            msgs.sort_by(|a, b| b.timestamp_ms.cmp(&a.timestamp_ms).then(b.offset.cmp(&a.offset)));
        } else {
            msgs.sort_by(|a, b| a.timestamp_ms.cmp(&b.timestamp_ms).then(a.offset.cmp(&b.offset)));
        }
        msgs.truncate(query.limit.clamp(1, 500));
        Ok(msgs)
    }

    pub async fn produce_message(
        &self,
        topic_name: &str,
        req: &ProduceMessageRequest,
    ) -> AppResult<ProduceResult> {
        let mut s = self.state.write().await;
        let t = s
            .topics
            .get_mut(topic_name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;
        if t.partitions.is_empty() {
            return Err(AppError::BadRequest("Topic has no partitions".into()));
        }
        let pid = req
            .partition
            .unwrap_or_else(|| (rand::random::<u32>() % t.partitions.len() as u32) as i32);
        let p = t
            .partitions
            .iter_mut()
            .find(|p| p.id == pid)
            .ok_or_else(|| AppError::BadRequest(format!("Invalid partition {pid}")))?;

        let now = Utc::now().timestamp_millis();
        let base_offset = p.earliest_offset + p.messages.len() as i64;
        let count = req.repeat.clamp(1, 500);
        for i in 0..count {
            let val = req.value.clone();
            let fmt = match &val {
                Some(v) if serde_json::from_str::<Value>(v.trim()).is_ok() => "json",
                Some(_) => "text",
                None => "tombstone",
            };
            let size = req.key.as_ref().map(|k| k.len()).unwrap_or(0)
                + val.as_ref().map(|v| v.len()).unwrap_or(0);
            p.messages.push(KafkaMessage {
                topic: topic_name.to_string(),
                partition: pid,
                offset: base_offset + i as i64,
                timestamp_ms: now + i as i64,
                key_base64: req.key.as_ref().map(|k| B64.encode(k.as_bytes())),
                key: req.key.clone(),
                value_base64: val.as_ref().map(|v| B64.encode(v.as_bytes())),
                value: val,
                value_format: if req.schema_id.is_some() {
                    "schema_wire".into()
                } else {
                    fmt.into()
                },
                schema_id: req.schema_id,
                headers: req.headers.clone(),
                size_bytes: size,
            });
        }
        Ok(ProduceResult {
            topic: topic_name.to_string(),
            partition: pid,
            base_offset,
            produced_count: count,
            timestamp_ms: now,
        })
    }

    /// Generate a fresh live streaming message for WebSocket tailing in Demo mode.
    pub async fn emit_live_message(&self, topic_name: &str) -> AppResult<KafkaMessage> {
        let mut s = self.state.write().await;
        let t = s
            .topics
            .get_mut(topic_name)
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;
        let idx = (rand::random::<u32>() as usize) % t.partitions.len().max(1);
        let p = &mut t.partitions[idx];
        let offset = p.earliest_offset + p.messages.len() as i64;
        let msg = generate_demo_message(topic_name, p.id, offset, Utc::now().timestamp_millis());
        p.messages.push(msg.clone());
        Ok(msg)
    }

    pub async fn list_consumer_groups(&self) -> Vec<ConsumerGroupSummary> {
        let s = self.state.read().await;
        s.groups
            .values()
            .map(|g| {
                let mut topics = BTreeSet::new();
                let mut total_lag = 0i64;
                for ((tname, pid), &cur) in &g.offsets {
                    topics.insert(tname.clone());
                    if let Some(t) = s.topics.get(tname) {
                        if let Some(p) = t.partitions.iter().find(|p| p.id == *pid) {
                            let end = p.earliest_offset + p.messages.len() as i64;
                            total_lag += (end - cur).max(0);
                        }
                    }
                }
                ConsumerGroupSummary {
                    group_id: g.group_id.clone(),
                    state: g.state.clone(),
                    protocol_type: g.protocol_type.clone(),
                    protocol: g.protocol.clone(),
                    coordinator_id: Some(g.coordinator_id),
                    member_count: g.members.len(),
                    topic_count: topics.len(),
                    topics: topics.into_iter().collect(),
                    total_lag,
                }
            })
            .collect()
    }

    pub async fn get_consumer_group_detail(&self, group_id: &str) -> AppResult<ConsumerGroupDetail> {
        let s = self.state.read().await;
        let g = s
            .groups
            .get(group_id)
            .ok_or_else(|| AppError::NotFound(format!("Consumer group '{group_id}' not found")))?;
        let mut offsets = Vec::new();
        let mut total_lag = 0i64;
        for ((tname, pid), &cur) in &g.offsets {
            let (earliest, end) = s
                .topics
                .get(tname)
                .and_then(|t| t.partitions.iter().find(|p| p.id == *pid))
                .map(|p| (p.earliest_offset, p.earliest_offset + p.messages.len() as i64))
                .unwrap_or((0, 0));
            let lag = (end - cur).max(0);
            total_lag += lag;
            let owner = g.members.iter().find(|m| {
                m.assignments
                    .iter()
                    .any(|a| a.topic == *tname && a.partitions.contains(pid))
            });
            offsets.push(PartitionLag {
                topic: tname.clone(),
                partition: *pid,
                current_offset: cur,
                earliest_offset: earliest,
                end_offset: end,
                lag,
                member_id: owner.map(|m| m.member_id.clone()),
                client_id: owner.map(|m| m.client_id.clone()),
                client_host: owner.map(|m| m.client_host.clone()),
            });
        }
        Ok(ConsumerGroupDetail {
            group_id: g.group_id.clone(),
            state: g.state.clone(),
            protocol_type: g.protocol_type.clone(),
            protocol: g.protocol.clone(),
            coordinator_id: Some(g.coordinator_id),
            total_lag,
            members: g.members.clone(),
            offsets,
        })
    }

    pub async fn reset_offsets(
        &self,
        group_id: &str,
        req: &ResetOffsetsRequest,
    ) -> AppResult<ResetOffsetsResult> {
        let mut s = self.state.write().await;
        let part_bounds: Vec<(i32, i64, i64)> = {
            let t = s
                .topics
                .get(&req.topic)
                .ok_or_else(|| AppError::NotFound(format!("Topic '{}' not found", req.topic)))?;
            t.partitions
                .iter()
                .filter(|p| req.partitions.is_empty() || req.partitions.contains(&p.id))
                .map(|p| (p.id, p.earliest_offset, p.earliest_offset + p.messages.len() as i64))
                .collect()
        };
        let g = s
            .groups
            .get_mut(group_id)
            .ok_or_else(|| AppError::NotFound(format!("Consumer group '{group_id}' not found")))?;
        let mut updated = Vec::new();
        for (pid, lo, hi) in part_bounds {
            let next = match req.strategy {
                ResetOffsetsStrategy::Earliest => lo,
                ResetOffsetsStrategy::Latest => hi,
                ResetOffsetsStrategy::SpecificOffset => req.offset.unwrap_or(lo).clamp(lo, hi),
                ResetOffsetsStrategy::Timestamp => lo,
                ResetOffsetsStrategy::ShiftBy => {
                    let cur = *g.offsets.get(&(req.topic.clone(), pid)).unwrap_or(&lo);
                    (cur + req.shift_by.unwrap_or(0)).clamp(lo, hi)
                }
            };
            g.offsets.insert((req.topic.clone(), pid), next);
            updated.push((pid, next));
        }
        Ok(ResetOffsetsResult {
            group_id: group_id.to_string(),
            topic: req.topic.clone(),
            updated_partitions: updated,
        })
    }

    pub async fn delete_group(&self, group_id: &str) -> AppResult<()> {
        let mut s = self.state.write().await;
        s.groups
            .remove(group_id)
            .ok_or_else(|| AppError::NotFound(format!("Consumer group '{group_id}' not found")))?;
        Ok(())
    }

    pub async fn list_acls(&self) -> Vec<AclEntry> {
        self.state.read().await.acls.clone()
    }

    pub async fn create_acl(&self, entry: AclEntry) {
        self.state.write().await.acls.push(entry);
    }

    pub async fn delete_acl(&self, entry: &AclEntry) {
        let mut s = self.state.write().await;
        s.acls.retain(|a| {
            !(a.resource_type == entry.resource_type
                && a.resource_name == entry.resource_name
                && a.pattern_type == entry.pattern_type
                && a.principal == entry.principal
                && a.host == entry.host
                && a.operation == entry.operation
                && a.permission_type == entry.permission_type)
        });
    }

    pub async fn list_quotas(&self) -> Vec<ClientQuotaEntry> {
        self.state.read().await.quotas.clone()
    }

    pub async fn alter_quota(&self, req: &AlterQuotaRequest) {
        let mut s = self.state.write().await;
        if let Some(existing) = s.quotas.iter_mut().find(|q| {
            q.entities.len() == req.entities.len()
                && q.entities
                    .iter()
                    .zip(&req.entities)
                    .all(|(a, b)| a.entity_type == b.entity_type && a.entity_name == b.entity_name)
        }) {
            for (k, v) in &req.values {
                match v {
                    Some(val) => {
                        existing.values.insert(k.clone(), *val);
                    }
                    None => {
                        existing.values.remove(k);
                    }
                }
            }
            s.quotas.retain(|q| !q.values.is_empty());
        } else {
            let values: BTreeMap<String, f64> = req
                .values
                .iter()
                .filter_map(|(k, v)| v.map(|val| (k.clone(), val)))
                .collect();
            if !values.is_empty() {
                s.quotas.push(ClientQuotaEntry {
                    entities: req.entities.clone(),
                    values,
                });
            }
        }
    }

    // Schema Registry (Demo)
    pub async fn schema_overview(&self) -> SchemaRegistryOverview {
        let s = self.state.read().await;
        let subjects: Vec<SchemaSubjectSummary> = s
            .schemas
            .iter()
            .filter_map(|(subj, vers)| {
                let latest = vers.last()?;
                Some(SchemaSubjectSummary {
                    subject: subj.clone(),
                    latest_version: latest.version,
                    version_count: vers.len(),
                    schema_type: latest.schema_type.clone(),
                    schema_id: latest.id,
                    compatibility: s.subject_compat.get(subj).cloned(),
                })
            })
            .collect();
        SchemaRegistryOverview {
            url: "http://demo-schema-registry:8081 (Simulated)".into(),
            compatibility_level: s.global_compat.clone(),
            mode: Some("READWRITE".into()),
            subject_count: subjects.len(),
            subjects,
        }
    }

    pub async fn schema_version(
        &self,
        subject: &str,
        version: &str,
    ) -> AppResult<SchemaVersionDetail> {
        let s = self.state.read().await;
        let vers = s
            .schemas
            .get(subject)
            .ok_or_else(|| AppError::NotFound(format!("Subject '{subject}' not found")))?;
        let target = if version == "latest" {
            vers.last()
        } else {
            let vnum: i32 = version
                .parse()
                .map_err(|_| AppError::BadRequest(format!("Invalid version '{version}'")))?;
            vers.iter().find(|v| v.version == vnum)
        }
        .ok_or_else(|| AppError::NotFound(format!("Version '{version}' not found")))?;

        Ok(SchemaVersionDetail {
            subject: subject.to_string(),
            version: target.version,
            id: target.id,
            schema_type: target.schema_type.clone(),
            schema: target.schema.clone(),
            versions: vers.iter().map(|v| v.version).collect(),
            compatibility: s.subject_compat.get(subject).cloned(),
        })
    }

    pub async fn schema_by_id(&self, id: i32) -> AppResult<Value> {
        let s = self.state.read().await;
        for vers in s.schemas.values() {
            if let Some(v) = vers.iter().find(|v| v.id == id) {
                return Ok(json!({ "id": v.id, "schemaType": v.schema_type, "schema": v.schema }));
            }
        }
        Err(AppError::NotFound(format!("Schema ID {id} not found")))
    }

    pub async fn register_schema(&self, req: &RegisterSchemaRequest) -> AppResult<i32> {
        let mut s = self.state.write().await;
        let id = s.next_schema_id;
        s.next_schema_id += 1;
        let entry = s.schemas.entry(req.subject.clone()).or_default();
        let next_ver = entry.last().map(|v| v.version + 1).unwrap_or(1);
        entry.push(DemoSchemaVersion {
            version: next_ver,
            id,
            schema_type: req.schema_type.to_uppercase(),
            schema: req.schema.clone(),
        });
        Ok(id)
    }

    pub async fn check_compat(
        &self,
        _subject: &str,
        req: &CompatibilityCheckRequest,
    ) -> CompatibilityCheckResult {
        let valid = if req.schema_type.eq_ignore_ascii_case("PROTOBUF") {
            !req.schema.trim().is_empty()
        } else {
            serde_json::from_str::<Value>(&req.schema).is_ok()
        };
        CompatibilityCheckResult {
            is_compatible: valid,
            messages: if valid {
                vec![]
            } else {
                vec!["Schema body is not valid JSON/Avro".into()]
            },
        }
    }

    pub async fn set_global_compat(&self, level: &str) {
        self.state.write().await.global_compat = level.to_uppercase();
    }

    pub async fn set_subject_compat(&self, subject: &str, level: &str) {
        self.state
            .write()
            .await
            .subject_compat
            .insert(subject.to_string(), level.to_uppercase());
    }

    pub async fn delete_schema_subject(&self, subject: &str) -> AppResult<()> {
        let mut s = self.state.write().await;
        s.schemas
            .remove(subject)
            .ok_or_else(|| AppError::NotFound(format!("Subject '{subject}' not found")))?;
        Ok(())
    }

    pub async fn delete_schema_version(&self, subject: &str, version: &str) -> AppResult<()> {
        let mut s = self.state.write().await;
        let vers = s
            .schemas
            .get_mut(subject)
            .ok_or_else(|| AppError::NotFound(format!("Subject '{subject}' not found")))?;
        let vnum: i32 = version
            .parse()
            .map_err(|_| AppError::BadRequest(format!("Invalid version '{version}'")))?;
        vers.retain(|v| v.version != vnum);
        if vers.is_empty() {
            s.schemas.remove(subject);
        }
        Ok(())
    }

    // Kafka Connect (Demo)
    pub async fn connect_overview(&self) -> ConnectClusterOverview {
        let s = self.state.read().await;
        let connectors: Vec<ConnectorDetail> = s.connectors.values().cloned().collect();
        let mut running = 0;
        let mut failed = 0;
        for c in &connectors {
            for t in &c.tasks {
                if t.state == "RUNNING" {
                    running += 1;
                } else if t.state == "FAILED" {
                    failed += 1;
                }
            }
        }
        ConnectClusterOverview {
            name: "demo-connect".into(),
            url: "http://demo-connect:8083 (Simulated)".into(),
            version: "3.9.0".into(),
            commit: "kafkaloom-sim".into(),
            kafka_cluster_id: s.cluster_id.clone(),
            connector_count: connectors.len(),
            running_tasks: running,
            failed_tasks: failed,
            connectors,
            plugins: vec![
                ConnectorPlugin {
                    class: "io.debezium.connector.postgresql.PostgresConnector".into(),
                    plugin_type: "source".into(),
                    version: Some("2.7.3".into()),
                },
                ConnectorPlugin {
                    class: "io.confluent.connect.s3.S3SinkConnector".into(),
                    plugin_type: "sink".into(),
                    version: Some("10.5.14".into()),
                },
                ConnectorPlugin {
                    class: "io.aiven.kafka.connect.opensearch.OpensearchSinkConnector".into(),
                    plugin_type: "sink".into(),
                    version: Some("3.2.0".into()),
                },
                ConnectorPlugin {
                    class: "org.apache.kafka.connect.mirror.MirrorSourceConnector".into(),
                    plugin_type: "source".into(),
                    version: Some("3.9.0".into()),
                },
            ],
        }
    }

    pub async fn connect_create(&self, req: &CreateConnectorRequest) -> AppResult<Value> {
        let mut s = self.state.write().await;
        if s.connectors.contains_key(&req.name) {
            return Err(AppError::BadRequest(format!(
                "Connector '{}' already exists",
                req.name
            )));
        }
        let class = req
            .config
            .get("connector.class")
            .cloned()
            .unwrap_or_default();
        let ctype = if class.to_lowercase().contains("sink") {
            "sink"
        } else {
            "source"
        };
        let detail = ConnectorDetail {
            name: req.name.clone(),
            connector_type: ctype.into(),
            state: "RUNNING".into(),
            worker_id: "connect-worker-1:8083".into(),
            trace: None,
            config: req.config.clone(),
            tasks: vec![ConnectorTaskStatus {
                id: 0,
                state: "RUNNING".into(),
                worker_id: "connect-worker-1:8083".into(),
                trace: None,
            }],
        };
        s.connectors.insert(req.name.clone(), detail);
        Ok(json!({ "name": req.name, "config": req.config }))
    }

    pub async fn connect_update(
        &self,
        name: &str,
        config: &BTreeMap<String, String>,
    ) -> AppResult<Value> {
        let mut s = self.state.write().await;
        let c = s
            .connectors
            .get_mut(name)
            .ok_or_else(|| AppError::NotFound(format!("Connector '{name}' not found")))?;
        c.config = config.clone();
        Ok(json!({ "name": name, "config": config }))
    }

    pub async fn connect_action(&self, name: &str, action: &str, task_id: Option<i32>) -> AppResult<()> {
        let mut s = self.state.write().await;
        if action == "delete" {
            s.connectors
                .remove(name)
                .ok_or_else(|| AppError::NotFound(format!("Connector '{name}' not found")))?;
            return Ok(());
        }
        let c = s
            .connectors
            .get_mut(name)
            .ok_or_else(|| AppError::NotFound(format!("Connector '{name}' not found")))?;
        match action {
            "pause" => {
                c.state = "PAUSED".into();
                for t in &mut c.tasks {
                    t.state = "PAUSED".into();
                }
            }
            "resume" | "restart" => {
                c.state = "RUNNING".into();
                c.trace = None;
                for t in &mut c.tasks {
                    t.state = "RUNNING".into();
                    t.trace = None;
                }
            }
            "restart_task" => {
                if let Some(tid) = task_id {
                    if let Some(t) = c.tasks.iter_mut().find(|t| t.id == tid) {
                        t.state = "RUNNING".into();
                        t.trace = None;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

fn generate_demo_message(topic: &str, partition: i32, offset: i64, ts: i64) -> KafkaMessage {
    let idx = (offset as usize) + (partition as usize * 7);
    let (key, val_json, schema_id) = match topic {
        "orders.events" => {
            let statuses = ["CREATED", "CONFIRMED", "PACKED", "SHIPPED", "DELIVERED"];
            let regions = ["us-east", "eu-west", "ap-south"];
            let key = format!("ord-{:06}", 40000 + idx);
            let val = json!({
                "order_id": key,
                "customer_id": format!("cust-{}", 1000 + (idx % 45)),
                "total_cents": 1999 + ((idx * 317) % 45000),
                "currency": "USD",
                "status": statuses[idx % statuses.len()],
                "region": regions[idx % regions.len()],
                "priority": (idx % 3) + 1
            });
            (key, val, Some(2))
        }
        "payments.transactions" => {
            let providers = ["stripe", "adyen", "braintree"];
            let key = format!("tx-{:08x}", 0x8a0000 + idx * 17);
            let val = json!({
                "tx_id": key,
                "order_id": format!("ord-{:06}", 40000 + idx),
                "amount": ((2500 + (idx * 733) % 85000) as f64) / 100.0,
                "provider": providers[idx % providers.len()],
                "approved": idx % 11 != 0,
                "latency_ms": 42 + (idx % 180)
            });
            (key, val, Some(3))
        }
        "telemetry.metrics" => {
            let svcs = ["api-gateway", "checkout-svc", "inventory-svc", "search-engine"];
            let key = svcs[idx % svcs.len()].to_string();
            let val = json!({
                "service": key,
                "metric_name": "http.request.p99_ms",
                "value": 14.5 + ((idx % 40) as f64 * 1.3),
                "host": format!("ip-10-0-{}-{}", partition, 10 + (idx % 50))
            });
            (key, val, Some(4))
        }
        "users.profiles" => {
            let tiers = ["free", "pro", "enterprise"];
            let key = format!("user-{}", 1000 + (idx % 30));
            let val = json!({
                "user_id": key,
                "tier": tiers[idx % tiers.len()],
                "mfa_enabled": idx % 2 == 0,
                "updated_at": ts
            });
            (key, val, None)
        }
        _ => {
            let key = format!("evt-{offset}");
            let val = json!({
                "event_id": key,
                "topic": topic,
                "partition": partition,
                "severity": if idx % 5 == 0 { "WARN" } else { "INFO" },
                "message": format!("Processed record #{offset} on {topic}")
            });
            (key, val, None)
        }
    };

    let val_str = serde_json::to_string(&val_json).unwrap();
    let size = key.len() + val_str.len();
    KafkaMessage {
        topic: topic.to_string(),
        partition,
        offset,
        timestamp_ms: ts,
        key_base64: Some(B64.encode(key.as_bytes())),
        key: Some(key),
        value_base64: Some(B64.encode(val_str.as_bytes())),
        value: Some(val_str),
        value_format: if schema_id.is_some() {
            "schema_wire".into()
        } else {
            "json".into()
        },
        schema_id,
        headers: vec![
            MessageHeader {
                key: "x-correlation-id".into(),
                value: Some(format!("corr-{:06x}", idx * 97 + 13)),
            },
            MessageHeader {
                key: "x-producer".into(),
                value: Some("kafkaloom-sim/1.0".into()),
            },
        ],
        size_bytes: size,
    }
}
