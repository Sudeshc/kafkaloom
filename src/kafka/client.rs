// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use crate::kafka::transport::{BrokerConn, kafka_error_msg, parse_host_port};
use crate::models::{
    AclEntry, AlterConfigRequest, AlterQuotaRequest, AlterReassignmentsRequest, BrokerInfo,
    BrokerLogDir, ClientQuotaEntry, ClusterOverview, ClusterProfile, ConfigEntry,
    ConnectionTestResult, ConsumerGroupDetail, ConsumerGroupMember, ConsumerGroupSummary,
    CreatePartitionsRequest, CreateTopicRequest, DeleteRecordsRequest, ElectLeadersRequest,
    ElectLeadersResult, FetchMessagesQuery, KafkaMessage, MessageHeader, PartitionInfo,
    PartitionLag, PartitionReassignment, ProduceMessageRequest, ProduceResult, PurgeTopicMode,
    PurgeTopicRequest, PurgeTopicResult, QuotaEntityComponent, ResetOffsetsRequest,
    ResetOffsetsResult, ResetOffsetsStrategy, TopicDetail, TopicLogDirSize,
    TopicPartitionAssignment, TopicSummary,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::{Buf, Bytes, BytesMut};
use indexmap::IndexMap;
use kafka_protocol::messages::{
    AlterClientQuotasRequest, AlterClientQuotasResponse, AlterPartitionReassignmentsRequest,
    AlterPartitionReassignmentsResponse, ApiKey, BrokerId, CreateAclsRequest, CreateAclsResponse,
    CreatePartitionsRequest as KCreatePartitionsRequest,
    CreatePartitionsResponse as KCreatePartitionsResponse, CreateTopicsRequest,
    CreateTopicsResponse, DeleteAclsRequest, DeleteAclsResponse, DeleteGroupsRequest,
    DeleteGroupsResponse, DeleteRecordsRequest as KDeleteRecordsRequest,
    DeleteRecordsResponse as KDeleteRecordsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    DescribeAclsRequest, DescribeAclsResponse, DescribeClientQuotasRequest,
    DescribeClientQuotasResponse, DescribeClusterRequest, DescribeClusterResponse,
    DescribeConfigsRequest, DescribeConfigsResponse, DescribeGroupsRequest,
    DescribeGroupsResponse, DescribeLogDirsRequest, DescribeLogDirsResponse,
    ElectLeadersRequest as KElectLeadersRequest, ElectLeadersResponse as KElectLeadersResponse,
    FetchRequest, FetchResponse, FindCoordinatorRequest, FindCoordinatorResponse, GroupId,
    IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse, ListGroupsRequest,
    ListGroupsResponse, ListOffsetsRequest, ListOffsetsResponse,
    ListPartitionReassignmentsRequest, ListPartitionReassignmentsResponse, MetadataRequest,
    MetadataResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest,
    OffsetFetchResponse, ProduceRequest, ProduceResponse, TopicName,
    alter_client_quotas_request, alter_partition_reassignments_request, create_acls_request,
    create_partitions_request, create_topics_request, delete_acls_request, delete_records_request,
    delete_topics_request, describe_configs_request, elect_leaders_request, fetch_request,
    incremental_alter_configs_request, list_offsets_request, offset_commit_request,
    offset_fetch_request, produce_request,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, NO_PARTITION_LEADER_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE,
    Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Instant;

const RESOURCE_TOPIC: i8 = 2;
const RESOURCE_BROKER: i8 = 4;

const OFFSET_EARLIEST: i64 = -2;
const OFFSET_LATEST: i64 = -1;

pub struct KafkaClient {
    profile: ClusterProfile,
}

impl KafkaClient {
    pub fn new(profile: ClusterProfile) -> Self {
        Self { profile }
    }

    pub fn profile(&self) -> &ClusterProfile {
        &self.profile
    }

    /// Connect to the first reachable bootstrap server.
    async fn connect_any(&self) -> AppResult<BrokerConn> {
        if self.profile.bootstrap_servers.is_empty() {
            return Err(AppError::BadRequest(
                "Cluster has no bootstrap_servers configured".into(),
            ));
        }
        let mut last_err = None;
        for addr in &self.profile.bootstrap_servers {
            let (host, port) = parse_host_port(addr)?;
            match BrokerConn::connect(&self.profile, &host, port).await {
                Ok(conn) => return Ok(conn),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| AppError::Kafka("Could not connect to any broker".into())))
    }

    /// Connect to a specific broker by (host, port), falling back to bootstrap if advertised host is unreachable.
    async fn connect_broker(&self, host: &str, port: i32) -> AppResult<BrokerConn> {
        let port_u16 = u16::try_from(port)
            .map_err(|_| AppError::Kafka(format!("Invalid broker port {port}")))?;
        match BrokerConn::connect(&self.profile, host, port_u16).await {
            Ok(conn) => Ok(conn),
            Err(primary_err) => {
                // Helpful fallback when talking to single-broker Docker setups advertising internal hostnames
                if self.profile.bootstrap_servers.len() == 1 {
                    if let Ok((b_host, b_port)) = parse_host_port(&self.profile.bootstrap_servers[0])
                    {
                        if b_host != host || b_port != port_u16 {
                            if let Ok(conn) =
                                BrokerConn::connect(&self.profile, &b_host, b_port).await
                            {
                                return Ok(conn);
                            }
                        }
                    }
                }
                Err(primary_err)
            }
        }
    }

    async fn fetch_metadata(
        &self,
        conn: &mut BrokerConn,
        topics: Option<Vec<String>>,
    ) -> AppResult<MetadataResponse> {
        let ver = conn.pick_version(ApiKey::Metadata, 1, 9)?;
        let mut req = MetadataRequest::default();
        req.allow_auto_topic_creation = false;
        req.topics = topics.map(|list| {
            list.into_iter()
                .map(|t| {
                    let mut mt = kafka_protocol::messages::metadata_request::MetadataRequestTopic::default();
                    mt.name = Some(TopicName::from(StrBytes::from_string(t)));
                    mt
                })
                .collect()
        });
        conn.request(req, ver).await
    }

    async fn connect_controller(&self, meta: &MetadataResponse) -> AppResult<BrokerConn> {
        let controller_id = meta.controller_id.0;
        if let Some(b) = meta.brokers.iter().find(|b| b.node_id.0 == controller_id) {
            self.connect_broker(b.host.as_str(), b.port).await
        } else {
            self.connect_any().await
        }
    }

    async fn connect_group_coordinator(
        &self,
        conn: &mut BrokerConn,
        group_id: &str,
    ) -> AppResult<(i32, BrokerConn)> {
        let ver = conn.pick_version(ApiKey::FindCoordinator, 0, 4)?;
        let mut req = FindCoordinatorRequest::default();
        req.key_type = 0; // Group coordinator
        if ver >= 4 {
            req.coordinator_keys = vec![StrBytes::from_string(group_id.to_string())];
        } else {
            req.key = StrBytes::from_string(group_id.to_string());
        }

        let resp: FindCoordinatorResponse = conn.request(req, ver).await?;
        let (node_id, host, port) = if ver >= 4 {
            let c = resp.coordinators.into_iter().next().ok_or_else(|| {
                AppError::Kafka(format!("No coordinator returned for group '{group_id}'"))
            })?;
            if c.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    c.error_code,
                    c.error_message.as_deref(),
                )));
            }
            (c.node_id.0, c.host.to_string(), c.port)
        } else {
            if resp.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    resp.error_code,
                    resp.error_message.as_deref(),
                )));
            }
            (resp.node_id.0, resp.host.to_string(), resp.port)
        };

        let coord_conn = self.connect_broker(&host, port).await?;
        Ok((node_id, coord_conn))
    }

    // -----------------------------------------------------------------------
    // Connection Test & Cluster Overview
    // -----------------------------------------------------------------------

    pub async fn test_connection(&self) -> ConnectionTestResult {
        let start = Instant::now();
        match self.connect_any().await {
            Ok(mut conn) => {
                let api_count = conn.api_versions.len();
                match self.fetch_metadata(&mut conn, Some(vec![])).await {
                    Ok(meta) => ConnectionTestResult {
                        ok: true,
                        latency_ms: start.elapsed().as_millis() as u64,
                        cluster_id: meta.cluster_id.map(|s| s.to_string()),
                        broker_count: meta.brokers.len(),
                        controller_id: Some(meta.controller_id.0),
                        api_count,
                        message: format!(
                            "Connected to {} broker(s) ({api_count} Kafka APIs negotiated)",
                            meta.brokers.len()
                        ),
                        schema_registry_ok: None,
                        connect_clusters_ok: vec![],
                    },
                    Err(e) => ConnectionTestResult {
                        ok: false,
                        latency_ms: start.elapsed().as_millis() as u64,
                        cluster_id: None,
                        broker_count: 0,
                        controller_id: None,
                        api_count,
                        message: e.to_string(),
                        schema_registry_ok: None,
                        connect_clusters_ok: vec![],
                    },
                }
            }
            Err(e) => ConnectionTestResult {
                ok: false,
                latency_ms: start.elapsed().as_millis() as u64,
                cluster_id: None,
                broker_count: 0,
                controller_id: None,
                api_count: 0,
                message: e.to_string(),
                schema_registry_ok: None,
                connect_clusters_ok: vec![],
            },
        }
    }

    pub async fn cluster_overview(&self) -> AppResult<ClusterOverview> {
        let mut conn = self.connect_any().await?;
        let api_versions_count = conn.api_versions.len();
        let meta = self.fetch_metadata(&mut conn, None).await?;

        let cluster_mode = if conn.supports_api(ApiKey::DescribeQuorum) {
            "KRaft".to_string()
        } else {
            "ZooKeeper / Managed".to_string()
        };

        let mut cluster_id = meta
            .cluster_id
            .as_ref()
            .map(|s| s.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        let mut controller_id = meta.controller_id.0;

        // Try DescribeCluster for richer metadata if supported
        if let Ok(ver) = conn.pick_version(ApiKey::DescribeCluster, 0, 1) {
            let req = DescribeClusterRequest::default();
            if let Ok(dc) = conn.request::<_, DescribeClusterResponse>(req, ver).await {
                if dc.error_code == 0 {
                    if !dc.cluster_id.is_empty() {
                        cluster_id = dc.cluster_id.to_string();
                    }
                    controller_id = dc.controller_id.0;
                }
            }
        }

        let mut leader_counts: HashMap<i32, usize> = HashMap::new();
        let mut replica_counts: HashMap<i32, usize> = HashMap::new();
        let mut isr_counts: HashMap<i32, usize> = HashMap::new();

        let mut topic_count = 0usize;
        let mut internal_topic_count = 0usize;
        let mut partition_count = 0usize;
        let mut under_replicated = 0usize;
        let mut offline_partitions = 0usize;
        let mut total_replicas = 0usize;
        let mut total_isr = 0usize;

        for t in &meta.topics {
            if t.error_code != 0 {
                continue;
            }
            if t.is_internal {
                internal_topic_count += 1;
            } else {
                topic_count += 1;
            }
            for p in &t.partitions {
                partition_count += 1;
                if p.leader_id.0 < 0 {
                    offline_partitions += 1;
                } else {
                    *leader_counts.entry(p.leader_id.0).or_default() += 1;
                }
                if p.isr_nodes.len() < p.replica_nodes.len() {
                    under_replicated += 1;
                }
                total_replicas += p.replica_nodes.len();
                total_isr += p.isr_nodes.len();
                for r in &p.replica_nodes {
                    *replica_counts.entry(r.0).or_default() += 1;
                }
                for i in &p.isr_nodes {
                    *isr_counts.entry(i.0).or_default() += 1;
                }
            }
        }

        // Best-effort log dirs for disk usage
        let log_dirs = self.describe_log_dirs_internal(&meta).await.unwrap_or_default();
        let mut disk_by_broker: HashMap<i32, i64> = HashMap::new();
        for ld in &log_dirs {
            *disk_by_broker.entry(ld.broker_id).or_default() += ld.total_bytes;
        }
        let total_disk_bytes = if disk_by_broker.is_empty() {
            None
        } else {
            Some(disk_by_broker.values().sum())
        };

        // Best-effort consumer group count
        let group_count = self
            .list_all_group_ids(&meta)
            .await
            .map(|g| g.len())
            .unwrap_or(0);

        let brokers: Vec<BrokerInfo> = meta
            .brokers
            .iter()
            .map(|b| BrokerInfo {
                node_id: b.node_id.0,
                host: b.host.to_string(),
                port: b.port,
                rack: b.rack.as_ref().map(|r| r.to_string()),
                is_controller: b.node_id.0 == controller_id,
                leader_partitions: *leader_counts.get(&b.node_id.0).unwrap_or(&0),
                replica_partitions: *replica_counts.get(&b.node_id.0).unwrap_or(&0),
                in_sync_partitions: *isr_counts.get(&b.node_id.0).unwrap_or(&0),
                disk_bytes: disk_by_broker.get(&b.node_id.0).copied(),
            })
            .collect();

        let isr_pct = if total_replicas == 0 {
            100.0
        } else {
            ((total_isr as f64 / total_replicas as f64) * 1000.0).round() / 10.0
        };

        Ok(ClusterOverview {
            cluster_id,
            provider: self.profile.provider.clone(),
            controller_id,
            broker_count: brokers.len(),
            topic_count,
            internal_topic_count,
            partition_count,
            under_replicated_partitions: under_replicated,
            offline_partitions,
            in_sync_replicas_pct: isr_pct,
            consumer_group_count: group_count,
            total_messages_estimate: 0,
            total_disk_bytes,
            brokers,
            api_versions_count,
            cluster_mode,
            read_only: self.profile.read_only,
            schema_registry_configured: self.profile.schema_registry.is_some(),
            kafka_connect_count: self.profile.kafka_connect.len(),
        })
    }

    // -----------------------------------------------------------------------
    // Broker Configs, Log Dirs, Reassignments & Leader Election
    // -----------------------------------------------------------------------

    pub async fn get_broker_configs(&self, broker_id: i32) -> AppResult<Vec<ConfigEntry>> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut target_conn = if let Some(b) = meta.brokers.iter().find(|b| b.node_id.0 == broker_id)
        {
            self.connect_broker(b.host.as_str(), b.port).await?
        } else {
            conn
        };
        self.describe_configs_for(&mut target_conn, RESOURCE_BROKER, &broker_id.to_string())
            .await
    }

    pub async fn alter_broker_configs(
        &self,
        broker_id: i32,
        req: &AlterConfigRequest,
    ) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut target_conn = if let Some(b) = meta.brokers.iter().find(|b| b.node_id.0 == broker_id)
        {
            self.connect_broker(b.host.as_str(), b.port).await?
        } else {
            conn
        };
        self.incremental_alter_configs(&mut target_conn, RESOURCE_BROKER, &broker_id.to_string(), req)
            .await
    }

    pub async fn describe_log_dirs(&self) -> AppResult<Vec<BrokerLogDir>> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        self.describe_log_dirs_internal(&meta).await
    }

    async fn describe_log_dirs_internal(
        &self,
        meta: &MetadataResponse,
    ) -> AppResult<Vec<BrokerLogDir>> {
        let mut all = Vec::new();
        for b in &meta.brokers {
            let Ok(mut bconn) = self.connect_broker(b.host.as_str(), b.port).await else {
                continue;
            };
            let Ok(ver) = bconn.pick_version(ApiKey::DescribeLogDirs, 0, 4) else {
                continue;
            };
            let mut req = DescribeLogDirsRequest::default();
            req.topics = None; // All topics
            if let Ok(resp) = bconn.request::<_, DescribeLogDirsResponse>(req, ver).await {
                for r in resp.results {
                    let mut topics = Vec::new();
                    let mut sum_bytes = 0i64;
                    for t in r.topics {
                        for p in t.partitions {
                            sum_bytes += p.partition_size.max(0);
                            topics.push(TopicLogDirSize {
                                topic: t.name.0.to_string(),
                                partition: p.partition_index,
                                size_bytes: p.partition_size,
                                offset_lag: p.offset_lag,
                                is_future: p.is_future_key,
                            });
                        }
                    }
                    all.push(BrokerLogDir {
                        broker_id: b.node_id.0,
                        path: r.log_dir.to_string(),
                        error: if r.error_code != 0 {
                            Some(kafka_error_msg(r.error_code, None))
                        } else {
                            None
                        },
                        total_bytes: sum_bytes,
                        topics,
                    });
                }
            }
        }
        Ok(all)
    }

    pub async fn list_reassignments(&self) -> AppResult<Vec<PartitionReassignment>> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut ctrl = self.connect_controller(&meta).await?;
        let ver = ctrl.pick_version(ApiKey::ListPartitionReassignments, 0, 0)?;
        let mut req = ListPartitionReassignmentsRequest::default();
        req.timeout_ms = 10_000;
        req.topics = None; // All ongoing reassignments
        let resp: ListPartitionReassignmentsResponse = ctrl.request(req, ver).await?;
        if resp.error_code != 0 {
            return Err(AppError::Kafka(kafka_error_msg(
                resp.error_code,
                resp.error_message.as_deref(),
            )));
        }
        let mut out = Vec::new();
        for t in resp.topics {
            for p in t.partitions {
                out.push(PartitionReassignment {
                    topic: t.name.0.to_string(),
                    partition: p.partition_index,
                    replicas: p.replicas.into_iter().map(|b| b.0).collect(),
                    adding_replicas: p.adding_replicas.into_iter().map(|b| b.0).collect(),
                    removing_replicas: p.removing_replicas.into_iter().map(|b| b.0).collect(),
                });
            }
        }
        Ok(out)
    }

    pub async fn alter_reassignments(&self, req: &AlterReassignmentsRequest) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut ctrl = self.connect_controller(&meta).await?;
        let ver = ctrl.pick_version(ApiKey::AlterPartitionReassignments, 0, 0)?;

        let mut grouped: BTreeMap<String, Vec<alter_partition_reassignments_request::ReassignablePartition>> =
            BTreeMap::new();
        for a in &req.assignments {
            let mut rp = alter_partition_reassignments_request::ReassignablePartition::default();
            rp.partition_index = a.partition;
            rp.replicas = a
                .replicas
                .as_ref()
                .map(|r| r.iter().map(|&id| BrokerId(id)).collect());
            grouped.entry(a.topic.clone()).or_default().push(rp);
        }

        let mut kreq = AlterPartitionReassignmentsRequest::default();
        kreq.timeout_ms = 15_000;
        kreq.topics = grouped
            .into_iter()
            .map(|(name, partitions)| {
                let mut rt = alter_partition_reassignments_request::ReassignableTopic::default();
                rt.name = TopicName::from(StrBytes::from_string(name));
                rt.partitions = partitions;
                rt
            })
            .collect();

        let resp: AlterPartitionReassignmentsResponse = ctrl.request(kreq, ver).await?;
        if resp.error_code != 0 {
            return Err(AppError::Kafka(kafka_error_msg(
                resp.error_code,
                resp.error_message.as_deref(),
            )));
        }
        for r in resp.responses {
            for p in r.partitions {
                if p.error_code != 0 {
                    return Err(AppError::Kafka(format!(
                        "Reassignment error on {}[{}]: {}",
                        r.name.0,
                        p.partition_index,
                        kafka_error_msg(p.error_code, p.error_message.as_deref())
                    )));
                }
            }
        }
        Ok(())
    }

    pub async fn elect_leaders(
        &self,
        req: &ElectLeadersRequest,
    ) -> AppResult<Vec<ElectLeadersResult>> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut ctrl = self.connect_controller(&meta).await?;
        let ver = ctrl.pick_version(ApiKey::ElectLeaders, 0, 2)?;

        let mut kreq = KElectLeadersRequest::default();
        kreq.timeout_ms = 15_000;
        kreq.election_type = match req.election_type.to_lowercase().as_str() {
            "unclean" => 1,
            _ => 0,
        };
        if req.partitions.is_empty() {
            kreq.topic_partitions = None;
        } else {
            let mut by_topic: BTreeMap<String, Vec<i32>> = BTreeMap::new();
            for tp in &req.partitions {
                by_topic.entry(tp.topic.clone()).or_default().push(tp.partition);
            }
            kreq.topic_partitions = Some(
                by_topic
                    .into_iter()
                    .map(|(topic, partitions)| {
                        let mut tp = elect_leaders_request::TopicPartitions::default();
                        tp.topic = TopicName::from(StrBytes::from_string(topic));
                        tp.partitions = partitions;
                        tp
                    })
                    .collect(),
            );
        }

        let resp: KElectLeadersResponse = ctrl.request(kreq, ver).await?;
        if resp.error_code != 0 {
            return Err(AppError::Kafka(kafka_error_msg(resp.error_code, None)));
        }

        let mut results = Vec::new();
        for r in resp.replica_election_results {
            for p in r.partition_result {
                results.push(ElectLeadersResult {
                    topic: r.topic.0.to_string(),
                    partition: p.partition_id,
                    error_code: p.error_code,
                    error_message: p.error_message.map(|s| s.to_string()),
                });
            }
        }
        Ok(results)
    }

    // -----------------------------------------------------------------------
    // Topics CRUD, Configs, Partitions & Record Deletion
    // -----------------------------------------------------------------------

    pub async fn list_topics(&self, include_internal: bool) -> AppResult<Vec<TopicSummary>> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, None).await?;

        let topic_names: Vec<String> = meta
            .topics
            .iter()
            .filter(|t| t.error_code == 0 && (include_internal || !t.is_internal))
            .filter_map(|t| t.name.as_ref().map(|n| n.0.to_string()))
            .collect();

        // Batch describe key configs (cleanup.policy, retention.ms)
        let mut configs_map: HashMap<String, (Option<String>, Option<String>)> = HashMap::new();
        if !topic_names.is_empty() {
            if let Ok(ver) = conn.pick_version(ApiKey::DescribeConfigs, 0, 4) {
                let mut creq = DescribeConfigsRequest::default();
                creq.resources = topic_names
                    .iter()
                    .map(|name| {
                        let mut r = describe_configs_request::DescribeConfigsResource::default();
                        r.resource_type = RESOURCE_TOPIC;
                        r.resource_name = StrBytes::from_string(name.clone());
                        r.configuration_keys = Some(vec![
                            StrBytes::from_static_str("cleanup.policy"),
                            StrBytes::from_static_str("retention.ms"),
                        ]);
                        r
                    })
                    .collect();
                if let Ok(cresp) = conn.request::<_, DescribeConfigsResponse>(creq, ver).await {
                    for res in cresp.results {
                        if res.error_code == 0 {
                            let mut policy = None;
                            let mut retention = None;
                            for c in res.configs {
                                match c.name.as_str() {
                                    "cleanup.policy" => policy = c.value.map(|v| v.to_string()),
                                    "retention.ms" => retention = c.value.map(|v| v.to_string()),
                                    _ => {}
                                }
                            }
                            configs_map.insert(res.resource_name.to_string(), (policy, retention));
                        }
                    }
                }
            }
        }

        let mut list: Vec<TopicSummary> = meta
            .topics
            .iter()
            .filter(|t| t.error_code == 0 && (include_internal || !t.is_internal))
            .filter_map(|t| {
                let name = t.name.as_ref()?.0.to_string();
                let rf = t
                    .partitions
                    .first()
                    .map(|p| p.replica_nodes.len())
                    .unwrap_or(0);
                let urp = t
                    .partitions
                    .iter()
                    .filter(|p| p.isr_nodes.len() < p.replica_nodes.len())
                    .count();
                let offline = t.partitions.iter().filter(|p| p.leader_id.0 < 0).count();
                let (cleanup_policy, retention_ms) = configs_map
                    .get(&name)
                    .cloned()
                    .unwrap_or((None, None));
                Some(TopicSummary {
                    name,
                    is_internal: t.is_internal,
                    partition_count: t.partitions.len(),
                    replication_factor: rf,
                    under_replicated_partitions: urp,
                    offline_partitions: offline,
                    cleanup_policy,
                    retention_ms,
                    total_messages: None,
                    size_bytes: None,
                })
            })
            .collect();

        list.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(list)
    }

    pub async fn get_topic_detail(&self, topic_name: &str) -> AppResult<TopicDetail> {
        let mut conn = self.connect_any().await?;
        let meta = self
            .fetch_metadata(&mut conn, Some(vec![topic_name.to_string()]))
            .await?;

        let topic = meta
            .topics
            .iter()
            .find(|t| t.name.as_ref().map(|n| n.0.as_str()) == Some(topic_name))
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;

        if topic.error_code != 0 {
            return Err(AppError::NotFound(format!(
                "Topic '{topic_name}': {}",
                kafka_error_msg(topic.error_code, None)
            )));
        }

        let earliest = self
            .list_topic_offsets(&meta, topic_name, &topic.partitions, OFFSET_EARLIEST)
            .await
            .unwrap_or_default();
        let latest = self
            .list_topic_offsets(&meta, topic_name, &topic.partitions, OFFSET_LATEST)
            .await
            .unwrap_or_default();

        let mut partitions: Vec<PartitionInfo> = topic
            .partitions
            .iter()
            .map(|p| {
                let e = *earliest.get(&p.partition_index).unwrap_or(&0);
                let l = *latest.get(&p.partition_index).unwrap_or(&0);
                PartitionInfo {
                    partition_id: p.partition_index,
                    leader: p.leader_id.0,
                    replicas: p.replica_nodes.iter().map(|r| r.0).collect(),
                    isr: p.isr_nodes.iter().map(|r| r.0).collect(),
                    offline_replicas: p.offline_replicas.iter().map(|r| r.0).collect(),
                    earliest_offset: e,
                    latest_offset: l,
                    message_count: (l - e).max(0),
                }
            })
            .collect();
        partitions.sort_by_key(|p| p.partition_id);

        let total_messages: i64 = partitions.iter().map(|p| p.message_count).sum();
        let rf = partitions.first().map(|p| p.replicas.len()).unwrap_or(0);
        let urp = partitions
            .iter()
            .filter(|p| p.isr.len() < p.replicas.len())
            .count();
        let offline = partitions.iter().filter(|p| p.leader < 0).count();

        let configs = self
            .describe_configs_for(&mut conn, RESOURCE_TOPIC, topic_name)
            .await
            .unwrap_or_default();

        Ok(TopicDetail {
            name: topic_name.to_string(),
            is_internal: topic.is_internal,
            partition_count: partitions.len(),
            replication_factor: rf,
            under_replicated_partitions: urp,
            offline_partitions: offline,
            total_messages,
            size_bytes: None,
            partitions,
            configs,
        })
    }

    pub async fn create_topic(&self, req: &CreateTopicRequest) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut ctrl = self.connect_controller(&meta).await?;
        let ver = ctrl.pick_version(ApiKey::CreateTopics, 2, 7)?;

        let mut topic = create_topics_request::CreatableTopic::default();
        topic.name = TopicName::from(StrBytes::from_string(req.name.clone()));
        topic.num_partitions = req.num_partitions;
        topic.replication_factor = req.replication_factor;
        topic.configs = req
            .configs
            .iter()
            .map(|(k, v)| {
                let mut c = create_topics_request::CreatableTopicConfig::default();
                c.name = StrBytes::from_string(k.clone());
                c.value = Some(StrBytes::from_string(v.clone()));
                c
            })
            .collect();

        let mut kreq = CreateTopicsRequest::default();
        kreq.topics = vec![topic];
        kreq.timeout_ms = 15_000;

        let resp: CreateTopicsResponse = ctrl.request(kreq, ver).await?;
        for t in resp.topics {
            if t.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    t.error_code,
                    t.error_message.as_deref(),
                )));
            }
        }
        Ok(())
    }

    pub async fn delete_topic(&self, topic_name: &str) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut ctrl = self.connect_controller(&meta).await?;
        let ver = ctrl.pick_version(ApiKey::DeleteTopics, 1, 6)?;

        let mut kreq = DeleteTopicsRequest::default();
        kreq.timeout_ms = 15_000;
        if ver >= 6 {
            let mut state = delete_topics_request::DeleteTopicState::default();
            state.name = Some(TopicName::from(StrBytes::from_string(topic_name.to_string())));
            kreq.topics = vec![state];
        } else {
            kreq.topic_names = vec![TopicName::from(StrBytes::from_string(topic_name.to_string()))];
        }

        let resp: DeleteTopicsResponse = ctrl.request(kreq, ver).await?;
        for r in resp.responses {
            if r.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    r.error_code,
                    r.error_message.as_deref(),
                )));
            }
        }
        Ok(())
    }

    pub async fn create_partitions(
        &self,
        topic_name: &str,
        req: &CreatePartitionsRequest,
    ) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut ctrl = self.connect_controller(&meta).await?;
        let ver = ctrl.pick_version(ApiKey::CreatePartitions, 0, 3)?;

        let mut t = create_partitions_request::CreatePartitionsTopic::default();
        t.name = TopicName::from(StrBytes::from_string(topic_name.to_string()));
        t.count = req.new_total_count;
        t.assignments = None;

        let mut kreq = KCreatePartitionsRequest::default();
        kreq.topics = vec![t];
        kreq.timeout_ms = 15_000;

        let resp: KCreatePartitionsResponse = ctrl.request(kreq, ver).await?;
        for r in resp.results {
            if r.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    r.error_code,
                    r.error_message.as_deref(),
                )));
            }
        }
        Ok(())
    }

    pub async fn alter_topic_configs(
        &self,
        topic_name: &str,
        req: &AlterConfigRequest,
    ) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, Some(vec![])).await?;
        let mut ctrl = self.connect_controller(&meta).await?;
        self.incremental_alter_configs(&mut ctrl, RESOURCE_TOPIC, topic_name, req)
            .await
    }

    pub async fn delete_records(
        &self,
        topic_name: &str,
        req: &DeleteRecordsRequest,
    ) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let meta = self
            .fetch_metadata(&mut conn, Some(vec![topic_name.to_string()]))
            .await?;
        let topic = meta
            .topics
            .iter()
            .find(|t| t.name.as_ref().map(|n| n.0.as_str()) == Some(topic_name))
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;

        let broker_map: HashMap<i32, (&str, i32)> = meta
            .brokers
            .iter()
            .map(|b| (b.node_id.0, (b.host.as_str(), b.port)))
            .collect();

        // Group partitions by leader broker
        let mut by_leader: HashMap<i32, Vec<(i32, i64)>> = HashMap::new();
        for (&part_id, &offset) in &req.partition_offsets {
            if let Some(p) = topic.partitions.iter().find(|p| p.partition_index == part_id) {
                by_leader
                    .entry(p.leader_id.0)
                    .or_default()
                    .push((part_id, offset));
            }
        }

        for (leader_id, parts) in by_leader {
            let (host, port) = broker_map
                .get(&leader_id)
                .ok_or_else(|| AppError::Kafka(format!("Leader broker {leader_id} unavailable")))?;
            let mut lconn = self.connect_broker(host, *port).await?;
            let ver = lconn.pick_version(ApiKey::DeleteRecords, 0, 2)?;
            let mut dt = delete_records_request::DeleteRecordsTopic::default();
            dt.name = TopicName::from(StrBytes::from_string(topic_name.to_string()));
            dt.partitions = parts
                .into_iter()
                .map(|(partition_index, offset)| {
                    let mut dp = delete_records_request::DeleteRecordsPartition::default();
                    dp.partition_index = partition_index;
                    dp.offset = offset;
                    dp
                })
                .collect();

            let mut kreq = KDeleteRecordsRequest::default();
            kreq.topics = vec![dt];
            kreq.timeout_ms = 15_000;

            let resp: KDeleteRecordsResponse = lconn.request(kreq, ver).await?;
            for tr in resp.topics {
                for pr in tr.partitions {
                    if pr.error_code != 0 {
                        let hint = if pr.error_code == 44 {
                            " (Hint: Kafka only allows deleting records on topics whose cleanup.policy includes 'delete')"
                        } else {
                            ""
                        };
                        return Err(AppError::Kafka(format!(
                            "DeleteRecords failed on partition {}: {}{hint}",
                            pr.partition_index,
                            kafka_error_msg(pr.error_code, None)
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn purge_topic(
        &self,
        topic_name: &str,
        req: &PurgeTopicRequest,
    ) -> AppResult<PurgeTopicResult> {
        let mut conn = self.connect_any().await?;
        let meta = self
            .fetch_metadata(&mut conn, Some(vec![topic_name.to_string()]))
            .await?;
        let topic = meta
            .topics
            .iter()
            .find(|t| t.name.as_ref().map(|n| n.0.as_str()) == Some(topic_name))
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;

        if topic.error_code != 0 {
            return Err(AppError::NotFound(kafka_error_msg(topic.error_code, None)));
        }

        let target_parts: Vec<_> = topic
            .partitions
            .iter()
            .filter(|p| req.partitions.is_empty() || req.partitions.contains(&p.partition_index))
            .filter(|p| p.leader_id.0 >= 0)
            .cloned()
            .collect();

        if target_parts.is_empty() {
            return Err(AppError::BadRequest(
                "No online matching partitions to clear".into(),
            ));
        }

        let earliest = self
            .list_topic_offsets(&meta, topic_name, &target_parts, OFFSET_EARLIEST)
            .await
            .unwrap_or_default();
        let latest = self
            .list_topic_offsets(&meta, topic_name, &target_parts, OFFSET_LATEST)
            .await?;

        let ts_offsets = match req.mode {
            PurgeTopicMode::BeforeTimestamp => {
                let ts = req.before_timestamp_ms.ok_or_else(|| {
                    AppError::BadRequest(
                        "before_timestamp_ms is required for before_timestamp mode".into(),
                    )
                })?;
                self.list_topic_offsets(&meta, topic_name, &target_parts, ts)
                    .await
                    .unwrap_or_default()
            }
            _ => HashMap::new(),
        };

        let broker_map: HashMap<i32, (&str, i32)> = meta
            .brokers
            .iter()
            .map(|b| (b.node_id.0, (b.host.as_str(), b.port)))
            .collect();

        let mut by_leader: HashMap<i32, Vec<(i32, i64)>> = HashMap::new();
        let mut estimated_deleted = 0i64;

        for p in &target_parts {
            let pid = p.partition_index;
            let lo = *earliest.get(&pid).unwrap_or(&0);
            let hi = *latest.get(&pid).unwrap_or(&0);
            let target = match req.mode {
                PurgeTopicMode::All => -1i64,
                PurgeTopicMode::BeforeOffset => {
                    let off = req.before_offset.ok_or_else(|| {
                        AppError::BadRequest(
                            "before_offset is required for before_offset mode".into(),
                        )
                    })?;
                    off.clamp(lo, hi)
                }
                PurgeTopicMode::BeforeTimestamp => match ts_offsets.get(&pid).copied() {
                    Some(off) if off >= 0 => off.clamp(lo, hi),
                    _ => -1i64, // all records are older than timestamp
                },
            };
            let effective_cut = if target < 0 { hi } else { target };
            estimated_deleted += (effective_cut - lo).max(0);
            by_leader
                .entry(p.leader_id.0)
                .or_default()
                .push((pid, target));
        }

        let mut cleared = Vec::new();
        for (leader_id, parts) in by_leader {
            let (host, port) = broker_map
                .get(&leader_id)
                .ok_or_else(|| AppError::Kafka(format!("Leader broker {leader_id} unavailable")))?;
            let mut lconn = self.connect_broker(host, *port).await?;
            let ver = lconn.pick_version(ApiKey::DeleteRecords, 0, 2)?;
            let mut dt = delete_records_request::DeleteRecordsTopic::default();
            dt.name = TopicName::from(StrBytes::from_string(topic_name.to_string()));
            dt.partitions = parts
                .into_iter()
                .map(|(partition_index, offset)| {
                    let mut dp = delete_records_request::DeleteRecordsPartition::default();
                    dp.partition_index = partition_index;
                    dp.offset = offset;
                    dp
                })
                .collect();

            let mut kreq = KDeleteRecordsRequest::default();
            kreq.topics = vec![dt];
            kreq.timeout_ms = 15_000;

            let resp: KDeleteRecordsResponse = lconn.request(kreq, ver).await?;
            for tr in resp.topics {
                for pr in tr.partitions {
                    if pr.error_code != 0 {
                        let hint = if pr.error_code == 44 {
                            " (Hint: Kafka only allows clearing records when cleanup.policy includes 'delete')"
                        } else {
                            ""
                        };
                        return Err(AppError::Kafka(format!(
                            "Clear records failed on partition {}: {}{hint}",
                            pr.partition_index,
                            kafka_error_msg(pr.error_code, None)
                        )));
                    }
                    cleared.push((pr.partition_index, pr.low_watermark));
                }
            }
        }
        cleared.sort_by_key(|(pid, _)| *pid);

        Ok(PurgeTopicResult {
            topic: topic_name.to_string(),
            cleared_partitions: cleared,
            estimated_deleted_records: estimated_deleted,
        })
    }

    // -----------------------------------------------------------------------
    // Message Explorer & Producer
    // -----------------------------------------------------------------------

    pub async fn fetch_messages(
        &self,
        topic_name: &str,
        query: &FetchMessagesQuery,
    ) -> AppResult<Vec<KafkaMessage>> {
        let mut conn = self.connect_any().await?;
        let meta = self
            .fetch_metadata(&mut conn, Some(vec![topic_name.to_string()]))
            .await?;

        let topic = meta
            .topics
            .iter()
            .find(|t| t.name.as_ref().map(|n| n.0.as_str()) == Some(topic_name))
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;

        if topic.error_code != 0 {
            return Err(AppError::NotFound(kafka_error_msg(topic.error_code, None)));
        }

        let target_partitions: Vec<_> = topic
            .partitions
            .iter()
            .filter(|p| query.partition.map(|id| id == p.partition_index).unwrap_or(true))
            .filter(|p| p.leader_id.0 >= 0)
            .cloned()
            .collect();

        if target_partitions.is_empty() {
            return Ok(vec![]);
        }

        let limit = query.limit.clamp(1, 500);
        let earliest = self
            .list_topic_offsets(&meta, topic_name, &target_partitions, OFFSET_EARLIEST)
            .await?;
        let latest = self
            .list_topic_offsets(&meta, topic_name, &target_partitions, OFFSET_LATEST)
            .await?;

        let ts_offsets = if query.seek == "timestamp" {
            if let Some(ts) = query.timestamp_ms {
                self.list_topic_offsets(&meta, topic_name, &target_partitions, ts)
                    .await
                    .unwrap_or_default()
            } else {
                HashMap::new()
            }
        } else {
            HashMap::new()
        };

        let broker_map: HashMap<i32, (&str, i32)> = meta
            .brokers
            .iter()
            .map(|b| (b.node_id.0, (b.host.as_str(), b.port)))
            .collect();

        // Group partitions by leader broker
        let mut by_leader: HashMap<i32, Vec<(i32, i64, i64)>> = HashMap::new();
        let per_part_window = ((limit / target_partitions.len().max(1)) + 15) as i64;

        for p in &target_partitions {
            let pid = p.partition_index;
            let low = *earliest.get(&pid).unwrap_or(&0);
            let high = *latest.get(&pid).unwrap_or(&0);
            if high <= low {
                continue;
            }
            let start_offset = match query.seek.as_str() {
                "earliest" => low,
                "offset" => query.offset.unwrap_or(low).clamp(low, high),
                "timestamp" => ts_offsets
                    .get(&pid)
                    .copied()
                    .filter(|&o| o >= 0)
                    .unwrap_or(low),
                _ => {
                    // "latest" — pull the tail window of records
                    (high - per_part_window).max(low)
                }
            };
            if start_offset < high {
                by_leader
                    .entry(p.leader_id.0)
                    .or_default()
                    .push((pid, start_offset, high));
            }
        }

        let filter_lower = query
            .filter
            .as_deref()
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());
        let key_filter_lower = query
            .key_filter
            .as_deref()
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());

        let mut messages = Vec::new();

        for (leader_id, parts) in by_leader {
            let Some(&(host, port)) = broker_map.get(&leader_id) else {
                continue;
            };
            let Ok(mut lconn) = self.connect_broker(host, port).await else {
                continue;
            };
            let ver = lconn.pick_version(ApiKey::Fetch, 4, 12)?;

            let mut ft = fetch_request::FetchTopic::default();
            ft.topic = TopicName::from(StrBytes::from_string(topic_name.to_string()));
            ft.partitions = parts
                .iter()
                .map(|&(pid, start_off, _)| {
                    let mut fp = fetch_request::FetchPartition::default();
                    fp.partition = pid;
                    fp.fetch_offset = start_off;
                    fp.partition_max_bytes = 2 * 1024 * 1024;
                    fp.current_leader_epoch = -1;
                    fp
                })
                .collect();

            let mut freq = FetchRequest::default();
            freq.replica_id = BrokerId(-1);
            freq.max_wait_ms = 800;
            freq.min_bytes = 1;
            freq.max_bytes = 8 * 1024 * 1024;
            freq.isolation_level = 0;
            freq.session_id = 0;
            freq.session_epoch = -1;
            freq.topics = vec![ft];

            let resp: FetchResponse = lconn.request(freq, ver).await?;
            for tr in resp.responses {
                for pr in tr.partitions {
                    if pr.error_code != 0 {
                        continue;
                    }
                    let Some(mut rec_bytes) = pr.records else {
                        continue;
                    };
                    if let Ok(record_sets) = RecordBatchDecoder::decode_all(&mut rec_bytes) {
                        for rs in record_sets {
                            for rec in rs.records {
                                if rec.control {
                                    continue;
                                }
                                let msg = decode_kafka_record(topic_name, pr.partition_index, rec);
                                if matches_filters(
                                    &msg,
                                    filter_lower.as_deref(),
                                    key_filter_lower.as_deref(),
                                ) {
                                    messages.push(msg);
                                }
                            }
                        }
                    }
                }
            }
        }

        if query.seek == "latest" {
            messages.sort_by(|a, b| {
                b.timestamp_ms
                    .cmp(&a.timestamp_ms)
                    .then_with(|| b.offset.cmp(&a.offset))
            });
        } else {
            messages.sort_by(|a, b| {
                a.timestamp_ms
                    .cmp(&b.timestamp_ms)
                    .then_with(|| a.offset.cmp(&b.offset))
            });
        }

        messages.truncate(limit);
        Ok(messages)
    }

    pub async fn produce_message(
        &self,
        topic_name: &str,
        req: &ProduceMessageRequest,
    ) -> AppResult<ProduceResult> {
        let mut conn = self.connect_any().await?;
        let meta = self
            .fetch_metadata(&mut conn, Some(vec![topic_name.to_string()]))
            .await?;

        let topic = meta
            .topics
            .iter()
            .find(|t| t.name.as_ref().map(|n| n.0.as_str()) == Some(topic_name))
            .ok_or_else(|| AppError::NotFound(format!("Topic '{topic_name}' not found")))?;

        if topic.error_code != 0 || topic.partitions.is_empty() {
            return Err(AppError::Kafka(format!(
                "Topic '{topic_name}' is not available for produce: {}",
                kafka_error_msg(topic.error_code, None)
            )));
        }

        let key_bytes = match &req.key {
            Some(k) if req.key_is_base64 => Some(Bytes::from(
                B64.decode(k)
                    .map_err(|e| AppError::BadRequest(format!("Invalid base64 key: {e}")))?,
            )),
            Some(k) => Some(Bytes::from(k.clone().into_bytes())),
            None => None,
        };

        let mut raw_val = match &req.value {
            Some(v) if req.value_is_base64 => Some(
                B64.decode(v)
                    .map_err(|e| AppError::BadRequest(format!("Invalid base64 value: {e}")))?,
            ),
            Some(v) => Some(v.clone().into_bytes()),
            None => None,
        };

        // Optional Confluent Schema Registry wire framing: 0x00 + 4-byte BE schema_id
        if let (Some(sid), Some(val)) = (req.schema_id, raw_val.as_mut()) {
            let mut framed = Vec::with_capacity(5 + val.len());
            framed.push(0x00);
            framed.extend_from_slice(&sid.to_be_bytes());
            framed.extend_from_slice(val);
            *val = framed;
        }
        let val_bytes = raw_val.map(Bytes::from);

        let part_count = topic.partitions.len() as i32;
        let partition_id = match req.partition {
            Some(p) if p >= 0 && p < part_count => p,
            Some(p) => {
                return Err(AppError::BadRequest(format!(
                    "Partition {p} out of range (0..{part_count})"
                )));
            }
            None => match &key_bytes {
                Some(k) if !k.is_empty() => kafka_murmur2_partition(k, part_count),
                _ => (rand::random::<u32>() % (part_count as u32)) as i32,
            },
        };

        let part_meta = topic
            .partitions
            .iter()
            .find(|p| p.partition_index == partition_id)
            .ok_or_else(|| AppError::Kafka(format!("Partition {partition_id} missing")))?;
        let leader = meta
            .brokers
            .iter()
            .find(|b| b.node_id == part_meta.leader_id)
            .ok_or_else(|| AppError::Kafka("No leader broker for target partition".into()))?;

        let mut headers = IndexMap::new();
        for h in &req.headers {
            headers.insert(
                StrBytes::from_string(h.key.clone()),
                h.value.as_ref().map(|v| Bytes::from(v.clone().into_bytes())),
            );
        }

        let now_ms = chrono::Utc::now().timestamp_millis();
        let count = req.repeat.clamp(1, 500);
        let records: Vec<Record> = (0..count)
            .map(|i| Record {
                transactional: false,
                control: false,
                delete_horizon: false,
                partition_leader_epoch: NO_PARTITION_LEADER_EPOCH,
                producer_id: NO_PRODUCER_ID,
                producer_epoch: NO_PRODUCER_EPOCH,
                timestamp_type: TimestampType::Creation,
                offset: i as i64,
                sequence: NO_SEQUENCE.wrapping_add(i as i32),
                timestamp: now_ms,
                key: key_bytes.clone(),
                value: val_bytes.clone(),
                headers: headers.clone(),
            })
            .collect();

        let compression = match req.compression.as_deref().map(|s| s.to_lowercase()).as_deref() {
            Some("gzip") => Compression::Gzip,
            Some("snappy") => Compression::Snappy,
            _ => Compression::None,
        };

        let mut batch_buf = BytesMut::new();
        RecordBatchEncoder::encode(
            &mut batch_buf,
            records.iter(),
            &RecordEncodeOptions {
                version: 2,
                compression,
            },
        )
        .map_err(|e| AppError::Kafka(format!("Failed to encode record batch: {e}")))?;

        let mut lconn = self.connect_broker(leader.host.as_str(), leader.port).await?;
        let ver = lconn.pick_version(ApiKey::Produce, 3, 9)?;

        let mut ppd = produce_request::PartitionProduceData::default();
        ppd.index = partition_id;
        ppd.records = Some(batch_buf.freeze());

        let mut tpd = produce_request::TopicProduceData::default();
        tpd.name = TopicName::from(StrBytes::from_string(topic_name.to_string()));
        tpd.partition_data = vec![ppd];

        let mut preq = ProduceRequest::default();
        preq.acks = -1; // all ISR
        preq.timeout_ms = 10_000;
        preq.topic_data = vec![tpd];

        let resp: ProduceResponse = lconn.request(preq, ver).await?;
        for tr in resp.responses {
            for pr in tr.partition_responses {
                if pr.error_code != 0 {
                    return Err(AppError::Kafka(kafka_error_msg(
                        pr.error_code,
                        pr.error_message.as_deref(),
                    )));
                }
                return Ok(ProduceResult {
                    topic: topic_name.to_string(),
                    partition: pr.index,
                    base_offset: pr.base_offset,
                    produced_count: count,
                    timestamp_ms: if pr.log_append_time_ms > 0 {
                        pr.log_append_time_ms
                    } else {
                        now_ms
                    },
                });
            }
        }

        Err(AppError::Kafka("Empty ProduceResponse from broker".into()))
    }

    // -----------------------------------------------------------------------
    // Consumer Groups & Offset Management
    // -----------------------------------------------------------------------

    async fn list_all_group_ids(&self, meta: &MetadataResponse) -> AppResult<Vec<(String, String, i32)>> {
        let mut seen: HashMap<String, (String, i32)> = HashMap::new();
        for b in &meta.brokers {
            let Ok(mut bconn) = self.connect_broker(b.host.as_str(), b.port).await else {
                continue;
            };
            let Ok(ver) = bconn.pick_version(ApiKey::ListGroups, 0, 5) else {
                continue;
            };
            let req = ListGroupsRequest::default();
            if let Ok(resp) = bconn.request::<_, ListGroupsResponse>(req, ver).await {
                if resp.error_code == 0 {
                    for g in resp.groups {
                        seen.entry(g.group_id.0.to_string())
                            .or_insert((g.protocol_type.to_string(), b.node_id.0));
                    }
                }
            }
        }
        let mut list: Vec<(String, String, i32)> = seen
            .into_iter()
            .map(|(id, (pt, coord))| (id, pt, coord))
            .collect();
        list.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(list)
    }

    pub async fn list_consumer_groups(&self) -> AppResult<Vec<ConsumerGroupSummary>> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, None).await?;
        let groups = self.list_all_group_ids(&meta).await?;

        let mut summaries = Vec::with_capacity(groups.len());
        for (group_id, proto_type, coord_hint) in groups {
            match self.describe_group_with_meta(&mut conn, &meta, &group_id).await {
                Ok(detail) => {
                    let mut topics: BTreeSet<String> = BTreeSet::new();
                    for o in &detail.offsets {
                        topics.insert(o.topic.clone());
                    }
                    for m in &detail.members {
                        for a in &m.assignments {
                            topics.insert(a.topic.clone());
                        }
                    }
                    summaries.push(ConsumerGroupSummary {
                        group_id: detail.group_id,
                        state: detail.state,
                        protocol_type: detail.protocol_type,
                        protocol: detail.protocol,
                        coordinator_id: detail.coordinator_id,
                        member_count: detail.members.len(),
                        topic_count: topics.len(),
                        topics: topics.into_iter().collect(),
                        total_lag: detail.total_lag,
                    });
                }
                Err(_) => {
                    summaries.push(ConsumerGroupSummary {
                        group_id,
                        state: "Unknown".into(),
                        protocol_type: proto_type,
                        protocol: String::new(),
                        coordinator_id: Some(coord_hint),
                        member_count: 0,
                        topic_count: 0,
                        topics: vec![],
                        total_lag: 0,
                    });
                }
            }
        }
        Ok(summaries)
    }

    pub async fn get_consumer_group_detail(&self, group_id: &str) -> AppResult<ConsumerGroupDetail> {
        let mut conn = self.connect_any().await?;
        let meta = self.fetch_metadata(&mut conn, None).await?;
        self.describe_group_with_meta(&mut conn, &meta, group_id)
            .await
    }

    async fn describe_group_with_meta(
        &self,
        bootstrap_conn: &mut BrokerConn,
        meta: &MetadataResponse,
        group_id: &str,
    ) -> AppResult<ConsumerGroupDetail> {
        let (coord_id, mut coord_conn) = self
            .connect_group_coordinator(bootstrap_conn, group_id)
            .await?;

        // 1. DescribeGroups
        let dg_ver = coord_conn.pick_version(ApiKey::DescribeGroups, 0, 5)?;
        let mut dg_req = DescribeGroupsRequest::default();
        dg_req.groups = vec![GroupId::from(StrBytes::from_string(group_id.to_string()))];
        let dg_resp: DescribeGroupsResponse = coord_conn.request(dg_req, dg_ver).await?;
        let dg = dg_resp
            .groups
            .into_iter()
            .next()
            .ok_or_else(|| AppError::NotFound(format!("Consumer group '{group_id}' not found")))?;

        if dg.error_code != 0 {
            return Err(AppError::Kafka(kafka_error_msg(
                dg.error_code,
                dg.error_message.as_deref(),
            )));
        }

        // Map (topic, partition) -> member metadata for lag table enrichment
        let mut owner_map: HashMap<(String, i32), (String, String, String)> = HashMap::new();
        let members: Vec<ConsumerGroupMember> = dg
            .members
            .into_iter()
            .map(|m| {
                let assignments = decode_member_assignment(&m.member_assignment);
                let mid = m.member_id.to_string();
                let cid = m.client_id.to_string();
                let chost = m.client_host.to_string();
                for a in &assignments {
                    for &pid in &a.partitions {
                        owner_map.insert(
                            (a.topic.clone(), pid),
                            (mid.clone(), cid.clone(), chost.clone()),
                        );
                    }
                }
                ConsumerGroupMember {
                    member_id: mid,
                    client_id: cid,
                    client_host: chost,
                    assignments,
                }
            })
            .collect();

        // 2. OffsetFetch (all committed offsets for group)
        let of_ver = coord_conn.pick_version(ApiKey::OffsetFetch, 2, 8)?;
        let mut of_req = OffsetFetchRequest::default();
        if of_ver >= 8 {
            let mut g = offset_fetch_request::OffsetFetchRequestGroup::default();
            g.group_id = GroupId::from(StrBytes::from_string(group_id.to_string()));
            g.topics = None;
            of_req.groups = vec![g];
        } else {
            of_req.group_id = GroupId::from(StrBytes::from_string(group_id.to_string()));
            of_req.topics = None;
        }

        let of_resp: OffsetFetchResponse = coord_conn.request(of_req, of_ver).await?;
        let mut committed: BTreeMap<(String, i32), i64> = BTreeMap::new();
        if of_ver >= 8 {
            for g in of_resp.groups {
                for t in g.topics {
                    for p in t.partitions {
                        if p.error_code == 0 {
                            committed.insert((t.name.0.to_string(), p.partition_index), p.committed_offset);
                        }
                    }
                }
            }
        } else {
            for t in of_resp.topics {
                for p in t.partitions {
                    if p.error_code == 0 {
                        committed.insert((t.name.0.to_string(), p.partition_index), p.committed_offset);
                    }
                }
            }
        }

        // Ensure assigned partitions also appear even if no offset committed yet
        for key in owner_map.keys() {
            committed.entry(key.clone()).or_insert(-1);
        }

        // Collect unique topics to fetch earliest/latest offsets
        let involved_topics: BTreeSet<String> = committed.keys().map(|(t, _)| t.clone()).collect();
        let mut earliest_map: HashMap<(String, i32), i64> = HashMap::new();
        let mut latest_map: HashMap<(String, i32), i64> = HashMap::new();

        for tname in &involved_topics {
            if let Some(tmeta) = meta
                .topics
                .iter()
                .find(|t| t.name.as_ref().map(|n| n.0.as_str()) == Some(tname.as_str()))
            {
                if let Ok(e) = self
                    .list_topic_offsets(meta, tname, &tmeta.partitions, OFFSET_EARLIEST)
                    .await
                {
                    for (pid, off) in e {
                        earliest_map.insert((tname.clone(), pid), off);
                    }
                }
                if let Ok(l) = self
                    .list_topic_offsets(meta, tname, &tmeta.partitions, OFFSET_LATEST)
                    .await
                {
                    for (pid, off) in l {
                        latest_map.insert((tname.clone(), pid), off);
                    }
                }
            }
        }

        let mut offsets = Vec::with_capacity(committed.len());
        let mut total_lag = 0i64;
        for ((topic, partition), current_offset) in committed {
            let earliest_offset = *earliest_map.get(&(topic.clone(), partition)).unwrap_or(&0);
            let end_offset = *latest_map.get(&(topic.clone(), partition)).unwrap_or(&0);
            let lag = if current_offset < 0 {
                (end_offset - earliest_offset).max(0)
            } else {
                (end_offset - current_offset).max(0)
            };
            total_lag += lag;
            let (member_id, client_id, client_host) = match owner_map.get(&(topic.clone(), partition))
            {
                Some((m, c, h)) => (Some(m.clone()), Some(c.clone()), Some(h.clone())),
                None => (None, None, None),
            };
            offsets.push(PartitionLag {
                topic,
                partition,
                current_offset,
                earliest_offset,
                end_offset,
                lag,
                member_id,
                client_id,
                client_host,
            });
        }

        Ok(ConsumerGroupDetail {
            group_id: group_id.to_string(),
            state: dg.group_state.to_string(),
            protocol_type: dg.protocol_type.to_string(),
            protocol: dg.protocol_data.to_string(),
            coordinator_id: Some(coord_id),
            total_lag,
            members,
            offsets,
        })
    }

    pub async fn reset_consumer_group_offsets(
        &self,
        group_id: &str,
        req: &ResetOffsetsRequest,
    ) -> AppResult<ResetOffsetsResult> {
        let mut conn = self.connect_any().await?;
        let meta = self
            .fetch_metadata(&mut conn, Some(vec![req.topic.clone()]))
            .await?;

        let topic = meta
            .topics
            .iter()
            .find(|t| t.name.as_ref().map(|n| n.0.as_str()) == Some(req.topic.as_str()))
            .ok_or_else(|| AppError::NotFound(format!("Topic '{}' not found", req.topic)))?;

        let target_parts: Vec<_> = topic
            .partitions
            .iter()
            .filter(|p| req.partitions.is_empty() || req.partitions.contains(&p.partition_index))
            .cloned()
            .collect();

        if target_parts.is_empty() {
            return Err(AppError::BadRequest("No matching partitions to reset".into()));
        }

        let target_offsets: HashMap<i32, i64> = match req.strategy {
            ResetOffsetsStrategy::Earliest => {
                self.list_topic_offsets(&meta, &req.topic, &target_parts, OFFSET_EARLIEST)
                    .await?
            }
            ResetOffsetsStrategy::Latest => {
                self.list_topic_offsets(&meta, &req.topic, &target_parts, OFFSET_LATEST)
                    .await?
            }
            ResetOffsetsStrategy::Timestamp => {
                let ts = req.timestamp_ms.ok_or_else(|| {
                    AppError::BadRequest("timestamp_ms is required for timestamp strategy".into())
                })?;
                let mut map = self
                    .list_topic_offsets(&meta, &req.topic, &target_parts, ts)
                    .await?;
                let latest = self
                    .list_topic_offsets(&meta, &req.topic, &target_parts, OFFSET_LATEST)
                    .await?;
                for p in &target_parts {
                    if map.get(&p.partition_index).copied().unwrap_or(-1) < 0 {
                        if let Some(&l) = latest.get(&p.partition_index) {
                            map.insert(p.partition_index, l);
                        }
                    }
                }
                map
            }
            ResetOffsetsStrategy::SpecificOffset => {
                let off = req.offset.ok_or_else(|| {
                    AppError::BadRequest("offset is required for specific_offset strategy".into())
                })?;
                target_parts
                    .iter()
                    .map(|p| (p.partition_index, off.max(0)))
                    .collect()
            }
            ResetOffsetsStrategy::ShiftBy => {
                let delta = req.shift_by.ok_or_else(|| {
                    AppError::BadRequest("shift_by is required for shift_by strategy".into())
                })?;
                let detail = self
                    .describe_group_with_meta(&mut conn, &meta, group_id)
                    .await?;
                let earliest = self
                    .list_topic_offsets(&meta, &req.topic, &target_parts, OFFSET_EARLIEST)
                    .await?;
                let latest = self
                    .list_topic_offsets(&meta, &req.topic, &target_parts, OFFSET_LATEST)
                    .await?;
                let mut map = HashMap::new();
                for p in &target_parts {
                    let cur = detail
                        .offsets
                        .iter()
                        .find(|o| o.topic == req.topic && o.partition == p.partition_index)
                        .map(|o| o.current_offset)
                        .unwrap_or(0)
                        .max(0);
                    let lo = *earliest.get(&p.partition_index).unwrap_or(&0);
                    let hi = *latest.get(&p.partition_index).unwrap_or(&0);
                    map.insert(p.partition_index, (cur + delta).clamp(lo, hi));
                }
                map
            }
        };

        let (_, mut coord_conn) = self.connect_group_coordinator(&mut conn, group_id).await?;
        let ver = coord_conn.pick_version(ApiKey::OffsetCommit, 2, 8)?;

        let mut oc_topic = offset_commit_request::OffsetCommitRequestTopic::default();
        oc_topic.name = TopicName::from(StrBytes::from_string(req.topic.clone()));
        let mut updated = Vec::new();
        for (pid, off) in target_offsets {
            let mut p = offset_commit_request::OffsetCommitRequestPartition::default();
            p.partition_index = pid;
            p.committed_offset = off;
            p.committed_leader_epoch = -1;
            p.committed_metadata = Some(StrBytes::from_static_str("kafkaloom-reset"));
            oc_topic.partitions.push(p);
            updated.push((pid, off));
        }
        updated.sort_by_key(|(pid, _)| *pid);

        let mut oc_req = OffsetCommitRequest::default();
        oc_req.group_id = GroupId::from(StrBytes::from_string(group_id.to_string()));
        oc_req.generation_id_or_member_epoch = -1;
        oc_req.member_id = StrBytes::from_static_str("");
        oc_req.retention_time_ms = -1;
        oc_req.topics = vec![oc_topic];

        let resp: OffsetCommitResponse = coord_conn.request(oc_req, ver).await?;
        for t in resp.topics {
            for p in t.partitions {
                if p.error_code != 0 {
                    return Err(AppError::Kafka(format!(
                        "Offset reset failed on partition {} (ensure group is Empty/stopped): {}",
                        p.partition_index,
                        kafka_error_msg(p.error_code, None)
                    )));
                }
            }
        }

        Ok(ResetOffsetsResult {
            group_id: group_id.to_string(),
            topic: req.topic.clone(),
            updated_partitions: updated,
        })
    }

    pub async fn delete_consumer_group(&self, group_id: &str) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let (_, mut coord_conn) = self.connect_group_coordinator(&mut conn, group_id).await?;
        let ver = coord_conn.pick_version(ApiKey::DeleteGroups, 0, 2)?;
        let mut req = DeleteGroupsRequest::default();
        req.groups_names = vec![GroupId::from(StrBytes::from_string(group_id.to_string()))];
        let resp: DeleteGroupsResponse = coord_conn.request(req, ver).await?;
        for r in resp.results {
            if r.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(r.error_code, None)));
            }
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Security: ACLs & Client Quotas
    // -----------------------------------------------------------------------

    pub async fn list_acls(&self) -> AppResult<Vec<AclEntry>> {
        let mut conn = self.connect_any().await?;
        let ver = conn.pick_version(ApiKey::DescribeAcls, 1, 3)?;
        let mut req = DescribeAclsRequest::default();
        req.resource_type_filter = 1; // ANY
        req.pattern_type_filter = 1; // ANY
        req.operation = 1; // ANY
        req.permission_type = 1; // ANY

        let resp: DescribeAclsResponse = conn.request(req, ver).await?;
        if resp.error_code != 0 {
            return Err(AppError::Kafka(kafka_error_msg(
                resp.error_code,
                resp.error_message.as_deref(),
            )));
        }

        let mut out = Vec::new();
        for r in resp.resources {
            for a in r.acls {
                out.push(AclEntry {
                    resource_type: acl_resource_type_name(r.resource_type).to_string(),
                    resource_name: r.resource_name.to_string(),
                    pattern_type: acl_pattern_type_name(r.pattern_type).to_string(),
                    principal: a.principal.to_string(),
                    host: a.host.to_string(),
                    operation: acl_operation_name(a.operation).to_string(),
                    permission_type: acl_permission_name(a.permission_type).to_string(),
                });
            }
        }
        Ok(out)
    }

    pub async fn create_acl(&self, entry: &AclEntry) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let ver = conn.pick_version(ApiKey::CreateAcls, 1, 3)?;
        let mut c = create_acls_request::AclCreation::default();
        c.resource_type = parse_acl_resource_type(&entry.resource_type)?;
        c.resource_name = StrBytes::from_string(entry.resource_name.clone());
        c.resource_pattern_type = parse_acl_pattern_type(&entry.pattern_type)?;
        c.principal = StrBytes::from_string(entry.principal.clone());
        c.host = StrBytes::from_string(entry.host.clone());
        c.operation = parse_acl_operation(&entry.operation)?;
        c.permission_type = parse_acl_permission(&entry.permission_type)?;

        let mut req = CreateAclsRequest::default();
        req.creations = vec![c];

        let resp: CreateAclsResponse = conn.request(req, ver).await?;
        for r in resp.results {
            if r.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    r.error_code,
                    r.error_message.as_deref(),
                )));
            }
        }
        Ok(())
    }

    pub async fn delete_acl(&self, entry: &AclEntry) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let ver = conn.pick_version(ApiKey::DeleteAcls, 1, 3)?;
        let mut f = delete_acls_request::DeleteAclsFilter::default();
        f.resource_type_filter = parse_acl_resource_type(&entry.resource_type)?;
        f.resource_name_filter = Some(StrBytes::from_string(entry.resource_name.clone()));
        f.pattern_type_filter = parse_acl_pattern_type(&entry.pattern_type)?;
        f.principal_filter = Some(StrBytes::from_string(entry.principal.clone()));
        f.host_filter = Some(StrBytes::from_string(entry.host.clone()));
        f.operation = parse_acl_operation(&entry.operation)?;
        f.permission_type = parse_acl_permission(&entry.permission_type)?;

        let mut req = DeleteAclsRequest::default();
        req.filters = vec![f];

        let resp: DeleteAclsResponse = conn.request(req, ver).await?;
        for r in resp.filter_results {
            if r.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    r.error_code,
                    r.error_message.as_deref(),
                )));
            }
        }
        Ok(())
    }

    pub async fn list_quotas(&self) -> AppResult<Vec<ClientQuotaEntry>> {
        let mut conn = self.connect_any().await?;
        let ver = conn.pick_version(ApiKey::DescribeClientQuotas, 0, 1)?;
        let req = DescribeClientQuotasRequest::default();
        let resp: DescribeClientQuotasResponse = conn.request(req, ver).await?;
        if resp.error_code != 0 {
            return Err(AppError::Kafka(kafka_error_msg(
                resp.error_code,
                resp.error_message.as_deref(),
            )));
        }

        let mut out = Vec::new();
        for entry in resp.entries.unwrap_or_default() {
            let entities = entry
                .entity
                .into_iter()
                .map(|e| QuotaEntityComponent {
                    entity_type: e.entity_type.to_string(),
                    entity_name: e.entity_name.map(|s| s.to_string()),
                })
                .collect();
            let mut values = BTreeMap::new();
            for v in entry.values {
                values.insert(v.key.to_string(), v.value);
            }
            out.push(ClientQuotaEntry { entities, values });
        }
        Ok(out)
    }

    pub async fn alter_quota(&self, req: &AlterQuotaRequest) -> AppResult<()> {
        let mut conn = self.connect_any().await?;
        let ver = conn.pick_version(ApiKey::AlterClientQuotas, 0, 1)?;

        let mut entry = alter_client_quotas_request::EntryData::default();
        entry.entity = req
            .entities
            .iter()
            .map(|e| {
                let mut ed = alter_client_quotas_request::EntityData::default();
                ed.entity_type = StrBytes::from_string(e.entity_type.clone());
                ed.entity_name = e
                    .entity_name
                    .as_ref()
                    .filter(|s| !s.is_empty())
                    .map(|s| StrBytes::from_string(s.clone()));
                ed
            })
            .collect();
        entry.ops = req
            .values
            .iter()
            .map(|(k, v)| {
                let mut op = alter_client_quotas_request::OpData::default();
                op.key = StrBytes::from_string(k.clone());
                match v {
                    Some(val) => {
                        op.value = *val;
                        op.remove = false;
                    }
                    None => {
                        op.value = 0.0;
                        op.remove = true;
                    }
                }
                op
            })
            .collect();

        let mut kreq = AlterClientQuotasRequest::default();
        kreq.entries = vec![entry];
        let resp: AlterClientQuotasResponse = conn.request(kreq, ver).await?;
        for e in resp.entries {
            if e.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    e.error_code,
                    e.error_message.as_deref(),
                )));
            }
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Internal Helpers (Offsets & Configs)
    // -----------------------------------------------------------------------

    async fn list_topic_offsets(
        &self,
        meta: &MetadataResponse,
        topic_name: &str,
        partitions: &[kafka_protocol::messages::metadata_response::MetadataResponsePartition],
        timestamp: i64,
    ) -> AppResult<HashMap<i32, i64>> {
        let broker_map: HashMap<i32, (&str, i32)> = meta
            .brokers
            .iter()
            .map(|b| (b.node_id.0, (b.host.as_str(), b.port)))
            .collect();

        let mut by_leader: HashMap<i32, Vec<i32>> = HashMap::new();
        for p in partitions {
            if p.leader_id.0 >= 0 {
                by_leader
                    .entry(p.leader_id.0)
                    .or_default()
                    .push(p.partition_index);
            }
        }

        let mut offsets = HashMap::new();
        for (leader_id, part_ids) in by_leader {
            let Some(&(host, port)) = broker_map.get(&leader_id) else {
                continue;
            };
            let Ok(mut lconn) = self.connect_broker(host, port).await else {
                continue;
            };
            let ver = lconn.pick_version(ApiKey::ListOffsets, 1, 7)?;
            let mut lt = list_offsets_request::ListOffsetsTopic::default();
            lt.name = TopicName::from(StrBytes::from_string(topic_name.to_string()));
            lt.partitions = part_ids
                .into_iter()
                .map(|pid| {
                    let mut lp = list_offsets_request::ListOffsetsPartition::default();
                    lp.partition_index = pid;
                    lp.current_leader_epoch = -1;
                    lp.timestamp = timestamp;
                    lp
                })
                .collect();

            let mut lreq = ListOffsetsRequest::default();
            lreq.replica_id = BrokerId(-1);
            lreq.isolation_level = 0;
            lreq.topics = vec![lt];

            if let Ok(resp) = lconn.request::<_, ListOffsetsResponse>(lreq, ver).await {
                for t in resp.topics {
                    for p in t.partitions {
                        if p.error_code == 0 {
                            offsets.insert(p.partition_index, p.offset);
                        }
                    }
                }
            }
        }
        Ok(offsets)
    }

    async fn describe_configs_for(
        &self,
        conn: &mut BrokerConn,
        resource_type: i8,
        resource_name: &str,
    ) -> AppResult<Vec<ConfigEntry>> {
        let ver = conn.pick_version(ApiKey::DescribeConfigs, 0, 4)?;
        let mut res = describe_configs_request::DescribeConfigsResource::default();
        res.resource_type = resource_type;
        res.resource_name = StrBytes::from_string(resource_name.to_string());
        res.configuration_keys = None;

        let mut req = DescribeConfigsRequest::default();
        req.resources = vec![res];
        req.include_synonyms = false;
        req.include_documentation = ver >= 3;

        let resp: DescribeConfigsResponse = conn.request(req, ver).await?;
        let mut out = Vec::new();
        for r in resp.results {
            if r.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    r.error_code,
                    r.error_message.as_deref(),
                )));
            }
            for c in r.configs {
                let source = config_source_name(c.config_source).to_string();
                let is_default = matches!(c.config_source, 5 | 0);
                out.push(ConfigEntry {
                    name: c.name.to_string(),
                    value: if c.is_sensitive {
                        Some("••••••••".to_string())
                    } else {
                        c.value.map(|v| v.to_string())
                    },
                    read_only: c.read_only,
                    is_default,
                    is_sensitive: c.is_sensitive,
                    source,
                    documentation: c.documentation.map(|d| d.to_string()),
                });
            }
        }
        out.sort_by(|a, b| a.is_default.cmp(&b.is_default).then_with(|| a.name.cmp(&b.name)));
        Ok(out)
    }

    async fn incremental_alter_configs(
        &self,
        conn: &mut BrokerConn,
        resource_type: i8,
        resource_name: &str,
        req: &AlterConfigRequest,
    ) -> AppResult<()> {
        let ver = conn.pick_version(ApiKey::IncrementalAlterConfigs, 0, 1)?;
        let mut res = incremental_alter_configs_request::AlterConfigsResource::default();
        res.resource_type = resource_type;
        res.resource_name = StrBytes::from_string(resource_name.to_string());
        res.configs = req
            .configs
            .iter()
            .map(|(k, v)| {
                let mut ac = incremental_alter_configs_request::AlterableConfig::default();
                ac.name = StrBytes::from_string(k.clone());
                match v {
                    Some(val) => {
                        ac.config_operation = 0; // SET
                        ac.value = Some(StrBytes::from_string(val.clone()));
                    }
                    None => {
                        ac.config_operation = 1; // DELETE / Reset to default
                        ac.value = None;
                    }
                }
                ac
            })
            .collect();

        let mut kreq = IncrementalAlterConfigsRequest::default();
        kreq.resources = vec![res];

        let resp: IncrementalAlterConfigsResponse = conn.request(kreq, ver).await?;
        for r in resp.responses {
            if r.error_code != 0 {
                return Err(AppError::Kafka(kafka_error_msg(
                    r.error_code,
                    r.error_message.as_deref(),
                )));
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Record & Assignment Decoders + Enum Mappers
// ---------------------------------------------------------------------------

pub fn decode_kafka_record(topic: &str, partition: i32, rec: Record) -> KafkaMessage {
    let key_len = rec.key.as_ref().map(|b| b.len()).unwrap_or(0);
    let val_len = rec.value.as_ref().map(|b| b.len()).unwrap_or(0);

    let (key, key_base64) = match &rec.key {
        Some(b) => match std::str::from_utf8(b) {
            Ok(s) => (Some(s.to_string()), Some(B64.encode(b))),
            Err(_) => (Some(format!("0x{}", hex::encode(b))), Some(B64.encode(b))),
        },
        None => (None, None),
    };

    let (value, value_base64, value_format, schema_id) = match &rec.value {
        Some(b) => {
            let b64 = Some(B64.encode(b));
            // Detect Confluent Schema Registry Wire Format: magic byte 0x00 + 4-byte schema ID
            if b.len() >= 5 && b[0] == 0x00 {
                let sid = i32::from_be_bytes([b[1], b[2], b[3], b[4]]);
                if sid > 0 && sid < 10_000_000 {
                    let payload = &b[5..];
                    let display = match std::str::from_utf8(payload) {
                        Ok(s) if s.trim_start().starts_with('{') || s.trim_start().starts_with('[') => {
                            s.to_string()
                        }
                        Ok(s) if s.chars().all(|c| !c.is_control() || c.is_whitespace()) => {
                            s.to_string()
                        }
                        _ => format!(
                            "[Confluent Wire Format | Schema ID #{sid} | {} bytes] hex: {}",
                            payload.len(),
                            hex::encode(payload)
                        ),
                    };
                    (Some(display), b64, "schema_wire".to_string(), Some(sid))
                } else {
                    decode_plain_value(b, b64)
                }
            } else {
                decode_plain_value(b, b64)
            }
        }
        None => (None, None, "tombstone".to_string(), None),
    };

    let headers: Vec<MessageHeader> = rec
        .headers
        .into_iter()
        .map(|(k, v)| MessageHeader {
            key: k.to_string(),
            value: v.map(|b| {
                std::str::from_utf8(&b)
                    .map(|s| s.to_string())
                    .unwrap_or_else(|_| format!("0x{}", hex::encode(&b)))
            }),
        })
        .collect();

    KafkaMessage {
        topic: topic.to_string(),
        partition,
        offset: rec.offset,
        timestamp_ms: rec.timestamp,
        key,
        key_base64,
        value,
        value_base64,
        value_format,
        schema_id,
        headers,
        size_bytes: key_len + val_len,
    }
}

fn decode_plain_value(
    b: &[u8],
    b64: Option<String>,
) -> (Option<String>, Option<String>, String, Option<i32>) {
    match std::str::from_utf8(b) {
        Ok(s) => {
            let trimmed = s.trim();
            let is_json = (trimmed.starts_with('{') && trimmed.ends_with('}'))
                || (trimmed.starts_with('[') && trimmed.ends_with(']'));
            let fmt = if is_json && serde_json::from_str::<serde_json::Value>(trimmed).is_ok() {
                "json"
            } else {
                "text"
            };
            (Some(s.to_string()), b64, fmt.to_string(), None)
        }
        Err(_) => (
            Some(format!("0x{}", hex::encode(b))),
            b64,
            "binary".to_string(),
            None,
        ),
    }
}

pub fn matches_filters(
    msg: &KafkaMessage,
    filter_lower: Option<&str>,
    key_filter_lower: Option<&str>,
) -> bool {
    if let Some(kf) = key_filter_lower {
        let hit = msg
            .key
            .as_deref()
            .map(|k| k.to_lowercase().contains(kf))
            .unwrap_or(false);
        if !hit {
            return false;
        }
    }
    if let Some(f) = filter_lower {
        let in_key = msg
            .key
            .as_deref()
            .map(|k| k.to_lowercase().contains(f))
            .unwrap_or(false);
        let in_val = msg
            .value
            .as_deref()
            .map(|v| v.to_lowercase().contains(f))
            .unwrap_or(false);
        let in_hdr = msg.headers.iter().any(|h| {
            h.key.to_lowercase().contains(f)
                || h.value
                    .as_deref()
                    .map(|v| v.to_lowercase().contains(f))
                    .unwrap_or(false)
        });
        if !(in_key || in_val || in_hdr) {
            return false;
        }
    }
    true
}

/// Decode standard Kafka ConsumerProtocolAssignment binary blob.
fn decode_member_assignment(raw: &[u8]) -> Vec<TopicPartitionAssignment> {
    if raw.len() < 6 {
        return vec![];
    }
    let mut cur = raw;
    let _version = cur.get_i16();
    let topic_count = cur.get_i32();
    if topic_count <= 0 || topic_count > 10_000 {
        return vec![];
    }
    let mut out = Vec::with_capacity(topic_count as usize);
    for _ in 0..topic_count {
        if cur.remaining() < 2 {
            break;
        }
        let name_len = cur.get_i16();
        if name_len < 0 || cur.remaining() < name_len as usize + 4 {
            break;
        }
        let name_bytes = &cur[..name_len as usize];
        let topic = String::from_utf8_lossy(name_bytes).to_string();
        cur.advance(name_len as usize);

        let part_count = cur.get_i32();
        if part_count < 0 || cur.remaining() < (part_count as usize) * 4 {
            break;
        }
        let mut partitions = Vec::with_capacity(part_count as usize);
        for _ in 0..part_count {
            partitions.push(cur.get_i32());
        }
        partitions.sort();
        out.push(TopicPartitionAssignment { topic, partitions });
    }
    out
}

/// Kafka Java client compatible Murmur2 hash partitioner.
pub fn kafka_murmur2_partition(key: &[u8], num_partitions: i32) -> i32 {
    if num_partitions <= 1 {
        return 0;
    }
    let seed: u32 = 0x9747b28c;
    let m: u32 = 0x5bd1e995;
    let r: u32 = 24;
    let len = key.len() as u32;
    let mut h: u32 = seed ^ len;
    let mut chunks = key.chunks_exact(4);
    for chunk in chunks.by_ref() {
        let mut k = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        k = k.wrapping_mul(m);
        k ^= k >> r;
        k = k.wrapping_mul(m);
        h = h.wrapping_mul(m);
        h ^= k;
    }
    let rem = chunks.remainder();
    if rem.len() >= 3 {
        h ^= (rem[2] as u32) << 16;
    }
    if rem.len() >= 2 {
        h ^= (rem[1] as u32) << 8;
    }
    if !rem.is_empty() {
        h ^= rem[0] as u32;
        h = h.wrapping_mul(m);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(m);
    h ^= h >> 15;
    ((h & 0x7fffffff) % (num_partitions as u32)) as i32
}

fn config_source_name(src: i8) -> &'static str {
    match src {
        1 => "DYNAMIC_TOPIC_CONFIG",
        2 => "DYNAMIC_BROKER_CONFIG",
        3 => "DYNAMIC_DEFAULT_BROKER_CONFIG",
        4 => "STATIC_BROKER_CONFIG",
        5 => "DEFAULT_CONFIG",
        6 => "DYNAMIC_BROKER_LOGGER_CONFIG",
        _ => "UNKNOWN",
    }
}

fn acl_resource_type_name(v: i8) -> &'static str {
    match v {
        2 => "TOPIC",
        3 => "GROUP",
        4 => "CLUSTER",
        5 => "TRANSACTIONAL_ID",
        6 => "DELEGATION_TOKEN",
        _ => "UNKNOWN",
    }
}

fn parse_acl_resource_type(s: &str) -> AppResult<i8> {
    match s.to_uppercase().as_str() {
        "ANY" => Ok(1),
        "TOPIC" => Ok(2),
        "GROUP" => Ok(3),
        "CLUSTER" => Ok(4),
        "TRANSACTIONAL_ID" => Ok(5),
        "DELEGATION_TOKEN" => Ok(6),
        _ => Err(AppError::BadRequest(format!("Unknown ACL resource_type '{s}'"))),
    }
}

fn acl_pattern_type_name(v: i8) -> &'static str {
    match v {
        2 => "MATCH",
        3 => "LITERAL",
        4 => "PREFIXED",
        _ => "ANY",
    }
}

fn parse_acl_pattern_type(s: &str) -> AppResult<i8> {
    match s.to_uppercase().as_str() {
        "ANY" => Ok(1),
        "MATCH" => Ok(2),
        "LITERAL" => Ok(3),
        "PREFIXED" => Ok(4),
        _ => Err(AppError::BadRequest(format!("Unknown ACL pattern_type '{s}'"))),
    }
}

fn acl_operation_name(v: i8) -> &'static str {
    match v {
        2 => "ALL",
        3 => "READ",
        4 => "WRITE",
        5 => "CREATE",
        6 => "DELETE",
        7 => "ALTER",
        8 => "DESCRIBE",
        9 => "CLUSTER_ACTION",
        10 => "DESCRIBE_CONFIGS",
        11 => "ALTER_CONFIGS",
        12 => "IDEMPOTENT_WRITE",
        _ => "UNKNOWN",
    }
}

fn parse_acl_operation(s: &str) -> AppResult<i8> {
    match s.to_uppercase().as_str() {
        "ANY" => Ok(1),
        "ALL" => Ok(2),
        "READ" => Ok(3),
        "WRITE" => Ok(4),
        "CREATE" => Ok(5),
        "DELETE" => Ok(6),
        "ALTER" => Ok(7),
        "DESCRIBE" => Ok(8),
        "CLUSTER_ACTION" => Ok(9),
        "DESCRIBE_CONFIGS" => Ok(10),
        "ALTER_CONFIGS" => Ok(11),
        "IDEMPOTENT_WRITE" => Ok(12),
        _ => Err(AppError::BadRequest(format!("Unknown ACL operation '{s}'"))),
    }
}

fn acl_permission_name(v: i8) -> &'static str {
    match v {
        2 => "DENY",
        3 => "ALLOW",
        _ => "ANY",
    }
}

fn parse_acl_permission(s: &str) -> AppResult<i8> {
    match s.to_uppercase().as_str() {
        "ANY" => Ok(1),
        "DENY" => Ok(2),
        "ALLOW" => Ok(3),
        _ => Err(AppError::BadRequest(format!(
            "Unknown ACL permission_type '{s}'"
        ))),
    }
}
