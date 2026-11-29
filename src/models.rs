// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

// ---------------------------------------------------------------------------
// Cluster Profiles & Provider Configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    ApacheKafka,
    ConfluentCloud,
    ConfluentPlatform,
    AwsMsk,
    Redpanda,
    Aiven,
    AzureEventHubs,
    Upstash,
    Strimzi,
    Demo,
    Custom,
}

impl ProviderKind {
    pub fn display_name(&self) -> &'static str {
        match self {
            ProviderKind::ApacheKafka => "Apache Kafka",
            ProviderKind::ConfluentCloud => "Confluent Cloud",
            ProviderKind::ConfluentPlatform => "Confluent Platform",
            ProviderKind::AwsMsk => "AWS MSK",
            ProviderKind::Redpanda => "Redpanda",
            ProviderKind::Aiven => "Aiven for Kafka",
            ProviderKind::AzureEventHubs => "Azure Event Hubs",
            ProviderKind::Upstash => "Upstash Kafka",
            ProviderKind::Strimzi => "Strimzi (Kubernetes)",
            ProviderKind::Demo => "Demo Sandbox",
            ProviderKind::Custom => "Custom Kafka",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SecurityProtocol {
    #[default]
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SaslMechanism {
    #[default]
    None,
    Plain,
    ScramSha256,
    ScramSha512,
    OauthBearer,
    AwsMskIam,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TlsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub skip_verify: bool,
    #[serde(default)]
    pub ca_cert_pem: Option<String>,
    #[serde(default)]
    pub client_cert_pem: Option<String>,
    #[serde(default)]
    pub client_key_pem: Option<String>,
    #[serde(default)]
    pub server_name_override: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SaslConfig {
    #[serde(default)]
    pub mechanism: SaslMechanism,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    // OAuthBearer (OIDC)
    #[serde(default)]
    pub oauth_token_url: Option<String>,
    #[serde(default)]
    pub oauth_client_id: Option<String>,
    #[serde(default)]
    pub oauth_client_secret: Option<String>,
    #[serde(default)]
    pub oauth_scope: Option<String>,
    #[serde(default)]
    pub oauth_static_token: Option<String>,
    // AWS MSK IAM
    #[serde(default)]
    pub aws_region: Option<String>,
    #[serde(default)]
    pub aws_access_key_id: Option<String>,
    #[serde(default)]
    pub aws_secret_access_key: Option<String>,
    #[serde(default)]
    pub aws_session_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SchemaRegistryConfig {
    pub url: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub bearer_token: Option<String>,
    #[serde(default)]
    pub skip_tls_verify: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct KafkaConnectConfig {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub bearer_token: Option<String>,
    #[serde(default)]
    pub skip_tls_verify: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterProfile {
    pub id: String,
    pub name: String,
    pub provider: ProviderKind,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub bootstrap_servers: Vec<String>,
    #[serde(default)]
    pub security_protocol: SecurityProtocol,
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default)]
    pub sasl: SaslConfig,
    #[serde(default)]
    pub schema_registry: Option<SchemaRegistryConfig>,
    #[serde(default)]
    pub kafka_connect: Vec<KafkaConnectConfig>,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default = "default_timeout_ms")]
    pub request_timeout_ms: u64,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub pii_masking: PiiMaskingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PiiMaskingConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Optional custom field names (case-insensitive) to mask in JSON payloads.
    #[serde(default)]
    pub field_names: Vec<String>,
    /// Masking mode: "redact", "partial", or "hash".
    #[serde(default = "default_mask_mode")]
    pub mode: String,
    /// Also mask emails, SSNs, credit cards, and Bearer tokens via regex.
    #[serde(default = "default_true")]
    pub mask_common_patterns: bool,
}

fn default_mask_mode() -> String {
    "partial".to_string()
}

fn default_true() -> bool {
    true
}

fn default_timeout_ms() -> u64 {
    12_000
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderPreset {
    pub provider: ProviderKind,
    pub name: String,
    pub badge: String,
    pub description: String,
    pub default_port: u16,
    pub default_security_protocol: SecurityProtocol,
    pub default_sasl_mechanism: SaslMechanism,
    pub bootstrap_placeholder: String,
    pub auth_hint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionTestResult {
    pub ok: bool,
    pub latency_ms: u64,
    pub cluster_id: Option<String>,
    pub broker_count: usize,
    pub controller_id: Option<i32>,
    pub api_count: usize,
    pub message: String,
    pub schema_registry_ok: Option<bool>,
    pub connect_clusters_ok: Vec<(String, bool)>,
}

// ---------------------------------------------------------------------------
// Cluster, Brokers, Configs, Log Dirs & Maintenance
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterOverview {
    pub cluster_id: String,
    pub provider: ProviderKind,
    pub controller_id: i32,
    pub broker_count: usize,
    pub topic_count: usize,
    pub internal_topic_count: usize,
    pub partition_count: usize,
    pub under_replicated_partitions: usize,
    pub offline_partitions: usize,
    pub in_sync_replicas_pct: f64,
    pub consumer_group_count: usize,
    pub total_messages_estimate: i64,
    pub total_disk_bytes: Option<i64>,
    pub brokers: Vec<BrokerInfo>,
    pub api_versions_count: usize,
    pub cluster_mode: String,
    pub read_only: bool,
    pub schema_registry_configured: bool,
    pub kafka_connect_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub is_controller: bool,
    pub leader_partitions: usize,
    pub replica_partitions: usize,
    pub in_sync_partitions: usize,
    pub disk_bytes: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigEntry {
    pub name: String,
    pub value: Option<String>,
    pub read_only: bool,
    pub is_default: bool,
    pub is_sensitive: bool,
    pub source: String,
    pub documentation: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlterConfigRequest {
    pub configs: BTreeMap<String, Option<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerLogDir {
    pub broker_id: i32,
    pub path: String,
    pub error: Option<String>,
    pub total_bytes: i64,
    pub topics: Vec<TopicLogDirSize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicLogDirSize {
    pub topic: String,
    pub partition: i32,
    pub size_bytes: i64,
    pub offset_lag: i64,
    pub is_future: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionReassignment {
    pub topic: String,
    pub partition: i32,
    pub replicas: Vec<i32>,
    pub adding_replicas: Vec<i32>,
    pub removing_replicas: Vec<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlterReassignmentsRequest {
    pub assignments: Vec<PartitionReassignmentTarget>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionReassignmentTarget {
    pub topic: String,
    pub partition: i32,
    /// None cancels an in-progress reassignment; Some sets target broker replica list.
    pub replicas: Option<Vec<i32>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElectLeadersRequest {
    /// "preferred" or "unclean"
    #[serde(default = "default_election_type")]
    pub election_type: String,
    /// Optional subset of topic-partitions; empty elects for all partitions.
    #[serde(default)]
    pub partitions: Vec<TopicPartitionRef>,
}

fn default_election_type() -> String {
    "preferred".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicPartitionRef {
    pub topic: String,
    pub partition: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElectLeadersResult {
    pub topic: String,
    pub partition: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
}

// ---------------------------------------------------------------------------
// Topics, Partitions & Messages
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicSummary {
    pub name: String,
    pub is_internal: bool,
    pub partition_count: usize,
    pub replication_factor: usize,
    pub under_replicated_partitions: usize,
    pub offline_partitions: usize,
    pub cleanup_policy: Option<String>,
    pub retention_ms: Option<String>,
    pub total_messages: Option<i64>,
    pub size_bytes: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicDetail {
    pub name: String,
    pub is_internal: bool,
    pub partition_count: usize,
    pub replication_factor: usize,
    pub under_replicated_partitions: usize,
    pub offline_partitions: usize,
    pub total_messages: i64,
    pub size_bytes: Option<i64>,
    pub partitions: Vec<PartitionInfo>,
    pub configs: Vec<ConfigEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionInfo {
    pub partition_id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub offline_replicas: Vec<i32>,
    pub earliest_offset: i64,
    pub latest_offset: i64,
    pub message_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTopicRequest {
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    #[serde(default)]
    pub configs: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreatePartitionsRequest {
    pub new_total_count: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteRecordsRequest {
    /// Map of partition_id -> offset before which records will be deleted (-1 = high watermark / purge all).
    pub partition_offsets: BTreeMap<i32, i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PurgeTopicMode {
    /// Delete all messages across all (or selected) partitions up to current high watermark.
    All,
    /// Delete messages before a specific offset on selected (or all) partitions.
    BeforeOffset,
    /// Delete messages older than a given timestamp (epoch ms).
    BeforeTimestamp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgeTopicRequest {
    #[serde(default = "default_purge_mode")]
    pub mode: PurgeTopicMode,
    /// Optional subset of partitions; empty means all partitions of the topic.
    #[serde(default)]
    pub partitions: Vec<i32>,
    /// Used when mode == BeforeOffset.
    pub before_offset: Option<i64>,
    /// Used when mode == BeforeTimestamp (Unix epoch milliseconds).
    pub before_timestamp_ms: Option<i64>,
}

fn default_purge_mode() -> PurgeTopicMode {
    PurgeTopicMode::All
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgeTopicResult {
    pub topic: String,
    /// (partition_id, new_low_watermark)
    pub cleared_partitions: Vec<(i32, i64)>,
    pub estimated_deleted_records: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageHeader {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaMessage {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub key: Option<String>,
    pub key_base64: Option<String>,
    pub value: Option<String>,
    pub value_base64: Option<String>,
    pub value_format: String,
    pub schema_id: Option<i32>,
    pub headers: Vec<MessageHeader>,
    pub size_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FetchMessagesQuery {
    /// "latest", "earliest", "offset", or "timestamp"
    #[serde(default = "default_seek")]
    pub seek: String,
    pub partition: Option<i32>,
    pub offset: Option<i64>,
    pub timestamp_ms: Option<i64>,
    #[serde(default = "default_limit")]
    pub limit: usize,
    pub filter: Option<String>,
    #[serde(default)]
    pub key_filter: Option<String>,
}

fn default_seek() -> String {
    "latest".to_string()
}

fn default_limit() -> usize {
    50
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProduceMessageRequest {
    pub partition: Option<i32>,
    pub key: Option<String>,
    pub value: Option<String>,
    #[serde(default)]
    pub value_is_base64: bool,
    #[serde(default)]
    pub key_is_base64: bool,
    #[serde(default)]
    pub headers: Vec<MessageHeader>,
    #[serde(default)]
    pub compression: Option<String>,
    /// Optional Confluent Wire Format Schema ID to prepend (0x00 + 4-byte big-endian ID).
    #[serde(default)]
    pub schema_id: Option<i32>,
    /// Number of copies to produce (1..=500) for testing/seeding.
    #[serde(default = "default_repeat")]
    pub repeat: usize,
}

fn default_repeat() -> usize {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProduceResult {
    pub topic: String,
    pub partition: i32,
    pub base_offset: i64,
    pub produced_count: usize,
    pub timestamp_ms: i64,
}

// ---------------------------------------------------------------------------
// Consumer Groups & Offsets
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupSummary {
    pub group_id: String,
    pub state: String,
    pub protocol_type: String,
    pub protocol: String,
    pub coordinator_id: Option<i32>,
    pub member_count: usize,
    pub topic_count: usize,
    pub topics: Vec<String>,
    pub total_lag: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupDetail {
    pub group_id: String,
    pub state: String,
    pub protocol_type: String,
    pub protocol: String,
    pub coordinator_id: Option<i32>,
    pub total_lag: i64,
    pub members: Vec<ConsumerGroupMember>,
    pub offsets: Vec<PartitionLag>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupMember {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    pub assignments: Vec<TopicPartitionAssignment>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicPartitionAssignment {
    pub topic: String,
    pub partitions: Vec<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionLag {
    pub topic: String,
    pub partition: i32,
    pub current_offset: i64,
    pub earliest_offset: i64,
    pub end_offset: i64,
    pub lag: i64,
    pub member_id: Option<String>,
    pub client_id: Option<String>,
    pub client_host: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResetOffsetsStrategy {
    Earliest,
    Latest,
    Timestamp,
    SpecificOffset,
    ShiftBy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResetOffsetsRequest {
    pub topic: String,
    /// Optional partition filter; empty applies to all partitions of `topic`.
    #[serde(default)]
    pub partitions: Vec<i32>,
    pub strategy: ResetOffsetsStrategy,
    pub timestamp_ms: Option<i64>,
    pub offset: Option<i64>,
    pub shift_by: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResetOffsetsResult {
    pub group_id: String,
    pub topic: String,
    pub updated_partitions: Vec<(i32, i64)>,
}

// ---------------------------------------------------------------------------
// Security: ACLs & Client Quotas
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AclEntry {
    pub resource_type: String,
    pub resource_name: String,
    pub pattern_type: String,
    pub principal: String,
    pub host: String,
    pub operation: String,
    pub permission_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientQuotaEntry {
    pub entities: Vec<QuotaEntityComponent>,
    pub values: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaEntityComponent {
    pub entity_type: String,
    pub entity_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlterQuotaRequest {
    pub entities: Vec<QuotaEntityComponent>,
    /// Key -> Some(value) to set, None to remove.
    pub values: BTreeMap<String, Option<f64>>,
}

// ---------------------------------------------------------------------------
// Schema Registry
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaRegistryOverview {
    pub url: String,
    pub compatibility_level: String,
    pub mode: Option<String>,
    pub subject_count: usize,
    pub subjects: Vec<SchemaSubjectSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaSubjectSummary {
    pub subject: String,
    pub latest_version: i32,
    pub version_count: usize,
    pub schema_type: String,
    pub schema_id: i32,
    pub compatibility: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaVersionDetail {
    pub subject: String,
    pub version: i32,
    pub id: i32,
    pub schema_type: String,
    pub schema: String,
    pub versions: Vec<i32>,
    pub compatibility: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterSchemaRequest {
    pub subject: String,
    pub schema: String,
    #[serde(default = "default_schema_type")]
    pub schema_type: String,
}

fn default_schema_type() -> String {
    "AVRO".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompatibilityCheckRequest {
    pub schema: String,
    #[serde(default = "default_schema_type")]
    pub schema_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompatibilityCheckResult {
    pub is_compatible: bool,
    #[serde(default)]
    pub messages: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateCompatibilityRequest {
    pub compatibility: String,
}

// ---------------------------------------------------------------------------
// Kafka Connect
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectClusterOverview {
    pub name: String,
    pub url: String,
    pub version: String,
    pub commit: String,
    pub kafka_cluster_id: String,
    pub connector_count: usize,
    pub running_tasks: usize,
    pub failed_tasks: usize,
    pub connectors: Vec<ConnectorDetail>,
    pub plugins: Vec<ConnectorPlugin>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorPlugin {
    pub class: String,
    #[serde(rename = "type")]
    pub plugin_type: String,
    pub version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorDetail {
    pub name: String,
    pub connector_type: String,
    pub state: String,
    pub worker_id: String,
    pub trace: Option<String>,
    pub config: BTreeMap<String, String>,
    pub tasks: Vec<ConnectorTaskStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorTaskStatus {
    pub id: i32,
    pub state: String,
    pub worker_id: String,
    pub trace: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateConnectorRequest {
    pub name: String,
    pub config: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateConnectorConfigRequest {
    pub config: BTreeMap<String, String>,
}
