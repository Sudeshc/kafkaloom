# Kafkaloom

**Kafkaloom** is a fast, single-binary, pure-Rust Kafka GUI & Cluster Management Studio with an embedded modern Web UI and Desktop App Window launcher. It speaks the native Kafka wire protocol directly (zero `librdkafka` / C / OpenSSL / JVM dependencies) and supports **Apache Kafka**, **Confluent Cloud / Platform**, **AWS MSK (including native SigV4 `AWS_MSK_IAM`)**, **Redpanda**, **Aiven**, **Azure Event Hubs**, **Upstash**, **Strimzi**, and any custom Kafka-compatible broker.

## Key Capabilities

- **Application User Authentication, OIDC SSO, Per-Cluster RBAC & Audit Logging**
  - Built-in user login with **PBKDF2-HMAC-SHA256** salted password hashing (210,000 iterations), constant-time verification, and `HttpOnly; SameSite=Lax` sliding 24-hour session cookies (plus `Authorization: Bearer` header support).
  - **OIDC / SSO Login**: Connect Okta, Microsoft Entra ID, Google Workspace, Keycloak, or Auth0 via `--oidc-issuer`, `--oidc-client-id`, `--oidc-client-secret`, with automatic IdP group-to-role mapping.
  - **Per-Cluster RBAC**: Restrict any `Operator` or `Viewer` account to specific clusters (`allowed_clusters`), enforced across both cluster listings and every API endpoint.
  - **Audit Logging**: Persistent JSONL security & operations audit trail (`audit.jsonl`) capturing logins, denied attempts, user changes, topic mutations, purges, offset resets, ACL/quota updates, and Connect actions, with a filterable Admin UI + JSON export.
  - Three RBAC roles: **Admin** (full control + users, connections & audit), **Operator** (read/write Kafka operations), and **Viewer** (strictly read-only).
  - Pass `--no-auth` (`KAFKALOOM_NO_AUTH=true`) for anonymous local-only access.
- **Multi-Provider Connections & Authentication**
  - First-class provider presets: Apache Kafka (KRaft & ZooKeeper), Confluent Cloud, Confluent Platform, AWS MSK, Redpanda, Aiven for Kafka, Azure Event Hubs, Upstash Kafka, Strimzi, Demo Sandbox, and Custom Kafka.
  - Native pure-Rust TLS / mTLS (custom CA, client cert & private key PEM, SNI override) via `rustls`.
  - Native SASL: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER` (OIDC client credentials or static token), and **`AWS_MSK_IAM`** (SigV4 signed `kafka-cluster:Connect` auth with zero Java dependencies).
  - Global and per-cluster **Read-Only mode** to protect production clusters.
- **Cluster, Brokers & Maintenance**
  - Real-time cluster health overview, ISR percentage, KRaft/ZK detection, negotiated API count, and broker partition distribution.
  - Dynamic Broker Configuration viewer & inline editor (`DescribeConfigs` / `IncrementalAlterConfigs`).
  - Log Directories & disk usage breakdown (`DescribeLogDirs`).
  - Partition Replica Reassignment (`ListPartitionReassignments` / `AlterPartitionReassignments`) and Preferred / Unclean Leader Election (`ElectLeaders`).
- **Topics & Message Explorer**
  - Create/delete topics, expand partition counts, edit/reset dynamic topic configs, and **clear/purge topic messages** (all partitions, specific partitions, before a specific offset, or older than a chosen timestamp via `DeleteRecords`, with topic-name confirmation).
  - Browse messages from Latest, Earliest, Specific Offset, or Timestamp with key/value/header search filters.
  - **Live Tail** streaming over WebSocket.
  - **Avro Binary Decoding & PII Data Masking**: Automatic Confluent Wire Format (`0x00` + Schema ID) Avro binary-to-JSON decoding via Schema Registry (`apache-avro`), plus per-cluster configurable **PII Data Masking** (`partial`, `redact`, or `hash` modes for JSON fields & regex patterns like emails, SSNs, credit cards, and Bearer tokens).
  - Produce single or batch records (1–500) with custom keys (Kafka Murmur2 hash partitioning), headers, gzip/snappy compression, and optional Confluent Schema ID wire framing.
  - Export filtered messages to **JSON** or **CSV**.
- **Consumer Groups & Offset Management**
  - Lag monitoring with visual lag bars, member-to-partition assignments (decoded from `ConsumerProtocolAssignment`), and coordinator details.
  - Reset/seek offsets to **Earliest**, **Latest**, **Specific Offset**, **Timestamp**, or **Shift By (+/-)**, plus group deletion.
- **Security: ACLs & Client Quotas**
  - Filterable ACL matrix with Create & Delete support across `TOPIC`, `GROUP`, `CLUSTER`, and `TRANSACTIONAL_ID`.
  - Client Quota management (`producer_byte_rate`, `consumer_byte_rate`, `request_percentage`, `controller_mutation_rate`).
- **Schema Registry (Confluent / Redpanda / Karapace)**
  - Browse subjects & versions, syntax-highlighted Avro / JSON Schema / Protobuf viewer, **Version Diff** comparison, Register new schemas, **Compatibility Tester**, and global/subject compatibility level controls.
- **Kafka Connect**
  - Multi-Connect cluster support, connector & task status cards, full error stack-trace viewer, Create/Edit Connector with installed plugin presets, Pause/Resume/Restart/Delete connectors, and individual Task Restart.
- **Built-in Demo Sandbox & Local Docker Stack**
  - Explore every feature immediately using the built-in **Demo Sandbox (KRaft)** cluster, or spin up a real local Apache Kafka 3.9 + Schema Registry + Kafka Connect stack via `docker compose up -d`.

## Quick Start

### 1. Build & Run Locally (Web UI or Desktop App Window)

```bash
# Run web UI on http://127.0.0.1:8080 and open in browser
cargo run --release -- --open

# Or launch in Desktop App Window mode (frameless Edge/Chrome window)
cargo run --release -- --desktop
```

On Windows, you can also run the desktop launcher script:

```powershell
.\launch-desktop.ps1
```

### 2. Spin Up the Local Kafka Test Stack (Optional)

```bash
docker compose up -d
```

Then select **Local Docker Kafka** (`127.0.0.1:9092`, Schema Registry `:8081`, Kafka Connect `:8083`) in the Kafkaloom sidebar!

### 3. Run as a Docker Container

```bash
docker build -t kafkaloom .
docker run -p 8080:8080 -v kafkaloom-data:/data kafkaloom
```

## CLI Options & Environment Variables

| Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `--host` | `KAFKALOOM_HOST` | `127.0.0.1` | Bind address (`0.0.0.0` for containers/LAN) |
| `-p, --port` | `KAFKALOOM_PORT` | `8080` | HTTP/WebSocket port (`0` for ephemeral) |
| `-c, --config` | `KAFKALOOM_CONFIG` | OS config dir | Path to `clusters.json` profile store |
| `--users` | `KAFKALOOM_USERS` | OS config dir | Path to `users.json` user & RBAC store |
| `--no-auth` | `KAFKALOOM_NO_AUTH` | `false` | Disable user login (anonymous local mode) |
| `--admin-user` | `KAFKALOOM_ADMIN_USER` | — | Headless bootstrap initial admin username |
| `--admin-password` | `KAFKALOOM_ADMIN_PASSWORD` | — | Headless bootstrap initial admin password (min 8 chars) |
| `--open` | `KAFKALOOM_OPEN` | `false` | Open Kafkaloom in default browser on launch |
| `--desktop` | `KAFKALOOM_DESKTOP` | `false` | Launch frameless desktop app window |
| `--read-only` | `KAFKALOOM_READ_ONLY` | `false` | Block all mutating operations globally |
| `--no-demo` | `KAFKALOOM_NO_DEMO` | `false` | Omit Demo Sandbox on first config creation |

## License & Copyright

Copyright (c) 2026 Sudesh.

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for full details.
