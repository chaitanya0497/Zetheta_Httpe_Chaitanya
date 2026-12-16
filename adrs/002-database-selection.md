# ADR-002: Use PostgreSQL + Citus over CockroachDB and TiDB for Distributed Financial Ledger

## Status
Accepted

## Context
PayScale's core double-entry ledger must process 12,000+ sustained TPS and 24,000 TPS burst writes while maintaining sub-100ms end-to-end p99 latency, strict ACID durability (`RPO = 0`), and 99.99% availability. In our current monolithic PostgreSQL deployment (bottlenecks `BN-001` and `BN-004`), hot merchant accounts suffer severe row-level pessimistic lock contention (`SELECT FOR UPDATE`), pushing p99 database commit times past 850ms at 3,000 TPS, while unpartitioned `ledger_entries` tables degrade B-tree index cache hit ratios.

The replacement database layer must scale writes horizontally across shards, keep single-shard database commit latency under 10ms p99, support native time-based table partitioning for billions of historical records, comply with RBI India data localization rules, and fit within our $45,000/month total infrastructure budget without costly per-core commercial database licenses.

## Decision
We will deploy a self-hosted **PostgreSQL 16 + Citus 12** horizontally sharded cluster on AWS EC2 in `ap-south-1` (Mumbai), paired with **PgBouncer** transaction-mode connection pooling and **Patroni** for automated high availability.

**Cluster Topology & Configuration:**
* **Coordinator Tier:** 2 memory-optimized nodes (`r6i.xlarge`, 4 vCPU, 32 GB RAM) in active-standby configuration running Patroni + etcd for metadata routing.
* **Worker Shard Tier:** **8 worker shards** (`r6i.2xlarge`, 8 vCPU, 64 GB RAM, 2 TB GP3 EBS at 12,000 IOPS), each paired with a synchronous hot-standby replica (`synchronous_commit = remote_apply`) in a separate Availability Zone (`RPO = 0`, automated failover under 8 seconds).
* **Sharding & Co-Location:** 64 logical shards hash-distributed by `account_id` across the 8 worker nodes. `accounts`, `transactions`, and `ledger_entries` are co-located on `account_id` so intra-shard transfers execute as single-node local ACID transactions, while cross-shard transfers use Citus distributed 2PC with Optimistic Concurrency Control (`version` column).
* **Partitioning:** Monthly declarative range partitioning on `transactions` and `ledger_entries` via `pg_partman` using time-sortable `UUIDv7` keys.

## Alternatives Considered
We evaluated CockroachDB and TiDB against PostgreSQL + Citus across write latency, licensing cost, operational overhead, and PostgreSQL compatibility:

| Evaluation Factor | PostgreSQL + Citus (Selected) | CockroachDB | TiDB (Community Edition) |
| :--- | :--- | :--- | :--- |
| **Write Latency (p99)** | **3–6ms** for co-located single-shard writes; 8–12ms for cross-shard 2PC. | **10–18ms** due to Multi-Raft consensus round-trips on every 64 MB range write. | **7–15ms** across stateless TiDB SQL nodes + Raft-replicated TiKV storage. |
| **Hot-Account Contention** | Fast local OCC (`UPDATE ... WHERE version = $v`) with zero consensus retry storms. | Default `SERIALIZABLE` isolation triggers frequent `40001` retry aborts under contention. | Snapshot Isolation requires explicit `SELECT FOR UPDATE` to prevent write-skew. |
| **Software Licensing** | **100% Free & Open-Source** (PostgreSQL / Apache 2.0). | BSL license; enterprise resilience and multi-region tools require paid licenses. | Free Apache 2.0 Community core, but enterprise security/backup tools are commercial. |
| **Architecture Footprint** | 2 Coordinator + 16 Worker/Standby nodes (~$8,900/mo EC2 + EBS). | 12+ large symmetric nodes needed to offset Raft CPU/network overhead (~$12,400/mo). | Requires 3 separate node pools (TiDB, TiKV, PD) + TiCDC (~$11,200/mo). |

**Reasons for Rejection:**
* **CockroachDB:** Mandatory Multi-Raft consensus on every write adds 10–18ms baseline latency, strict serializable contention retries (`40001`) degrade hot-merchant throughput, and BSL commercial licensing threatens our $45,000/month budget ceiling.
* **TiDB:** Operating three separate distributed layers (TiDB, TiKV, Placement Driver) increases cluster complexity, and migrating from PostgreSQL to MySQL wire syntax/semantics introduces unnecessary application rewrite risk.

## Consequences
**Positive Outcomes:**
* Co-located shard routing keeps ~12.5% of P2P transfers strictly single-node (~4ms commit) and scales total write capacity linearly beyond 24,000 TPS.
* Preserves full PostgreSQL compatibility (`pg_partman`, `pg_stat_statements`, triggers, foreign keys within co-located shards) with zero software license fees.
* Zero-downtime shard rebalancing allows adding worker nodes seamlessly as transaction volume grows.

**Trade-offs & Risks:**
* **Cross-Shard Overhead:** ~87.5% of P2P transfers span two distinct shards and incur distributed two-phase commit (2PC) coordination overhead (~9ms p99), requiring strict network low-latency placement within `ap-south-1`.
* **Shard Key Rigidity:** Queries not filtering by `account_id` (such as global merchant reporting) require scatter-gather queries across all 8 workers and must therefore be offloaded to Kafka analytics consumers rather than run against OLTP nodes.
* **Accepted Technical Debt:** Extremely high-volume mega-merchants may create hot shards over time, requiring future shard-splitting or sub-account bucketing (`merchant_id + bucket_0..15`).

## Compliance
All PostgreSQL + Citus primary and synchronous standby nodes, WAL archives, and encrypted snapshots reside exclusively within AWS `ap-south-1` (Mumbai) with cross-region DR replicas in `ap-south-2` (Hyderabad), ensuring strict **RBI Data Localization** compliance. All connections enforce **TLS 1.3**, data at rest uses **AES-256 AWS KMS** encryption, sensitive PII columns are tokenized, and immutable audit triggers log all ledger mutations in compliance with **PCI-DSS v4.0**.
