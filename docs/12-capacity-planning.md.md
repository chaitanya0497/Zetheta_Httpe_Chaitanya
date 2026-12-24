# Capacity Planning & Cost Modeling (`docs/12-capacity-planning.md`)

## 1. Service Sizing & Cost Tables Across 3 Scales

All primary workloads run in **AWS `ap-south-1` (Mumbai)** with warm DR in **`ap-south-2` (Hyderabad)** under RBI data localization and PCI-DSS v4.0 constraints.

### 1.1 Current Baseline — 1,200 TPS

| Service | Instances (1.2K TPS) | CPU/Instance | Memory | Monthly Cost (est.) |
| :--- | :---: | :---: | :---: | :---: |
| API Gateway (Kong Gateway + WAF) | 2 | 2 vCPU | 4 GB | $320 |
| Transaction Orchestrator (Temporal) | 2 | 4 vCPU | 8 GB | $640 |
| Payment Service (HTTPE Core) | 3 | 4 vCPU | 8 GB | $960 |
| Account Service (Ledger & Reads) | 2 | 4 vCPU | 8 GB | $600 |
| Fraud Detection | 2 | 4 vCPU | 16 GB | $900 |
| Notification Service | 1 | 2 vCPU | 4 GB | $150 |
| Kafka Cluster (KRaft + Debezium CDC) | 3 | 4 vCPU | 16 GB | $1,350 |
| PostgreSQL (Citus 64 shards, Patroni/etcd) | 4 | 8 vCPU | 64 GB | $4,800 |
| Redis Cluster (Idempotency & Cache) | 3 | 2 vCPU | 16 GB | $1,200 |
| Monitoring Stack | 2 | 4 vCPU | 8 GB | $600 |
| **TOTAL** | **24** | — | — | **$11,520/mo** |

### 1.2 Target Peak — 12,000 TPS

| Service | Instances (12K TPS) | CPU/Instance | Memory | Monthly Cost (est.) |
| :--- | :---: | :---: | :---: | :---: |
| API Gateway (Kong Gateway + WAF) | 4 | 4 vCPU | 8 GB | $1,200 |
| Transaction Orchestrator (Temporal) | 8 | 4 vCPU | 16 GB | $3,200 |
| Payment Service (HTTPE Core) | 12 | 8 vCPU | 16 GB | $6,000 |
| Account Service (Ledger & Reads) | 6 | 4 vCPU | 8 GB | $1,800 |
| Fraud Detection | 4 | 8 vCPU | 32 GB | $3,600 |
| Notification Service | 3 | 2 vCPU | 4 GB | $450 |
| Kafka Cluster (KRaft + Debezium CDC) | 3 | 8 vCPU | 32 GB | $3,600 |
| PostgreSQL (Citus 64 shards, Patroni/etcd) | 12 | 8 vCPU | 64 GB | $14,400 |
| Redis Cluster (Idempotency & Cache) | 6 | 4 vCPU | 32 GB | $4,800 |
| Monitoring Stack | 3 | 4 vCPU | 16 GB | $1,800 |
| **TOTAL** | **61** | — | — | **$40,850/mo** |

### 1.3 Burst / 2× Target — 24,000 TPS

| Service | Instances (24K TPS) | CPU/Instance | Memory | Monthly Cost (est.) |
| :--- | :---: | :---: | :---: | :---: |
| API Gateway (Kong Gateway + WAF) | 8 | 4 vCPU | 8 GB | $2,400 |
| Transaction Orchestrator (Temporal) | 16 | 4 vCPU | 16 GB | $6,400 |
| Payment Service (HTTPE Core) | 24 | 8 vCPU | 16 GB | $12,000 |
| Account Service (Ledger & Reads) | 12 | 4 vCPU | 8 GB | $3,600 |
| Fraud Detection | 8 | 8 vCPU | 32 GB | $7,200 |
| Notification Service | 4 | 2 vCPU | 4 GB | $600 |
| Kafka Cluster (KRaft + Debezium CDC) | 6 | 8 vCPU | 32 GB | $7,200 |
| PostgreSQL (Citus 64 shards, Patroni/etcd) | 16 | 8 vCPU | 64 GB | $19,200 |
| Redis Cluster (Idempotency & Cache) | 12 | 4 vCPU | 32 GB | $9,600 |
| Monitoring Stack | 4 | 4 vCPU | 16 GB | $2,400 |
| **TOTAL** | **108** | — | — | **$81,400/mo** |

---

## 2. Storage & Network Footprint by Scale

| Dimension | 1,200 TPS (Current) | 12,000 TPS (Target) | 24,000 TPS (2× Target) |
| :--- | :---: | :---: | :---: |
| **DB + WAL Storage (`gp3`)** | 2.5 TB | 18 TB | 36 TB |
| **Kafka Retention (7d)** | 0.4 TB | 3.8 TB | 7.6 TB |
| **S3 Immutable Audit / Backups** | 4 TB | 35 TB | 70 TB |
| **Sustained Network Throughput** | ~0.4 Gbps | ~4.0 Gbps | ~8.0 Gbps |
| **Monthly Data Transfer** | ~12 TB | ~120 TB | ~240 TB |
| **DR Replication (`ap-south-1` → `ap-south-2`)** | ~2.5 TB/mo | ~25 TB/mo | ~50 TB/mo |

---

## 3. Budget Validation ($45,000/month Ceiling)

| Tier | Throughput | Est. Monthly Cost (On-Demand) | Est. Monthly Cost (RI / Savings Plan) | Budget Status |
| :--- | :---: | :---: | :---: | :--- |
| **Current** | 1,200 TPS | $11,520/mo | $8,150/mo | **PASS** |
| **Target** | 12,000 TPS | $40,850/mo | $29,400/mo | **PASS** ($4,150/mo headroom on-demand) |
| **2× Target** | 24,000 TPS | $81,400/mo | $56,200/mo | **OVER CEILING** (burst/auto-scale only) |

---

## 4. Cost Optimization Opportunities

* **Reserved Instances & Savings Plans:** Commit PostgreSQL/Citus, Redis, and Kafka nodes under 1-year or 3-year RIs and cover stateless services with Compute Savings Plans (~25%–35% reduction).
* **Spot Instances:** Run load generators, replay workers, and non-blocking consumers on Spot instances with drain hooks; keep transaction commits and stateful DB nodes strictly on-demand/RI.
* **Right-Sizing & Graviton:** Validate post-`LT-004` soak headroom and shift eligible stateless/cache nodes to Graviton (`r6g`/`c6g`) where p99 latency stays under 100ms.
* **Burst-Only 24k Scaling & Tiered DR:** Keep `ap-south-2` warm standby sized for baseline/DR failover, scale to 24,000 TPS only for scheduled peaks, and lifecycle aged PCI-DSS/RBI audit logs to S3 Glacier.