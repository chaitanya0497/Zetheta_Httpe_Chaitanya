# ADR-001: Use Apache Kafka over RabbitMQ and Amazon SQS for Asynchronous Event Backbone

## Status
Accepted

## Context
PayScale is scaling its transaction processing engine 10x from 1,200 transactions per second (TPS) to 12,000+ sustained TPS, with flash-sale bursts reaching 24,000 TPS. In our legacy architecture (bottleneck `BN-002`), synchronous HTTP calls chained across Fraud Detection, Notifications, Audit Logging, and Settlement exhausted thread pools and pushed p99 tail latency past 850ms during traffic surges. To hit our end-to-end sub-100ms p99 latency SLA, non-blocking downstream workflows must be decoupled via an asynchronous event bus capable of handling 24,000+ events/sec at sub-10ms publish latency.

Additionally, financial ledger integrity demands strict per-account event ordering, zero lost messages (`RPO = 0`), and independent multi-consumer stream processing so Fraud, Audit, and Reconciliation pipelines can consume—and replay—the exact same payment event stream without interfering with one another. All messaging infrastructure must run inside Indian cloud regions (`ap-south-1` Mumbai and `ap-south-2` Hyderabad) under Reserve Bank of India (RBI) data localization mandates, while keeping total platform infrastructure costs under $45,000/month.

## Decision
We will deploy a self-hosted **Apache Kafka (KRaft mode, ZooKeeper-free)** cluster on AWS EC2 within `ap-south-1` (Mumbai) across three Availability Zones, paired with the **Transactional Outbox Pattern** and Debezium Change Data Capture (CDC).

**Cluster Topology & Configuration:**
* **Brokers:** 6 storage-optimized EC2 nodes (`i3en.large` / `r6i.large` with 1 TB GP3 NVMe-backed EBS volumes per node, 3,000 IOPS) distributed evenly across 3 AZs (2 brokers per AZ).
* **Durability & Replication:** `replication.factor=3`, `min.insync.replicas=2`, `acks=all`, and idempotent producers (`enable.idempotence=true`) to guarantee zero data loss on single-AZ failure.
* **Partitioning:** Core topics (`payment.initiated`, `payment.completed`, `payment.failed`, `ledger.posted`) configured with **48 partitions** keyed by `account_id` (murmur2 hash), preserving strict per-account causal ordering while enabling 48 parallel consumer threads per consumer group.
* **Retention & DLQ:** 7-day immutable log retention on fast NVMe storage (tiered archival to S3 `ap-south-1` for 90 days) plus dedicated `*.dlq` topics for poison-pill isolation.

## Alternatives Considered
We evaluated RabbitMQ (Quorum Queues) and Amazon SQS (Standard & FIFO) against Kafka across throughput, ordering, replayability, and cost:

| Evaluation Factor | Apache Kafka (Selected) | RabbitMQ (Quorum Queues) | Amazon SQS (Standard & FIFO) |
| :--- | :--- | :--- | :--- |
| **Peak Throughput** | 100,000+ msg/sec per broker via sequential disk I/O and zero-copy page cache. | ~50,000 msg/sec per node; degrades sharply when persistent disk backlogs build up. | Standard scales high; **FIFO hard-capped at 3,000 TPS** (even with batching). |
| **Event Replay & Fan-Out** | Native immutable log; 4+ independent consumer groups read at separate offsets. | Destructive ACK model; messages deleted upon consumption, preventing replay. | Destructive delete upon receipt; requires SNS fan-out + duplicate queues per consumer. |
| **Ordering Guarantee** | Strict per-partition ordering keyed by `account_id` across 48 parallel partitions. | Per-queue FIFO breaks under competing consumers; requires single-active-consumer bottleneck. | Standard is unordered; FIFO orders by `MessageGroupId` but fails 12K–24K TPS target. |
| **Monthly Cost @ 12K TPS** | ~$2,100/mo fixed EC2 + EBS footprint regardless of consumer fan-out. | ~$2,600/mo (higher RAM/CPU footprint required for Raft Quorum durability). | ~$5,800+/mo in API request fees across 4 fan-out consumer pipelines + vendor lock-in. |

**Reasons for Rejection:**
* **RabbitMQ:** Push-based delivery and destructive acknowledgments prevent downstream Audit and Reconciliation services from replaying historical events after recovery, and persistent backlog spikes cause severe memory pressure and latency degradation.
* **Amazon SQS:** SQS FIFO's 3,000 TPS ceiling cannot absorb our 12,000–24,000 TPS workload, while SQS Standard sacrifices ordering and incurs steep per-request API charges when fanning out to multiple consumers.

## Consequences
**Positive Outcomes:**
* Decouples Fraud, Notification, Audit, and Reconciliation from the synchronous payment path, shaving ~45ms off p99 transaction latency.
* Immutable 7-day commit log enables instant disaster recovery replay and zero-downtime onboarding of new analytics consumers.
* Eliminates proprietary AWS messaging lock-in and saves ~$3,700/month compared to SNS+SQS fan-out.

**Trade-offs & Risks:**
* **Operational Complexity:** Self-hosting Kafka requires active monitoring of consumer lag, under-replicated partitions, disk utilization, and JVM garbage collection pauses via Prometheus and Grafana.
* **Eventual Consistency:** Downstream consumers receive events asynchronously (typically within 5–15ms), requiring idempotent consumer handlers and explicit Saga compensation logic for downstream failures.
* **Accepted Technical Debt:** Custom retry topics with exponential backoff delays must be maintained in application code because Kafka lacks native per-message delayed redelivery timers.

## Compliance
All Kafka brokers, EBS volumes, and tiered S3 log archives are strictly provisioned inside AWS `ap-south-1` (Mumbai) with warm disaster recovery in `ap-south-2` (Hyderabad), satisfying **RBI Data Localization (2018)** mandates that all payment system data remain exclusively within India. Inter-broker and client traffic is encrypted in transit using **TLS 1.3** with mTLS authentication, while storage volumes use **AES-256 KMS** encryption and tamper-evident append-only audit topics to meet **PCI-DSS v4.0** requirements.
