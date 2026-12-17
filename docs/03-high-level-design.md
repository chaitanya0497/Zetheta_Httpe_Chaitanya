# High-Level Design (HLD): HTTPE Transaction Processing Engine

## 1. Architectural Overview & System Goals

PayScale's High-Level Design (HLD) restructures the payment platform from a tightly coupled monolith into a horizontally scalable, event-driven microservices architecture across **AWS `ap-south-1` (Mumbai)** with warm disaster recovery in **`ap-south-2` (Hyderabad)**. All **13 required components** are organized into explicit network zones—Edge Ingress, Core Synchronous Transaction Path, Asynchronous Event & Post-Commit Tier, Data Tier, and Observability—to satisfy PayScale's targets:

* **Throughput:** 12,000+ sustained TPS, with burst capacity for 24,000 TPS.
* **Latency:** Sub-100ms end-to-end p99 latency under full load.
* **Availability:** 99.99% SLA with synchronous multi-AZ replication (`RPO = 0`) and automated failover.
* **Compliance & Budget:** Strict RBI India data localization and total infrastructure spend capped under $45,000/month.

---

## 2. Component Specifications (All 13 Components)

### 1. API Gateway Layer
* **Responsibility:** Acts as the unified L7 entry point for client, merchant, and partner traffic—handling TLS termination, JWT/OAuth2 and API key authentication, request schema validation, distributed token-bucket rate limiting, and early idempotency key gating (`Idempotency-Key`) before traffic reaches internal services.
* **Interfaces:**
  * *Inbound:* HTTPS/TLS 1.3 REST/gRPC endpoints (`POST /v1/payments`, `GET /v1/payments/{id}`, `POST /v1/refunds`) from Load Balancers.
  * *Outbound:* Internal gRPC/HTTP calls to **Transaction Orchestrator**, **Redis Cluster** (idempotency & rate limit checks), and **Observability Stack** (metrics/traces/logs).
* **Technology Choice & Justification:** **Kong OSS / Envoy Proxy** deployed in stateless pods/instances. Both are free, open-source, high-throughput L7 proxies with low overhead, rich rate-limiting/auth plugins, and first-class Prometheus and OpenTelemetry integration without commercial gateway per-call fees.
* **Scaling Strategy:** Horizontally auto-scaled across 3 AZs in `ap-south-1` based on CPU utilization (target ~60%) and active connection count, scaling seamlessly from 1,200 TPS baseline to 24,000 TPS flash bursts.
* **Failure Handling Behavior:** When Redis is temporarily unreachable for rate-limit or idempotency lookups, the gateway enforces local in-memory fallback rate limits and rejects ambiguous retries with `503 Service Unavailable` (`Retry-After`) rather than allowing unverified duplicate writes. Unhealthy nodes are immediately removed from target groups by the Load Balancer.

### 2. Load Balancer
* **Responsibility:** Distributes incoming network traffic across multi-AZ edge and gateway nodes, performs active health checks, mitigates volumetric L3/L4/L7 spikes alongside WAF/DDoS protection, and isolates Availability Zone impairments.
* **Interfaces:**
  * *Inbound:* Public HTTPS/TLS 1.3 traffic from mobile/web clients and merchant webhooks.
  * *Outbound:* Health-checked L4/L7 traffic to **API Gateway Layer** instances across `AZ-1a`, `AZ-1b`, and `AZ-1c`.
* **Technology Choice & Justification:** **AWS ALB/NLB** (or self-hosted **HAProxy / Traefik**). ALB/NLB provides native multi-AZ cross-zone distribution and AWS WAF integration, while HAProxy/Traefik offers zero-licensing-cost L4/L7 control when optimizing EC2 footprint.
* **Scaling Strategy:** Automatically scales with traffic volume across all three Mumbai Availability Zones with pre-warmed capacity ahead of known merchant flash sales.
* **Failure Handling Behavior:** Automatically stops routing traffic to any Availability Zone or backend target failing consecutive health checks, draining in-flight connections gracefully during rolling deployments.

### 3. Transaction Orchestrator
* **Responsibility:** Coordinates multi-step distributed payment workflows (Sagas) across fraud checks, account balance validation/reservation, ledger posting, and compensating rollbacks if any step fails or times out, while maintaining deterministic transaction state transitions.
* **Interfaces:**
  * *Inbound:* gRPC/REST requests from **API Gateway Layer** and workflow completion/timeout signals.
  * *Outbound:* Synchronous RPC calls to **Fraud Detection Service** and **Payment Processing Service**; durable workflow state persistence in **Database Layer** / **Cache Layer**; domain events via **Message Queue / Event Bus**.
* **Technology Choice & Justification:** **Temporal.io** (self-hosted open-source server) or a deterministic **custom state machine**. Temporal provides durable workflow execution, automatic retries with backoff, and explicit Saga compensation semantics without writing brittle ad-hoc retry state tables.
* **Scaling Strategy:** Stateless workflow worker pools scale horizontally across AZs alongside partitioned workflow task queues and database storage to sustain 12,000–24,000 TPS state transitions.
* **Failure Handling Behavior:** If a downstream call times out or returns a transient error, the orchestrator retries with jittered exponential backoff; if a non-recoverable failure occurs after balance reservation, it executes compensating reversal steps (`refund` / `release_hold`) and marks the transaction `FAILED` or `COMPENSATED`.

### 4. Payment Processing Service
* **Responsibility:** Validates payment business rules, executes double-entry ledger postings (debiting source and crediting destination/settlement accounts), enforces transaction limits, and writes state changes plus Transactional Outbox events atomically.
* **Interfaces:**
  * *Inbound:* Internal gRPC calls from **Transaction Orchestrator** and settlement/refund commands.
  * *Outbound:* Balance/account operations to **Account Service**, ACID ledger + outbox writes to **Database Layer**, and event publication to **Message Queue / Event Bus**.
* **Technology Choice & Justification:** **Custom microservice in Java, Kotlin, or Go**. These strongly typed, high-concurrency languages deliver predictable low latency, mature gRPC/Kafka clients, and strict decimal/integer arithmetic (`int64` minor currency units) with zero software license cost.
* **Scaling Strategy:** Stateless horizontal scaling across multiple AZs behind internal load balancers/service mesh, sized for 24,000 TPS peak concurrency with bounded thread/goroutine pools and connection pools.
* **Failure Handling Behavior:** Uses idempotent transaction IDs (`UUIDv7`) and database transactions so retries never double-post ledger entries; if a database deadlock or OCC version conflict occurs, it retries within the step latency budget or triggers Saga compensation.

### 5. Account Service
* **Responsibility:** Manages customer and merchant accounts, current balances, account status (active, frozen,kyc-verified), and concurrency-safe balance mutations using Optimistic Concurrency Control (`version` column).
* **Interfaces:**
  * *Inbound:* Internal gRPC calls from **Payment Processing Service** (debit/credit/hold/release and balance reads).
  * *Outbound:* Sharded queries/updates to its dedicated partition/shard in **Database Layer** and read-through/write-through balance cache updates in **Cache Layer**.
* **Technology Choice & Justification:** **Custom microservice with a dedicated DB partition** (co-located by `account_id` in **PostgreSQL + Citus**). Dedicated partitioning and OCC (`UPDATE accounts SET balance = ..., version = version + 1 WHERE account_id = ... AND version = ...`) eliminate hot-row pessimistic lock stalls (`BN-001`) while keeping balance updates ACID-compliant.
* **Scaling Strategy:** Scales horizontally at both the stateless service tier and the sharded database tier by increasing `account_id` hash shards and re-balancing without downtime.
* **Failure Handling Behavior:** Rejects debits when funds are insufficient or the account is inactive, retries OCC version conflicts automatically up to a bounded retry limit, and isolates shard issues so one busy shard does not stall unrelated accounts.

### 6. Notification Service
* **Responsibility:** Delivers real-time payment receipts, failure alerts, and merchant webhook callbacks asynchronously after core ledger commit, decoupling external push/SMS/webhook latency from payment execution.
* **Interfaces:**
  * *Inbound:* Consumes `payment.completed`, `payment.failed`, and `refund.completed` events from **Message Queue / Event Bus**.
  * *Outbound:* Dispatches push notifications via **Firebase Cloud Messaging (FCM)**, SMS/alerts via **AWS SNS** (or Indian DLT-compliant SMS gateway), and signed webhooks to merchant endpoints.
* **Technology Choice & Justification:** **Custom service + Firebase / AWS SNS**. Firebase provides free push delivery on its Spark/FCM tier for mobile clients, while AWS SNS integrates cleanly for notifications within `ap-south-1` without blocking the payment path.
* **Scaling Strategy:** Consumer instances scale horizontally with Kafka partition count and queue backlog depth, isolating slow merchant webhook endpoints into separate worker pools.
* **Failure Handling Behavior:** Retries transient push/SMS/webhook failures with exponential backoff and jitter; routes persistently undeliverable messages to a Dead Letter Queue (`notifications.dlq`) after max attempts without affecting payment processing.

### 7. Fraud Detection Service
* **Responsibility:** Evaluates real-time risk signals (velocity, device/IP anomalies, amount spikes, historical patterns) before or during payment authorization and returns a risk score or decision (`ALLOW`, `CHALLENGE`, `BLOCK`) within strict latency bounds (`less than 10ms` budget).
* **Interfaces:**
  * *Inbound:* Low-latency gRPC risk-scoring requests from **Transaction Orchestrator** and streaming feature updates from **Message Queue / Event Bus**.
  * *Outbound:* Feature lookups from **Cache Layer** (Redis feature store) and model inference via local **ONNX** runtime.
* **Technology Choice & Justification:** **Custom service + Redis feature store + ONNX**. Evaluating pre-trained ML models locally via ONNX Runtime avoids external network hops to Python model servers, while Redis supplies sub-millisecond real-time velocity features.
* **Scaling Strategy:** Stateless inference pods scale horizontally across AZs alongside the Redis feature store; model artifacts are versioned and hot-reloaded without dropping traffic.
* **Failure Handling Behavior:** Protected by a **Circuit Breaker** and strict timeout (`less than 10ms`). If inference times out or the circuit opens, it falls back to lightweight deterministic velocity rules or a fail-open/step-up policy configured per risk tier rather than causing system-wide outages.

### 8. Reconciliation Service
* **Responsibility:** Continuously and periodically matches internal ledger entries against external bank/settlement statements and Kafka event streams to detect missing postings, balance mismatches, or settlement discrepancies.
* **Interfaces:**
  * *Inbound:* Consumes `ledger.posted` and `payment.*` events from **Message Queue / Event Bus** and ingests bank/settlement batch files.
  * *Outbound:* Writes reconciled records and discrepancy reports to an **Analytics Database** and emits alert/remediation events.
* **Technology Choice & Justification:** **Custom service + analytics database**. Separating heavy analytical joins and daily/hourly settlement matching onto an analytics database prevents long-running reporting scans from degrading OLTP ledger performance.
* **Scaling Strategy:** Runs partitioned stream consumers for near-real-time matching plus scheduled batch workers (using chunked/partitioned queries) that scale independently of live payment traffic.
* **Failure Handling Behavior:** Uses idempotent reconciliation keys and checkpointed offsets so jobs can resume safely after failures; flags any amount or state mismatch as a `DISCREPANCY` ticket for investigation rather than mutating historical ledger rows blindly.

### 9. Audit & Compliance Service
* **Responsibility:** Records an immutable, tamper-evident trail of payment lifecycle events, administrative/config changes, and regulatory evidence to satisfy **RBI** data localization/audit rules and **PCI-DSS** logging requirements.
* **Interfaces:**
  * *Inbound:* Consumes all domain and security events from **Message Queue / Event Bus**.
  * *Outbound:* Appends immutable records to **Append-Only Storage** (e.g., WORM / S3 Object Lock in `ap-south-1`).
* **Technology Choice & Justification:** **Custom service + append-only storage**. An append-only compliance store with cryptographic hashing/WORM retention protects audit history against accidental or malicious modification while keeping compliance storage isolated from transactional tables.
* **Scaling Strategy:** Horizontally scaled Kafka consumers batch-write compressed, time-partitioned immutable log segments to append-only object/block storage in `ap-south-1`.
* **Failure Handling Behavior:** Buffers events in Kafka with long retention until append-only storage writes succeed; alerts compliance engineers immediately if write verification or retention lock fails, without blocking live payments.

### 10. Message Queue / Event Bus
* **Responsibility:** Provides durable, ordered, asynchronous event streaming between the core transaction engine and downstream consumers (Fraud features, Notifications, Reconciliation, Audit) with event replay and dead-letter isolation.
* **Interfaces:**
  * *Inbound:* Event producers from **Payment Processing Service**, **Transaction Orchestrator**, and CDC/outbox publishers.
  * *Outbound:* Partitioned stream consumers in **Notification Service**, **Fraud Detection Service**, **Reconciliation Service**, and **Audit & Compliance Service**.
* **Technology Choice & Justification:** **Apache Kafka** (recommended; self-hosted KRaft mode in `ap-south-1`). Kafka handles high sustained and burst throughput via sequential disk I/O, preserves per-key ordering (`account_id` / `transaction_id`), supports multi-consumer replay, and avoids commercial broker licensing or per-request SQS fan-out costs.
* **Scaling Strategy:** Scaled via topic partition counts (e.g., 48+ partitions) for consumer parallelism and adding broker nodes with partition reassignment across 3 AZs as throughput grows.
* **Failure Handling Behavior:** Configured with replication factor 3, `min.insync.replicas=2`, and `acks=all` so leader crashes fail over automatically to in-sync replicas (`RPO = 0` for acknowledged writes); unprocessable messages move to dedicated `*.dlq` topics so one bad payload never blocks a partition.

### 11. Database Layer
* **Responsibility:** Serves as the authoritative system of record for accounts, transactions, double-entry ledger records, and transactional outbox entries with strong ACID consistency, `RPO = 0` within the primary region, and partitioned historical growth management.
* **Interfaces:**
  * *Inbound:* Transactional queries and writes from **Payment Processing Service**, **Account Service**, and **Transaction Orchestrator** (via connection pooling).
  * *Outbound:* Synchronous standby replication within `ap-south-1` and asynchronous replication to warm DR in `ap-south-2`.
* **Technology Choice & Justification:** **PostgreSQL + Citus**, **CockroachDB**, or **TiDB** (with **PostgreSQL + Citus** favored for co-located `account_id` sharding, low-latency local writes, native PostgreSQL tooling/partitioning, and open-source cost efficiency).
* **Scaling Strategy:** Horizontally sharded across worker nodes with co-located tables (`accounts`, `transactions`, `ledger_entries`) and monthly range partitioning on time-ordered records (`UUIDv7`), enabling zero-downtime shard rebalancing as volume scales.
* **Failure Handling Behavior:** Synchronous multi-AZ standbys provide automatic failover with zero data loss (`RPO = 0`) on node or AZ failure; connection poolers and bounded timeouts prevent connection exhaustion during spikes.

### 12. Cache Layer
* **Responsibility:** Delivers sub-millisecond reads and atomic operations for idempotency deduplication (`24h` TTL), API rate limiting, hot account balance/metadata caching, and real-time fraud feature storage.
* **Interfaces:**
  * *Inbound:* Atomic `SET NX`/TTL and get/set commands from **API Gateway Layer**, **Account Service**, and **Fraud Detection Service**.
  * *Outbound:* Replicates across primary/replica nodes within `ap-south-1` AZs.
* **Technology Choice & Justification:** **Redis Cluster or AWS ElastiCache**. Redis provides sub-millisecond latency, atomic operations/Lua scripts for idempotency and rate limits, and horizontal slot sharding across nodes; self-hosted Redis/Valkey keeps software licensing free inside the $45,000/month budget.
* **Scaling Strategy:** Sharded across hash slots with primary-replica pairs distributed across 3 AZs; memory and shard count scale out as key volume and concurrent read/write rates increase.
* **Failure Handling Behavior:** Automatic replica promotion handles primary node failures within seconds; cache misses fall back cleanly to the authoritative **Database Layer** (with jittered TTLs and stampede protection) so evictions or cold starts never corrupt financial state.

### 13. Observability Stack
* **Responsibility:** Collects, stores, and visualizes metrics, distributed traces, and structured logs across all components to track the 100ms p99 latency budget, 99.99% availability SLO, Kafka lag, and security/operational alerts.
* **Interfaces:**
  * *Inbound:* Prometheus metric scrapes, OpenTelemetry/Jaeger trace spans, and structured log streams from all 12 preceding components.
  * *Outbound:* Alert notifications to on-call responders and dashboards for engineering and architecture review teams.
* **Technology Choice & Justification:** **Prometheus + Grafana, Jaeger, ELK / Loki**. All are open-source/free-tier-friendly tools with deep ecosystem support across gateways, databases, Kafka, and microservices, giving unified visibility into metrics, distributed trace bottlenecks, and logs.
* **Scaling Strategy:** Uses remote-write/sharded Prometheus or TSDB retention tiers, tail/head sampling or bounded trace retention in Jaeger, and indexed/log-stream retention policies in Loki/ELK to control storage costs at 12,000–24,000 TPS.
* **Failure Handling Behavior:** Telemetry collection is asynchronous and non-blocking so observability slowdowns or storage outages never drop or stall payment traffic; alert rules fire on SLO burn rate, p99 latency spikes, consumer lag growth, and replication health.

---

## 3. Cross-Cutting Deployment & Compliance Summary

* **RBI Data Localization:** All compute, databases, caches, Kafka brokers, append-only audit stores, and observability data reside strictly within India (`ap-south-1` Mumbai active, `ap-south-2` Hyderabad warm DR).
* **End-to-End Reliability:** Idempotency at the gateway/service layer, OCC + double-entry ACID commits in the database, Saga compensations in the orchestrator, and Kafka DLQs/replays work together to prevent duplicate charges and lost transactions under 12,000–24,000 TPS load.
