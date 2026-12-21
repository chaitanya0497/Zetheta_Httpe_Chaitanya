# ADR-004: Hybrid Synchronous-Asynchronous Communication with Saga Orchestration and Transactional Outbox

## Status
Accepted

## Context
PayScale's transaction processing engine (Project Code: `463549A`) must sustain 12,000+ transactions per second (TPS) and absorb 24,000 TPS flash-sale bursts while keeping end-to-end p99 latency under 100ms, achieving 99.99% availability, and staying inside a $45,000/month infrastructure budget. Our legacy monolith chained synchronous HTTP calls across fraud checks, ledger commits, notifications, audit trails, and merchant settlement, creating thread-pool exhaustion and tail-latency spikes exceeding 850ms under load.

Conversely, moving every payment step to pure asynchronous messaging would degrade client checkout UX, complicate immediate idempotent status responses, and weaken balance-mutation predictability under Optimistic Concurrency Control (OCC). The architecture therefore needs a disciplined communication boundary: synchronous RPC only where immediate correctness and client feedback are mandatory, paired with asynchronous event streaming for fan-out, replay, and eventual consistency. All communication tiers must satisfy Reserve Bank of India (RBI) data localization in `ap-south-1` (Mumbai) with warm disaster recovery in `ap-south-2` (Hyderabad).

## Decision
We will adopt a **hybrid synchronous-asynchronous communication model** combining **synchronous TLS/gRPC calls** on the critical payment-commit path with **asynchronous Apache Kafka streaming** backed by the **Transactional Outbox + Debezium CDC** pattern and **Temporal Saga orchestration** for compensating reversals.

**Topology & Configuration:**
* **Synchronous Critical Path:** Client -> Load Balancer -> API Gateway (`Kong`/`Envoy`, 3,000ms outer timeout) -> `Redis Cluster` idempotency/rate-limit check (10ms timeout) -> `Transaction Orchestrator` (250ms timeout) -> `Fraud Detection` (10ms budget, circuit-breaker fail-safe) -> `Payment` & `Account Services` (30ms gRPC, bounded OCC retries) -> `PostgreSQL + Citus` via `PgBouncer` (20ms commit target).
* **Atomic Outbox & CDC:** `transactions`, `ledger_entries`, and `transaction_events` outbox rows commit in a single local or Citus 2PC transaction; Debezium relays rows to 48-partition Kafka topics (`acks=all`, `min.insync.replicas=2`, `enable.idempotence=true`).
* **Asynchronous Downstream Tier:** `Notification`, `Reconciliation`, and `Audit & Compliance` services consume Kafka independently with delayed retry topics and `*.dlq` isolation; post-debit failures trigger deterministic Saga compensation entries.

## Alternatives Considered
We evaluated three communication patterns across tail latency, failure recovery, operational effort, and monthly cost:

| Evaluation Factor | Hybrid Sync + Async Outbox/Saga (Selected) | Pure Synchronous RPC / Orchestration | Pure Event-Driven Choreography |
| :--- | :--- | :--- | :--- |
| **p99 Latency @ 12K TPS** | **~45–85ms** (downstream fan-out off critical path). | **180–850ms+** (blocked by webhooks, SMS, audit I/O). | **60–140ms** (extra broker hops before client ACK). |
| **Atomicity & Replay** | Atomic DB + Outbox commit; full Kafka offset replay. | Hard to replay side effects; tight coupling. | High replayability, but split-brain risk without outbox. |
| **Failure & Rollback Clarity** | Explicit Saga compensations + isolated `*.dlq` topics. | Cascading timeouts and thread-pool exhaustion. | Distributed cycle debugging and implicit state drift. |
| **Est. Infra Overhead** | Baseline Kafka + Redis footprint within $45K cap. | Higher compute/pool sizing for blocked workers. | Extra broker partitions & consumer lag monitoring. |

**Reasons for Rejection:**
* **Pure Synchronous RPC:** Couples volatile external channels (FCM, SMS, merchant webhooks) to checkout latency and propagates partial outages into core ledger workers.
* **Pure Choreography:** Scatters Saga state across autonomous consumers, making deterministic reversals, SLA tracking, and auditability harder to verify under 24,000 TPS bursts.

## Consequences
**Positive Outcomes:**
* Preserves sub-100ms p99 payment responses while isolating notification, reconciliation, and compliance spikes behind 48-partition Kafka buffers.
* Eliminates dual-write drift between PostgreSQL + Citus commits and Kafka publication via transactional outbox CDC.
* Standardizes idempotent retries (`Idempotency-Key`, OCC `version`) and compensating refunds across transient and downstream faults.

**Trade-offs & Risks:**
* **Dual Mental Model:** Engineers must reason about strict ACID consistency on the ledger path alongside eventual consistency and out-of-order consumer lag downstream.
* **Operational Surface:** Requires monitoring PgBouncer pools, circuit breakers, outbox relay lag, retry topics, and DLQ backlogs together.
* **Accepted Technical Debt:** Delayed retry topics (`notifications.retry.1m` / `5m`) add custom header/scheduler logic compared to native broker timers.

## Compliance
All synchronous gRPC/TLS 1.3 channels, Redis caches, PostgreSQL + Citus shards, Kafka brokers, and WORM compliance archives remain strictly within AWS `ap-south-1` (Mumbai) with warm DR in `ap-south-2` (Hyderabad), satisfying **RBI Data Localization** mandates. Outbox event payloads and immutable `ledger_entries` / `audit.compliance` streams support non-repudiation, correlation-ID tracing, and **PCI-DSS v4.0** auditability without exposing raw card or PII secrets on event buses.
