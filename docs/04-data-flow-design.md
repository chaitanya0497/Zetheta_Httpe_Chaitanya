# Data Flow Design

This document provides the narrative specification for PayScale's three critical data flows modeled in `diagrams/`: **P2P Payment Transaction**, **Batch Merchant Settlement**, and **System Failover**. All flows operate strictly within **AWS `ap-south-1` (Mumbai)** with warm disaster recovery in **`ap-south-2` (Hyderabad)** to satisfy RBI data localization mandates.

---

## 1. Synchronous vs. Asynchronous Communication Matrix

To meet the **sub-100ms p99 latency SLA** at **12,000+ sustained TPS**, only operations required to safely commit or reject a payment run synchronously on the critical path.

| Flow | Source → Target | Mode | Protocol | Timeout | Retry Policy | Purpose |
| :--- | :--- | :---: | :---: | :---: | :--- | :--- |
| **P2P Payment** | Client → Load Balancer → API Gateway | **Sync** | HTTPS/TLS 1.3 | 3,000ms | Client retries with same `Idempotency-Key` | Edge ingestion, TLS, auth |
| **P2P Payment** | API Gateway → Redis Cluster | **Sync** | RESP (TLS) | 10ms | 1 immediate retry on transient socket drop | Idempotency gate & rate limit |
| **P2P Payment** | API Gateway → Transaction Orchestrator | **Sync** | gRPC | 250ms | None at gateway (returns `503`/`504` safely) | Dispatch payment saga |
| **P2P Payment** | Orchestrator → Fraud Detection Service | **Sync** | gRPC | 10ms | No retry; Circuit Breaker opens at 50% error rate | Real-time ONNX risk score |
| **P2P Payment** | Orchestrator → Payment → Account Service | **Sync** | gRPC | 30ms | Up to 3 retries on OCC conflict (jittered 2–8ms) | Balance mutation & double-entry |
| **P2P Payment** | Account/Payment → PostgreSQL + Citus | **Sync** | TCP/PgBouncer | 20ms | 2 retries on deadlock/serialization error | ACID ledger + outbox commit |
| **P2P Payment** | DB Outbox → Debezium CDC → Apache Kafka | **Async** | Kafka Wire | 5,000ms | Infinite backoff retry until broker ACK (`acks=all`) | Reliable domain event relay |
| **P2P Payment** | Kafka → Notification / Audit / Recon | **Async** | Kafka Consumer | N/A | Exponential backoff (1s–60s), max 5 → DLQ | Alerts, WORM trail, matching |
| **Settlement** | Scheduler → Reconciliation Service | **Async** | Temporal/Event | 30s | 3 retries with 10s backoff | Trigger batch payout window |
| **Settlement** | Reconciliation → Clearing/Bank Rail | **Async** | Signed HTTPS/SFTP | 60s | Polling status check; idempotent `batch_id` | Submit net merchant payouts |
| **Failover** | Patroni / etcd → DB Standby (`ap-south-1`) | **Sync** | Streaming WAL | 5s lease | Continuous heartbeat; promote on lease expiry | Multi-AZ HA (`RPO = 0`) |
| **Failover** | `ap-south-1` → `ap-south-2` (DR) | **Async** | WAL / MirrorMaker 2 | N/A | Continuous catch-up replication | Cross-region in-country DR |

---

## 2. Flow 1: P2P Payment Transaction

### Happy Path Narrative
1. **Ingress & Deduplication:** The client sends `POST /v1/payments` with a JWT and a client-generated `Idempotency-Key`. The API Gateway atomically executes `SET idemp:{key} IN_PROGRESS NX EX 86400` in Redis Cluster.
2. **Risk Evaluation:** A fresh key dispatches the Saga to the Transaction Orchestrator, which calls the Fraud Detection Service (`less than 10ms` budget). The service fetches velocity features from Redis and runs local ONNX inference, returning `ALLOW`.
3. **Double-Entry Commit:** Payment Service instructs Account Service to debit the payer and credit the payee using **Optimistic Concurrency Control (OCC)** (`UPDATE accounts SET balance = ..., version = version + 1 WHERE account_id = $1 AND version = $2 AND balance >= $3`). Both ledger entries, the `transactions` record, and an `outbox_events` row (`payment.completed`) commit in a single ACID database transaction.
4. **Immediate Response & Async Fan-Out:** The Orchestrator returns `201 Created` to the gateway, which caches the response payload in Redis for 24 hours and replies to the client. Asynchronously, Debezium CDC relays the outbox row to Kafka (`payment.completed`, 48 partitions keyed by `account_id`), where Notification, Audit, and Reconciliation services consume independently.

### Error Handling, Timeouts & Compensation Logic
* **Duplicate Idempotency Key:** If Redis returns an existing key with `COMPLETED`, the gateway immediately returns the cached `200`/`201` payload without re-executing the payment. If `IN_PROGRESS`, it returns `409 Conflict` with a `Retry-After` header.
* **Failure Scenario 1 — Fraud Block:** When ONNX scores risk above threshold (`decision=BLOCK`), no balance mutation occurs. The Orchestrator records `DECLINED_FRAUD`, emits `payment.failed` to Kafka, caches the `422` response in Redis, and rejects the request.
* **Failure Scenario 2 — Insufficient Funds / OCC Exhaustion:** If the payer lacks funds, Account Service returns `ErrInsufficientFunds` immediately (no retry). If an OCC version conflict occurs on a hot account, Account Service retries up to **3 times** with jittered backoff (2–8ms). Exhausted retries fail cleanly with `409 Conflict` and publish `payment.failed`.
* **Failure Scenario 3 — Downstream / Outbox Timeout (Saga Compensation):** If a step times out after the payer debit has already committed, the Orchestrator enters the **COMPENSATING** state and invokes `CompensateDebit(txn_id, payer_id, amt)`. This writes an offsetting credit ledger entry and an outbox event (`payment.compensated`) using a deterministic reversal key so retries cannot double-refund. Unresolved compensations escalate to a dead-letter reconciliation queue for manual ops review.

---

## 3. Flow 2: Batch Merchant Settlement

### Narrative
1. **Window Trigger:** A scheduled Temporal workflow triggers the Reconciliation & Settlement Service at the end of each settlement window with a unique `settlement_batch_id` and `cutoff_ts`.
2. **Chunked Aggregation:** The service queries settled `ledger_entries` before `cutoff_ts` in partition-aligned chunks (by `merchant_id`) from PostgreSQL + Citus read replicas to avoid impacting live OLTP writes. It calculates gross volume, MDR fees, refunds/chargebacks, and net payout per merchant.
3. **Batch Persistence & Bank Submission:** Net payout rows are persisted to `merchant_settlements` (`status=PENDING_PAYOUT`) alongside an outbox event (`settlement.batch.prepared`). The service then submits a cryptographically signed payout batch to the external clearing/bank rail.
4. **Settlement Posting:** Upon bank `ACK`, Account Service posts clearing ledger entries using OCC, marks the batch `COMPLETED`, and publishes `settlement.completed` to Kafka for Analytics DB rollups and WORM compliance archival.

### Error Handling, Retries & Compensation
* **Partial or Full Bank Rejection (`NACK`):** Rejected merchant rows are transitioned to `RETRY_HOLD` (never silently dropped) and emit `settlement.discrepancy.detected` to Kafka. Valid accepted rows proceed cleanly to ledger posting.
* **Timeout Calling Bank Rail:** Because external clearing APIs are slow, timeouts trigger asynchronous **idempotent status polling** using `settlement_batch_id` before any resubmission, preventing duplicate merchant payouts.
* **Job Crash Mid-Batch:** Checkpointed `merchant_id` cursors and idempotent settlement keys allow Temporal to resume the batch from the last uncommitted chunk.

---

## 4. Flow 3: System Failover

### Case A — Single-AZ / Primary Node Failover (`ap-south-1`, `RPO = 0`)
1. **Detection & Traffic Drain:** If `AZ-1a` suffers a node crash or network partition, Load Balancer health checks mark `AZ-1a` targets unhealthy within 5–10 seconds and reroute all ingress traffic to `AZ-1b` and `AZ-1c`.
2. **Database & Kafka Promotion:** Patroni + etcd detects the lost primary lease and promotes the synchronous hot-standby replica in `AZ-1b` (`synchronous_commit = remote_apply`), preserving **`RPO = 0`**. Concurrently, Kafka's KRaft controller elects an in-sync replica (`min.insync.replicas = 2`) as the new leader for affected partitions.
3. **Client & Service Recovery:** Microservices drain broken sockets, reconnect PgBouncer pools to the new primary, and safely retry any in-flight requests using `Idempotency-Key` and OCC version checks.

### Case B — Full Primary Region Failover (`ap-south-2`, Warm DR)
1. **Trigger & Verification:** Observability (Prometheus + Grafana) fires sustained SLO burn-rate alerts when `ap-south-1` experiences a multi-AZ outage exceeding the RTO threshold.
2. **Promotion & Traffic Shift:** Engineers (or automated DR runbooks) promote the asynchronous PostgreSQL + Citus WAL replica in `ap-south-2` (Hyderabad), activate mirrored Kafka brokers via MirrorMaker 2, scale up standby compute pools, and update DNS/edge routing.
3. **Data Loss Audit & Reconciliation:** Because cross-region replication is asynchronous, the Reconciliation Service immediately audits the unapplied replication tail once `ap-south-1` connectivity returns, flagging any orphaned in-flight transactions for deterministic replay or reversal. All failover traffic remains strictly inside India, preserving RBI compliance.
