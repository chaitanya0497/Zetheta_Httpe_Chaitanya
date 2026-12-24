# HTTPE End-to-End Performance Budget (`performance-budget.md`)

## 1. Scope & Latency Target

This document allocates the **$< 100\text{ ms}$ p99** end-to-end latency budget for PayScale's high-throughput transaction processing engine (HTTPE) critical write path (`POST /v1/payments`) running on **AWS `ap-south-1` (Mumbai)** at **12,000 sustained TPS** (with **24,000 TPS burst** capacity).

* **Target SLA:** `p50 < 40 ms` | `p95 < 75 ms` | **`p99 < 100 ms`**
* **Core Processing Sum (Expected Worst Case):** **`32–55 ms`** (leaving **`45–68 ms`** of headroom for p99 tail latency, OCC/network retries, and cross-AZ sync replication jitter).

---

## 2. Critical Path Latency Budget Table

| # | Processing Stage | Technology Used | Budget (ms) | Justification & Architecture Notes |
| :---: | :--- | :--- | :---: | :--- |
| 1 | **API Gateway (TLS + Routing)** | **AWS NLB / Kong Gateway** (TLS 1.3 offload) | **3–5 ms** | Hardware TLS termination, in-memory route matching, rate-limit check, and `X-Correlation-ID` injection. |
| 2 | **Authentication / JWT Validation** | **Kong JWT Plugin** (local JWKS cache) | **2–3 ms** | Stateless signature and claims validation using locally cached public keys; zero network call to IdP. |
| 3 | **Idempotency Check** | **Redis Cluster** (`SET NX EX 86400` / `GET`) | **1–2 ms** | Single in-memory key lookup + SHA-256 request fingerprint check over sub-ms intra-AZ VPC hop. |
| 4 | **Fraud Detection (Sync Path)** | **Fraud Scoring Service** (ONNX runtime + feature cache) | **10–15 ms** | Low-latency feature lookup and inline model inference; protected by `CB-FRAUD` (3 failures / 10s, fallback allows txn with manual review flag). |
| 5 | **Database Read (Account Balance & Version)** | **PostgreSQL 16 + Citus** via **PgBouncer** (`p2p_tx_pool`) | **3–5 ms** | Indexed primary-key read routed to the local co-located shard by `account_id` hash (`O(log 64)` metadata lookup). |
| 6 | **Business Logic & Domain Validation** | **Payment Service** (in-memory) | **1–2 ms** | Pure in-memory checks (sufficient balance, limits, currency match, status transitions); zero external I/O. |
| 7 | **Database Write (Debit + Ledger + Outbox)** | **PostgreSQL 16 + Citus** (OCC / 2PC) + **Patroni Sync Standby** | **8–15 ms** | Atomic write updating `accounts` (OCC `version` check), inserting `ledger_entries`, and writing `transaction_events` (outbox) with `fsync` and intra-region sync replication (`RPO = 0`). |
| 8 | **Event Publish (Outbox / Async Stream)** | **Kafka (KRaft)** + **Debezium CDC** | **2–5 ms** | Non-blocking produce (`acks=1` where direct) or durable outbox row committed in Stage 7 and streamed asynchronously by Debezium CDC. |
| 9 | **Response Serialization & Return** | **Payment Service + Kong Gateway** | **2–3 ms** | Lightweight JSON payload serialization and return transmission across keep-alive connections. |
| — | **TOTAL (Core Critical Path)** | **End-to-End `POST /v1/payments`** | **32–55 ms** | **Comfortably inside the `100 ms` p99 target with `45–68 ms` reserved headroom.** |

---

## 3. Reserved Headroom Allocation (`45–68 ms`)

To protect the **`< 100 ms` p99** SLA under real-world contention and partial degradation, the remaining budget is explicitly earmarked rather than consumed by normal processing:

| Headroom Category | Reserved Budget | Trigger / Guardrail |
| :--- | :---: | :--- |
| **OCC / Transient DB Retry** | **15–25 ms** | Up to 3 attempts with full jitter (`5 ms` base, `25 ms` cap) on hot-shard version conflicts (`CB-DB-PRIMARY`). |
| **Cross-AZ Network & Sync Commit Jitter** | **10–15 ms** | Absorbs tail latency from Patroni synchronous standby WAL flush inside `ap-south-1`. |
| **PgBouncer Queueing & GC Pauses** | **10–15 ms** | Absorbs burst spikes (12K → 18K/24K TPS) inside `bh-p2p-commit` / `p2p_tx_pool`. |
| **Observability & Tracing Overhead** | **2–3 ms** | OpenTelemetry tail-based sampling (`1%` healthy, `100%` slow/`> 100 ms` or error traces). |
| **Safety Margin** | **8–10 ms** | Buffer before Kong/client timeout and circuit-breaker evaluation windows fire. |

---

## 4. Non-Critical Path (Async / Out-of-Budget)

The following operations are intentionally kept **outside** the `100 ms` p99 critical path to preserve throughput and isolate failures:

* **Notifications (SMS / Push / Webhooks):** Dispatched asynchronously via Kafka consumer workers guarded by `CB-NOTIFY` (`bh-notif-async`).
* **External Settlement & Clearing:** Deferred to scheduled batch cycles guarded by `CB-SETTLEMENT` (`bh-settlement-batch`).
* **Long-Running Reversals / External Rails:** Orchestrated via **Temporal Saga** workflows (`POST /v1/payments/{id}/compensate`) with no global database locks held during external I/O.
* **Warm DR Replication (`ap-south-2` Hyderabad):** Asynchronous cross-region WAL streaming so inter-region RTT never impacts Mumbai write latency.