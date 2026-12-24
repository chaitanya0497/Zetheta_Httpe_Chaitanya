# Fault Tolerance & Resilience Design (`docs/09-fault-tolerance.md`)

## 1. Overview & Scope

This document defines the fault-tolerance architecture for PayScale's high-throughput transaction processing engine (HTTPE, Project Code: `463549A`) deployed on **AWS `ap-south-1` (Mumbai)** with warm DR in **`ap-south-2` (Hyderabad)**, operating within the **$45,000/month** budget under **RBI data localization** and **PCI-DSS v4.0** requirements. It covers:

* **Bulkhead Isolation:** Compute, thread/worker, and **PgBouncer** connection-pool allocations mapped to the 7 circuit breakers.
* **Retry Policies:** Bounded backoff, jitter, idempotency guarantees, and non-retryable error exclusions for all retryable operations.
* **Chaos Engineering Suite:** 6 fault-injection experiments with explicit hypotheses, blast radii, injection methods, expected behaviors, SLAs, and rollback procedures.

---

## 2. Bulkhead Isolation & Resource Allocation Tables

Bulkheads prevent a slow or failing dependency (e.g., Fraud ONNX, Notification delivery, or merchant settlement batches) from starving P2P payment commits or exhausting Citus worker connections.

### Compute & Concurrency Bulkheads

| Bulkhead Pool | Paired Circuit Breaker | Target Workload | Worker / Thread Quota | Queue Depth Cap | Rejection / Overflow Policy |
| :--- | :--- | :--- | :---: | :---: | :--- |
| `bh-p2p-commit` | `CB-DB-PRIMARY` | `POST /payments` & Citus 2PC / OCC | 45% of service workers | 2,000 | Fail fast `503` (`CIRCUIT_OPEN` / `SHARD_UNAVAILABLE`) |
| `bh-fraud-eval` | `CB-FRAUD` | Real-time fraud scoring | 15% of service workers | 1,000 | Trip `CB-FRAUD`; allow with `MANUAL_REVIEW` flag |
| `bh-read-ledger` | `CB-DB-REPLICA` | `GET /accounts/{id}/ledger` & reads | 15% of service workers | 2,500 | Fallback to rate-limited primary read |
| `bh-cache-io` | `CB-CACHE` | Redis idempotency & snapshot reads | 10% of service workers | 1,500 | Bypass cache; direct DB query with token bucket |
| `bh-fx-lookup` | `CB-EXCHANGE` | Multi-currency rate resolution | 5% of service workers | 500 | Use cached FX rate + staleness header |
| `bh-notif-async` | `CB-NOTIFY` | Webhooks, SMS, push alerts | 5% of service workers | 10,000 | Enqueue to Kafka retry topic; never block txn |
| `bh-settlement-batch` | `CB-SETTLEMENT` | Merchant clearing & batch jobs | 5% of service workers | 250 | Defer to next scheduled settlement window |

### PgBouncer Connection Pool Allocation (Transaction Pooling Mode)

Across the 8 Citus workers (64 logical shards total), server-side connections are partitioned so background or analytical workloads cannot starve critical OLTP commits:

| PgBouncer Pool | Associated Circuit Breaker | Max Client Conns | Server Pool / Worker | Statement Timeout | Isolation Notes |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `p2p_tx_pool` | `CB-DB-PRIMARY` | 4,800 | 180 | 800 ms | Reserved for `bh-p2p-commit` & Saga OCC writes |
| `ledger_ro_pool` | `CB-DB-REPLICA` | 2,400 | 60 | 1,500 ms | Routes to sync/async standby; fails over to primary cap |
| `cache_fallback_pool` | `CB-CACHE` | 800 | 30 | 500 ms | Hard-capped direct DB fallback when Redis is degraded |
| `settlement_pool` | `CB-SETTLEMENT` | 400 | 20 | 5,000 ms | Isolated from `p2p_tx_pool` to avoid lock starvation |
| `admin_patroni_pool` | `CB-DB-PRIMARY` | 100 | 10 | 2,000 ms | Health probes, `pg_rewind`, and Citus rebalance checks |

---

## 3. Retry Policies

All retries enforce **exponential backoff with full jitter**, respect per-request deadlines (`<100ms` p99 critical path), and attach `Idempotency-Key` + `X-Correlation-ID`. Non-retryable domain errors (`400`, `401`, `404`, `422`, `IDEMPOTENCY_KEY_REUSE_MISMATCH`) never retry.

| Operation / Boundary | Max Attempts | Base Delay | Max Delay | Jitter | Retryable Triggers | Idempotency / Guardrail |
| :--- | :---: | :---: | :---: | :---: | :--- | :--- |
| `POST /payments` (Client → Kong) | 3 | 25 ms | 150 ms | Full | `409` (`OCC_CONFLICT_EXHAUSTED`), `429`, `503`, timeout | Redis `Idempotency-Key` (`SET NX EX 86400`) + SHA-256 fingerprint |
| `POST /payments/{id}/compensate` | 5 | 100 ms | 2,000 ms | Full | `409` conflict, `503`, network reset | Deduplicated by `txn_id` + Saga activity ID |
| Fraud ONNX RPC (`CB-FRAUD`) | 2 | 10 ms | 30 ms | Equal | `502`/`503`/`504`, deadline exceeded | Bounded inside `bh-fraud-eval`; fallback after exhaustion |
| Citus OCC / 2PC Commit (`CB-DB-PRIMARY`) | 3 | 5 ms | 25 ms | Full | Serialization/OCC conflict, transient deadlock | Fresh `version` read before CAS retry |
| Read Replica Query (`CB-DB-REPLICA`) | 2 | 15 ms | 50 ms | Equal | Replica timeout, read-only disconnect | Reroutes to `CB-DB-PRIMARY` rate-limited fallback |
| Redis Cache / Idempotency (`CB-CACHE`) | 2 | 5 ms | 15 ms | None/Jitter | Socket timeout, `CLUSTERDOWN` | Falls back to direct DB check if exhausted |
| Exchange Rate Lookup (`CB-EXCHANGE`) | 2 | 20 ms | 60 ms | Equal | `5xx`, timeout | Uses last-known FX rate with staleness warning |
| Notification Dispatch (`CB-NOTIFY`) | 8 | 500 ms | 60,000 ms | Full | `429`, `5xx`, SMTP/FCM transient error | Kafka retry topic → DLQ + ops alert |
| Settlement Batch Submit (`CB-SETTLEMENT`) | 5 | 1,000 ms | 30,000 ms | Full | `503`, clearing rail timeout | Deferred to next batch cycle; manual audit on DLQ |

---

## 4. Chaos Engineering Experiments

All experiments run in staging/game-day windows first, then controlled production drills in `ap-south-1` with automated on-call abort hooks.

| Experiment | Hypothesis | Blast Radius | Injection Method | Expected Behavior | Success Criteria | Rollback Procedure |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Fraud Service Latency & Outage** | Injecting `>200ms` latency or `503`s into Fraud ONNX will trip `CB-FRAUD` within 10s without stalling P2P commits. | Fraud scoring tier, `bh-fraud-eval`, manual review queue | Toxiproxy / Istio fault rule (`delay=250ms` or `abort=503` for 3m) | `CB-FRAUD` opens after 3 failures/10s; txns proceed with manual review flag; probes resume after 15s. | P2P p99 `<100ms`; zero dropped `POST /payments`; `CB-FRAUD` recovers to `CLOSED`. | Disable fault rule; flush review-flag test tag; confirm `cb_state == 0`. |
| **2. Primary DB Worker Kill (AZ Failover)** | Killing one Citus worker primary triggers Patroni + etcd failover in `<15s` with `RPO=0` and no blind debits. | 8 logical shards on target worker, `p2p_tx_pool`, `CB-DB-PRIMARY` | AWS FIS / EC2 stop-instance on 1 worker in `ap-south-1a` | `CB-DB-PRIMARY` opens (2 failures/5s); sync standby promotes; uncommitted txns abort cleanly & retry idempotently. | `RPO = 0`; failover `<15s`; error rate `<1%` after warmup; zero duplicate debits. | Restart stopped EC2 instance; rejoin via `pg_rewind`; verify `citus_rebalance_status()`. |
| **3. Read Replica Lag & Drop** | Simulating replica stall opens `CB-DB-REPLICA` and shifts ledger reads to the rate-limited primary without starving writes. | `ledger_ro_pool`, `GET /accounts/{id}/ledger` | `tc netem` packet loss/delay (`500ms`) on standby NIC | `CB-DB-REPLICA` opens (5 failures/10s); reads route to primary under quota; `p2p_tx_pool` stays isolated. | `POST /payments` p99 `<100ms`; primary CPU `<80%`; zero `p2p_tx_pool` exhaustion. | Remove `tc netem` qdisc; confirm replica lag `<50ms` and `CB-DB-REPLICA` closes. |
| **4. Redis Cluster Partition** | Evicting/isolating Redis nodes trips `CB-CACHE`; direct DB fallback preserves correctness at bounded throughput. | `bh-cache-io`, idempotency checks, hot account reads | Security group / Redis fault injection dropping 50% of shard traffic | `CB-CACHE` opens (3 failures/5s); reads bypass cache to DB; idempotency guards against double-spend. | Zero double-credits; `POST /payments` succeeds within degraded SLA; auto-recovery at 20s. | Restore Redis security group/nodes; verify cluster `OK` slots and warm cache hit ratio. |
| **5. FX & Notification Cascading Failure** | Simultaneous FX staleness and Notification blackhole stay quarantined in `bh-fx-lookup` and `bh-notif-async`. | Multi-currency quotes, webhook/SMS workers | Blackhole egress to FX & notification endpoints for 5m | `CB-EXCHANGE` (3/10s) and `CB-NOTIFY` (5/30s) open independently; payments complete with stale FX warning & queued alerts. | Core payment success `>99.9%`; Kafka retry lag drains cleanly post-drill. | Re-enable egress rules; replay queued notifications; verify DLQ has zero poison pills. |
| **6. Settlement Storm & Pool Contention** | Running heavy settlement batches during 24k burst TPS proves `settlement_pool` isolation prevents write starvation. | `bh-settlement-batch`, `settlement_pool`, Citus workers | Synthetic 24k burst load + concurrent batch settlement trigger | `CB-SETTLEMENT` (2/5s) throttles/queues excess batches; `p2p_tx_pool` retains full server quota. | `POST /payments` p99 `<100ms`; zero OCC deadlocks from settlement; batches finish in next window. | Cancel synthetic load; drain `bh-settlement-batch` queue; verify `pg_stat_activity` idle. |