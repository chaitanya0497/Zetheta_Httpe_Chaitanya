# Fault Tolerance, Resilience & Chaos Engineering

## 1. Scope & Operational Targets

This document specifies the fault-tolerance controls for PayScale's transaction processing engine (Project Code: `463549A`), aligning with `ADR-002`, `ADR-003`, `ADR-004`, and `diagrams/circuit-breaker-fsm.puml`. All production workloads run within **AWS `ap-south-1` (Mumbai)** with warm disaster recovery in **`ap-south-2` (Hyderabad)** to satisfy **RBI data localization** and **PCI-DSS v4.0** requirements within the **$45,000/month** ceiling.

* **Throughput & Latency:** 12,000+ sustained TPS, 24,000 TPS burst spikes, `<100ms` p99 end-to-end payment latency.
* **Availability & Recovery:** `99.99%` availability target, `RPO = 0` on synchronous AZ standbys, deterministic Saga compensations for post-debit failures.

---

## 2. Circuit Breaker Instances & Fallback Matrix

All circuit breakers implement the three-state sliding-window FSM (`CLOSED` → `OPEN` → `HALF_OPEN`) defined in `pseudocode/cb.py` and `diagrams/circuit-breaker-fsm.puml`.

| Instance | Dependency | Timeout | Trip Threshold | Window / Min Samples | Open Wait | Half-Open Probes | Fallback Behavior |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| `cb-fraud-onnx` | Fraud Scoring Service (ONNX) | `10 ms` | `>= 50%` errors/timeouts | `10s` / `20` | `5s` | `5` | Rule-based velocity check (`ALLOW` low-risk, `CHALLENGE` high-value) |
| `cb-redis-idemp` | Redis Cluster (Idempotency Gate) | `10 ms` | `>= 30%` errors/timeouts | `5s` / `30` | `3s` | `4` | Fall back to DB unique `idempotency_key`; shed bursty writes |
| `cb-citus-shard` | PostgreSQL + Citus Worker Pool | `20 ms` | `>= 40%` errors/conflicts | `10s` / `25` | `5s` | `3` | Verify Patroni lease; return `503` + `Retry-After` (no blind debit) |
| `cb-kafka-outbox` | Kafka / Debezium Relay Probe | `500 ms` | `>= 50%` ACK failures | `15s` / `10` | `10s` | `3` | Buffer via `transaction_events` outbox (`published_at IS NULL`) |
| `cb-bank-rail` | External Clearing / Settlement API | `60 s` | `>= 35%` `5xx`/timeouts | `60s` / `10` | `30s` | `2` | Mark batch `RETRY_HOLD`; switch to async `batch_id` polling |
| `cb-notif-gateway` | Push / SMS / Webhook Providers | `1,500 ms` | `>= 60%` errors | `30s` / `20` | `15s` | `5` | Route to `notifications.retry.1m` / `5m`, then `notifications.dlq` |

### State Transition Rules
* **CLOSED → OPEN:** Trips when rolling failure/timeout rate meets threshold after `min_samples`, or when latency budget breaches trip safety guards.
* **OPEN → HALF_OPEN:** Expires after `open_timeout_seconds` and admits bounded probe requests (`2–5`).
* **HALF_OPEN → CLOSED:** All probes succeed within SLA; resets rolling metrics.
* **HALF_OPEN → OPEN:** Any probe failure or timeout re-opens the breaker and restarts backoff.

---

## 3. Bulkhead Isolation & Capacity Allocation

Bulkheads prevent noisy merchants, slow external rails, or notification backlogs from starving core P2P commits across the 8 Citus workers (64 logical `account_id` shards).

### Compute & Worker Pool Allocation
| Bulkhead | Workload | Pool Share | Queue Cap | Rejection Policy | Isolation Boundary |
| :--- | :--- | :---: | :---: | :--- | :--- |
| `bh-p2p-commit` | P2P debit/credit + OCC | `64%` | `512` | Fast-fail `503` | Dedicated gRPC & PgBouncer pool |
| `bh-fraud-eval` | ONNX scoring (`<10ms`) | `16%` | `256` | Circuit-breaker fallback | Isolated worker group |
| `bh-settlement` | Batch merchant payouts | `10%` | `64` | Pause chunk / `RETRY_HOLD` | Separate Temporal/cron queue |
| `bh-notif-async` | FCM / SMS / Webhooks | `6%` | `1,024` | Spill to `notifications.retry.*` | Independent Kafka consumer group |
| `bh-admin-ops` | Replay, audits, probes | `4%` | `32` | Rate-limited `429` | Dedicated management port |

### Database Connection Budget (Per Citus Worker, 8 Workers)
| Pool / Consumer | PgBouncer Mode | Max Client Conns | Server Pool Cap | Role |
| :--- | :---: | :---: | :---: | :--- |
| `p2p-tx-pool` | Transaction | `1,200` | `180` | Co-located OCC & 2PC commits |
| `saga-comp-pool` | Transaction | `200` | `40` | Reserved for Saga reversals |
| `cdc-outbox-reader` | Session | `16` | `16` | Debezium WAL slots & heartbeats |
| `settlement-reader` | Transaction | `120` | `30` | Chunked/replica settlement reads |
| `ops-migrations` | Session | `16` | `8` | Maintenance & schema reserve |

---

## 4. Concurrency, Locking & Recovery Controls

* **OCC Balance Updates (`pseudocode/occ.py`):** Uses `balance_minor`, `reserved_minor`, and `version` with bounded jittered retries (`max_retries=3`), preventing double-spend and lost updates inside the local or Citus 2PC transaction.
* **Saga Compensations (`pseudocode/saga.py`):** Post-debit payee credit failures trigger deterministic compensating reversals (`payment.compensated`) and escalate to `MANUAL_REVIEW` after bounded retries.
* **Idempotency Gate (`pseudocode/idem.py`):** Redis `SET NX EX 86400` blocks duplicate/in-flight requests (`409`), replays cached terminal responses, and clears locks on uncached `5xx`/transport errors.
* **Fencing Tokens & Isolation:** Distributed leases carry monotonically increasing fencing tokens so stale writers cannot commit after failover; ledger mutations execute under `SERIALIZABLE` / `REPEATABLE READ` per `ADR-003` and `docs/06-sharding-strategy.md`.

---

## 5. Chaos Engineering Suite

Run in staging before production game-days in `ap-south-1`. Abort immediately if p99 exceeds `250ms` for 60s or if `SUM(debits) != SUM(credits)`.

| # | Experiment | Fault Injection | Target | Steady-State Hypothesis | Abort / Rollback Trigger |
| :---: | :--- | :--- | :--- | :--- | :--- |
| **1** | Fraud Latency Spike | `40ms` delay + `60%` `503`s | `cb-fraud-onnx` | Opens `<10s`; P2P p99 `<100ms` via rules | Fallback permits `BLOCK` test accounts |
| **2** | Hot-Shard OCC Storm | `24,000 TPS` Zipf burst on 10 merchants | 1 Citus shard | Retries contain errors; 63 shards healthy | Balance drift or deadlock `>30s` |
| **3** | AZ Primary Loss | Blackhole `AZ-1a` DB & Kafka | Patroni + KRaft | Failover `<15s`; `RPO = 0` preserved | Split-brain write or lost commit |
| **4** | Kafka Broker Loss | Kill 2 of 6 brokers | `payment.*`, `ledger.posted` | `min.insync.replicas=2` guards writes; outbox buffers | Unbounded outbox growth post-recovery |
| **5** | Bank Rail Blackhole | `100%` packet drop to clearing API | `cb-bank-rail` | Batches enter `RETRY_HOLD`; P2P SLA intact | Settlement starves P2P pools |
| **6** | Poison-Pill DLQ Flood | `10,000` invalid events | `notifications.dlq` | Main consumer lag bounded; DLQ isolates errors | Consumer group crash or stall |
