# Load Testing Strategy

## 1. Objectives & Scope

Verify that PayScale's HTTPE engine sustains **12,000 TPS** and absorbs **24,000 TPS** bursts under **<100ms p99** end-to-end latency while preserving PCI-DSS v4.0 auditability, RBI data localization (`ap-south-1` primary, `ap-south-2` warm DR), and strict ledger invariants (`SUM(debits) == SUM(credits)`).

## 2. Test Scenarios (8-Scenario Matrix)

| ID | Scenario | Target Load | Duration | Pass Criteria | Fail / Abort Criteria |
| :--- | :--- | :---: | :---: | :--- | :--- |
| `LT-01` | Baseline Sustained P2P | `12,000 TPS` | `30m` | p99 `<100ms`, errors `<0.05%`, zero drift | p99 `>=100ms` >2m or invariant fail |
| `LT-02` | Peak Burst Ramp | `24,000 TPS` | `10m` | p99 `<140ms`, `429` only over quota | `bh-p2p-commit` exhaustion or `5xx >0.5%` |
| `LT-03` | Soak & Memory Leak | `10,000 TPS` | `6h` | Heap/WAL/connection pools flat | Leak >15% or PgBouncer saturation |
| `LT-04` | Step Spike Recovery | `3k -> 24k -> 3k` | `15m` | Recovers `<100ms` p99 within `60s` | Stale `OPEN` breakers or queue backlog |
| `LT-05` | Hot-Shard OCC Contention | `15,000 TPS` (80% Zipf) | `15m` | OCC retries bounded; `409` `<2%` | Deadlock storm or uncompensated debit |
| `LT-06` | Multi-AZ Primary Failover | `12,000 TPS` + AZ kill | `15m` | Failover `<15s`, `RPO = 0`, `<0.2%` drop | Split-brain or lost committed txn |
| `LT-07` | Idempotency Replay Storm | `18,000 RPS` (60% dupes) | `10m` | `X-Idempotency-Replay: true`, 0 double-spends | Duplicate ledger writes or `500`s |
| `LT-08` | Settlement & P2P Overlap | `12k P2P` + batch payout | `20m` | P2P p99 `<110ms`; `bh-settlement` capped | Payout queries starving `p2p-tx-pool` |

## 3. Metrics Collection & Observability Strategy

* **Gateway & Edge (Kong + Redis):** Request rate, `429` ratios, `X-Idempotency-Replay` hit rate, Redis `SET NX EX` p99.
* **Application & Saga (OpenTelemetry + Prometheus):** Histogram buckets for `fraud_onnx_ms`, `occ_retries`, `saga_compensations_total`, and bulkhead queue depth.
* **Database & Outbox (PostgreSQL + Citus):** Active backends per worker (8 workers, 64 shards), 2PC prepare/commit latency, WAL lag, and `transaction_events` where `published_at IS NULL`.
* **Streaming & DR (Kafka + MirrorMaker/DR probes):** Partition lag across 48 partitions, `ISR` shrinkage, and `ap-south-2` replication lag.

## 4. Runner Pseudocode (3 Representative Scenarios)

* **k6 (`LT-01` Baseline Sustained):** Constant arrival rate (`12,000/s`), `Idempotency-Key` + SHA-256 `X-Request-Fingerprint`, thresholds `http_req_duration{p(99)<100}` and `http_req_failed{rate<0.0005}`.
* **k6 (`LT-07` Idempotency Replay Storm):** Pre-seeded key pool with 60% replay ratio; asserts `201` + `X-Idempotency-Replay: true` and `409` on fingerprint mismatch.
* **Locust (`LT-05` Hot-Shard OCC Contention):** `LoadTestShape` driving Zipf-skewed `payer_account_id` targets; tracks `OCC_CONFLICT_EXHAUSTED` (`409`) and verifies post-run balance conservation.
