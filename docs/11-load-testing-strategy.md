# Load Testing Strategy

## 1. Overview & Test Environment

This document defines the load-testing strategy, execution profile, pass/fail SLAs, monitoring dashboards, and metrics collection pipeline for PayScale's high-throughput transaction processing engine.

* **Target Environment:** Production-mirrored staging cluster in **AWS `ap-south-1` (Mumbai)** with warm DR validation in **`ap-south-2` (Hyderabad)** (64 logical Citus shards across 8 PostgreSQL 16 workers, 2 HA coordinators, PgBouncer, Patroni + etcd, Redis Cluster, Kafka/KRaft + Debezium CDC, Temporal, and Kong Gateway).
* **Load Generation Tooling:** Distributed **k6** / **Locust** runners deployed in a separate VPC subnet within `ap-south-1` to eliminate cross-region network jitter.
* **Data Pre-Seeding:** 10,000,000 synthetic accounts across 64 logical shards (`account_id` hash-distributed) with pre-funded balances and unique `Idempotency-Key` + `X-Request-Fingerprint` generators.

---

## 2. Load Test Scenarios Matrix (`LT-001` to `LT-008`)

| ID | Scenario | Description | Target TPS | Duration | Warm-Up | Cool-Down | Pass/Fail Criteria (Latency & Error Rate) | Monitoring Dashboard Focus |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- | :--- |
| **LT-001** | Baseline Performance | Steady-state at current peak to establish baseline | 1,200 | 30 min | 5 min (0 → 1,200 TPS) | 3 min | `p50 < 25ms`, `p95 < 50ms`, `p99 < 80ms`, Error rate `< 0.01%`, CPU `< 30%` | Golden Signals (RPS, latency, errors), Citus worker baseline |
| **LT-002** | Target Load | Sustained at target peak to validate architecture | 12,000 | 60 min | 10 min (0 → 12,000 TPS) | 5 min | `p50 < 40ms`, `p95 < 75ms`, `p99 < 100ms`, Error rate `< 0.1%`, `RPO = 0` | End-to-end SLA panel, PgBouncer `p2p_tx_pool`, Kafka outbox lag |
| **LT-003** | Burst Capacity | 150% of target to test burst handling | 18,000 | 15 min | 3 min (12K → 18K TPS) | 5 min | `p95 < 110ms`, `p99 < 150ms`, Error rate `< 1.0%`, zero dropped committed txns | Kong rate-limiter (`429`), bulkhead queue depth, Citus CPU/IOPS |
| **LT-004** | Soak Test | Extended at 80% target to detect memory leaks | 9,600 | 4 hours | 10 min (0 → 9,600 TPS) | 10 min | `p99 < 100ms` (drift `< 5ms` over 4h), Error rate `< 0.05%`, heap/RSS growth `< 5%` | Pod/JVM/Python RSS memory, GC pauses, DB bloat & autovacuum lag |
| **LT-005** | Ramp-Up | Gradual 0 to 15,000 TPS to find inflection points | 0 → 15K | 30 min | 2 min (0 → 500 TPS) | 5 min | Identify knee where `p99 > 100ms` or error rate `> 0.5%`; graceful degradation above 12K | Saturation curves (CPU vs. TPS, latency vs. concurrency) |
| **LT-006** | Failover Under Load | 12K TPS with DB primary killed at `T+10min` | 12,000 | 30 min | 5 min (0 → 12,000 TPS) | 5 min | Failover `< 15s`, `RPO = 0`, error rate `< 1.0%` post-recovery, `p99 < 100ms` within 60s of promotion | Patroni/etcd leader key, `CB-DB-PRIMARY` FSM state, PgBouncer reconnects |
| **LT-007** | Mixed Workload | 60% P2P, 20% balance, 10% merchant, 5% reversals, 5% other | 12,000 | 60 min | 10 min (0 → 12,000 TPS) | 5 min | P2P `p99 < 100ms`, Reads `p99 < 35ms`, Reversals `p99 < 150ms`, Error rate `< 0.1%` | Per-endpoint latency breakdown, `ledger_ro_pool` vs. `p2p_tx_pool` |
| **LT-008** | Hot Partition | All traffic to single account (worst-case OCC contention) | 5,000 | 10 min | 2 min (0 → 5,000 TPS) | 3 min | Zero double-debits or deadlocks; `409 OCC_CONFLICT_EXHAUSTED` handled cleanly; healthy shards `p99 < 100ms` | Per-shard lock wait time, OCC retry rate, sub-account bucket skew |

---

## 3. Metrics Collection Strategy

All load tests stream telemetry through a unified observability pipeline in `ap-south-1` with **10-second scrape resolution** during test windows (relaxed to 30s at idle):

### 3.1 Collection Layers & Exporters
* **Load Generators (k6 / Locust):** Export client-side HTTP latencies (`p50`, `p95`, `p99`, `p99.9`), throughput (RPS), status code histograms (`2xx`, `409`, `422`, `429`, `5xx`), and TCP/TLS handshake times directly to **Prometheus** via remote-write.
* **API Gateway & Services:** **Kong Prometheus Plugin** + **OpenTelemetry (OTel) Collector** capturing distributed traces across `X-Correlation-ID` (Kong → Redis → Temporal → Citus → Kafka). Tail-based sampling captures `100%` of errors and slow traces (`> 100ms`), and `1%` of healthy traces.
* **Database & Pooling:** `postgres_exporter` (per Citus worker/coordinator), `pgbouncer_exporter` (active/waiting clients, pool saturation), and `patroni` / `etcd` metrics (leader epoch, sync standby lag).
* **Caching & Messaging:** `redis_exporter` (hit ratio, `evicted_keys`, `cluster_state`, latency spikes) and **Kafka / Debezium JMX exporters** (consumer group lag, outbox flush latency, DLQ rate).
* **Infrastructure:** AWS **CloudWatch** + `node_exporter` (NVMe IOPS, network TX/RX, CPU steal, memory RSS, file descriptors).

### 3.2 Core Prometheus Metrics & Alerting Gates
| Category | Key Metrics | Abort / Fail Threshold |
| :--- | :--- | :--- |
| **Latency & Errors** | `http_request_duration_seconds_bucket`, `httpe_txn_errors_total` | `p99 > 150ms` for 2 min or `5xx > 2%` |
| **Circuit Breakers** | `httpe_cb_state{instance=~"CB-.*"}` | `CB-DB-PRIMARY == OPEN` outside `LT-006` |
| **Database & Shards** | `pg_stat_activity_count`, `citus_shard_lock_waits`, `pgbouncer_pools_cl_waiting` | Waiting clients `> 500` or deadlock spike `> 10/s` |
| **Replication & DR** | `pg_replication_lag_bytes`, `patroni_primary_status` | Intra-region sync lag `> 0` committed txns (`RPO > 0`) |
| **Outbox & Kafka** | `debezium_streaming_lag_ms`, `kafka_consumergroup_lag` | Outbox lag `> 5,000ms` or growing monotonically |
| **Data Integrity** | `httpe_ledger_imbalance_minor` (post-test audit query) | Non-zero sum (`Σ debits != Σ credits`) — **immediate FAIL** |

### 3.3 Post-Test Verification & Reporting
1. **Ledger Reconciliation:** Run automated SQL checksum confirming `Σ debits == Σ credits` and zero duplicate `txn_id` / `Idempotency-Key` commits.
2. **Baseline Comparison:** Archive Grafana snapshots and Prometheus JSON exports per run ID (`LT-001`–`LT-008`) to detect regressions across releases.
```[cite: 3]
