# Failure Modes and Effects Analysis (FMEA) (`docs/13-fmea.md`)

## 1. Scope & Scoring Methodology

This FMEA documents 24 failure modes across **application**, **infrastructure**, **data**, and **operational** layers for PayScale's high-throughput transaction processing engine (HTTPE) deployed in **AWS `ap-south-1` (Mumbai)** with warm DR in **`ap-south-2` (Hyderabad)** under **PCI-DSS v4.0** and **RBI data localization** controls.

* **Severity ($S$):** $1\text{–}10$ (impact on ledger correctness, availability, compliance, and SLA).
* **Occurrence ($O$):** $1\text{–}10$ (likelihood under 12K–24K TPS load).
* **Detection ($D$):** $1\text{–}10$ (inverse observability; $1 =$ immediate automated alert, $10 =$ silent/undetected).
* **Risk Priority Number:** $\text{RPN} = S \times O \times D$ (range $1\text{–}1000$; **High-RPN threshold:** $\text{RPN} > 200$).

---

## 2. FMEA Register (24 Failure Modes)

| ID | Failure Mode | Effect | S | O | D | RPN | Mitigation |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **FM-001** | Primary DB node failure | All writes fail; in-flight txns lost | 8 | 4 | 2 | 64 | Patroni auto-failover; WAL replication |
| **FM-002** | Kafka broker failure (1/3) | Temporary partition unavailability | 5 | 5 | 2 | 50 | Replication factor=3; `min.insync=2` |
| **FM-003** | Redis cluster node failure | Cache miss spike; DB load 3-5x | 6 | 4 | 2 | 48 | Redis Cluster failover; bulkhead DB limits |
| **FM-004** | Network partition between AZs | Replication lag; potential split-brain | 9 | 3 | 4 | 108 | Fencing tokens; quorum writes |
| **FM-005** | Deadlock in accounts table | Affected txns timeout and retry | 4 | 6 | 3 | 72 | OCC eliminates locks; auto-retry with backoff |
| **FM-006** | Fraud service timeout | Processing halted; p99 latency spike | 6 | 5 | 2 | 60 | `CB-FRAUD` with 15s fallback |
| **FM-007** | Idempotency key collision | Legitimate txn rejected as duplicate | 7 | 2 | 5 | 70 | UUIDv7 + fingerprint; monitoring for unexpected rejections |
| **FM-008** | Full Kafka disk | Messages rejected; user-facing errors | 9 | 3 | 2 | 54 | Alerting at 70%; log compaction |
| **FM-009** | Certificate expiration (mTLS) | All inter-service comms fail | 10 | 2 | 3 | 60 | Auto-rotation 30d before expiry |
| **FM-010** | Memory leak in orchestrator | Gradual OOM; increasing latency | 6 | 5 | 4 | 120 | Heap alerting at 80%; pod recycling every 12h |
| **FM-011** | Hot-shard OCC storm on viral account | Elevated `409` retries; `p2p_tx_pool` queueing | 7 | 7 | 5 | **245** | Per-account token bucket; sub-bucket routing; `bh-p2p-commit` cap |
| **FM-012** | PgBouncer server pool exhaustion | New `POST /payments` requests stall or `503` | 8 | 6 | 5 | **240** | Transaction pooling; strict statement timeouts; overflow shedding |
| **FM-013** | Debezium CDC outbox lag spike | Delayed downstream ledger/settlement events | 7 | 6 | 6 | **252** | Outbox partitioning; lag SLO alerts; DLQ isolation |
| **FM-014** | Silent clock skew (NTP/PTP drift) | Token/lease expiry races; audit ordering gaps | 8 | 4 | 7 | **224** | Chrony/PTP sync checks; monotonic DB sequence IDs |
| **FM-015** | Kong rate-limit Redis desync | Burst traffic bypasses quota; worker overload | 7 | 6 | 6 | **252** | Local fallback token bucket; gateway circuit shedding |
| **FM-016** | Citus shard rebalance lock contention | Write latency spikes above `100ms` p99 | 8 | 5 | 6 | **240** | Off-peak drain windows; max concurrent move cap |
| **FM-017** | Partial Saga compensation failure | Orphaned holds or mismatched pending balances | 9 | 4 | 6 | **216** | Temporal durable retries; reconciliation job alerts |
| **FM-018** | Rogue deployment / bad schema migration | Query failures or lock timeouts across shards | 9 | 4 | 6 | **216** | Expand-contract DDL; canary gates; instant rollback |
| **FM-019** | Cross-AZ NAT Gateway throttling | Egress drops to external rails & FX APIs | 6 | 5 | 4 | 120 | VPC endpoints; `CB-EXCHANGE` stale-rate fallback |
| **FM-020** | Notification worker retry storm | Downstream SMS/webhook bans; queue bloat | 4 | 6 | 3 | 72 | `CB-NOTIFY` (60s reset); Kafka retry backoff + DLQ |
| **FM-021** | Patroni/etcd quorum loss in AZ | Delayed leader election; transient `503`s | 8 | 3 | 3 | 72 | Multi-AZ etcd quorum; automated client retry |
| **FM-022** | S3 audit log lifecycle misconfiguration | Retention gap against RBI/PCI-DSS audit rule | 9 | 2 | 5 | 90 | Object Lock; IaC policy checks; daily bucket audit |
| **FM-023** | Unbounded OTel trace sampling | Collector OOM; telemetry drop during incident | 5 | 5 | 4 | 100 | Tail-based sampling caps; exporter ring-buffer limits |
| **FM-024** | Stale FX rate served past TTL | Minor currency conversion drift on cross-border | 5 | 4 | 5 | 100 | Hard max-age ceiling; `CB-EXCHANGE` staleness flag |

---

## 3. Mitigation Strategies for High-RPN Failures ($\text{RPN} > 200$)

| ID | RPN | Primary Root Cause | Engineered Mitigation Strategy | Verification / Gate |
| :--- | :---: | :--- | :--- | :--- |
| **FM-013** | **252** | CDC throughput lag / DB WAL stalls | Partition outbox tables by shard; cap batch size; alert when `debezium_streaming_lag_ms > 2000`; route poison events to DLQ. | `LT-002` & `LT-007` lag checks |
| **FM-015** | **252** | Distributed quota state drift | Enable Kong local sliding-window fallback when Redis RTT spikes; enforce per-IP/token hard caps at edge. | `LT-003` burst test |
| **FM-011** | **245** | Unbounded concurrent writes to one key | Add per-account concurrency limiter, idempotent retry caps, and explicit `409 OCC_CONFLICT_EXHAUSTED` telemetry. | `LT-008` hot-partition test |
| **FM-012** | **240** | Slow queries holding server connections | Enforce `statement_timeout = 800ms` on `p2p_tx_pool`; isolate `settlement_pool`; alert on `pgbouncer_pools_cl_waiting`. | `LT-003` & chaos pool test |
| **FM-016** | **240** | Blocking metadata/shard moves | Restrict rebalancing to maintenance windows; throttle `citus.max_adaptive_executor_time`; abort on p99 breach. | Staging rebalance drill |
| **FM-014** | **224** | Host clock drift across nodes | Enforce `chrony` / AWS Time Sync Service monitoring with host-level alerts at $\Delta t > 5\text{ ms}$; rely on DB sequences for ordering. | Node exporter drift alert |
| **FM-017** | **216** | Non-idempotent downstream reversal | Require `txn_id` + activity deduplication keys; run hourly ledger-vs-Saga balance reconciliation with PagerDuty escalation. | Automated ledger audit |
| **FM-018** | **216** | Unvalidated DDL/config rollout | Block merges without backward-compatible migration checks; run 5% canary bake with automatic p99/error rollback. | CI/CD canary gate |

---

## 4. Chaos Engineering Experiments (Top 5 Failure Modes)

| Rank / ID | Hypothesis | Blast Radius | Success Criteria | Rollback Procedure |
| :--- | :--- | :--- | :--- | :--- |
| **1. FM-013** (RPN 252) | Throttling Debezium/Kafka egress for 3m will isolate lag in the outbox without blocking `POST /payments` commits. | Outbox CDC connectors, Kafka consumer lag, `CB-NOTIFY` | Core payment `p99 < 100ms`; zero dropped DB commits; lag drains to `< 500ms` within 5m of recovery. | Restore CDC egress rule; verify DLQ has zero unreviewed errors; confirm outbox compaction. |
| **2. FM-015** (RPN 252) | Inducing Redis quota-sync latency will trigger Kong local fallback rate-limiting and keep workers under 80% CPU. | Kong Gateway quota tier, `bh-cache-io` | Error rate `< 1%` (excluding intentional `429`s); zero upstream `502` storms; recovery in `< 30s`. | Re-enable Redis quota sync; clear synthetic burst rules; verify gateway metrics normalize. |
| **3. FM-011** (RPN 245) | Driving 5,000 TPS onto a single account will contain OCC conflicts to that shard while healthy shards stay `< 100ms` p99. | Target shard, `p2p_tx_pool`, hot-account callers | Zero double-debits or ledger imbalances; healthy shard `p99 < 100ms`; `Σ debits == Σ credits`. | Stop hot-key generator; drain pending retries; run post-test SQL ledger reconciliation. |
| **4. FM-012** (RPN 240) | Injecting a `1.5s` lock hold on a non-critical pool will trip `statement_timeout` without starving `p2p_tx_pool`. | `settlement_pool` / secondary DB pool, queued batch jobs | `POST /payments` `p99 < 100ms`; `p2p_tx_pool` wait queue stays bounded; zero primary failover. | Terminate synthetic lock query; verify `pg_stat_activity` active locks clear; resume batch worker. |
| **5. FM-016** (RPN 240) | Triggering a throttled shard move during moderate load will preserve write availability with bounded p99 impact. | 2 logical shards during rebalance, Citus coordinator | Zero failed commits; `p99 < 130ms` during move and `< 100ms` post-move; `citus_rebalance_status()` clean. | Cancel active rebalance task; verify shard placement consistency; re-run in maintenance window. |