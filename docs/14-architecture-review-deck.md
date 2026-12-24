# Architecture Review Board (ARB) Deck (`docs/14-architecture-review-deck.md`)

## Slide 1 — Title & Mandate
* **System:** High-Throughput Transaction Processing Engine (HTTPE, Project `463549A`)
* **Compliance & Topology:** PCI-DSS v4.0, RBI data localization; Primary in **AWS `ap-south-1` (Mumbai)**, Warm DR in **`ap-south-2` (Hyderabad)**
* **Targets:** 12,000 TPS sustained (24,000 TPS burst), **`p99 < 100 ms`**, **`RPO = 0`** intra-region, **\$45,000/month** budget ceiling

## Slide 2 — End-to-End Architecture & Data Flow
* **Edge & Security:** AWS NLB + Kong Gateway (TLS 1.3, JWT/JWKS, rate limiting)
* **State & Coordination:** Redis Cluster (idempotency/cache), Temporal (Saga orchestration), ONNX Fraud Service
* **Persistence & Streaming:** PostgreSQL 16 + Citus (64 shards, Patroni/etcd, PgBouncer) $\rightarrow$ Outbox / Debezium CDC $\rightarrow$ Kafka (KRaft)

## Slide 3 — Critical Path Performance Budget (`p99 < 100 ms`)
* **Core Processing Sum:** **32–55 ms** across 9 stages (Gateway 3–5 ms, JWT 2–3 ms, Redis 1–2 ms, Fraud 10–15 ms, DB Read 3–5 ms, Logic 1–2 ms, DB Write 8–15 ms, Event/Outbox 2–5 ms, Serialization 2–3 ms)
* **Reserved Headroom:** **45–68 ms** for OCC retries, sync WAL flush jitter, PgBouncer queueing, and tail-sampled OTel traces
* **Out-of-Budget Async:** Notifications, merchant settlements, Saga compensations, and cross-region DR replication

## Slide 4 — Resilience: Circuit Breakers, Bulkheads & Retries
* **7 FSM Circuit Breakers:** `CB-FRAUD`, `CB-NOTIFY`, `CB-DB-PRIMARY`, `CB-DB-REPLICA`, `CB-CACHE`, `CB-EXCHANGE`, `CB-SETTLEMENT`
* **Bulkhead Isolation:** Worker quotas (`bh-p2p-commit` at 45%) + PgBouncer pool partitioning (`p2p_tx_pool`, `ledger_ro_pool`, `settlement_pool`)
* **Retry Discipline:** Exponential backoff with full jitter, `Idempotency-Key` + payload fingerprints, strict non-retryable `4xx` exclusions

## Slide 5 — Capacity & Cost Validation (\$45K/mo Ceiling)
| Tier | Throughput | Instances | Est. On-Demand | Est. RI / Savings Plan | ARB Verdict |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Current** | 1,200 TPS | 24 | \$11,520/mo | \$8,150/mo | **Approved** |
| **Target** | 12,000 TPS | 61 | \$40,850/mo | \$29,400/mo | **Approved** (within ceiling) |
| **2× Burst** | 24,000 TPS | 108 | \$81,400/mo | \$56,200/mo | **Burst-Only** (no 24/7 reserve) |

* **Levers:** 1Y/3Y RIs & Savings Plans, Graviton right-sizing, Spot for non-critical/load runners, S3 Glacier lifecycle

## Slide 6 — Top Risks & FMEA Highlights ($\text{RPN} > 200$)
* **24 Failure Modes Evaluated:** 8 exceed RPN 200 (`FM-013` CDC lag 252, `FM-015` quota desync 252, `FM-011` hot-shard OCC 245, `FM-012` pool exhaustion 240, `FM-016` rebalance locks 240, `FM-014` clock skew 224, `FM-017`/`018` Saga & DDL risks 216)
* **Controls:** Outbox partitioning, Kong local fallback, per-account throttling, `statement_timeout = 800ms`, canary gates

## Slide 7 — Verification Plan: Load & Chaos Suites
* **8 Load Scenarios (`LT-001`–`LT-008`):** Baseline (1.2K), Target (12K), Burst (18K), 4h Soak (9.6K), Ramp-Up (0–15K), Failover Under Load (`LT-006`), Mixed (`LT-007`), Hot Partition (`LT-008`)
* **Chaos Drills:** 6 fault-injection experiments + top-5 FMEA chaos hooks with automated abort thresholds and SQL ledger reconciliation ($\sum \text{debits} = \sum \text{credits}$)

## Slide 8 — Decision Requested & Immediate Next Steps
* **Ask:** Conditional ARB sign-off for **12,000 TPS staging execution** and **RI/SP commitment** after `LT-002` / `LT-004`
* **Next 2 Weeks:** Run k6 `LT-002`, `LT-006`, `LT-007`; execute `FM-011`–`FM-016` game-day drills; finalize OpenAPI edge-case schemas & CI lint gates