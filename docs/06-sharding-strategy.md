# Sharding Strategy & Capacity Sizing

## 1. Executive Summary

This document defines the horizontal sharding strategy for PayScale's **PostgreSQL + Citus** ledger tier (aligned with `ADR-002` and `ADR-003`), targeting **12,000+ sustained TPS**, **24,000 TPS burst headroom**, **sub-100ms p99 latency**, **99.99% availability**, **RBI India data localization** (`ap-south-1` Mumbai primary, `ap-south-2` Hyderabad warm DR), and the **$45,000/month** infrastructure budget.

The chosen design uses **64 logical hash shards** keyed by **`account_id`**, co-located across **8 active Citus worker nodes** (each paired with a synchronous AZ standby for `RPO = 0`), with **Citus Two-Phase Commit (2PC)** for cross-shard transfers and **Temporal Saga compensations** for recovery.

---

## 2. Shard Key Analysis

| Dimension | `account_id` Hash (Selected) | `user_id` Hash | Geographic (`region` / `state`) |
| :--- | :--- | :--- | :--- |
| **Uniformity** | High across retail wallets; moderate Zipfian skew on mega-merchants. | High for single-wallet users; multi-account merchants still cluster. | Poor; metro/festive spikes create severe hot shards and idle nodes. |
| **Co-Location Fit** | Best match for `accounts`, `ledger_entries`, and `merchant_settlements`. | Extra routing/joins for dedicated clearing or sub-account lookups. | Poor locality for cross-city P2P and settlement flows. |
| **Cross-Shard Rate** | High for distinct-account P2P transfers; handled by Citus 2PC + OCC. | Lower for intra-user moves; still cross-shard for merchant/P2P traffic. | High 2PC overhead on inter-region payments. |
| **RBI Compliance** | Enforced via VPC/region pinning (`ap-south-1` / `ap-south-2`). | Enforced via VPC/region pinning. | Redundant; regional isolation already satisfies data residency. |

* **Why `account_id` wins:** Co-locating `accounts`, `ledger_entries`, and `merchant_settlements` keeps account-scoped reads and OCC balance updates (`version` checks) aligned with the shard routing key while preserving independent rebalancing.
* **Why `user_id` & geographic lose:** `user_id` does not eliminate merchant concentration, and geographic keys introduce unnecessary imbalance without adding compliance value beyond Indian region placement.

---

## 3. Data Distribution Uniformity Simulation

In production payment traffic, consumer accounts approximate uniform hashing while merchant/clearing accounts follow a **Zipfian skew** (where a small fraction of accounts absorb a disproportionate share of volume).

* **Uniform Consumer Baseline (64 logical shards, 8 workers):**
  * Expected mean share per logical shard: `1 / 64 = 1.56%` (`12.5%` per worker).
  * Under clean hash routing, variance stays tight (~`+/- 8–12%` relative jitter at moderate sample sizes), keeping worker CPU and IOPS balanced.
* **Skewed Merchant / Clearing Overlay:**
  * Even if consumer traffic is balanced, high-volume merchant or settlement clearing IDs can push a single logical shard to `3x–5x` its fair share during flash sales.
  * **Mitigations:**
    1. **Sub-account / bucket salting** (`shard_bucket` `0..63` or clearing-account bucketing) for mega-merchants.
    2. **Optimistic Concurrency Control (OCC)** with bounded jittered retries (`2–8ms`, max 3 retries) instead of long pessimistic lock queues.
    3. **Async offload** of non-critical reads and analytics to Kafka consumers and read replicas.

---

## 4. Shard Count & Capacity Sizing Math (12,000 TPS + Headroom)

| Parameter | Formula / Assumption | Target Value |
| :--- | :--- | :--- |
| **Sustained TPS** | Baseline SLA target | `12,000 TPS` |
| **Burst TPS (2x Headroom)** | Flash-sale / peak spike budget | `24,000 TPS` |
| **Logical Shards** | Citus hash space (`account_id`) | `64 shards` |
| **Active Worker Nodes** | Co-located PostgreSQL + Citus primaries | `8 workers` (`8 shards / worker`) |
| **Sustained Load / Shard** | `12,000 / 64` | `~187.5 TPS` |
| **Sustained Load / Worker** | `12,000 / 8` | `1,500 TPS` |
| **Burst Load / Shard** | `24,000 / 64` | `~375 TPS` |
| **Burst Load / Worker** | `24,000 / 8` | `3,000 TPS` |
| **Failover Margin (1 AZ / Node Lost)** | Re-routed load across remaining capacity (`~50–60%` target steady ceiling) | Safe with pre-warmed pools & OCC |

* **Why 64 logical on 8 physical:** Decouples logical routing from hardware. When traffic exceeds the 8-worker envelope, Citus rebalances logical shards onto additional workers in `ap-south-1` without rewriting application keys.

---

## 5. Cross-Shard Transaction Protocol

1. **Fast Path (Intra-Shard / Co-Located):** Single-shard operations commit locally with ACID guarantees and OCC (`balance_minor`, `reserved_minor`, `version`).
2. **Cross-Shard P2P Transfer (Citus 2PC):**
   * **Prepare phase:** Coordinator/shards validate balances, OCC versions, and constraints and lock involved rows.
   * **Commit/Abort phase:** Both participants commit atomically on quorum/ack; any prepare failure aborts both sides before durable visibility.
   * **Outbox atomicity:** Ledger mutations and `transaction_events` outbox rows commit in the same transactional boundary so Debezium CDC emits events (`payment.completed` / `payment.failed`) only after durability.
3. **Saga Compensation & Recovery:**
   * If a downstream step times out or fails post-debit, the **Transaction Orchestrator** executes deterministic compensating reversals (`payment.compensated` / offsetting ledger entries) rather than leaving partial balances.
   * Idempotency keys (`Redis` TTL + `transactions` uniqueness) and bounded OCC retries prevent duplicate debits during client or gateway retries.

---

## 6. Operational Guardrails & Compliance

* **Rebalancing:** Run shard moves during off-peak windows with PgBouncer drain/reconnect tolerances and lag alarms.
* **Observability:** Track per-shard p99 commit latency, OCC retry rates, 2PC prepared-transaction age, and Kafka outbox lag in Prometheus/Grafana.
* **Residency & Security:** All shards, synchronous standbys, WAL archives, and DR replicas stay inside India (`ap-south-1` / `ap-south-2`) with TLS 1.3 and KMS encryption.
