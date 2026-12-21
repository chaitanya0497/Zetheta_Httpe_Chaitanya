# ADR-003: Use Hash-Sharded account_id Co-Location with Citus Two-Phase Commit and Saga Compensations

## Status
Accepted

## Context
PayScale's transaction engine must sustain 12,000+ TPS and absorb 24,000 TPS burst spikes within a 100ms p99 latency budget, 99.99% availability, and a $45,000/month infrastructure ceiling. In our PostgreSQL + Citus ledger (ADR-002), `accounts`, `transactions`, `ledger_entries`, and `merchant_settlements` scale horizontally across worker nodes only if their shard key balances traffic uniformly and minimizes cross-node coordination.

During prior sharding analysis, we evaluated `account_id`, `user_id`, and geographic keys. Consumer wallets are reasonably distributed, but merchant and clearing accounts exhibit heavy Zipfian skew where top accounts can amplify lock contention and degrade tail latency. At 12,000 TPS sustained (assuming 24,000 TPS peak headroom, ~20–24k write operations/sec including double-entry updates and outbox rows, and ~50–60% target utilization per shard), naive shard counts risk either hot-shard saturation or excessive cross-shard fan-out. Furthermore, because P2P transfers routinely span two distinct accounts, our architecture must define deterministic transaction routing for both intra-shard and cross-shard mutations.

## Decision
We will shard the core distributed ledger using **consistent hash partitioning on `account_id` with Citus co-location** across **64 logical shards** mapped onto **8 physical PostgreSQL + Citus worker nodes** (plus synchronous AZ standbys for `RPO = 0` failover), paired with **Citus Two-Phase Commit (2PC)** for cross-shard balance transfers and **Temporal Saga compensations** for multi-step recovery.

**Sizing & Headroom Configuration:**
* **Logical vs. Physical Shards:** 64 logical hash shards (`shard_bucket` 0–63) co-located across 8 active worker nodes (~8 logical shards per worker), supporting future resharding without schema rewrites.
* **Throughput Math:** At 12,000 TPS sustained, average load is ~187.5 TPS per logical shard (~1,500 TPS per worker). Sizing for 24,000 TPS burst (~375 TPS/shard, ~3,000 TPS/worker) leaves ~2x burst headroom and ~50% steady-state utilization margin for failover and compaction.
* **Hot-Account Mitigation:** High-volume merchant/clearing accounts use sub-account bucketing or `OCC` (`version` checks) with bounded jittered retries; cross-shard P2P transfers execute 2PC within Citus when both shards are healthy, falling back to Saga compensation on timeout.

## Alternatives Considered
We compared `account_id`, `user_id`, and geographic shard keys across skew resilience, co-location efficiency, and operational fit:

| Evaluation Factor | `account_id` Hash (Selected) | `user_id` Hash | Geographic (`region`/`state`) |
| :--- | :--- | :--- | :--- |
| **Distribution Uniformity** | High across consumer accounts; moderate Zipf skew on mega-merchants (mitigated via bucketing). | High for retail users; multi-account merchants still concentrate traffic on few IDs. | Poor; severe regional/metro skew creates hot shards and underutilized nodes. |
| **Ledger Co-Location** | Native co-location for `accounts`, `ledger_entries`, and `merchant_settlements`. | Requires extra joins/routing when querying specific settlement or clearing accounts. | Poor intra-shard locality for cross-city P2P transfers. |
| **Cross-Shard Txn Rate** | High for P2P across distinct accounts; handled by Citus 2PC + OCC. | Lower for same-user transfers; still cross-shard for P2P/merchant flows. | Very high cross-shard 2PC overhead on inter-region payments. |
| **Compliance Alignment** | Enforced at cluster/region boundary (`ap-south-1` / `ap-south-2`). | Enforced at cluster/region boundary. | Redundant; RBI residency is already satisfied by regional pinning. |

**Reasons for Rejection:**
* **`user_id` Sharding:** Adds indirection for account-level locking and settlement queries without eliminating merchant concentration.
* **Geographic Sharding:** Creates severe traffic imbalance during regional campaigns and duplicates regional governance already handled by AWS `ap-south-1` / `ap-south-2` placement.

## Consequences
**Positive Outcomes:**
* Preserves fast single-shard ACID commits for account-scoped operations and clear 2x burst headroom at 24,000 TPS.
* Keeps logical-to-physical shard rebalancing non-disruptive as worker capacity expands.
* Standardizes failure recovery via OCC version guards, Citus 2PC, and Saga compensating entries.

**Trade-offs & Risks:**
* **Cross-Shard 2PC Latency:** Inter-account P2P transfers spanning two shards incur two-phase commit round-trips and lock coordination overhead, raising p99 risk under extreme contention.
* **Skewed Merchant Shards:** Extreme merchant bursts can still saturate a single worker's CPU/IOPS unless paired with clearing-account bucketing and queue throttling.
* **Accepted Technical Debt:** Analytical cross-merchant reporting cannot run directly on OLTP shards and relies on Kafka/analytics pipelines.

## Compliance
All 64 logical shards, physical worker nodes, synchronous standbys, and WAL replicas remain strictly inside AWS `ap-south-1` (Mumbai) with warm DR in `ap-south-2` (Hyderabad), preserving **RBI Data Localization** mandates. Shard routing metadata carries no unencrypted PII, ledger mutations remain append-only with `version` concurrency checks for **PCI-DSS v4.0** integrity, and cross-shard 2PC/Saga logs support deterministic audit reconstruction.
