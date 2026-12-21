# Message Queue Topology & Event Streaming Design 

## 1. Overview & Operational Scope

This document specifies the **Apache Kafka** event streaming topology for PayScale's transaction processing engine (Project Code: `463549A`), aligned with `ADR-001` and `ADR-003`. All brokers, NVMe/EBS volumes, MirrorMaker 2 streams, and tiered S3 archives operate within **AWS `ap-south-1` (Mumbai)** with warm DR in **`ap-south-2` (Hyderabad)** to satisfy **RBI data localization** requirements within the **$45,000/month** budget ceiling.

* **Throughput Targets:** 12,000+ sustained TPS; 24,000 TPS flash-sale bursts.
* **Durability Guarantees:** `replication.factor=3`, `min.insync.replicas=2`, `acks=all`, and `enable.idempotence=true`.
* **Cluster Baseline:** 6 KRaft-mode broker nodes across 3 AZs (`AZ-1a`, `AZ-1b`, `AZ-1c`), supporting 48-partition hot streams and isolated retry/DLQ topics.

---

## 2. Topic Architecture, Partition Counts, Keys & Retention

| Topic Name | Partitions | Partition Key Strategy | Cleanup Policy | Retention (Hot / Archival) | Primary Producers & Consumers |
| :--- | :---: | :--- | :--- | :--- | :--- |
| `payment.initiated` | `48` | `payer_account_id` (murmur2) | `delete` | 7d NVMe / 90d S3 | Prod: Orchestrator/Outbox • Cons: Fraud, Audit |
| `payment.completed` | `48` | `account_id` (murmur2) | `delete` | 7d NVMe / 90d S3 | Prod: Outbox CDC • Cons: Notification, Recon, Audit |
| `payment.failed` | `48` | `payer_account_id` (murmur2) | `delete` | 7d NVMe / 90d S3 | Prod: Outbox CDC • Cons: Notification, Audit |
| `payment.compensated` | `48` | `payer_account_id` (murmur2) | `delete` | 7d NVMe / 90d S3 | Prod: Orchestrator/Outbox • Cons: Recon, Audit |
| `ledger.posted` | `48` | `account_id` (murmur2) | `delete` | 14d NVMe / 365d S3 WORM | Prod: Outbox CDC • Cons: Recon, Settlement, Audit |
| `settlement.batch.prepared` | `16` | `settlement_batch_id` | `delete` | 30d NVMe / 365d S3 | Prod: Settlement Svc • Cons: Audit, Ops |
| `settlement.completed` | `16` | `merchant_account_id` | `delete` | 30d NVMe / 365d S3 | Prod: Settlement Svc • Cons: Analytics, Notification |
| `settlement.discrepancy.detected` | `8` | `settlement_batch_id` | `compact,delete` | 90d NVMe / WORM | Prod: Settlement Svc • Cons: Recon, Alerting |
| `notifications.retry.1m` | `24` | `recipient_user_id` | `delete` | 3d NVMe | Prod: Notification Svc • Cons: Delayed Retry Worker |
| `notifications.retry.5m` | `24` | `recipient_user_id` | `delete` | 3d NVMe | Prod: Notification Svc • Cons: Delayed Retry Worker |
| `notifications.dlq` | `12` | `transaction_id` | `compact,delete` | 90d NVMe / S3 | Prod: Notification Svc • Cons: Replay Tooling |
| `ledger.recon.dlq` | `12` | `transaction_id` | `compact,delete` | 180d NVMe / WORM | Prod: Recon Svc • Cons: Finance Ops |
| `audit.compliance.dlq` | `12` | `event_id` | `compact,delete` | 365d+ WORM | Prod: Audit Svc • Cons: Compliance Ops |

### Key & Routing Guardrails
* **Co-Aligned Keys:** Keying `payment.completed` and `ledger.posted` by `account_id` preserves causal ordering per account and matches the 64-shard Citus hash space (`account_id` / `shard_bucket`).
* **Hot-Account Skew:** Mega-merchants with bursty settlement webhooks use dedicated `settlement_batch_id` or sub-account bucketing on non-ledger topics so one merchant cannot stall unrelated consumer partitions.

---

## 3. Consumer Group Topology & Processing Rate Calculations

To prevent rebalance storms and keep consumer lag bounded during 24,000 TPS bursts, consumer groups target **1:1 partition-to-consumer alignment** (or exact integer multiples up to `N = 48` instances on 48-partition topics using `CooperativeStickyAssignor`).

| Consumer Group | Subscribed Topics | Partitions | Instances (Steady / Burst) | Target Processing Rate / Instance | Aggregate Group Capacity | Max End-to-End Lag Budget |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `cg-fraud-features` | `payment.initiated` | `48` | `16` / `32` | 750 msg/s (burst 375–750) | 24,000+ msg/s | `< 500 ms` |
| `cg-notifications` | `payment.completed`, `payment.failed` | `48` | `24` / `48` | 500 msg/s (burst 500+) | 24,000+ msg/s | `< 2 s` |
| `cg-reconciliation` | `ledger.posted`, `payment.compensated` | `48` | `24` / `48` | 500 msg/s (burst 500+) | 24,000+ msg/s | `< 5 s` |
| `cg-audit-worm` | `payment.*`, `ledger.posted`, `settlement.*` | `48` | `16` / `24` | Batch 1,500+ msg/s | 36,000+ msg/s | `< 10 s` |
| `cg-settlement-ops` | `settlement.batch.prepared`, `settlement.discrepancy.*` | `16` | `4` / `8` | Batch / event-driven | 4,000+ msg/s | `< 30 s` |

### Alignment Math & Headroom Check
* **Steady-State (12,000 TPS):** Across 48 partitions, average per-partition arrival is `12,000 / 48 = 250 msg/s`. With 24 consumer instances (`2` partitions/instance), each instance needs `500 msg/s`.
* **Burst (24,000 TPS):** Per-partition arrival spikes to `500 msg/s`. Scaling to `48` instances (`1:1` alignment) holds per-instance load at `500 msg/s`, while `cg-audit-worm` uses micro-batching (`linger.ms=25`, `batch.size=256KB`) to absorb S3/WORM flush jitter.
* **Assignment Rule:** Never deploy more active consumers than partitions in a group (`instances <= partitions`), as excess consumers sit idle while increasing rebalance surface area.

---

## 4. Exactly-Once Semantics (EOS) via Outbox + CDC

End-to-end financial correctness combines **Transactional Outbox + Debezium CDC** on the write side with **idempotent consumers** on the read side:

1. **Atomic Local Commit:** `Payment Processing Service` writes `accounts` (OCC `version` increment), `transactions`, `ledger_entries`, and `transaction_events` (outbox row with `published_at IS NULL`) in a single ACID transaction inside PostgreSQL + Citus.
2. **CDC Capture & Producer Config:** Debezium tails the WAL and publishes to Kafka using `enable.idempotence=true`, `acks=all`, `max.in.flight.requests.per.connection=5`, and `compression.type=lz4` (transactional IDs enabled for multi-topic EOS sinks).
3. **Consumer Idempotency:** Every downstream consumer records processed `event_id` keys (with TTL/dedup table or Redis atomic check) before applying side effects (push/SMS dispatch, WORM write, or reconciliation upsert), guaranteeing at-most-once side effects even after offset rewinds or broker failovers.

---

## 5. Retry Policies & Dead Letter Queue (DLQ) Handling

### Bounded Retry Ladder
* **Tier 0 (Inline Transient):** Network/timeout errors during external calls retry in-process with jittered backoff (`100ms -> 250ms -> 500ms`, max 3 attempts).
* **Tier 1 (Delayed Retry Topics):** Persistent downstream failures (e.g., FCM/SMS throttling, merchant webhook `5xx`) are routed to `notifications.retry.1m` (header `x-retry-count`, `x-next-attempt-ts`), then `notifications.retry.5m` (exponential backoff with `+/- 20%` jitter, cap 5 total attempts).
* **Tier 2 (DLQ Isolation):** Exhausted events or schema/deserialization poison pills move immediately to `*.dlq` with mandatory headers: `x-original-topic`, `x-original-partition`, `x-original-offset`, `x-error-code`, `x-correlation-id`, and `x-failed-at`.

### Replay & Governance
* **Partition Isolation:** DLQ routing unblocks hot `account_id` partitions so one malformed payload never stalls settlement or compliance streams.
* **Controlled Replay:** Operators replay validated DLQ batches via a rate-limited replay job that re-injects original headers and enforces consumer idempotency; `audit.compliance.dlq` requires dual-approval and WORM checksum verification.
