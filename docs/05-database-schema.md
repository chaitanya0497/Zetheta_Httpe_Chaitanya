# Database Schema, Indexing & Partitioning Strategy

## 1. Schema & Co-Location Overview

The PayScale database tier runs **PostgreSQL + Citus** inside AWS `ap-south-1` (Mumbai) with synchronous multi-AZ standbys (`RPO = 0`) and warm DR in `ap-south-2` (Hyderabad), satisfying RBI data localization requirements.

* **Distributed / Co-Located Tables:** `accounts` is distributed by `account_id`. `transactions` (distributed by `payer_account_id`), `ledger_entries` (distributed by `account_id`), and `merchant_settlements` (distributed by `merchant_account_id`) are **co-located with `accounts`** so intra-shard balance checks, double-entry postings, and settlement reads avoid cross-node network hops.
* **Independent Distributed Tables:** `users` (`user_id`), `transaction_events` (`aggregate_id`), and `notification_log` (`recipient_user_id`).
* **Reference Table:** `fraud_rules` is replicated across worker nodes so risk evaluation joins/lookups do not trigger scatter-gather traffic.
* **Immutability Enforcement:** `ledger_entries` blocks `UPDATE` and `DELETE` via `fn_prevent_mutation()`, while `users`, `accounts`, `transactions`, `fraud_rules`, and `merchant_settlements` maintain `updated_at` triggers and `version` columns for Optimistic Concurrency Control (OCC).

---

## 2. Indexing Strategy & Justification

Every index in the DDL is scoped to a concrete OLTP, reconciliation, or retry access pattern—avoiding redundant secondary indexes that slow down 12,000+ TPS (24,000 TPS burst) writes.

| Table | Index Name | Indexed Columns / Predicate | Justification & Workload Served |
| :--- | :--- | :--- | :--- |
| `users` | `pk_users` | `(user_id)` | Primary key point lookups during auth, KYC checks, and account provisioning. |
| `users` | `uq_users_external_ref` | `(external_ref)` | Enforces 1:1 mapping with upstream identity/onboarding systems and prevents duplicate profiles. |
| `users` | `uq_users_email_hash` | `(email_hash)` | Deduplicates users using deterministic salted hashes without storing plaintext PII in index keys. |
| `users` | `idx_users_kyc_active` | `(kyc_status, is_active)` | Supports compliance filtering and operational queries for active/suspended KYC cohorts. |
| `accounts` | `pk_accounts` | `(account_id)` | Citus shard routing key and primary lookup for OCC balance reads/updates (`version` checks). |
| `accounts` | `idx_accounts_user_id` | `(user_id)` | Fast retrieval of all consumer/merchant accounts owned by a user (wallet home screen, limit checks). |
| `accounts` | `idx_accounts_type_status` | `(account_type, status)` | Enables targeted scans of active `MERCHANT` or `CLEARING` accounts during batch operations. |
| `transactions` | `pk_transactions` | `(transaction_id, created_at)` | Partition-aligned primary key required by PostgreSQL declarative range partitioning on `created_at`. |
| `transactions` | `uq_transactions_idempotency` | `(idempotency_key, created_at)` | Database-level safety net against duplicate commits if Redis idempotency keys expire or fail over. |
| `transactions` | `idx_txn_payer_created` | `(payer_account_id, created_at DESC)` | Powers recent outgoing payment history and co-located shard-pruned statement queries. |
| `transactions` | `idx_txn_payee_created` | `(payee_account_id, created_at DESC)` | Supports merchant/payee incoming transaction feeds and dispute lookups. |
| `transactions` | `idx_txn_status_created` | `(status, created_at DESC)` | Accelerates ops dashboards and Saga recovery scans for `INITIATED`, `FAILED`, or `COMPENSATED` rows. |
| `ledger_entries` | `pk_ledger_entries` | `(entry_id, created_at)` | Partition-aligned primary key enforcing uniqueness on immutable double-entry postings. |
| `ledger_entries` | `idx_ledger_txn` | `(transaction_id, created_at)` | Verifies debit/credit conservation (`SUM = 0`) for a given payment during audits and investigations. |
| `ledger_entries` | `idx_ledger_account_ts` | `(account_id, created_at DESC)` | Co-located index for account passbooks, running balance checks, and settlement window slicing. |
| `transaction_events` | `pk_txn_events` | `(event_id, created_at)` | Partition-aligned primary key for transactional outbox rows. |
| `transaction_events` | `idx_events_unpublished` | `(created_at) WHERE published_at IS NULL` | High-selectivity partial index so Outbox/CDC relays find pending events in `O(1)` without indexing acked rows. |
| `transaction_events` | `idx_events_aggregate` | `(aggregate_id, created_at DESC)` | Traces the full event emission history for a single transaction or Saga aggregate. |
| `fraud_rules` | `pk_fraud_rules` | `(rule_id)` | Reference-table primary key for rule management and versioned updates. |
| `fraud_rules` | `uq_fraud_rules_code` | `(rule_code)` | Prevents duplicate rule definitions across deployments. |
| `fraud_rules` | `idx_fraud_rules_enabled` | `(is_enabled, rule_type)` | Filters active scoring rules quickly during policy refreshes. |
| `merchant_settlements` | `pk_merchant_settlements` | `(settlement_id, created_at)` | Partition-aligned primary key for settlement batch records. |
| `merchant_settlements` | `uq_settlement_batch_merchant` | `(settlement_batch_id, merchant_account_id, created_at)` | Guarantees idempotent merchant payout generation per settlement window. |
| `merchant_settlements` | `idx_settlement_merchant_ts` | `(merchant_account_id, created_at DESC)` | Supports merchant payout history and co-located shard queries. |
| `merchant_settlements` | `idx_settlement_status` | `(status, created_at DESC)` | Isolates `RETRY_HOLD` and `DISCREPANCY` batches for finance operations. |
| `notification_log` | `pk_notification_log` | `(notification_id, created_at)` | Partition-aligned primary key for delivery audit records. |
| `notification_log` | `idx_notif_user_ts` | `(recipient_user_id, created_at DESC)` | Retrieves per-user delivery receipts and support timelines. |
| `notification_log` | `idx_notif_status_retry` | `(status, created_at) WHERE status IN ('QUEUED', 'FAILED')` | Compact partial index for retry workers; excludes high-volume `DELIVERED` rows. |

---

## 3. Time-Based Partitioning Strategy (`transactions` & `ledger_entries`)

### Partition Key & Granularity
Both `transactions` and `ledger_entries` use **declarative `RANGE` partitioning on `created_at`** with **monthly partitions** (e.g., `transactions_2026_12`, `ledger_entries_2026_12`), paired with time-ordered `UUIDv7` identifiers where applicable:

* **Why Monthly Ranges:** Monthly partitions balance DDL/metadata overhead against partition-pruning efficiency. At 12,000 TPS sustained (with bursts to 24,000 TPS), daily partitions create unnecessary planner/lock churn across Citus shards, whereas yearly partitions grow too large for fast `VACUUM` and index maintenance.
* **Composite Primary Keys:** Including `created_at` in `(transaction_id, created_at)` and `(entry_id, created_at)` satisfies PostgreSQL's partition constraint rules while keeping uniqueness local to each time slice.
* **Shard + Partition Interaction:** In Citus, each distributed worker shard holds its own local monthly child partitions, allowing queries with a `created_at` predicate to prune both irrelevant shards and cold partitions.

### Partition Lifecycle, Retention & Archival
1. **Pre-Creation (Rolling Window):** Provision partitions at least **2–3 months ahead** via automation (`pg_partman` or scheduled migration jobs) so midnight UTC/IST rollovers never block inserts.
2. **Hot Tier (0–90 Days):** Keep the current and prior 2–3 monthly partitions on high-IOPS NVMe/GP3 storage in `ap-south-1` for live user statements, chargebacks, and active reconciliation.
3. **Warm / Cold Archival (90+ Days):**
   * Export aged monthly partitions as compressed Parquet/CSV snapshots (verified by checksum) into RBI-compliant object storage (`ap-south-1` with WORM/Object Lock for `ledger_entries` auditability).
   * Detach or drop old partitions from the active OLTP parent table after reconciliation sign-off to keep working-set buffer cache hit ratios high.
4. **Operational Guardrails:**
   * Always maintain a `DEFAULT` or monitoring alert on partition-boundary coverage so out-of-range writes fail loudly instead of silently landing in an unindexed catch-all partition.
   * Run `VACUUM (ANALYZE)` on active partitions during off-peak windows and monitor bloat/dead tuples per shard.
