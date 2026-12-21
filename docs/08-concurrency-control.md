# Concurrency Control, Correctness & Distributed Locking 

## 1. Purpose & Scope

This specification defines the concurrency-control architecture for PayScale's high-throughput transaction processing engine (Project Code: `463549A`), pairing `pseudocode/occ-balance-update.py` and `pseudocode/saga-orchestrator.py` with PostgreSQL + Citus (`ap-south-1` Mumbai primary, `ap-south-2` Hyderabad warm DR). It covers:

* Formal correctness proofs for **Optimistic Concurrency Control (OCC)** against double-spend and write-skew anomalies.
* Distributed locking with **monotonic fencing tokens** for lease-guarded mutations and rebalancing.
* Per-query **transaction isolation level** selection across OLTP, settlement, and reconciliation workloads.

---

## 2. Formal Correctness Argument for OCC

### System Model & Invariants
Let each account $a \in \text{Accounts}$ have state $(b_a, r_a, v_a, f_a)$ representing `balance_minor`, `reserved_minor`, OCC `version`, and `fencing_token`. Every transfer $T$ debits payer $p$ by $\Delta > 0$ and credits payee $q$ by $\Delta > 0$, emitting matching `DEBIT` and `CREDIT` rows in `ledger_entries` and one `transaction_events` outbox row.

**Safety Invariants:**
1. **Non-negativity & reservation safety:** $b_a \ge 0$, $r_a \ge 0$, and $b_a - r_a \ge 0$ after every committed mutation.
2. **Conservation of funds:** For any closed set of accounts and settled transfers, $\sum \Delta b_a = 0$ (modulo explicit fee/clearing postings).
3. **Version monotonicity:** Every successful mutation strictly increments $v_a \leftarrow v_a + 1$.

### Theorem 1: Prevention of Double-Spend (Lost Updates)
Suppose two concurrent transactions $T_1$ and $T_2$ observe the same snapshot $(b_p, r_p, v_p)$ for payer $p$ with $b_p - r_p < 2\Delta$ but $b_p - r_p \ge \Delta$. Both attempt `cas_update_account` with `WHERE account_id = p AND version = v_p AND balance_minor >= delta + reserved_minor` and `SET version = v_p + 1`.

* **Proof:** Under PostgreSQL's per-row write lock acquired at statement execution time (even under `REPEATABLE READ`), only one of $T_1$ or $T_2$ can satisfy `version = v_p` and mutate the tuple to $(b_p - \Delta, r_p, v_p + 1)$. The second transaction evaluates `version = v_p` against the updated tuple, which fails (`0` rows affected), raises `OccConflictError`, and rolls back. On retry, it re-reads $b_p' = b_p - \Delta$; if $b_p' - r_p < \Delta$, it terminates with `INSUFFICIENT_FUNDS`. Thus at most one spend of $\Delta$ can commit. $\blacksquare$

### Theorem 2: Prevention of Write-Skew & Limit-Bypass Anomalies
Consider two concurrent transactions $T_1, T_2$ that read a shared aggregate constraint (e.g., daily debit ceiling $L$ or joint-reserve capacity) and plan disjoint writes that together violate $L$.

* **Proof:** Under `REPEATABLE READ` combined with atomic CAS on the governing account's `version` and `balance_minor` predicates—and for cross-account/aggregate caps, serializable validation or dedicated reservation/bucket counters inside the same ACID commit—concurrent conflicting writers cannot both observe stale preconditions and commit. Any serialization failure (`SQLSTATE 40001`) or OCC mismatch aborts and forces a fresh snapshot read before retry, eliminating write-skew across co-located shards. For cross-shard transfers, Citus 2PC ensures both prepare phases succeed or both abort. $\blacksquare$

---

## 3. Distributed Locking & Fencing Tokens

OCC is the default for `accounts` mutations because it avoids pessimistic lock queues under 12,000–24,000 TPS. Distributed leases with **monotonic fencing tokens** are restricted to non-ledger coordination boundaries:

* **Where Used:** Shard rebalancing/drain coordinators, Saga recovery workers reclaiming stalled `COMPENSATING` workflows, and settlement batch windows (`settlement_batch_id`).
* **Token Generation:** Acquire a lease with a strictly increasing `fencing_token` from a strongly consistent coordination source (e.g., etcd/ZooKeeper epoch or DB sequence-backed lease table), never wall-clock timestamps.
* **Storage-Layer Enforcement:** Pass `fencing_token` into `cas_update_account` / lease-guarded state transitions; reject any write where `req.fencing_token < account.fencing_token` with `STALE_FENCING_TOKEN` (`ERRCODE` / `ErrorCode.STALE_FENCING_TOKEN`). This defeats split-brain GC pauses and network partitions even if a prior lock holder wakes up late.

---

## 4. Isolation Level Selection by Query Type

| Query / Workload Type | Isolation Level | Rationale & Trade-off |
| :--- | :--- | :--- |
| **P2P OCC Transfer & Ledger Commit** | `REPEATABLE READ` | Prevents non-repeatable reads inside the transfer tx; paired with CAS `version` check and `40001` retry loop to block double-spend and lost updates. |
| **Idempotency Lookup & Insert** | `READ COMMITTED` / Atomic `INSERT ... ON CONFLICT` | Minimizes lock contention at the DB boundary; uniqueness constraint guarantees single-winner semantics. |
| **Balance / Wallet Read (Hot Path)** | `READ COMMITTED` (or Redis cache) | Fast non-blocking reads; acceptable for display UI when paired with OCC re-verification at debit time. |
| **Daily Limit / Aggregate Cap Check** | `REPEATABLE READ` (or `SERIALIZABLE` on cap table) | Prevents concurrent racing debits from over-subscribing shared spending caps. |
| **Batch Merchant Settlement Slicing** | `REPEATABLE READ` (on read replica) | Consistent point-in-time snapshot across `ledger_entries` chunks without blocking live OLTP shards. |
| **Reconciliation & Audit Scans** | `READ COMMITTED` / Analytics DB | Avoids long-held snapshot bloat and `VACUUM` stalls on active monthly partitions. |
