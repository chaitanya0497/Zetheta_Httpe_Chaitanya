# ADR-005: Cache-Aside with Write-Through Idempotency and Event-Driven Invalidation for Redis Cluster

## Status
Accepted

## Context
PayScale's transaction processing engine (Project Code: `463549A`) must sustain 12,000+ TPS (24,000 TPS burst), sub-100ms p99 latency, and 99.99% availability inside a $45,000/month budget while keeping all data in India (`ap-south-1` Mumbai primary, `ap-south-2` Hyderabad warm DR). Serving every idempotency check, rate-limit counter, fraud velocity feature, and account-status lookup directly from PostgreSQL + Citus would exhaust connection pools and breach tail-latency budgets.

Conversely, treating Redis Cluster as an authoritative source of truth for balances introduces split-brain and financial-drift risk during evictions, failovers, or out-of-order Kafka deliveries. We need a deterministic caching and invalidation policy that keeps hot reads fast without ever overriding ACID ledger state.

## Decision
We will use **Cache-Aside (Lazy Loading) with jittered TTLs** for account metadata and read-heavy lookups, **atomic write-through/SET-NX records** for API idempotency keys (`24h` TTL) and rate limits, and **event-driven invalidation** triggered by Kafka `payment.*` / `settlement.*` consumers—while keeping **PostgreSQL + Citus** as the sole authoritative balance source.

**Configuration & Guardrails:**
* **Idempotency & Rate Limits:** Atomic `SET idemp:{key} IN_PROGRESS NX EX 86400` at API Gateway; updated to cached response payload on completion.
* **Account / Fraud Feature Cache:** Read-through on miss with `TTL = 30–300s` plus `+/- 15%` jitter to prevent stampedes; single-flight coalescing on hot keys.
* **Invalidation Path:** Downstream consumers invalidate/refresh `acct:{account_id}` upon `payment.completed` and `payment.compensated` events; if Redis is unavailable, gateways fall back to local rate limits and services fall back directly to Citus OCC reads (never serving stale balance authority).

## Alternatives Considered
We evaluated three cache synchronization strategies across staleness, complexity, and tail-latency impact:

| Evaluation Factor | Cache-Aside + Event Invalidation (Selected) | Write-Through Synchronous Cache | TTL-Only Blind Expiration |
| :--- | :--- | :--- | :--- |
| **Consistency Risk** | Low (DB authoritative; event heals hot keys). | Moderate (dual-write failure risk without 2PC). | High (up to full TTL window of stale balances/locks). |
| **Write-Path Latency** | Minimal (no extra cache hop inside OCC TX). | Higher (adds synchronous Redis write to critical path). | Minimal, but poor post-reversal UX. |
| **Stampede Resilience** | Strong with jitter + single-flight + OCC fallback. | Good on hits; failover complexity on writes. | Weak during synchronized TTL expiry bursts. |
| **Operational Fit** | Aligns with existing Outbox/CDC & Kafka topology. | Requires strict rollback handling on partial cache write. | Simple, but unsuitable for fraud velocity & reversals. |

**Reasons for Rejection:**
* **Write-Through Synchronous Cache:** Adds synchronous failure modes to the 20–30ms payment commit budget without providing ACID financial guarantees.
* **TTL-Only Expiration:** Leaves reversed or frozen accounts visible as active/funded too long during disputes and Saga compensations.

## Consequences
**Positive Outcomes:**
* Preserves sub-millisecond idempotency gating and fraud feature lookups without bloating OLTP database IOPS.
* Prevents permanent cache divergence after `payment.compensated` reversals and failover replays.
* Allows safe Redis failover/cold starts via direct Citus fallback.

**Trade-offs & Risks:**
* **Brief Eventual Staleness:** Non-authoritative balance reads can lag Kafka consumer processing by tens to hundreds of milliseconds during bursts.
* **Out-of-Order Invalidation:** Duplicate or reordered consumer events require version/timestamp guards (`version` check) so an older event cannot overwrite a newer cache entry.
* **Accepted Technical Debt:** Redis eviction metrics and consumer invalidation lag must be co-monitored in Prometheus/Grafana.

## Compliance
All Redis Cluster shards, replicas, and failover targets remain strictly within AWS `ap-south-1` (Mumbai) with warm DR provisioning in `ap-south-2` (Hyderabad), satisfying **RBI Data Localization**. Cache keys use opaque identifiers (`account_id`, hashed idempotency keys) with TLS in transit and no unencrypted PII or cardholder data under **PCI-DSS v4.0**.
