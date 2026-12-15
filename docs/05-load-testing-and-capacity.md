# ADR-005: Multi-Purpose Caching Layer and End-to-End Observability Stack

- **Status:** Accepted
  
## Context
Meeting sub-`100ms` p99 latency and `99.99%` availability at `12,000+` TPS requires fast hot-path lookups, rate-limit/idempotency checks, and deep visibility into bottlenecks, errors, and tail latency.

## Decision
Deploy a **Redis-compatible Cache Layer** for idempotency keys, rate-limit counters, and carefully TTL-bounded/invalidated read caches, paired with a unified **Observability Stack** (metrics, distributed tracing, and structured logs) across all services.

## Alternatives Considered
- **Hitting the Primary Database for Every Read/Check:** Avoids cache staleness, but adds unnecessary DB load and latency on high-frequency checks.
- **Ad-Hoc Logging Only Without Metrics or Tracing:** Low initial setup, but makes diagnosing p99 tail latency spikes or cross-service bottlenecks across 13 components slow and error-prone.

## Consequences
- **Positive:** Reduces database read pressure, speeds up idempotency/rate-limit checks, and provides clear latency/error attribution across services.
- **Negative:** Introduces cache invalidation/TTL trade-offs and ongoing storage/compute cost for metrics, traces, and logs.

## Compliance & Operations
- Scrub sensitive secrets/PII from logs and traces and retain telemetry within regional and compliance boundaries.
- Track p50/p95/p99 latency, error rates, saturation, and cache hit ratios during both load tests and steady-state operation.
