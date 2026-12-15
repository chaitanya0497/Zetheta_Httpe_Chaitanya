# ADR-003: Idempotency Enforcement and Optimistic Concurrency Control

- **Status:** Accepted

## Context
Mobile/client retries, network timeouts, and gateway retries at `12,000+` TPS can submit duplicate payment requests or race on the same account balance simultaneously. Double-charging or negative balances are unacceptable.

## Decision
Require an `Idempotency-Key` on mutating payment requests, enforce state tracking (`IN_PROGRESS`, `COMPLETED`, `FAILED`) via a fast cache layer backed by durable storage, and use **Optimistic Concurrency Control (OCC)** (`version` column check on account updates with bounded retry backoff) for balance mutations.

## Alternatives Considered
- **Pessimistic Row Locks Across All Operations:** Prevents concurrent version retries, but increases lock wait times and tail latency under contention.
- **Best-Effort Client-Side Deduplication Only:** Fails whenever clients retry after ambiguous network timeouts or reconnect from another session.

## Consequences
- **Positive:** Safe retries under network ambiguity and clean detection of concurrent balance races without holding long-lived locks.
- **Negative:** Hot accounts under heavy contention may trigger OCC retry loops that require bounded retry limits, jittered backoff, and clear error responses.

## Compliance & Operations
- Log idempotency hits/conflicts and OCC retry rates as metrics so hot accounts and retry spikes are visible during load testing.
- Ensure idempotency records retain enough state/TTL to cover client retry windows safely.
