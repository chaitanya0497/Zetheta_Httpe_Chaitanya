# ADR-004: Saga Orchestration for Multi-Step Flows and Circuit Breakers for Fault Isolation

- **Status:** Accepted

## Context
Multi-step payment workflows and downstream dependencies (fraud checks, cross-shard account updates, external/settlement calls) can experience partial slowdowns or transient failures without taking down the entire payment engine.

## Decision
Use a **Transaction Orchestrator (Saga pattern)** with explicit state transitions and compensating rollback actions for multi-step/cross-shard flows, and wrap external or slower downstream calls with a **Circuit Breaker** (`CLOSED` -> `OPEN` -> `HALF_OPEN`) plus bounded retries with jitter.

## Alternatives Considered
- **Blocking Distributed Two-Phase Commit (2PC) Across All Steps:** Strong lock coordination, but increases lock duration, failure coupling, and p99 latency under high concurrency.
- **Unbounded Retries Without Circuit Breakers:** Can recover from brief blips, but amplifies cascading failures and retry storms when a downstream dependency degrades.

## Consequences
- **Positive:** Isolates downstream faults, keeps core payment latency predictable, and guarantees deterministic rollback/compensation when a step fails.
- **Negative:** Requires idempotent compensating actions and explicit state tracking for in-flight or partially compensated transactions.

## Compliance & Operations
- Record every saga state transition and compensation execution for auditability and reconciliation.
- Alert on open circuit breakers and elevated compensation/rollback rates.
