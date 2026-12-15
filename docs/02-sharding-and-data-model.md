# ADR-002: Sharded Database Layer and Double-Entry Ledger Model

- **Status:** Accepted

## Context
A single unsharded relational database risks CPU, I/O, and lock contention at `12,000+` TPS, while payment balances require strict integrity, non-negative constraints, and traceable accounting history.

## Decision
Use a **horizontally sharded PostgreSQL-compatible architecture** (such as PostgreSQL with Citus or a distributed SQL alternative evaluated in `docs/02-sharding-and-data-model.md`) with a **double-entry ledger** (`transactions` + `ledger_entries` + `accounts`) and time-partitioned historical/event tables.

## Alternatives Considered
- **Single Vertical Primary Database:** Simpler operations initially, but hits hard single-node write/IOPS limits and creates a single point of failure at `12,000+` TPS.
- **Schema-less Document Store as Primary Ledger:** Flexible schema, but less natural for strict relational constraints, financial ledger accounting, and ad-hoc reconciliation queries without extra enforcement layers.

## Consequences
- **Positive:** Scales write/read capacity horizontally across shards and preserves clear auditability through balanced debit/credit ledger entries.
- **Negative:** Cross-shard transfers require careful orchestration (such as Saga/compensating steps), and shard rebalancing requires planned operational procedures.

## Compliance & Operations
- Pin primary shards, synchronous/asynchronous replicas, and backups to approved local/regional zones to satisfy data localization mandates.
- Enforce immutable ledger records and retain historical partitions according to audit and compliance schedules.
