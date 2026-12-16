# Scenario Analysis: PayScale Transaction Engine Scaling

## 1. Executive Problem Summary

PayScale operates a domestic payment platform currently handling **1,200 transactions per second (TPS)** during normal operations. Rapid merchant onboarding and upcoming seasonal sales require scaling the platform **10x to 12,000+ sustained TPS**, with burst capacity for **24,000 TPS** during flash-sale spikes.

The current monolithic architecture breaks down past 2,500 TPS due to tight synchronous service coupling, single-node database write contention, and unpartitioned ledger tables. Redesigning the system requires meeting five non-negotiable engineering constraints:

* **Latency:** Maintain **sub-100ms p99** end-to-end transaction processing time under full 12,000 TPS load.
* **Availability:** Achieve **99.99% uptime** (less than 52.6 minutes of downtime annually) with automated multi-AZ failover and zero Recovery Point Objective (**RPO = 0**).
* **Financial Integrity:** Guarantee strict double-entry ledger consistency, idempotent retry handling, and zero lost or duplicated transactions.
* **Regulatory Compliance:** Enforce **Reserve Bank of India (RBI) Data Localization**, ensuring all payment records, logs, backups, and analytics remain strictly within Indian cloud regions (`ap-south-1` Mumbai and `ap-south-2` Hyderabad).
* **Budget Ceiling:** Keep total monthly infrastructure spend at or below **$45,000/month** at 12,000 TPS using open-source software components.

---

## 2. Top 5 Load Test Bottlenecks & Preliminary Solutions

| ID | Bottleneck Identified | Root Cause & Load Impact | Preliminary Architectural Solution |
| :--- | :--- | :--- | :--- |
| **BN-001** | **Primary Database Write Lock Contention** | Hot merchant accounts experience pessimistic row-level locks (`SELECT FOR UPDATE`), serializing concurrent balance updates and spiking p99 latency past 850ms at 3,000 TPS. | Replace pessimistic locking with **Optimistic Concurrency Control (OCC)** using monotonically increasing row `version` columns, and shard the ledger horizontally across **PostgreSQL + Citus** nodes. |
| **BN-002** | **Synchronous Downstream Service Coupling** | The core payment thread blocks sequentially on Fraud Scoring, Notifications, and Audit logging, exhausting worker thread pools when any downstream service slows down. | Introduce an event-driven **Saga Orchestrator** backed by **Apache Kafka** and the **Transactional Outbox Pattern**, decoupling non-critical notifications and analytics from the synchronous critical path. |
| **BN-003** | **Duplicate Charges on Client Retries** | Network timeouts cause mobile clients and gateways to retry requests without deduplication tracking, creating double debits and reconciliation failures. | Implement an atomic **Redis Cluster** idempotency layer enforcing client-supplied `Idempotency-Key` headers (`SET NX` with a 24-hour TTL) before transaction execution. |
| **BN-004** | **Unpartitioned Ledger Table Bloat** | Billions of historical `transactions` and `ledger_entries` rows reside in single monolithic tables, degrading B-tree index cache hit ratios and slowing insert/query throughput. | Adopt time-sortable **UUIDv7** primary keys and apply **monthly declarative range partitioning** on transaction tables, archiving cold partitions older than 90 days to tiered storage. |
| **BN-005** | **Cascading Failures & Connection Pool Exhaustion** | Transient downstream timeouts trigger aggressive retry storms and exhaust database connection pools, causing total system brownouts under burst traffic. | Deploy **Envoy/HAProxy** load balancing with token-bucket rate limiting, **PgBouncer** connection pooling, and per-service **Circuit Breakers** (Closed/Open/Half-Open) with jittered exponential backoff. |

---

## 3. Preliminary Target Architecture Direction

To satisfy both the 100ms latency budget and the $45,000/month cost cap, PayScale will transition to a stateless, horizontally scalable microservices architecture deployed across Mumbai and Hyderabad availability zones. By pairing open-source infrastructure (**Kong/Envoy**, **Apache Kafka**, **PostgreSQL + Citus**, **Redis Cluster**, and **Prometheus/Grafana**) with asynchronous event streaming, the critical payment path will execute within ~65ms p99 while leaving headroom for burst traffic.
