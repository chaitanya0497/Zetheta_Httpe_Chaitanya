# 01 — Architecture Overview (HTTPE Payment Engine)

## 1. Purpose & System Targets
This document defines the high-level architecture for the **HTTPE (High-Throughput Payment & Transaction Engine)**.

- **Target Throughput:** `12,000+` TPS peak transaction volume, with capacity analysis across baseline, peak (`12,000` TPS), and surge (`24,000` TPS) tiers.
- **Latency Target:** Sub-`100ms` p99 latency on core synchronous payment authorization/ledger paths.
- **Availability Target:** `99.99%` uptime with fault isolation, graceful degradation, and automated failover.
- **Integrity & Compliance:** Strict idempotency, double-entry ledger consistency, immutable audit trails, and regional data localization (including India data residency requirements where applicable).

## 2. Core Architecture Components (13)

| # | Component | Responsibility | Primary Interactions |
|---|---|---|---|
| 1 | **API Gateway Layer** | TLS termination, authentication/JWT checks, rate limiting, routing, idempotency key validation | Receives client calls; forwards to Load Balancer / downstream services |
| 2 | **Load Balancer** | Distributes traffic across healthy nodes, health checks, zone/instance failover | Fronts API Gateway and internal service tiers |
| 3 | **Transaction Orchestrator** | Coordinates multi-step payment workflows, timeouts, state transitions, and compensating rollbacks | Calls Payment, Account, Fraud; emits workflow events |
| 4 | **Payment Processing Service** | Validates payment intent, manages authorize/capture/refund/failure lifecycle | Coordinates with Orchestrator, Account Service, Database, Event Bus |
| 5 | **Account Service** | Manages account status, limits, balance updates, and shard/partition routing | Reads/writes sharded Account/Ledger store and Cache Layer |
| 6 | **Notification Service** | Delivers async user/merchant alerts (push, SMS, email, webhooks) | Consumes domain events from Message Queue / Event Bus |
| 7 | **Fraud Detection Service** | Scores transaction risk in real time using velocity features and rules/models | Evaluates payment requests; reads feature state from Cache/Store |
| 8 | **Reconciliation Service** | Matches internal ledger entries against settlement batches and external records | Reads ledger/settlement records and event streams; flags discrepancies |
| 9 | **Audit & Compliance Service** | Appends immutable audit records for state changes, policy checks, and compliance | Consumes security/domain events; writes append-only audit logs |
| 10 | **Message Queue / Event Bus** | Decouples async processing, absorbs traffic spikes, supports retries and DLQs | Publishes/consumes payment, ledger, fraud, settlement, and audit events |
| 11 | **Database Layer** | Persistent transactional state, double-entry ledger, and partitioned history | Stores users, accounts, transactions, ledger entries, settlements, events |
| 12 | **Cache Layer** | Low-latency idempotency state, rate limits, hot read caching, feature counters | Serves fast checks for Gateway, Account, Fraud, and hot-key guards |
| 13 | **Observability Stack** | Metrics, distributed tracing, structured logs, alerts, and SLA dashboards | Collects telemetry from all services, queues, caches, and databases |

## 3. End-to-End Payment Flow
1. **Ingress & Idempotency:** A client sends a payment request with an `Idempotency-Key` through the **Load Balancer** to the **API Gateway**. The system checks the **Cache Layer** (with durable database fallback) to replay completed responses, reject conflicting payloads, or acquire an in-flight lock.
2. **Risk & Orchestration:** The **Transaction Orchestrator** starts the workflow, checks account eligibility/limits, invokes **Fraud Detection**, and coordinates balance updates.
3. **Atomic Ledger & Balance Commit:** **Account Service** and **Payment Processing Service** update balances using concurrency control (optimistic locking / conditional atomic updates) and record balanced `DEBIT` and `CREDIT` entries in the **Database Layer**.
4. **Event Publication:** Committed state transitions are published to the **Message Queue / Event Bus** (using a transactional outbox / reliable event pipeline so events are not lost if a worker crashes).
5. **Asynchronous Downstream Consumers:** **Notification Service**, **Reconciliation Service**, and **Audit & Compliance Service** process events independently with bounded retries and Dead Letter Queues (DLQs).

## 4. Core Design Trade-Offs
- **Synchronous Core vs. Asynchronous Downstream:** Keep authorization, risk gating, and ledger commitment fast and deterministic; push notifications, settlements, reconciliation, and audit fan-out to asynchronous consumers.
- **Strong Consistency on Money vs. Eventual Consistency on Projections:** Enforce strict balance non-negativity and double-entry accounting on financial mutations; allow eventual consistency on read projections, analytics, and alerts.
- **Self-Hosted Open Source vs. Managed Cloud:** Self-hosting open-source software avoids software license fees at the cost of higher operational engineering, while managed cloud services reduce ops overhead at higher monthly infrastructure cost.
