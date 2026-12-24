| Criterion | Max Points | Self-Score | Justification |
| :--- | :---: | :---: | :--- |
| Architecture Diagram Quality | 40 | 34 | Clear topology and state-machine diagrams covering Mumbai primary and Hyderabad warm DR. |
| Component Design & Justification | 50 | 42 | Cohesive service boundaries across Kong, Temporal, Citus, Redis, and Kafka with clear trade-offs. |
| Architecture Decision Records | 40 | 33 | Key stack and compliance choices are documented, though a few minor alternatives need formalization. |
| Data Flow Design | 40 | 34 | End-to-end payment and outbox paths are well-sequenced with explicit correlation and idempotency hooks. |
| Scalability Analysis | 30 | 25 | Validated across 1.2K, 12K, and 24K TPS tiers with explicit saturation and burst assumptions. |
| Schema Design Quality | 40 | 33 | Double-entry ledger, outbox, and OCC versioning support RBI and PCI-DSS auditability. |
| Indexing Strategy | 30 | 24 | Shard-local primary and lookup indexes fit critical paths, pending production query-plan verification. |
| Sharding Strategy | 50 | 42 | 64-shard Citus layout balances hot-account contention against operational rebalance complexity. |
| Data Partitioning | 30 | 25 | Hash distribution and time-scoped retention align with ledger growth and archival rules. |
| Message Queue Design | 40 | 33 | Kafka KRaft with Debezium CDC, retry topics, and DLQs isolates async downstream consumers. |
| Exactly-Once Semantics | 40 | 33 | Idempotency keys, payload fingerprints, and deduplicated compensations prevent duplicate debits. |
| Concurrency Control | 40 | 33 | OCC retries and bounded backoff mitigate lock contention without sacrificing p99 latency. |
| Distributed State (Saga) | 30 | 25 | Temporal workflows and compensating actions handle partial failures without holding DB locks. |
| Circuit Breaker Design | 40 | 34 | Seven FSM-backed circuit breakers define explicit thresholds, reset timeouts, and safe fallbacks. |
| FMEA Quality | 50 | 43 | 24 failure modes with RPN scoring, RPN > 200 mitigations, and top-5 chaos drills. |
| Bulkhead & Isolation | 30 | 25 | Compute quotas and PgBouncer pool partitioning prevent noisy-neighbor write starvation. |
| Chaos Engineering | 30 | 25 | Six fault-injection experiments include blast radii, success criteria, and rollback steps. |
| OpenAPI Specification | 40 | 32 | Core payment, ledger, and compensation endpoints are specified, with minor edge-case schemas pending. |
| Error Handling Design | 30 | 25 | Retryable vs. non-retryable codes, jittered backoff, and fallback responses are consistent. |
| Load Testing Strategy | 40 | 34 | LT-001 through LT-008 define TPS targets, warm-up/cool-down, SLAs, and k6 scripts. |
| Capacity Planning | 40 | 34 | Three-scale AWS ap-south-1 sizing tables validate the $45K/mo target budget and optimization levers. |
| Documentation Quality | 40 | 33 | Cross-referenced runbooks and tables maintain consistent terminology across the repository. |
| GitHub Repo Structure | 40 | 33 | Logical `docs/` and test layout supports review, though automated CI lint checks are minimal. |
| Technical Writing | 40 | 33 | Concise, actionable specifications with minimal filler and clear operational gates. |
| Sprint Discipline | 40 | 33 | Steady progression from architecture through fault tolerance, load testing, FMEA, and cost modeling. |
| Self-Assessment Accuracy | 20 | 16 | Scores reflect realistic gaps in live production telemetry and unexecuted failover drills. |
| ARB Presentation | 20 | 16 | Executive summary, budget validation, and risk register are ready for architecture review board sign-off. |
| **TOTAL** | **1000** | **832** | **Strong design completeness across resilience, capacity, and testing, with live execution still pending.** |