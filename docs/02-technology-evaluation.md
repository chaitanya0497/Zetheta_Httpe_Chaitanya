# Technology Evaluation & Scoring Matrix

## 1. Scoring Methodology & Weighting

Each technology is evaluated on a **1–10 scale** (10 = best fit) across five weighted criteria tailored to PayScale's targets (**12,000+ sustained TPS**, **sub-100ms p99 latency**, **99.99% availability**, **RBI India data localization**, and **$45,000/month budget ceiling**):

| Criterion | Weight | Evaluation Focus |
| :--- | :---: | :--- |
| **Performance** | **30%** | Sustained write/read throughput at 12K–24K TPS, p99 tail latency, and linear horizontal scaling. |
| **Cost Efficiency** | **25%** | Software licensing (open-source vs. commercial), self-hosted EC2 footprint, and predictable TCO under $45K/mo. |
| **Operational Complexity** | **20%** | Cluster topology simplicity, automated failover (`RPO = 0`), zero-downtime rebalancing, and upgrade maturity. |
| **Team Expertise Compatibility** | **15%** | Alignment with standard SQL, JVM/Go/Python microservices, and existing PostgreSQL/Linux operational skills. |
| **Community & Ecosystem Support** | **10%** | Open-source governance, production adoption at fintech scale, and maturity of connectors/monitoring tools. |

---

## 2. Database Layer Comparison Matrix

**Technologies:** PostgreSQL + Citus (v14.1) vs. CockroachDB vs. TiDB

| Evaluation Criterion (Weight) | PostgreSQL + Citus | CockroachDB | TiDB |
| :--- | :---: | :---: | :---: |
| **Performance (30%)** | **9.0** — Sub-5ms single-shard P2P writes via co-located `account_id` shards; avoids cross-node consensus on intra-shard transfers. | **7.5** — 8–18ms p99 write latency due to Multi-Raft consensus round-trips; higher `40001` retry rates under hot-account contention. | **8.0** — 6–15ms p99 OLTP write latency; built-in TiFlash HTAP isolates reconciliation analytics from OLTP traffic. |
| **Cost Efficiency (25%)** | **9.5** — Fully free & open-source (PostgreSQL/Apache 2.0); lowest compute/storage footprint on AWS EC2. | **6.5** — Source-available BSL license; multi-region/enterprise resilience features require costly commercial licensing. | **8.5** — Free & open-source (Apache 2.0 Community); requires running separate TiDB, TiKV, and PD node tiers. |
| **Operational Complexity (20%)** | **8.0** — Familiar PostgreSQL tooling (`Patroni`, `pg_partman`, `PgBouncer`) with online shard rebalancing; requires explicit shard-key modeling. | **8.5** — Single binary with automatic 64 MB range splitting and Raft leaseholder failover; requires tuning HLC clock skew. | **7.0** — Requires coordinating three distinct distributed subsystems (TiDB, TiKV, PD) plus separate TiCDC nodes. |
| **Team Expertise Compatibility (15%)** | **9.5** — Direct drop-in for teams already running PostgreSQL; full support for triggers, constraints, and standard SQL. | **8.0** — PostgreSQL wire-compatible, but developers must handle serializable retry loops (`40001`) and lack of stored triggers. | **7.5** — MySQL protocol compatibility requires migrating SQL dialect/drivers from PostgreSQL and adapting to Snapshot Isolation write-skew rules. |
| **Community Support (10%)** | **9.5** — Massive global PostgreSQL ecosystem, active Citus releases, and battle-tested cloud-native operators. | **8.0** — Strong documentation and fintech adoption, though core development is vendor-controlled under BSL. | **8.0** — Active CNCF/Apache 2.0 community and strong Asian fintech adoption, smaller PostgreSQL-aligned ecosystem. |
| **Weighted Total Score** | **9.03 / 10 (Winner)** | **7.55 / 10** | **7.85 / 10** |

**Selection Verdict:** **PostgreSQL + Citus** wins due to sub-5ms co-located shard latency, zero software licensing cost, and seamless compatibility with PayScale's existing PostgreSQL expertise.

---

## 3. Message Queue / Event Bus Comparison Matrix

**Technologies:** Apache Kafka (v4.0 KRaft) vs. RabbitMQ (v4.x) vs. Amazon SQS (Standard & FIFO)

| Evaluation Criterion (Weight) | Apache Kafka | RabbitMQ | Amazon SQS |
| :--- | :---: | :---: | :---: |
| **Performance (30%)** | **9.5** — 1M+ msg/sec per broker via sequential disk I/O and zero-copy page cache; 3–10ms p99 latency with strict per-partition ordering. | **7.5** — ~50K msg/sec per node; sub-2ms push latency on shallow queues, but throughput degrades sharply when durable disk backlogs grow. | **6.5** — Standard queues scale high (~15–30ms HTTP overhead) without ordering; **FIFO queues cap at 3,000 TPS** (batched) per partition/group. |
| **Cost Efficiency (25%)** | **9.0** — Free & open-source (Apache 2.0); fixed predictable EC2/EBS cost regardless of message volume or fan-out consumer count. | **8.5** — Free & open-source (MPL 2.0), but Quorum queues consume higher RAM/CPU under heavy persistence. | **6.0** — Pay-per-request ($0.40–$0.50/M requests × 64 KB chunks); fan-out via SNS + multiple SQS queues multiplies costs at 12K–24K TPS. |
| **Operational Complexity (20%)** | **7.5** — KRaft mode removes ZooKeeper, simplifying deployment; still requires partition sizing, consumer lag monitoring, and custom DLQ topics. | **8.0** — Built-in management UI, native dead-letter exchanges, and routing rules; Quorum clusters still require careful memory/disk alarm tuning. | **9.5** — Fully serverless with zero broker provisioning, patching, or disk management; built-in visibility timeouts and redrive DLQs. |
| **Team Expertise Compatibility (15%)** | **8.5** — Industry-standard event streaming model with mature Java/Go/Python clients and native CDC/Outbox support. | **8.5** — Straightforward AMQP push model with familiar exchange/queue semantics. | **9.0** — Simple HTTP SDK (`SendMessage`/`ReceiveMessage`), though teams must build custom ordering and replay workarounds. |
| **Community Support (10%)** | **9.5** — Ubiquitous across high-throughput payment engines with extensive Kafka Connect, Debezium, and Prometheus exporters. | **8.5** — Mature 15+ year open-source community and broad multi-protocol (AMQP/MQTT) tooling. | **8.5** — Mature AWS documentation and SDKs, but locked strictly into AWS proprietary infrastructure. |
| **Weighted Total Score** | **8.83 / 10 (Winner)** | **8.08 / 10** | **7.48 / 10** |

**Selection Verdict:** **Apache Kafka** is selected because it sustains 12,000–24,000+ TPS with per-account ordering and immutable log replay—allowing Fraud, Audit, and Reconciliation services to consume the same event stream independently.

---

## 4. Distributed Cache & Idempotency Store Comparison Matrix

**Technologies:** Redis Cluster (or Valkey 9.x) vs. Memcached (v1.6) vs. Hazelcast Platform

| Evaluation Criterion (Weight) | Redis Cluster ( / Valkey) | Memcached | Hazelcast |
| :--- | :---: | :---: | :---: |
| **Performance (30%)** | **9.5** — Sub-1ms p99 latency across 16,384 hash slots; atomic Lua scripts and `SET NX EX` execute single-threaded without race conditions. | **9.0** — Sub-1ms p99 latency with multi-threaded slab allocation for simple string lookups, but lacks atomic multi-step primitives. | **8.5** — Sub-1ms embedded near-cache reads in JVM apps; network serialization and JVM GC pauses introduce tail-latency jitter in polyglot stacks. |
| **Cost Efficiency (25%)** | **9.0** — Open-source self-hosted (Valkey BSD-3 / Redis Community) consolidates idempotency, rate limiting, caching, and fraud features into one tier. | **8.0** — Free & open-source (BSD-3) with low RAM overhead, but forces deploying a second persistent store for idempotency keys. | **6.5** — Apache 2.0 core lacks persistence and WAN replication; production fintech durability requires expensive Hazelcast Enterprise licenses. |
| **Operational Complexity (20%)** | **8.5** — Built-in cluster sharding, AOF/RDB persistence, and automatic multi-AZ replica promotion in under 3 seconds. | **8.5** — Extremely simple stateless nodes, but zero persistence or replication means node restarts trigger cold-cache DB stampedes. | **7.0** — Heavy JVM heap/GC tuning, split-brain protection configuration, and cluster membership management. |
| **Team Expertise Compatibility (15%)** | **9.5** — Universal familiarity across backend teams; language-agnostic RESP protocol works identically across Go, Java, Kotlin, and Python. | **8.5** — Simple key-value API, though teams must implement client-side consistent hashing and external locking. | **7.0** — Strongly coupled to Java/JVM ecosystems; suboptimal ergonomics for non-JVM microservices. |
| **Community Support (10%)** | **9.5** — Massive global adoption, Linux Foundation-backed Valkey compatibility, and rich observability exporters. | **8.0** — Stable, battle-tested legacy codebase with minimal new feature velocity. | **7.5** — Solid enterprise Java community, smaller open-source footprint than Redis/Valkey. |
| **Weighted Total Score** | **9.05 / 10 (Winner)** | **8.48 / 10** | **7.45 / 10** |

**Selection Verdict:** **Redis Cluster** (deployable with open-source Valkey/Redis) achieves the highest score by unifying atomic idempotency deduplication, token-bucket rate limiting, hot balance caching, and ML fraud feature storage in a single sub-millisecond tier.

---

## 5. Summary of Selected Core Stack

| Layer | Selected Technology | Weighted Score | Key Architectural Justification |
| :--- | :--- | :---: | :--- |
| **Database** | **PostgreSQL + Citus** | **9.03 / 10** | Co-located shard transactions under 5ms; native partitioning; zero license cost. |
| **Message Queue** | **Apache Kafka** | **8.83 / 10** | Handles 24K TPS bursts with ordered partitions and multi-consumer event replay. |
| **Cache / Idempotency** | **Redis Cluster** | **9.05 / 10** | Atomic `SET NX EX` idempotency, rate limiting, and sub-1ms balance caching. |
