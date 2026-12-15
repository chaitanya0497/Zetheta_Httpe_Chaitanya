# ADR-001: Message Queue / Event Bus Selection for Asynchronous Payment Workflows

- **Status:** Accepted

## Context
At a peak target of `12,000+` TPS and a sub-`100ms` p99 latency goal on core payment paths, downstream tasks such as notifications, fraud feature/event enrichment, reconciliation, and audit logging cannot block synchronous payment authorization. We need a high-throughput event streaming backbone with durable retention, partitioned ordering per account/transaction key, and consumer replay capability.

## Decision
Use **Apache Kafka** (self-hosted on dedicated cluster nodes or managed equivalent) as the primary event bus, paired with a transactional outbox/CDC pattern for reliable event publication and dedicated Dead Letter Queues (DLQs) for poison messages.

## Alternatives Considered
- **RabbitMQ:** Strong broker routing and queue semantics, but less suited than partitioned log streaming for sustained `12,000+` TPS fan-out and long replay windows.
- **Amazon SQS:** Managed convenience and low operational overhead, but adds per-request cloud cost at high event volume and ties topology to AWS-specific queue semantics.

## Consequences
- **Positive:** High sustained throughput, ordered partitions by routing key, independent consumer groups, and replayable history for reconciliation and recovery.
- **Negative:** Higher operational and tuning overhead (partitions, replication factor, consumer lag monitoring, and broker sizing) compared to managed queues.

## Compliance & Operations
- Keep broker nodes, topic replicas, and retained logs inside approved domestic/regional infrastructure where data localization rules apply.
- Monitor consumer lag, DLQ depth, and produce/consume latency in the observability stack.
