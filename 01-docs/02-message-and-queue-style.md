# 02 — Message & Queue Style (HTTPE Payment Engine)

## 1. Messaging Style: Event Streaming + Reliable Queue Semantics
The architecture uses a **partitioned event-streaming bus** (such as Apache Kafka) as its primary asynchronous backbone, combining:
- **Domain & State Events:** Fact/state notifications (`payments.initiated`, `payments.authorized`, `payments.failed`, `settlement.batches`) published when state transitions occur.
- **Work-Queue / Consumer-Group Parallelism:** Competing consumers within a consumer group share partitions so throughput scales horizontally across worker instances.
- **Dead Letter Queue (DLQ) Routing:** Poison or repeatedly failing messages (`payments.dlq`) are isolated so bad payloads do not block healthy partition progress.

## 2. Delivery Guarantees & Reliability Pattern
- **Transactional Outbox / Reliable Publish:** Persist state changes and outgoing outbox records atomically in the database transaction, then publish to the event bus so state updates and emitted events cannot silently diverge.
- **At-Least-Once Delivery + Idempotent Consumers:** Producers and consumers operate under at-least-once delivery; every consumer deduplicates by `event_id` or `transaction_id` before applying side effects.
- **Ordering Scope:** Ordering is guaranteed **per partition key** (such as `debit_account_id` or `transaction_id`), not globally across the entire topic, allowing high parallelism across accounts.

## 3. Retry, Backoff & Poison-Message Policy
1. **Transient Errors (Timeouts, Brief Lock/Network Blips):** Retry with exponential backoff plus jitter, capped at a fixed retry count.
2. **Permanent / Validation / Schema Errors:** Skip unnecessary retry loops and route directly to the DLQ with error reason, attempt count, original payload, and correlation/trace IDs.
3. **DLQ Replay:** Operators inspect DLQ alerts, fix root causes or schemas, and replay corrected messages through a controlled re-drive process.

## 4. Operational Guardrails
- Track **consumer lag**, **produce/consume latency**, **retry rate**, and **DLQ depth** continuously in the observability stack.
- Enforce data localization rules on all broker nodes, topic replicas, and retained event logs.
