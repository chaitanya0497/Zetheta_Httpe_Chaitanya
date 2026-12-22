# Performance Budget 

Target: **100.0 ms p99** end-to-end budget on `POST /payments` (12k sustained TPS, `ap-south-1`).

| Stage | Component | p99 Budget | Share | Notes |
| :--- | :--- | :---: | :---: | :--- |
| 1. Edge & TLS | Kong Gateway + JWT/mTLS | `6 ms` | `6%` | Keep-alive pools; header validation |
| 2. Idempotency Gate | Redis Cluster (`SET NX EX`) | `4 ms` | `4%` | `cb-redis-idemp` (`10ms` cap) |
| 3. Orchestration | Temporal / Saga Dispatch | `8 ms` | `8%` | `bh-p2p-commit` admission |
| 4. Fraud Scoring | ONNX Feature + Inference | `10 ms` | `10%` | `cb-fraud-onnx` + rule fallback |
| 5. OCC & 2PC Commit | Citus 8 Workers (64 shards) | `52 ms` | `52%` | Includes `<=3` jittered OCC retries |
| 6. Outbox & Ack | Local `transaction_events` + RPC | `12 ms` | `12%` | CDC relays to Kafka async |
| 7. Headroom / Jitter | Serialization & GC/NIC | `8 ms` | `8%` | Absorbs minor tail variance |
| **Total** | **End-to-End `POST /payments`** | **`100 ms`** | **`100%`** | Abort `LT-01` if `>=100ms` for `2m` |
