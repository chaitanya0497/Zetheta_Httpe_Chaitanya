# API Specification 

## 1. Overview & Contract Reference

This document specifies the external REST API contract for PayScale's high-throughput transaction processing engine (Project Code: `463549A`), corresponding to **`api/openapi.yaml` (OpenAPI 3.0.3)**. It aligns with `ADR-002`, `ADR-003`, `ADR-004`, and `docs/09-fault-tolerance.md`.

* **Throughput & Latency Targets:** 12,000+ sustained TPS, 24,000 TPS burst spikes, `<100ms` p99 end-to-end payment latency, `99.99%` availability.
* **Data Residency & Budget:** Primary gateway in **`ap-south-1` (Mumbai)** with warm DR in **`ap-south-2` (Hyderabad)** for **RBI data localization** and **PCI-DSS v4.0** compliance within the **$45,000/month** infrastructure budget.
* **Authentication:** Bearer JWT (`BearerAuth`) on all routes; `X-Correlation-ID` propagated across Kong, Temporal/Saga orchestration, PostgreSQL + Citus commits, and Kafka outbox events.

---

## 2. Endpoint Summary

| Method & Path | Operation ID | Primary Status Codes | Auth / Headers | Summary |
| :--- | :--- | :---: | :--- | :--- |
| `POST /payments` | `createPayment` | `201`, `202`, `409`, `422`, `429`, `503` | `Idempotency-Key`, `X-Request-Fingerprint` | Idempotent P2P payment saga execution |
| `GET /payments/{txn_id}` | `getPayment` | `200`, `404`, `429` | Bearer JWT | Fetch current transaction/saga state |
| `POST /payments/{txn_id}/compensate` | `compensatePayment` | `200`, `404`, `409`, `429` | `Idempotency-Key` | Trigger compensating reversal (`payment.compensated`) |
| `GET /accounts/{account_id}` | `getAccount` | `200`, `404`, `429` | Bearer JWT | Read balance, shard bucket (`0..63`), and OCC `version` |
| `GET /accounts/{account_id}/ledger` | `listAccountLedger` | `200`, `400`, `429` | Bearer JWT | Keyset cursor-paginated ledger entries |
| `GET /settlements/batches` | `listSettlementBatches` | `200`, `429` | Bearer JWT | Keyset cursor-paginated merchant settlement batches |

---

## 3. Idempotency & Request Fingerprinting

Every mutating call (`POST /payments`, `POST /payments/{txn_id}/compensate`) requires:

* **`Idempotency-Key`:** Client-generated key (8–128 chars), backed by Redis `SET NX EX 86400` (`pseudocode/idem.py`).
* **`X-Request-Fingerprint`:** 64-character lowercase hex SHA-256 digest of the canonical payload.
* **Replay & Conflict Semantics:**
  * **Matching fingerprint + `COMPLETED`:** Returns cached HTTP status with `X-Idempotency-Replay: true` without re-debiting.
  * **Matching fingerprint + `IN_PROGRESS`:** Returns `409` (`IDEMPOTENCY_CONFLICT`) with `Retry-After`.
  * **Mismatched fingerprint:** Returns `409` (`IDEMPOTENCY_KEY_REUSE_MISMATCH`).
  * **Uncached `5xx`/transport failure:** Lock is released so the client can safely retry.

---

## 4. Core Schemas & Example Payloads

### Payment Request (`POST /payments`)
```json
{
  "txn_id": "txn_01J9Z8K4M2N6P8Q0R2S4T6V8W0",
  "payer_account_id": "acct_payer_001",
  "payee_account_id": "acct_payee_009",
  "amount_minor": 25000,
  "currency": "INR",
  "channel": "UPI_INTENT",
  "metadata": {
    "merchant_ref": "ord_77812"
  }
}
