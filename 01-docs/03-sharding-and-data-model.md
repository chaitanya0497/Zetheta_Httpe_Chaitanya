# 03 — Sharding & Data Model (HTTPE Payment Engine)

## 1. Sharding Strategy
- **Primary Shard Key:** Shard account-centric data by `account_id` and transaction/ledger data consistently using a deterministic account/routing key so related operations route predictably without full-cluster scans.
- **Cross-Shard Transfers:** When debit and credit accounts reside on different shards, coordinate updates via the **Transaction Orchestrator** using explicit state tracking and compensating actions rather than long-lived distributed locks across all nodes.
- **Hotspot Mitigation:** High-traffic merchant or popular accounts can skew load onto specific shards/keys. Mitigate hotspots by:
  - Serving hot reads and rate/velocity checks from the **Cache Layer** with jittered TTLs.
  - Applying per-account/per-merchant rate limits and queuing/batching where appropriate.
  - Sizing shard counts with headroom for `12,000+` TPS and planning shard rebalancing ahead of saturation.

## 2. Data Localization & Lifecycle
- **Data Residency:** Pin primary database shards, synchronous/asynchronous replicas, backups, and audit storage to approved local/regional zones (such as India regions when data localization applies).
- **Retention & Partitioning:** Partition high-volume tables (`ledger_entries`, `transaction_events`, `notification_log`) by time (`created_at`), keep recent partitions hot for fast queries, and archive older immutable partitions to cold/append-only storage per retention policy.

## 3. Core Relational & Double-Entry Schema (`schemas/schema.sql`)

```sql
CREATE TABLE users (
    user_id         UUID PRIMARY KEY,
    full_name       VARCHAR(150) NOT NULL,
    kyc_status      VARCHAR(32) NOT NULL,
    region_code     VARCHAR(16) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE accounts (
    account_id      UUID PRIMARY KEY,
    user_id         UUID NOT NULL REFERENCES users(user_id),
    currency        CHAR(3) NOT NULL,
    status          VARCHAR(24) NOT NULL,
    balance_minor   BIGINT NOT NULL DEFAULT 0,
    version         BIGINT NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_accounts_balance_non_negative CHECK (balance_minor >= 0)
);

CREATE TABLE transactions (
    transaction_id      UUID PRIMARY KEY,
    idempotency_key     VARCHAR(128) NOT NULL UNIQUE,
    debit_account_id    UUID NOT NULL REFERENCES accounts(account_id),
    credit_account_id   UUID NOT NULL REFERENCES accounts(account_id),
    amount_minor        BIGINT NOT NULL,
    currency            CHAR(3) NOT NULL,
    status              VARCHAR(32) NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_txn_amount_positive CHECK (amount_minor > 0),
    CONSTRAINT chk_txn_distinct_accounts CHECK (debit_account_id <> credit_account_id)
);

CREATE TABLE ledger_entries (
    entry_id            UUID PRIMARY KEY,
    transaction_id      UUID NOT NULL REFERENCES transactions(transaction_id),
    account_id          UUID NOT NULL REFERENCES accounts(account_id),
    entry_type          VARCHAR(16) NOT NULL,
    amount_minor        BIGINT NOT NULL,
    balance_after_minor BIGINT NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_ledger_entry_type CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    CONSTRAINT chk_ledger_amount_positive CHECK (amount_minor > 0)
);

CREATE TABLE transaction_events (
    event_id        UUID PRIMARY KEY,
    transaction_id  UUID NOT NULL REFERENCES transactions(transaction_id),
    event_type      VARCHAR(64) NOT NULL,
    payload         JSONB NOT NULL,
    published       BOOLEAN NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE fraud_rules (
    rule_id         UUID PRIMARY KEY,
    rule_code       VARCHAR(64) NOT NULL UNIQUE,
    max_amount_minor BIGINT NOT NULL,
    active          BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE merchant_settlements (
    settlement_id       UUID PRIMARY KEY,
    merchant_account_id UUID NOT NULL REFERENCES accounts(account_id),
    period_start        TIMESTAMPTZ NOT NULL,
    period_end          TIMESTAMPTZ NOT NULL,
    net_amount_minor    BIGINT NOT NULL,
    currency            CHAR(3) NOT NULL,
    status              VARCHAR(24) NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE notification_log (
    notification_id UUID PRIMARY KEY,
    transaction_id  UUID NOT NULL REFERENCES transactions(transaction_id),
    channel         VARCHAR(24) NOT NULL,
    status          VARCHAR(24) NOT NULL,
    attempt_count   INT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_accounts_user_id ON accounts(user_id);
CREATE INDEX idx_transactions_debit_account ON transactions(debit_account_id, created_at DESC);
CREATE INDEX idx_transactions_credit_account ON transactions(credit_account_id, created_at DESC);
CREATE INDEX idx_ledger_entries_account_created ON ledger_entries(account_id, created_at DESC);
CREATE INDEX idx_transaction_events_unpublished ON transaction_events(created_at) WHERE published = FALSE;
CREATE INDEX idx_settlements_merchant_period ON merchant_settlements(merchant_account_id, period_end DESC);
CREATE INDEX idx_notifications_txn_id ON notification_log(transaction_id);
