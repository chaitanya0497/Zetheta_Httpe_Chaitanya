CREATE TABLE transactions (
    transaction_id      UUID         NOT NULL,
    idempotency_key     VARCHAR(128) NOT NULL,
    payer_account_id    UUID         NOT NULL,
    payee_account_id    UUID         NOT NULL,
    amount_minor        BIGINT       NOT NULL,
    currency            CHAR(3)      NOT NULL DEFAULT 'INR',
    txn_type            VARCHAR(20)  NOT NULL,
    status              VARCHAR(24)  NOT NULL DEFAULT 'INITIATED',
    fraud_score         NUMERIC(5,4),
    failure_reason      VARCHAR(128),
    saga_state          VARCHAR(24)  NOT NULL DEFAULT 'PENDING',
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_transactions PRIMARY KEY (transaction_id, created_at),
    CONSTRAINT uq_transactions_idempotency UNIQUE (idempotency_key, created_at),
    CONSTRAINT fk_txn_payer FOREIGN KEY (payer_account_id) REFERENCES accounts (account_id),
    CONSTRAINT fk_txn_payee FOREIGN KEY (payee_account_id) REFERENCES accounts (account_id),
    CONSTRAINT chk_txn_distinct_accounts CHECK (payer_account_id <> payee_account_id),
    CONSTRAINT chk_txn_amount_pos CHECK (amount_minor > 0),
    CONSTRAINT chk_txn_currency CHECK (currency = 'INR'),
    CONSTRAINT chk_txn_type CHECK (txn_type IN ('P2P', 'MERCHANT', 'REFUND', 'SETTLEMENT', 'REVERSAL')),
    CONSTRAINT chk_txn_status CHECK (status IN ('INITIATED', 'DECLINED_FRAUD', 'COMPLETED', 'FAILED', 'COMPENSATED')),
    CONSTRAINT chk_txn_saga_state CHECK (saga_state IN ('PENDING', 'FRAUD_CHECKED', 'COMMITTED', 'COMPENSATING', 'ROLLED_BACK', 'DONE')),
    CONSTRAINT chk_txn_fraud_range CHECK (fraud_score IS NULL OR (fraud_score >= 0.0000 AND fraud_score <= 1.0000))
) PARTITION BY RANGE (created_at);

CREATE TABLE transactions_2026_12 PARTITION OF transactions
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE TABLE transactions_2027_01 PARTITION OF transactions
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');

CREATE INDEX idx_txn_payer_created ON transactions (payer_account_id, created_at DESC);
CREATE INDEX idx_txn_payee_created ON transactions (payee_account_id, created_at DESC);
CREATE INDEX idx_txn_status_created ON transactions (status, created_at DESC);

CREATE TRIGGER trg_transactions_updated_at
    BEFORE UPDATE ON transactions
    FOR EACH ROW
    EXECUTE FUNCTION fn_set_updated_at();

SELECT create_distributed_table('transactions', 'payer_account_id', colocate_with => 'accounts');
