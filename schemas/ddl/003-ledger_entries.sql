CREATE TABLE ledger_entries (
    entry_id            UUID        NOT NULL,
    transaction_id      UUID        NOT NULL,
    account_id          UUID        NOT NULL,
    entry_side          VARCHAR(6)  NOT NULL,
    amount_minor        BIGINT      NOT NULL,
    currency            CHAR(3)     NOT NULL DEFAULT 'INR',
    balance_after_minor BIGINT      NOT NULL,
    entry_hash          CHAR(64)    NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_ledger_entries PRIMARY KEY (entry_id, created_at),
    CONSTRAINT fk_ledger_account FOREIGN KEY (account_id) REFERENCES accounts (account_id),
    CONSTRAINT chk_ledger_side CHECK (entry_side IN ('DEBIT', 'CREDIT')),
    CONSTRAINT chk_ledger_amount_pos CHECK (amount_minor > 0),
    CONSTRAINT chk_ledger_currency CHECK (currency = 'INR'),
    CONSTRAINT chk_ledger_balance_nonneg CHECK (balance_after_minor >= 0)
) PARTITION BY RANGE (created_at);

CREATE TABLE ledger_entries_2026_12 PARTITION OF ledger_entries
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE TABLE ledger_entries_2027_01 PARTITION OF ledger_entries
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');

CREATE INDEX idx_ledger_txn ON ledger_entries (transaction_id, created_at);
CREATE INDEX idx_ledger_account_ts ON ledger_entries (account_id, created_at DESC);

CREATE TRIGGER trg_ledger_immutable_update
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW
    EXECUTE FUNCTION fn_prevent_mutation();

SELECT create_distributed_table('ledger_entries', 'account_id', colocate_with => 'accounts');
