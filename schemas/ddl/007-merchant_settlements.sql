CREATE TABLE merchant_settlements (
    settlement_id           UUID         NOT NULL,
    merchant_account_id     UUID         NOT NULL,
    settlement_batch_id     VARCHAR(64)  NOT NULL,
    window_start            TIMESTAMPTZ  NOT NULL,
    window_end              TIMESTAMPTZ  NOT NULL,
    gross_amount_minor      BIGINT       NOT NULL,
    mdr_fee_minor           BIGINT       NOT NULL DEFAULT 0,
    refund_deduction_minor  BIGINT       NOT NULL DEFAULT 0,
    net_payout_minor        BIGINT       NOT NULL,
    bank_batch_ref          VARCHAR(128),
    status                  VARCHAR(24)  NOT NULL DEFAULT 'PENDING_PAYOUT',
    created_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_merchant_settlements PRIMARY KEY (settlement_id, created_at),
    CONSTRAINT fk_settlement_account FOREIGN KEY (merchant_account_id) REFERENCES accounts (account_id),
    CONSTRAINT uq_settlement_batch_merchant UNIQUE (settlement_batch_id, merchant_account_id, created_at),
    CONSTRAINT chk_settlement_window CHECK (window_end > window_start),
    CONSTRAINT chk_settlement_gross_nonneg CHECK (gross_amount_minor >= 0),
    CONSTRAINT chk_settlement_fees_nonneg CHECK (mdr_fee_minor >= 0 AND refund_deduction_minor >= 0),
    CONSTRAINT chk_settlement_net_nonneg CHECK (net_payout_minor >= 0),
    CONSTRAINT chk_settlement_status CHECK (status IN ('PENDING_PAYOUT', 'SUBMITTED', 'COMPLETED', 'RETRY_HOLD', 'DISCREPANCY'))
) PARTITION BY RANGE (created_at);

CREATE TABLE merchant_settlements_2026_12 PARTITION OF merchant_settlements
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE INDEX idx_settlement_merchant_ts ON merchant_settlements (merchant_account_id, created_at DESC);
CREATE INDEX idx_settlement_status ON merchant_settlements (status, created_at DESC);

CREATE TRIGGER trg_settlements_updated_at
    BEFORE UPDATE ON merchant_settlements
    FOR EACH ROW
    EXECUTE FUNCTION fn_set_updated_at();

SELECT create_distributed_table('merchant_settlements', 'merchant_account_id', colocate_with => 'accounts');
