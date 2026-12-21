CREATE TABLE accounts (
    account_id          UUID        NOT NULL DEFAULT gen_random_uuid(),
    user_id             UUID        NOT NULL,
    account_type        VARCHAR(20) NOT NULL,
    currency            CHAR(3)     NOT NULL DEFAULT 'INR',
    balance_minor       BIGINT      NOT NULL DEFAULT 0,
    reserved_minor      BIGINT      NOT NULL DEFAULT 0,
    daily_limit_minor   BIGINT      NOT NULL DEFAULT 100000000,
    status              VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    shard_bucket        SMALLINT    NOT NULL DEFAULT 0,
    version             BIGINT      NOT NULL DEFAULT 1,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_accounts PRIMARY KEY (account_id),
    CONSTRAINT fk_accounts_user FOREIGN KEY (user_id) REFERENCES users (user_id),
    CONSTRAINT chk_accounts_type CHECK (account_type IN ('CONSUMER', 'MERCHANT', 'CLEARING', 'FEE', 'ESCROW')),
    CONSTRAINT chk_accounts_currency CHECK (currency = 'INR'),
    CONSTRAINT chk_accounts_balance_nonneg CHECK (balance_minor >= 0),
    CONSTRAINT chk_accounts_reserved_nonneg CHECK (reserved_minor >= 0),
    CONSTRAINT chk_accounts_reserved_lte_bal CHECK (reserved_minor <= balance_minor),
    CONSTRAINT chk_accounts_limit_pos CHECK (daily_limit_minor > 0),
    CONSTRAINT chk_accounts_status CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED')),
    CONSTRAINT chk_accounts_bucket CHECK (shard_bucket BETWEEN 0 AND 63),
    CONSTRAINT chk_accounts_version_pos CHECK (version >= 1)
);

CREATE INDEX idx_accounts_user_id ON accounts (user_id);
CREATE INDEX idx_accounts_type_status ON accounts (account_type, status);

CREATE TRIGGER trg_accounts_updated_at
    BEFORE UPDATE ON accounts
    FOR EACH ROW
    EXECUTE FUNCTION fn_set_updated_at();

SELECT create_distributed_table('accounts', 'account_id');
