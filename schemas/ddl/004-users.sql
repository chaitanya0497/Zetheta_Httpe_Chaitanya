CREATE TABLE users (
    user_id         UUID         NOT NULL DEFAULT gen_random_uuid(),
    external_ref    VARCHAR(64)  NOT NULL,
    full_name       VARCHAR(160) NOT NULL,
    email_hash      CHAR(64)     NOT NULL,
    phone_hash      CHAR(64)     NOT NULL,
    kyc_status      VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    country_code    CHAR(2)      NOT NULL DEFAULT 'IN',
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    version         BIGINT       NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_users PRIMARY KEY (user_id),
    CONSTRAINT uq_users_external_ref UNIQUE (external_ref),
    CONSTRAINT uq_users_email_hash UNIQUE (email_hash),
    CONSTRAINT chk_users_kyc_status CHECK (kyc_status IN ('PENDING', 'VERIFIED', 'REJECTED', 'SUSPENDED')),
    CONSTRAINT chk_users_rbi_residency CHECK (country_code = 'IN'),
    CONSTRAINT chk_users_version_pos CHECK (version >= 1)
);

CREATE INDEX idx_users_kyc_active ON users (kyc_status, is_active);

CREATE TRIGGER trg_users_updated_at
    BEFORE UPDATE ON users
    FOR EACH ROW
    EXECUTE FUNCTION fn_set_updated_at();

SELECT create_distributed_table('users', 'user_id');
