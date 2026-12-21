CREATE TABLE fraud_rules (
    rule_id             UUID         NOT NULL DEFAULT gen_random_uuid(),
    rule_code           VARCHAR(32)  NOT NULL,
    rule_name           VARCHAR(120) NOT NULL,
    rule_type           VARCHAR(24)  NOT NULL,
    threshold_value     NUMERIC(12,4) NOT NULL,
    weight              NUMERIC(5,4) NOT NULL,
    action_on_match     VARCHAR(16)  NOT NULL,
    model_version       VARCHAR(32)  NOT NULL DEFAULT 'onnx-v1.0',
    is_enabled          BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_fraud_rules PRIMARY KEY (rule_id),
    CONSTRAINT uq_fraud_rules_code UNIQUE (rule_code),
    CONSTRAINT chk_fraud_rule_type CHECK (rule_type IN ('VELOCITY', 'AMOUNT', 'GEO_IP', 'DEVICE', 'ML_MODEL')),
    CONSTRAINT chk_fraud_weight_range CHECK (weight >= 0.0000 AND weight <= 1.0000),
    CONSTRAINT chk_fraud_action CHECK (action_on_match IN ('ALLOW', 'CHALLENGE', 'BLOCK'))
);

CREATE INDEX idx_fraud_rules_enabled ON fraud_rules (is_enabled, rule_type);

CREATE TRIGGER trg_fraud_rules_updated_at
    BEFORE UPDATE ON fraud_rules
    FOR EACH ROW
    EXECUTE FUNCTION fn_set_updated_at();

SELECT create_reference_table('fraud_rules');
