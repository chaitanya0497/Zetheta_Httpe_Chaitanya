CREATE TABLE notification_log (
    notification_id     UUID         NOT NULL,
    transaction_id      UUID,
    recipient_user_id   UUID         NOT NULL,
    channel             VARCHAR(16)  NOT NULL,
    provider            VARCHAR(32)  NOT NULL,
    template_code       VARCHAR(64)  NOT NULL,
    provider_msg_id     VARCHAR(128),
    status              VARCHAR(20)  NOT NULL DEFAULT 'QUEUED',
    attempt_count       SMALLINT     NOT NULL DEFAULT 0,
    last_error          TEXT,
    sent_at             TIMESTAMPTZ,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_notification_log PRIMARY KEY (notification_id, created_at),
    CONSTRAINT fk_notif_user FOREIGN KEY (recipient_user_id) REFERENCES users (user_id),
    CONSTRAINT chk_notif_channel CHECK (channel IN ('PUSH', 'SMS', 'WEBHOOK', 'EMAIL')),
    CONSTRAINT chk_notif_status CHECK (status IN ('QUEUED', 'SENT', 'DELIVERED', 'FAILED', 'DLQ')),
    CONSTRAINT chk_notif_attempts_nonneg CHECK (attempt_count >= 0)
) PARTITION BY RANGE (created_at);

CREATE TABLE notification_log_2026_12 PARTITION OF notification_log
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE INDEX idx_notif_user_ts ON notification_log (recipient_user_id, created_at DESC);
CREATE INDEX idx_notif_status_retry ON notification_log (status, created_at)
    WHERE status IN ('QUEUED', 'FAILED');

SELECT create_distributed_table('notification_log', 'recipient_user_id');
