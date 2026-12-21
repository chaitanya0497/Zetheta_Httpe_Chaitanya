CREATE TABLE transaction_events (
    event_id            UUID         NOT NULL,
    aggregate_id        UUID         NOT NULL,
    aggregate_type      VARCHAR(32)  NOT NULL,
    event_type          VARCHAR(64)  NOT NULL,
    partition_key       VARCHAR(128) NOT NULL,
    payload             JSONB        NOT NULL,
    published_at        TIMESTAMPTZ,
    retry_count         INTEGER      NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_txn_events PRIMARY KEY (event_id, created_at),
    CONSTRAINT chk_events_retry_nonneg CHECK (retry_count >= 0),
    CONSTRAINT chk_events_payload_obj CHECK (jsonb_typeof(payload) = 'object')
) PARTITION BY RANGE (created_at);

CREATE TABLE transaction_events_2026_12 PARTITION OF transaction_events
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE INDEX idx_events_unpublished ON transaction_events (created_at)
    WHERE published_at IS NULL;
CREATE INDEX idx_events_aggregate ON transaction_events (aggregate_id, created_at DESC);

SELECT create_distributed_table('transaction_events', 'aggregate_id');
