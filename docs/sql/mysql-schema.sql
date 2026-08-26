CREATE TABLE messages (
    id CHAR(36) NOT NULL,
    event_id CHAR(36) NOT NULL,
    message_key VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    occurred_at TIMESTAMP(6) NOT NULL,
    saved_at TIMESTAMP(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_messages_event_id (event_id)
);

CREATE TABLE outbox_events (
    id CHAR(36) NOT NULL,
    event_id CHAR(36) NOT NULL,
    source_event_id CHAR(36) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id CHAR(36) NOT NULL,
    payload JSON NOT NULL,
    status VARCHAR(20) NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    occurred_at TIMESTAMP(6) NOT NULL,
    lease_until TIMESTAMP(6) NULL,
    claim_token CHAR(36) NULL,
    published_at TIMESTAMP(6) NULL,
    last_error VARCHAR(1000) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_outbox_event_id (event_id),
    UNIQUE KEY uk_outbox_source_event_id (source_event_id),
    KEY idx_outbox_status_occurred (status, occurred_at),
    KEY idx_outbox_status_lease (status, lease_until)
);
