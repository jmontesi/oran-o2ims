CREATE TABLE IF NOT EXISTS performance_service_configuration (
    -- The API exposes one configuration for the entire service.
    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    version BIGINT NOT NULL DEFAULT 1,
    retention_period INTEGER NOT NULL CHECK (retention_period >= 1), -- days
    extensions JSONB CHECK (jsonb_typeof(extensions) = 'object')
);

-- Start with seven days of retention. Preserve the configured value on reapplication.
INSERT INTO performance_service_configuration (id, retention_period)
VALUES (1, 7)
ON CONFLICT (id) DO NOTHING;

-- A virtual job stores the query definition. Sample history remains in Thanos.
CREATE TABLE measurement_job (
    id UUID PRIMARY KEY,
    version BIGINT NOT NULL DEFAULT 1,
    definition JSONB NOT NULL,
    state TEXT NOT NULL,
    status TEXT NOT NULL,
    preinstalled BOOLEAN NOT NULL DEFAULT FALSE,
    suspension JSONB,
    last_active_at TIMESTAMPTZ, -- When evaluation actually stopped.
    CHECK ((state = 'ACTIVE' AND status IN ('RUNNING', 'FAILED', 'DEGRADED'))
        OR (state = 'SUSPENDED' AND status = 'IDLE')
        OR (state = 'DEPRECATED' AND status = 'PENDING_DELETE'))
);

CREATE TABLE collected_measurement (
    job_id UUID NOT NULL REFERENCES measurement_job ON DELETE CASCADE,
    object_type_id UUID NOT NULL,
    definition_id UUID NOT NULL,
    time_added TIMESTAMPTZ[] NOT NULL,
    time_deleted TIMESTAMPTZ[] NOT NULL DEFAULT '{}',
    is_currently_measured BOOLEAN NOT NULL,
    PRIMARY KEY (job_id, object_type_id, definition_id)
);

CREATE TABLE performance_subscription (
    id UUID PRIMARY KEY,
    version BIGINT NOT NULL DEFAULT 1,
    definition JSONB NOT NULL,
    event_cursor BIGINT NOT NULL DEFAULT 0
);

-- Transient, addressed deliveries consumed by the notification worker.
CREATE TABLE notification_outbox (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sequence_id BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    subscription_id UUID NOT NULL REFERENCES performance_subscription ON DELETE CASCADE,
    report JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    claimed_by UUID,
    claim_expires_at TIMESTAMPTZ
);

CREATE INDEX notification_outbox_subscription_sequence_idx
    ON notification_outbox (subscription_id, sequence_id);
CREATE INDEX notification_outbox_created_at_idx
    ON notification_outbox (created_at);
CREATE INDEX notification_outbox_claim_idx
    ON notification_outbox (claimed_by, claim_expires_at);
