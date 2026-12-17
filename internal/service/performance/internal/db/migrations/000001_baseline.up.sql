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
