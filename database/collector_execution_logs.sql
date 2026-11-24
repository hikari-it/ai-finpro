-- UdaraKita: persistent collector execution history
-- Run once in pgAdmin Query Tool while connected to udarakita_db.

CREATE TABLE IF NOT EXISTS collector_execution_logs (
    id BIGSERIAL PRIMARY KEY,
    trigger_type VARCHAR(20) NOT NULL
        CHECK (trigger_type IN ('scheduled', 'manual')),
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    status VARCHAR(20) NOT NULL
        CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    exit_code INTEGER,
    pm25_records INTEGER,
    weather_records INTEGER,
    failed_cities INTEGER,
    summary JSONB NOT NULL DEFAULT '[]'::jsonb,
    output_tail JSONB NOT NULL DEFAULT '[]'::jsonb,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_collector_execution_logs_started_at
    ON collector_execution_logs (started_at DESC);

CREATE INDEX IF NOT EXISTS idx_collector_execution_logs_status
    ON collector_execution_logs (status);
