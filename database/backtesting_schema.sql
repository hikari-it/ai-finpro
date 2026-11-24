-- Jalankan sekali pada database udarakita_db.
-- Tabel ini terpisah dari predictions dan prediction_evaluations.

CREATE TABLE IF NOT EXISTS backtest_runs (
    id BIGSERIAL PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    status VARCHAR(20) NOT NULL DEFAULT 'running'
        CHECK (status IN ('running', 'completed', 'failed')),
    model_label TEXT,
    notes TEXT,
    total_samples INTEGER NOT NULL DEFAULT 0,
    summary JSONB,
    skipped_cities JSONB,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS backtest_results (
    id BIGSERIAL PRIMARY KEY,
    backtest_run_id BIGINT NOT NULL
        REFERENCES backtest_runs(id) ON DELETE CASCADE,
    city_id BIGINT NOT NULL REFERENCES cities(id),
    cutoff_at TIMESTAMPTZ NOT NULL,
    target_at TIMESTAMPTZ NOT NULL,
    horizon_hours INTEGER NOT NULL CHECK (horizon_hours IN (6, 12, 24)),
    pm25_predicted DOUBLE PRECISION NOT NULL,
    pm25_actual DOUBLE PRECISION NOT NULL,
    error DOUBLE PRECISION NOT NULL,
    absolute_error DOUBLE PRECISION NOT NULL,
    squared_error DOUBLE PRECISION NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(backtest_run_id, city_id, cutoff_at, horizon_hours)
);

CREATE INDEX IF NOT EXISTS idx_backtest_results_run_horizon
    ON backtest_results(backtest_run_id, horizon_hours);

CREATE INDEX IF NOT EXISTS idx_backtest_results_city_target
    ON backtest_results(city_id, target_at);
