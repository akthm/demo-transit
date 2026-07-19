CREATE SCHEMA IF NOT EXISTS dwh;

CREATE TABLE IF NOT EXISTS dwh.mart_route_performance (
    mart_id             BIGSERIAL PRIMARY KEY,
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    route_short_name    TEXT NOT NULL,
    observations        INT NOT NULL,
    avg_delay_seconds   INT NOT NULL,
    max_delay_seconds   INT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mart_route_perf_computed_at
    ON dwh.mart_route_performance(computed_at DESC);

CREATE INDEX IF NOT EXISTS idx_mart_route_perf_route
    ON dwh.mart_route_performance(route_short_name, computed_at DESC);
