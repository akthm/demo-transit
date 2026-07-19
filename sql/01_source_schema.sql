-- ============================================================================
-- Source schema: this is the "operational" store the simulator writes to.
-- It stands in for what a real SIRI-SM ingestion job would populate.
-- Stop names/sequences below are illustrative placeholders for lines
-- 68, 505 and 91 -- swap this file for a real GTFS load whenever you have
-- SIRI-SM access; nothing downstream (Debezium, sink, dashboards) needs to
-- change, since they all key off fact_arrival_event's shape.
-- ============================================================================

CREATE TABLE IF NOT EXISTS dim_route (
    route_id         TEXT PRIMARY KEY,
    route_short_name TEXT NOT NULL,
    route_long_name  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_stop (
    stop_id       TEXT PRIMARY KEY,
    stop_name     TEXT NOT NULL,
    route_id      TEXT NOT NULL REFERENCES dim_route(route_id),
    stop_sequence INT  NOT NULL
);

-- This is the CDC subject: every SIRI poll upserts one row per
-- (route, stop, vehicle) with the latest predicted arrival.
CREATE TABLE IF NOT EXISTS fact_arrival_event (
    event_id          SERIAL PRIMARY KEY,
    route_id          TEXT NOT NULL REFERENCES dim_route(route_id),
    route_short_name  TEXT NOT NULL,
    stop_id           TEXT NOT NULL REFERENCES dim_stop(stop_id),
    stop_name         TEXT NOT NULL,
    vehicle_ref       TEXT NOT NULL,
    scheduled_arrival TIMESTAMPTZ NOT NULL,
    predicted_arrival TIMESTAMPTZ NOT NULL,
    delay_seconds     INT NOT NULL,
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (route_id, stop_id, vehicle_ref)
);

-- Debezium (pgoutput plugin) needs an explicit publication to capture from.
CREATE PUBLICATION transit_pub FOR TABLE fact_arrival_event;

-- ── Seed: routes ─────────────────────────────────────────────────────────
INSERT INTO dim_route (route_id, route_short_name, route_long_name) VALUES
    ('R68',  '68',  'Har Nof - Har Hotzvim'),
    ('R505', '505', 'Jerusalem Central Station - Bnei Brak'),
    ('R91',  '91',  'Gilo - Hebrew University Mount Scopus')
ON CONFLICT DO NOTHING;

-- ── Seed: stops per route, in order ─────────────────────────────────────
INSERT INTO dim_stop (stop_id, stop_name, route_id, stop_sequence) VALUES
    ('S68_1', 'Har Nof Terminal',              'R68', 1),
    ('S68_2', 'Golda Meir Blvd',                'R68', 2),
    ('S68_3', 'Kiryat Moshe',                   'R68', 3),
    ('S68_4', 'Jerusalem Central Bus Station',  'R68', 4),
    ('S68_5', 'Har Hotzvim Industrial Park',    'R68', 5),

    ('S505_1', 'Jerusalem Central Bus Station', 'R505', 1),
    ('S505_2', 'Givat Shaul Interchange',       'R505', 2),
    ('S505_3', 'Modiin Junction',               'R505', 3),
    ('S505_4', 'Bnei Brak Terminal',            'R505', 4),

    ('S91_1', 'Gilo Terminal',                  'R91', 1),
    ('S91_2', 'Talpiot',                        'R91', 2),
    ('S91_3', 'City Center - Jaffa Road',       'R91', 3),
    ('S91_4', 'Mount Scopus - Hebrew University','R91', 4)
ON CONFLICT DO NOTHING;
