"""
SIRI-SM stand-in simulator.

Real SIRI-SM stop-monitoring calls return "vehicle X is now predicted to
arrive at stop Y at time Z" -- and that prediction gets refreshed every
poll as the vehicle gets closer. This script reproduces that behavior
without needing MOT API access:

  - a handful of "vehicles" per route move along the route's stop sequence
  - every poll cycle, each active vehicle's prediction for its current
    stop is upserted (same route_id/stop_id/vehicle_ref -> UPDATE; a new
    vehicle_ref/trip -> INSERT)
  - delay drifts randomly (a slow random walk) so you get a mix of
    on-time, early and delayed events to show in the dashboard

Swap this file out for a real SIRI-SM poller later; nothing else in the
pipeline (Debezium, Redpanda, sink, mirror, Grafana) needs to change,
since they only care about the shape of fact_arrival_event.
"""

import os
import random
import time
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("siri-simulator")

DB_HOST = os.environ.get("DB_HOST", "localhost")
DB_PORT = os.environ.get("DB_PORT", "5432")
DB_NAME = os.environ.get("DB_NAME", "transit")
DB_USER = os.environ.get("DB_USER", "transit")
DB_PASSWORD = os.environ.get("DB_PASSWORD", "transit")
POLL_INTERVAL_SECONDS = int(os.environ.get("POLL_INTERVAL_SECONDS", "10"))

ROUTES = {
    "R68": {
        "short_name": "68",
        "stops": ["S68_1", "S68_2", "S68_3", "S68_4", "S68_5"],
        "vehicles": 2,
    },
    "R505": {
        "short_name": "505",
        "stops": ["S505_1", "S505_2", "S505_3", "S505_4"],
        "vehicles": 2,
    },
    "R91": {
        "short_name": "91",
        "stops": ["S91_1", "S91_2", "S91_3", "S91_4"],
        "vehicles": 2,
    },
}

STOP_NAMES = {
    "S68_1": "Har Nof Terminal", "S68_2": "Golda Meir Blvd", "S68_3": "Kiryat Moshe",
    "S68_4": "Jerusalem Central Bus Station", "S68_5": "Har Hotzvim Industrial Park",
    "S505_1": "Jerusalem Central Bus Station", "S505_2": "Givat Shaul Interchange",
    "S505_3": "Modiin Junction", "S505_4": "Bnei Brak Terminal",
    "S91_1": "Gilo Terminal", "S91_2": "Talpiot",
    "S91_3": "City Center - Jaffa Road", "S91_4": "Mount Scopus - Hebrew University",
}

MINUTES_BETWEEN_STOPS = 4


@dataclass
class Vehicle:
    route_id: str
    vehicle_ref: str
    stop_index: int = 0
    delay_seconds: int = 0
    trip_start: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def current_stop(self):
        stops = ROUTES[self.route_id]["stops"]
        return stops[self.stop_index % len(stops)]

    def advance_delay(self):
        # random walk: mostly small drift, occasional bigger jump (traffic)
        step = random.choice([-30, -15, 0, 0, 15, 15, 30, 60])
        self.delay_seconds = max(-60, min(600, self.delay_seconds + step))

    def scheduled_arrival(self):
        return self.trip_start + timedelta(minutes=self.stop_index * MINUTES_BETWEEN_STOPS)

    def predicted_arrival(self):
        return self.scheduled_arrival() + timedelta(seconds=self.delay_seconds)

    def maybe_advance_stop(self):
        # ~1 in 3 polls, the vehicle "arrives" and moves to the next stop
        if random.random() < 0.33:
            stops = ROUTES[self.route_id]["stops"]
            self.stop_index += 1
            if self.stop_index >= len(stops):
                # trip complete -> respawn as a fresh vehicle/trip
                self.stop_index = 0
                self.trip_start = datetime.now(timezone.utc)
                self.delay_seconds = 0
                self.vehicle_ref = f"{self.route_id}-V{random.randint(1000, 9999)}"


def build_fleet():
    fleet = []
    for route_id, cfg in ROUTES.items():
        for i in range(cfg["vehicles"]):
            fleet.append(Vehicle(route_id=route_id, vehicle_ref=f"{route_id}-V{1000 + i}"))
    return fleet


def connect_with_retry():
    for attempt in range(30):
        try:
            return psycopg2.connect(
                host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
                user=DB_USER, password=DB_PASSWORD,
            )
        except psycopg2.OperationalError as exc:
            log.info("DB not ready yet (attempt %s): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("Could not connect to postgres-source after retries")


UPSERT_SQL = """
INSERT INTO fact_arrival_event
    (route_id, route_short_name, stop_id, stop_name, vehicle_ref,
     scheduled_arrival, predicted_arrival, delay_seconds, ingested_at)
VALUES %s
ON CONFLICT (route_id, stop_id, vehicle_ref) DO UPDATE SET
    predicted_arrival = EXCLUDED.predicted_arrival,
    delay_seconds     = EXCLUDED.delay_seconds,
    ingested_at       = EXCLUDED.ingested_at;
"""


def poll_once(conn, fleet):
    rows = []
    for v in fleet:
        v.advance_delay()
        stop_id = v.current_stop()
        rows.append((
            v.route_id,
            ROUTES[v.route_id]["short_name"],
            stop_id,
            STOP_NAMES[stop_id],
            v.vehicle_ref,
            v.scheduled_arrival(),
            v.predicted_arrival(),
            v.delay_seconds,
            datetime.now(timezone.utc),
        ))
        v.maybe_advance_stop()

    with conn.cursor() as cur:
        execute_values(cur, UPSERT_SQL, rows)
    conn.commit()
    log.info("Upserted %d arrival predictions (lines: %s)",
              len(rows), ", ".join(sorted({r[1] for r in rows})))


def main():
    log.info("Starting SIRI-SM simulator for lines 68, 505, 91 (poll every %ss)",
              POLL_INTERVAL_SECONDS)
    conn = connect_with_retry()
    fleet = build_fleet()
    while True:
        try:
            poll_once(conn, fleet)
        except Exception:
            log.exception("Poll failed, reconnecting")
            try:
                conn.close()
            except Exception:
                pass
            conn = connect_with_retry()
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
