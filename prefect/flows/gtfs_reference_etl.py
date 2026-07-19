import csv
import io
import logging
import os
import time
import zipfile
from datetime import datetime, timezone
from urllib.request import urlopen

import psycopg2
from psycopg2.extras import execute_values

# Local host runs should use the compose Prefect server instead of attempting
# to launch a temporary ephemeral API server.
os.environ.setdefault("PREFECT_API_URL", "http://localhost:4200/api")

from prefect import flow, get_run_logger, task

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gtfs-reference-etl")

TARGET_LINES = {"68", "505", "91"}

def _get_gtfs_url() -> str:
    return os.environ.get(
        "GTFS_URL",
        "ftp://gtfs.mot.gov.il/gtfsfiles/israel-public-transportation.zip",
    )


def _get_gtfs_cache_path() -> str:
    return os.environ.get(
        "GTFS_CACHE_PATH",
        "/data_cache/israel-public-transportation.zip",
    )


def _get_gtfs_cache_max_age_hours() -> int:
    return int(os.environ.get("GTFS_CACHE_MAX_AGE_HOURS", "24"))


def _get_gtfs_download_timeout_seconds() -> int:
    return int(os.environ.get("GTFS_DOWNLOAD_TIMEOUT_SECONDS", "20"))


def _get_source_db() -> dict:
    return {
        "host": os.environ.get("SOURCE_DB_HOST", "postgres-source"),
        "port": os.environ.get("SOURCE_DB_PORT", "5432"),
        "dbname": os.environ.get("SOURCE_DB_NAME", "transit"),
        "user": os.environ.get("SOURCE_DB_USER", "transit"),
        "password": os.environ.get("SOURCE_DB_PASSWORD", "transit"),
    }


@task(retries=2, retry_delay_seconds=20)
def download_gtfs() -> str:
    cache_path = _get_gtfs_cache_path()
    cache_max_age_hours = _get_gtfs_cache_max_age_hours()
    gtfs_url = _get_gtfs_url()
    gtfs_timeout_seconds = _get_gtfs_download_timeout_seconds()

    cache_dir = os.path.dirname(cache_path)
    os.makedirs(cache_dir, exist_ok=True)

    if os.path.exists(cache_path):
        age_seconds = time.time() - os.path.getmtime(cache_path)
        if age_seconds < cache_max_age_hours * 3600:
            log.info("Using cached GTFS zip at %s (age %.1f h)", cache_path, age_seconds / 3600)
            return cache_path

    log.info("Downloading GTFS zip from %s", gtfs_url)
    try:
        with urlopen(gtfs_url, timeout=gtfs_timeout_seconds) as response:
            payload = response.read()
    except Exception:
        if os.path.exists(cache_path):
            # Network blocked / FTP unreachable: use stale cache as fallback.
            log.warning("GTFS download failed, using existing cache at %s", cache_path)
            return cache_path
        # No cache yet: continue and let downstream fallback seed from source
        # dimensions so local demos still run on restricted networks.
        log.warning("GTFS download failed and no cache found; using source-dim fallback")
        return ""

    with open(cache_path, "wb") as fp:
        fp.write(payload)

    log.info("Saved GTFS zip to %s (%d bytes)", cache_path, len(payload))
    return cache_path


def _read_csv_from_zip(zf: zipfile.ZipFile, filename: str):
    with zf.open(filename) as fp:
        text = io.TextIOWrapper(fp, encoding="utf-8-sig")
        for row in csv.DictReader(text):
            yield row


@task
def parse_gtfs(cache_path: str):
    if not cache_path or not os.path.exists(cache_path):
        log.warning("No GTFS cache file available; parser returning empty dataset")
        return [], [], []

    with zipfile.ZipFile(cache_path, "r") as zf:
        routes = []
        selected_route_ids = set()
        for row in _read_csv_from_zip(zf, "routes.txt"):
            short_name = (row.get("route_short_name") or "").strip()
            if short_name in TARGET_LINES:
                route_id = (row.get("route_id") or "").strip()
                selected_route_ids.add(route_id)
                routes.append(
                    {
                        "route_id": route_id,
                        "route_short_name": short_name,
                        "route_long_name": (row.get("route_long_name") or "").strip(),
                        "agency_id": (row.get("agency_id") or "").strip(),
                    }
                )

        trip_to_route = {}
        selected_trip_ids = set()
        for row in _read_csv_from_zip(zf, "trips.txt"):
            route_id = (row.get("route_id") or "").strip()
            trip_id = (row.get("trip_id") or "").strip()
            if trip_id:
                trip_to_route[trip_id] = route_id
            if route_id in selected_route_ids:
                selected_trip_ids.add(trip_id)

        route_stops = {}
        for row in _read_csv_from_zip(zf, "stop_times.txt"):
            trip_id = (row.get("trip_id") or "").strip()
            if trip_id not in selected_trip_ids:
                continue

            stop_id = (row.get("stop_id") or "").strip()
            seq_text = (row.get("stop_sequence") or "").strip()
            if not stop_id or not seq_text:
                continue

            try:
                seq = int(seq_text)
            except ValueError:
                continue

            route_id = trip_to_route.get(trip_id)
            if not route_id:
                continue

            current = route_stops.get((route_id, stop_id))
            if current is None or seq < current:
                route_stops[(route_id, stop_id)] = seq

        selected_stop_ids = {stop_id for _, stop_id in route_stops.keys()}
        stops = {}
        for row in _read_csv_from_zip(zf, "stops.txt"):
            stop_id = (row.get("stop_id") or "").strip()
            if not stop_id:
                continue
            if stop_id not in selected_stop_ids:
                continue
            stops[stop_id] = {
                "stop_id": stop_id,
                "stop_name": (row.get("stop_name") or "").strip(),
                "stop_lat": row.get("stop_lat"),
                "stop_lon": row.get("stop_lon"),
            }

    route_stop_rows = [
        {"route_id": rid, "stop_id": sid, "stop_sequence": seq}
        for (rid, sid), seq in sorted(route_stops.items(), key=lambda item: (item[0][0], item[1], item[0][1]))
    ]
    return routes, list(stops.values()), route_stop_rows


@task(retries=2, retry_delay_seconds=10)
def upsert_gtfs(routes, stops, route_stops) -> int:
    loaded_at = datetime.now(timezone.utc)
    with psycopg2.connect(**_get_source_db()) as conn:
        with conn.cursor() as cur:
            if not routes:
                # Offline fallback for demo reliability: if GTFS cannot be
                # fetched, seed gtfs_dim from source dimensions for 68/505/91.
                cur.execute(
                    """
                    INSERT INTO gtfs_dim.route (route_id, route_short_name, route_long_name, agency_id, loaded_at)
                    SELECT route_id, route_short_name, route_long_name, 'fallback-source-dim', %s
                    FROM dim_route
                    WHERE route_short_name IN ('68', '505', '91')
                    ON CONFLICT (route_id) DO UPDATE SET
                        route_short_name = EXCLUDED.route_short_name,
                        route_long_name = EXCLUDED.route_long_name,
                        agency_id = EXCLUDED.agency_id,
                        loaded_at = EXCLUDED.loaded_at
                    """,
                    (loaded_at,),
                )

                cur.execute(
                    """
                    INSERT INTO gtfs_dim.stop (stop_id, stop_name, stop_lat, stop_lon, loaded_at)
                    SELECT stop_id, stop_name, NULL, NULL, %s
                    FROM dim_stop
                    WHERE route_id IN (
                        SELECT route_id FROM dim_route WHERE route_short_name IN ('68', '505', '91')
                    )
                    ON CONFLICT (stop_id) DO UPDATE SET
                        stop_name = EXCLUDED.stop_name,
                        loaded_at = EXCLUDED.loaded_at
                    """,
                    (loaded_at,),
                )

                cur.execute(
                    """
                    INSERT INTO gtfs_dim.route_stop (route_id, stop_id, stop_sequence, loaded_at)
                    SELECT route_id, stop_id, stop_sequence, %s
                    FROM dim_stop
                    WHERE route_id IN (
                        SELECT route_id FROM dim_route WHERE route_short_name IN ('68', '505', '91')
                    )
                    ON CONFLICT (route_id, stop_id) DO UPDATE SET
                        stop_sequence = EXCLUDED.stop_sequence,
                        loaded_at = EXCLUDED.loaded_at
                    """,
                    (loaded_at,),
                )

                cur.execute(
                    """
                    SELECT count(*)
                    FROM gtfs_dim.route_stop rs
                    JOIN gtfs_dim.route r ON r.route_id = rs.route_id
                    WHERE r.route_short_name IN ('68', '505', '91')
                    """
                )
                count_row = cur.fetchone()
                conn.commit()
                return count_row[0] if count_row else 0

            execute_values(
                cur,
                """
                INSERT INTO gtfs_dim.route (route_id, route_short_name, route_long_name, agency_id, loaded_at)
                VALUES %s
                ON CONFLICT (route_id) DO UPDATE SET
                    route_short_name = EXCLUDED.route_short_name,
                    route_long_name = EXCLUDED.route_long_name,
                    agency_id = EXCLUDED.agency_id,
                    loaded_at = EXCLUDED.loaded_at
                """,
                [
                    (
                        r["route_id"],
                        r["route_short_name"],
                        r["route_long_name"],
                        r["agency_id"],
                        loaded_at,
                    )
                    for r in routes
                ],
            )

            if stops:
                execute_values(
                    cur,
                    """
                    INSERT INTO gtfs_dim.stop (stop_id, stop_name, stop_lat, stop_lon, loaded_at)
                    VALUES %s
                    ON CONFLICT (stop_id) DO UPDATE SET
                        stop_name = EXCLUDED.stop_name,
                        stop_lat = EXCLUDED.stop_lat,
                        stop_lon = EXCLUDED.stop_lon,
                        loaded_at = EXCLUDED.loaded_at
                    """,
                    [
                        (
                            s["stop_id"],
                            s["stop_name"],
                            float(s["stop_lat"]) if s.get("stop_lat") else None,
                            float(s["stop_lon"]) if s.get("stop_lon") else None,
                            loaded_at,
                        )
                        for s in stops
                    ],
                )

            if route_stops:
                execute_values(
                    cur,
                    """
                    INSERT INTO gtfs_dim.route_stop (route_id, stop_id, stop_sequence, loaded_at)
                    VALUES %s
                    ON CONFLICT (route_id, stop_id) DO UPDATE SET
                        stop_sequence = EXCLUDED.stop_sequence,
                        loaded_at = EXCLUDED.loaded_at
                    """,
                    [
                        (rs["route_id"], rs["stop_id"], rs["stop_sequence"], loaded_at)
                        for rs in route_stops
                    ],
                )

        conn.commit()

    return len(route_stops)


@flow(name="gtfs-reference-etl", log_prints=True)
def gtfs_reference_etl_flow():
    logger = get_run_logger()
    cache_path = download_gtfs()
    routes, stops, route_stops = parse_gtfs(cache_path)
    loaded = upsert_gtfs(routes, stops, route_stops)
    logger.info("Loaded %d route-stop links for lines 68/505/91", loaded)


if __name__ == "__main__":
    import sys

    if "--serve" in sys.argv:
        # Production mode: register with running Prefect server and poll for
        # scheduled runs.  Requires PREFECT_API_URL to be set.
        # Used by the prefect-runner container.
        gtfs_reference_etl_flow.serve(
            name="gtfs-reference-daily",
            cron="0 6 * * *",
        )
    else:
        # Local debug defaults so `python .../gtfs_reference_etl.py` works
        # against the running docker-compose stack without extra env setup.
        os.environ.setdefault("PREFECT_API_URL", "http://localhost:4200/api")
        os.environ.setdefault("SOURCE_DB_HOST", "localhost")
        os.environ.setdefault("SOURCE_DB_PORT", "5432")
        os.environ.setdefault("SOURCE_DB_NAME", "transit")
        os.environ.setdefault("SOURCE_DB_USER", "transit")
        os.environ.setdefault("SOURCE_DB_PASSWORD", "transit")
        os.environ.setdefault(
            "GTFS_CACHE_PATH",
            "/workspaces/docker-in-docker/portfolio/etl/data_cache/israel-public-transportation.zip",
        )
        # Debug mode: run the flow once directly without a server.
        # Use the "Prefect Flow: Debug" VS Code launch config which sets
        # PREFECT_API_URL=http://localhost:4200/api and all DB env vars.
        gtfs_reference_etl_flow()
