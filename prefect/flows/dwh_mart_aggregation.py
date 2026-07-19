import os

import psycopg2

# Local host runs should use the compose Prefect server instead of attempting
# to launch a temporary ephemeral API server.
os.environ.setdefault("PREFECT_API_URL", "http://localhost:4200/api")

from prefect import flow, get_run_logger, task

def _get_mirror_db() -> dict:
    return {
        "host": os.environ.get("MIRROR_DB_HOST", "postgres-mirror"),
        "port": os.environ.get("MIRROR_DB_PORT", "5432"),
        "dbname": os.environ.get("MIRROR_DB_NAME", "transit"),
        "user": os.environ.get("MIRROR_DB_USER", "transit"),
        "password": os.environ.get("MIRROR_DB_PASSWORD", "transit"),
    }


@task(retries=2, retry_delay_seconds=10)
def refresh_mart() -> int:
    sql = """
    INSERT INTO dwh.mart_route_performance (
        computed_at,
        route_short_name,
        observations,
        avg_delay_seconds,
        max_delay_seconds
    )
    SELECT
        now() AS computed_at,
        route_short_name,
        COUNT(*) AS observations,
        ROUND(AVG(
            CASE
                WHEN delay_seconds::text ~ '^-?[0-9]+$' THEN delay_seconds::numeric
                ELSE NULL
            END
        ))::int AS avg_delay_seconds,
        MAX(
            CASE
                WHEN delay_seconds::text ~ '^-?[0-9]+$' THEN delay_seconds::int
                ELSE NULL
            END
        ) AS max_delay_seconds
    FROM fact_arrival_event
    WHERE ingested_at::timestamptz > now() - interval '5 minutes'
    GROUP BY route_short_name;
    """

    with psycopg2.connect(**_get_mirror_db()) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            rowcount = cur.rowcount
        conn.commit()

    return rowcount if rowcount is not None else 0


@flow(name="dwh-mart-aggregation", log_prints=True)
def dwh_mart_aggregation_flow():
    logger = get_run_logger()
    inserted = refresh_mart()
    logger.info("Inserted %d mart rows", inserted)


if __name__ == "__main__":
    import sys

    if "--serve" in sys.argv:
        # Production mode: register with running Prefect server and poll for
        # scheduled runs.  Requires PREFECT_API_URL to be set.
        # Used by the prefect-runner container.
        dwh_mart_aggregation_flow.serve(
            name="dwh-mart-every-2-min",
            cron="*/2 * * * *",
        )
    else:
        # Local debug defaults so `python .../dwh_mart_aggregation.py` works
        # against the running docker-compose stack without extra env setup.
        os.environ.setdefault("PREFECT_API_URL", "http://localhost:4200/api")
        os.environ.setdefault("MIRROR_DB_HOST", "localhost")
        os.environ.setdefault("MIRROR_DB_PORT", "5433")
        os.environ.setdefault("MIRROR_DB_NAME", "transit")
        os.environ.setdefault("MIRROR_DB_USER", "transit")
        os.environ.setdefault("MIRROR_DB_PASSWORD", "transit")
        # Debug mode: run the flow once directly without a server.
        # Use the "Prefect Flow: Debug" VS Code launch config which sets
        # PREFECT_API_URL=http://localhost:4200/api and all DB env vars.
        dwh_mart_aggregation_flow()
