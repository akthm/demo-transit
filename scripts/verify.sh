#!/usr/bin/env bash
set -euo pipefail

run_psql() {
  local container="$1"
  local sql="$2"
  if ! docker exec -i "$container" psql -U transit -d transit -c "$sql"; then
    echo "[warn] Query failed on $container"
  fi
}

run_prefect() {
  local cmd="$1"
  if ! docker exec -i prefect sh -lc "PREFECT_API_URL=http://127.0.0.1:4200/api $cmd"; then
    echo "[warn] Prefect command failed: $cmd"
  fi
}

echo "=== SOURCE (postgres-source) ==="
run_psql postgres-source "SELECT count(*) AS rows, max(ingested_at) AS latest FROM fact_arrival_event;"

echo "=== MIRROR (postgres-mirror) ==="
run_psql postgres-mirror "SELECT count(*) AS rows, max(ingested_at) AS latest FROM fact_arrival_event;"

echo "=== DWH MART (postgres-mirror) ==="
run_psql postgres-mirror "SELECT computed_at, route_short_name, observations, avg_delay_seconds, max_delay_seconds FROM dwh.mart_route_performance ORDER BY computed_at DESC LIMIT 6;"

echo "=== DWH MART LAG ==="
run_psql postgres-mirror "SELECT now() AS checked_at, max(computed_at) AS latest_computed_at, now() - max(computed_at) AS lag FROM dwh.mart_route_performance;"

echo "=== CONNECTOR STATUS ==="
if ! curl -sf http://localhost:8083/connectors/transit-source/status | python3 -m json.tool; then
  echo "[warn] Could not read transit-source status"
fi
if ! curl -sf http://localhost:8083/connectors/transit-sink/status | python3 -m json.tool; then
  echo "[warn] Could not read transit-sink status"
fi

echo "=== PREFECT HEALTH ==="
if ! curl -sf http://localhost:4200/api/health; then
  echo "[warn] Prefect API health check failed"
fi
echo

echo "=== PREFECT DEPLOYMENTS ==="
run_prefect "prefect deployment ls"

echo "=== PREFECT RECENT FLOW RUNS ==="
run_prefect "prefect flow-run ls --limit 5"

echo
echo "Sample rows for line 68 on source vs mirror:"
echo "--- source ---"
run_psql postgres-source "SELECT event_id, stop_name, vehicle_ref, delay_seconds, ingested_at FROM fact_arrival_event WHERE route_short_name='68' ORDER BY ingested_at DESC LIMIT 5;"
echo "--- mirror ---"
run_psql postgres-mirror "SELECT event_id, stop_name, vehicle_ref, delay_seconds, ingested_at FROM fact_arrival_event WHERE route_short_name='68' ORDER BY ingested_at DESC LIMIT 5;"
