# Transit CDC Mirroring Demo (local, docker compose)

Simulated SIRI-SM feed for Jerusalem lines **68, 505, 91** → Postgres source →
**Debezium CDC** → **Redpanda** → JDBC sink → **mirrored Postgres replica**
(+ optional MinIO "data lake" copy) + **Prefect** scheduled ETL/aggregation.

This is the local test rig for the demo described earlier — once it works
here, the same manifests/logic port to your OKE cluster with minimal changes
(swap `docker-compose` networking for k8s Services, same connector JSON).

## Prerequisites

- Docker + Docker Compose v2
- ~3 GB free RAM for the stack
- Ports free on host: 4200, 5432, 5433, 8081, 8082, 8083, 8090, 9000, 9001, 9644, 19092

## 1. Start everything

```bash
docker compose up --build -d
docker compose ps    # wait until postgres-source/mirror and redpanda show healthy
```

The `simulator` container starts writing fake arrival predictions for lines
68/505/91 into `postgres-source` immediately (every 10s by default).

Prefect also starts with:
- `gtfs-reference-etl` served daily at 06:00 (Asia/Jerusalem)
- `dwh-mart-aggregation` served every 2 minutes

## 2. Register the CDC connectors

Connect needs ~20-30s to boot after the containers are healthy.

```bash
./scripts/register-connectors.sh
```

This registers:
- `transit-source` — Debezium Postgres connector, captures `fact_arrival_event` via `pgoutput`
- `transit-sink` — JDBC sink connector, upserts changes into `postgres-mirror`

## 3. Watch it work

**Row-count / freshness check (source vs mirror):**
```bash
./scripts/verify.sh
```

**Watch raw CDC events on the wire:**
```bash
docker exec -it redpanda rpk topic consume transit.public.fact_arrival_event
```

**Eyeball both databases in a browser:**
- Source: http://localhost:8081
- Mirror: http://localhost:8090

**Unified DB GUI client (CloudBeaver):**
- URL: http://localhost:8978
- First login creates an admin account for the local workspace
- Add two PostgreSQL connections:
  - `postgres-source` on port `5432`
  - `postgres-mirror` on port `5432`
  - Username: `transit`
  - Password: `transit`
  - Database: `transit`

**MinIO console** (if using the lake-consumer): http://localhost:9001
(login: `transit` / `transit123`) — bucket `transit-lake/arrival_events/...`

**Connector health:**
```bash
curl -s localhost:8083/connectors/transit-source/status | python3 -m json.tool
curl -s localhost:8083/connectors/transit-sink/status | python3 -m json.tool
```

**Prefect UI/API:**
- UI: http://localhost:4200
- API health:
```bash
curl -s localhost:4200/api/health
```

## 4. Prefect flows

Flow 1 (`gtfs-reference-etl`):
- Pulls `israel-public-transportation.zip` from MOT FTP into `data_cache/`
- Reuses cached file if it is newer than 24h
- Loads only routes **68/505/91** into `gtfs_dim` tables

Flow 2 (`dwh-mart-aggregation`):
- Runs every 2 minutes
- Reads `fact_arrival_event` from **postgres-mirror** only
- Appends route-level metrics into `dwh.mart_route_performance`

Manual query for mart:
```bash
docker exec -i postgres-mirror psql -U transit -d transit -c \
  "SELECT * FROM dwh.mart_route_performance ORDER BY computed_at DESC LIMIT 3;"
```

## 5. Updated live demo script (~8-9 min)

```bash
# 1. Prefect UI: show Flow 1 run history and filters for lines 68/505/91

# 2. Show counts match for CDC source->mirror
./scripts/verify.sh

# 3. Show a specific vehicle's prediction on both sides (CDC row-landing moment)
docker exec -i postgres-source psql -U transit -d transit -c \
  "SELECT vehicle_ref, stop_name, delay_seconds, ingested_at FROM fact_arrival_event WHERE route_short_name='68' ORDER BY ingested_at DESC LIMIT 3;"

docker exec -i postgres-mirror psql -U transit -d transit -c \
  "SELECT vehicle_ref, stop_name, delay_seconds, ingested_at FROM fact_arrival_event WHERE route_short_name='68' ORDER BY ingested_at DESC LIMIT 3;"

# 4. Show DWH payoff: query mart twice ~90s apart
docker exec -i postgres-mirror psql -U transit -d transit -c \
  "SELECT * FROM dwh.mart_route_performance ORDER BY computed_at DESC LIMIT 3;"

# Wait ~90s and query again to show a new row from the 2-minute schedule.
docker exec -i postgres-mirror psql -U transit -d transit -c \
  "SELECT * FROM dwh.mart_route_performance ORDER BY computed_at DESC LIMIT 3;"

# 5. Wait ~10-20s (simulator polls every 10s), re-run both source/mirror — the mirror's
#    latest ingested_at has caught up to a new prediction from the source,
#    with zero code you wrote reaching into the mirror directly.
```

## Troubleshooting

- **Connect container exits / plugin not found**: rebuild it —
  `docker compose build connect --no-cache` — the Dockerfile downloads the
  JDBC driver + Confluent JDBC sink jar at build time, so it needs network
  access during `build`.
- **`transit-source` connector fails with replication slot errors**: it's
  likely already running from a previous run. Delete and re-POST:
  `curl -X DELETE localhost:8083/connectors/transit-source` then re-run
  `register-connectors.sh`.
- **Sink connector fails to auto-create the mirror table**: check
  `CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE=true` is set (it is, by default,
  in `docker-compose.yml`) — the JDBC sink needs schema info embedded in
  each message to infer column types.
- **No events flowing**: check the simulator logs
  (`docker compose logs -f simulator`) — it retries DB connection but will
  loudly log if `fact_arrival_event` upserts fail.
- **Prefect flows missing in UI**: check runner logs
  (`docker compose logs -f prefect-runner`) and verify API health at
  `localhost:4200/api/health`.
- **GTFS download blocked/slow**: run once before demo and rely on cache in
  `data_cache/israel-public-transportation.zip`; reruns within 24h skip download.

## Swapping in real SIRI-SM later

Only `simulator/siri_simulator.py` needs to change. Keep writing to the same
`fact_arrival_event` upsert contract (`route_id, stop_id, vehicle_ref` as the
natural key) and everything downstream — Debezium, Redpanda, the sink,
Grafana — keeps working unmodified.

## Interview talking points

- This is a from-scratch implementation of the same **CDC pattern AWS DMS or
  GoldenGate** use internally: Debezium reads the Postgres write-ahead log
  (`pgoutput` logical replication), the same mechanism DMS's CDC mode relies
  on for ongoing/continuous replication.
- **Redpanda** stands in for **MSK/Kafka** — Kafka-API compatible, so the
  connector code is identical to what you'd run against real Kafka.
- **MinIO** stands in for **S3** — same reason: S3 API compatible, so the
  lake-consumer code is what you'd run unmodified against a real bucket.
- At production scale: swap Redpanda → MSK, MinIO → S3, add Glue for batch
  ETL, land curated data in Redshift or a lakehouse table format (Iceberg/
  Delta) instead of raw JSON.
- Deliberately upsert-based (not append-only): mirrors real SIRI-SM
  semantics (a stop-monitoring call returns the *current* prediction, not an
  immutable event log), and it demonstrates Debezium/JDBC-sink handling
  **UPDATE** CDC events correctly, not just inserts — the harder case.

## Porting to OKE

- Replace each `image:`/`build:` service with a Deployment/StatefulSet +
  Service of the same name (service names in this compose file were chosen
  to work unmodified as k8s DNS names: `postgres-source`, `postgres-mirror`,
  `redpanda`, `connect`, `minio`, `prefect`, `prefect-runner`).
- Connector JSON files don't change at all — POST them to the Connect
  Service's ClusterIP instead of `localhost:8083`.
- Point Grafana (already running in your cluster) at `postgres-source` and
  `postgres-mirror` as two Postgres data sources for the side-by-side
  freshness panel.
- For the single-PV demo profile in OKE: assign the only PVC to
  `postgres-mirror`; keep `prefect` (SQLite), `postgres-source`, and `minio`
  ephemeral for interview runs.
