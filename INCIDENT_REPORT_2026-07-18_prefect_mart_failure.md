# Incident Report: Prefect DWH Mart Aggregation Failure

- Date: 2026-07-18
- Status: Resolved
- Severity: Medium
- Affected component: Prefect runner (`prefect-runner`) / DWH mart aggregation flow

## Executive Summary
The ETL stack is partially healthy: ingestion, replication, Kafka Connect, and supporting infrastructure are running. However, periodic DWH mart refresh jobs are failing in the Prefect runner, leaving mart data stale by about 8 hours.

## Detection
The issue was identified by checking:
1. Container health (`docker compose ps`, `docker compose ps -a`)
2. Error patterns in container logs
3. Built-in verification script (`bash scripts/verify.sh`)
4. Runtime flow code inside the running Prefect container

## Evidence
### 1) Prefect runner runtime errors
Observed repeated exceptions in `prefect-runner` logs:
- `psycopg2.errors.UndefinedFunction: operator does not exist: text > timestamp with time zone`
- Failing predicate in SQL: `WHERE ingested_at > now() - interval '5 minutes'`

### 2) Data freshness regression
From verification output:
- DWH mart latest `computed_at`: `2026-07-18 11:40:55.434334+00`
- Current check time: `2026-07-18 19:46:15.065978+00`
- Reported lag: `08:05:19.631644`

### 3) Process scope
Healthy/running:
- `connect` (source/sink connectors RUNNING)
- `siri-simulator` (running)
- `lake-consumer` (healthy)
- `postgres-source` and `postgres-mirror` (healthy)
- `redpanda`, `minio`, `prefect` API (healthy)

Failing behavior:
- `prefect-runner` flow runs for DWH mart aggregation intermittently fail due to SQL type mismatch.

### 4) Runtime/code mismatch (probable root cause)
Repository flow file includes cast handling:
- `WHERE ingested_at::timestamptz > now() - interval '5 minutes'`

Running container flow file does not include cast:
- `WHERE ingested_at > now() - interval '5 minutes'`

This indicates the running `prefect-runner` container is using an older image/code snapshot than the current repository.

## Impact
- DWH mart table (`dwh.mart_route_performance`) is stale and does not reflect current arrivals.
- Downstream analytics/monitoring dashboards depending on the mart are outdated.
- Core ingestion pipeline remains operational, so source and mirror data continue to update.

## Root Cause
Primary cause: SQL type mismatch in active Prefect runner flow code (`text` compared to `timestamptz`).
Contributing cause: deployment/runtime drift between repository code and container image used by `prefect-runner`.

## Immediate Mitigation
1. Rebuild and restart `prefect-runner` so it uses current repository flow code.
2. Re-run verification to confirm mart freshness drops to expected schedule lag (minutes, not hours).

Suggested commands:
- `docker compose build prefect-runner`
- `docker compose up -d prefect-runner`
- `bash scripts/verify.sh`

## Preventive Actions
1. Add image build/version metadata to startup logs for Prefect runner.
2. Add CI/CD guard to compare container flow checksum against repository file.
3. Add a freshness alert on mart lag (for example, trigger if lag > 10 minutes).
4. Add a smoke test that executes the mart SQL against mirror schema before deployment.

## Current Recommendation
Incident resolved after rebuilding and restarting `prefect-runner` with current flow code.

## Resolution
Actions executed:
1. Rebuilt runtime image: `docker compose build prefect-runner`
2. Restarted service: `docker compose up -d prefect-runner`
3. Triggered immediate validation run: `prefect deployment run 'dwh-mart-aggregation/dwh-mart-every-2-min'`
4. Ran verification: `bash scripts/verify.sh`

Post-fix verification:
- DWH mart latest `computed_at`: `2026-07-18 19:48:55.141349+00`
- Check time: `2026-07-18 19:49:32.399157+00`
- Lag: `00:00:37.257808`
- Connectors remain RUNNING and source/mirror ingestion is current.

Closure criteria met:
- No active SQL type mismatch in deployed flow.
- Mart aggregation refreshed successfully and returned to near-real-time lag.
