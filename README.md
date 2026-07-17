# pylon-clickhouse-pipeline

Production-style [Pylon](https://usepylon.com) data pipeline, split into two independent jobs:

| Job | Direction | Destination / target | Credentials |
|---|---|---|---|
| `pylon ingest` | Pylon API → warehouse | ClickHouse Cloud database `raw_pylon_airflow` | `PYLON_API_KEY` + `DESTINATION__CLICKHOUSE__*` |
| `pylon sync` | warehouse → Pylon | Pylon account custom fields | `PYLON_API_KEY` + `POSTGRES_CONNECT_STRING` |

Built on [dlt](https://dlthub.com) 1.x. A modern rework of the `pylon.py` script in
Metabase's `data-tools` repo, which tangled both directions into one module and
re-scanned the full issue history from 2019 on every hourly run.

```
Pylon API ──ingest (dlt: merge on id)──▶ ClickHouse Cloud raw_pylon_airflow
                                            issues, issue_messages,
                                            accounts, users, teams, contacts

Postgres warehouse (dbt models) ──sync──▶ Pylon account custom fields
```

## Quickstart

```console
$ cp .env.example .env        # fill in PYLON_API_KEY + ClickHouse credentials
$ uv sync
$ # one-time, in the ClickHouse Cloud SQL console:
$ #   CREATE DATABASE IF NOT EXISTS raw_pylon_airflow;
$ uv run pylon ingest --start 2026-06-15 --sample 3     # a real timeframe test
```

## Job 1: `pylon ingest`

### Two modes

**Window mode** (`--start`, optionally `--end`): fetches issues **created** in the
window via `GET /issues` (the API caps windows at 30 days and only filters on
`created_at`; the client chunks automatically). Use it for timeframe tests and
historical backfills:

```console
$ uv run pylon ingest --start 2026-06-01 --end 2026-07-01 --sample 3
```

**Incremental mode** (default, no `--start`): fetches issues **updated** since the
stored cursor via `POST /issues/search` — this is the steady-state mode; it never
re-scans history. The cursor is kept in dlt state *in the destination*
(`raw_pylon_airflow._dlt_pipeline_state`), committed atomically with each successful load:
a failed run never advances it, and any machine resumes where the last one stopped.
Each run re-fetches a 1-hour `updated_at` overlap (lookback) to absorb clock skew;
merge on `id` makes the overlap idempotent.

```console
$ uv run pylon ingest              # hourly steady-state run
```

In both modes the directory entities (`accounts`, `users`, `teams`, `contacts`) are
small full fetches, and `issue_messages` are fetched per-issue, driven by a
warehouse watermark: only issues whose `latest_message_time` beats the newest
already-loaded message are visited. Message HTML is also stored as stripped plain
text (`message_text`).

### Options

| Option | Meaning |
|---|---|
| `--resources issues,accounts` | Subset of `issues,issue_messages,accounts,users,teams,contacts` (default all) |
| `--sample N` | Pretty-print the first N records per resource exactly as they will land |
| `--mark-deleted` | Reconciliation: flag rows absent from this run's complete fetches as `_deleted` |
| `--budget-minutes N` | Wall-clock cap for the per-issue messages fetch (default 25 in incremental mode; the rest resumes next run) |
| `--mode window\|incremental` | Force a mode (default: window iff `--start` given) |
| `--destination duckdb` | Local smoke-test destination (writes `pylon.duckdb` in cwd) |
| `--verbose` | Debug logging (per-message-fetch detail) |

### What lands in ClickHouse

- One table per resource in database `raw_pylon_airflow`, **flat**: nested JSON
  (`custom_fields`, `tags`, `csat_responses`, …) is stored as JSON strings, so a
  new Pylon custom field never mints a surprise column. Hot nested scalars are
  promoted: `account_id`, `assignee_id`, `assignee_email`, `requester_id`,
  `requester_email`, `team_id`.
- Every resource loads with `write_disposition="merge"` on `primary_key="id"` —
  re-runs and overlapping fetches are idempotent (no duplicate ids).
- `_deleted` boolean (default `false`): set by the `--mark-deleted` reconciliation
  for rows that vanished from the API. Directory tables are eligible on any run
  (they are full fetches); `issues` only when the run covered the full history
  (window mode from ≤2019 to now) — an incremental run *must not* tombstone
  quiet issues, and the CLI enforces that. Consumers filter `WHERE NOT _deleted`.
- dlt audit columns `_dlt_load_id` / `_dlt_id`; load history in `raw_pylon_airflow._dlt_loads`
  (`status = 0` rows are committed loads).

### Visibility

Every run prints: per-window/per-page fetch progress with running counts, a loud
schema-change report (any new table/column with its inferred type), `--sample`
records, and an end-of-run summary — rows per table this run, total rows now in
the destination, API requests by endpoint family, load ids, duration. Schema YAML
is exported to `schemas/export/` on every run from the project root, so schema
evolution shows up as a git diff. Deeper inspection: `uv run dlt pipeline pylon info`
/ `trace`.

### Rate limits & resilience

Requests are proactively paced per endpoint family (10/min issue listing, 20/min
search and messages) instead of the legacy blanket 2s sleep, so 429s are rare;
actual 429s/5xx are retried by dlt's request layer with `Retry-After` and
exponential backoff (config in `.dlt/config.toml`, mirrored as env defaults by the
CLI). Issues gone from Pylon (HTTP 400/404/410 on their messages) are skipped, not
fatal. If a run dies mid-load, the next merge run converges the tables; cursors
never advance on failure.

## Job 2: `pylon sync`

Faithful port of the data-tools reverse-ETL: reads account rows from the Postgres
warehouse dbt models, matches them to Pylon accounts (by `customer_id` custom
field, falling back to primary domain), updates changed custom fields under
per-field update rules, and creates missing accounts (POST then PATCH, because
Pylon doesn't reliably set custom fields on create). Higher-priority warehouse
rows (active → non-trial → higher value) claim shared Pylon accounts first.

```console
$ uv run pylon sync --dry-run      # log every intended write, touch nothing
$ uv run pylon sync                # do it
```

Exits non-zero if any account errored. Start with `--dry-run` — it fetches from
both sides and logs each would-be create/PATCH with the exact payload.

## ClickHouse Cloud setup

One-time, as admin in the Cloud SQL console:

```sql
CREATE DATABASE IF NOT EXISTS raw_pylon_airflow;
-- with a dedicated user:
GRANT CREATE TABLE, DROP TABLE, ALTER, TRUNCATE, SELECT, INSERT ON raw_pylon_airflow.* TO pylon_etl;
GRANT SELECT ON INFORMATION_SCHEMA.* TO pylon_etl;
```

Credentials go in `.env` (see `.env.example`) as dlt-native env vars — in
production, provide the same names from your secrets manager; no code changes.
ClickHouse Cloud notes: port `9440` (native, TLS) + `http_port 8443` are both
used — native for watermark/soft-delete queries, HTTP for bulk loads. dlt creates
the tables itself (MergeTree family; Cloud transparently maps to SharedMergeTree).
dlt's merge is staging-delete-insert, so `FINAL` is **not** required for correct
reads of these tables.

## Development

```console
$ uv sync
$ uv run pytest            # unit + end-to-end duckdb pipeline tests (mocked API)
$ uv run ruff check .
```

The end-to-end tests drive the real CLI against a canned Pylon API into duckdb:
merge dedup on rerun, incremental cursor advance, watermark skipping, soft-delete
reconciliation, and the incremental-never-tombstones-issues guard.

## Roadmap (designed, deferred)

Airflow 3 DAGs (hourly ingest / param-driven backfill / weekly reconcile) with
Slack failure callbacks and data-quality checks, Docker Compose stack, and the
Fivetran cutover playbook (parallel-run validation, dbt/Metabase repointing).
