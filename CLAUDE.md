# CLAUDE.md

Guidance for Claude Code when working in this repository.

## Project Overview

Data-engineering pipeline over JWST photo metadata: extract from a copied DuckDB
source into a Postgres OLTP store, label with a self-hosted Gemma model (Ollama,
text-only), then ELT into an MPP-style warehouse (Postgres by default, optional
single-node Greenplum). Orchestrated by Apache Airflow via the Astro CLI. Built
to demonstrate PostgreSQL / Greenplum MPP / Airflow / Python / SQL-tuning skills.

## Common Commands

```bash
docker compose up -d                     # Postgres :5432 (default warehouse)
docker compose --profile greenplum up -d # + Greenplum :5433 (optional MPP)
astro dev start                          # prints Airflow UI URL (Astro reverse-proxy port)

# DAGs ship paused — unpause before triggering:
astro dev run dags unpause jwst_seed_postgres   # (and jwst_llm_label, jwst_warehouse_load)
astro dev run dags trigger jwst_seed_postgres
astro dev run dags trigger jwst_llm_label
astro dev run dags trigger jwst_warehouse_load

pytest tests/                            # pure-Python unit tests
psql -h localhost -p 5432 -U jwst -d jwst   # inspect the warehouse
```

## Architecture

- **DAGs** (`dags/`): `jwst_seed_postgres` (DuckDB→raw.photos), `jwst_llm_label`
  (raw.photos→raw.photo_labels via Ollama), `jwst_warehouse_load`
  (raw.*→mart.photo_classification + label_distribution + DQ checks). All
  `@once`/manual and idempotent.
- **`include/db.py`** — read-only reader for `include/jwst_source.duckdb`; filters
  `photo_id >= 52258025987` (sub-threshold rows are non-space images).
- **`include/pg.py`** — `get_oltp_engine()` and `get_warehouse_engine()`; the
  latter picks Postgres vs Greenplum from `WAREHOUSE_TARGET`. Connections come
  from PG_*/GP_* env vars (NOT Airflow Connections — this runtime drops a
  `postgres` conn type's fields). `run_sql_file()` substitutes the
  `{{DISTRIBUTION}}` token (Greenplum gets `DISTRIBUTED BY`).
- **`include/llm_label.py`** — text-only classifier, 5-class enum, tool-call
  primary path with a JSON-content fallback; never raises on bad model output.
- **`include/dq_checks.py`** — pure-Python check logic (unit tested).
- **`sql/`** — schema + marts + the `tuning/` EXPLAIN-ANALYZE artifact.

## Key Constraints

- **Astro mounts only `dags/ plugins/ include/ tests/`.** All runtime data lives
  under `include/`. The source DuckDB is a **copy** (`jwst_source.duckdb`), not a
  symlink — a symlink outside the mount root won't resolve in the container.
- **`include/images` is a symlink** to `/Users/rk/ds/JWST/include/images` — never
  duplicate the photos. The labeler is text-only and doesn't read them.
- **host.docker.internal** for all DB/Ollama hosts from inside Airflow (not
  `localhost`).
- **Greenplum** uses `andruche/greenplum:7-4seg` (multi-arch, native on Apple
  Silicon, 4 segments). Connects as **gpadmin / no password / db `postgres`** —
  NOT the jwst creds. Keep it behind the `--profile greenplum` gate; Postgres is
  the default warehouse.
- **5-class enum** (`galaxy · nebula · star_or_cluster · solar_system · other`)
  is mirrored in both `llm_label.py` (LABELS) and `dq_checks.py` (ALLOWED_LABELS)
  — keep them in sync.
- **0.6 confidence** is the `is_low_confidence` threshold.

## Environment

`.env` (gitignored) holds `OLLAMA_HOST`, `MODEL`, `WAREHOUSE_TARGET`, and `PG_*/GP_*`
connection vars. See `.env.example`. There are no secrets by default.
