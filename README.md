# JWST_STScI — astronomical data pipeline (Postgres · Greenplum MPP · Airflow)

An end-to-end data-engineering pipeline over real James Webb Space Telescope
imagery metadata: **ingest into a Postgres OLTP store, enrich with a
self-hosted LLM, and ELT into an MPP-style analytics warehouse**, all
orchestrated by **Apache Airflow** and guarded by **data-quality checks**.

Built as a focused portfolio project. It deliberately stays small (765 photos)
so the *engineering* is the point, not the data volume.

---

## What it does

```
include/jwst_source.duckdb  (765 real space images, with text descriptions)
        │
        │  ┌─────────────────────── Apache Airflow (Astro) ───────────────────────┐
        ▼  │                                                                       │
  jwst_seed_postgres ──▶ Postgres  raw.photos          (OLTP / operational store) │
                              │                                                    │
  jwst_llm_label ───▶ Ollama/Gemma (text-only) ──▶ raw.photo_labels               │
                              │                                                    │
  jwst_warehouse_load ──▶ mart.photo_classification  (warehouse / analytics)      │
                       └──▶ mart.label_distribution                               │
                       └──▶ data-quality checks ──▶ mart.dq_results (raise on fail)│
           │                                                                       │
           └───────────── warehouse target = Postgres (default) ──────────────────┘
                          or Greenplum MPP (optional --profile greenplum)
```

The labels come from a small self-hosted model reading each photo's **text
description** (not the pixels) and mapping it to one of five canonical classes:
`galaxy · nebula · star_or_cluster · solar_system · other`.

---

## Skills demonstrated → where

| Skill (from the role) | Where in this repo |
|---|---|
| **PostgreSQL** | `raw.*` OLTP store + default `mart.*` warehouse; `sql/01_raw_schema.sql`, `include/pg.py` |
| **Greenplum / MPP** | `sql/02_mart_schema.sql` `DISTRIBUTED BY (photo_id)`; `--profile greenplum`; `gp_segment_id` query below |
| **Apache Airflow** | three DAGs in `dags/`, task dependencies, idempotent re-runs |
| **Python** | `include/` modules; async LLM batching in `llm_label.py` |
| **SQL performance tuning** | `sql/tuning/` — before/after `EXPLAIN ANALYZE` + index |
| **Pipelines at scale** | ELT pattern, OLTP→warehouse separation, dynamic target selection |
| **Data accuracy / observability / incident response** | `include/dq_checks.py` + `run_data_quality_checks` writing to `mart.dq_results` and failing the DAG |

---

## Quickstart

Prerequisites: Docker, the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli),
and [Ollama](https://ollama.com) running with `gemma4:e2b` pulled
(`ollama pull gemma4:e2b`).

```bash
cp .env.example .env            # defaults work out of the box

docker compose up -d            # Postgres on :5432 (the warehouse, by default)
astro dev start                 # prints the Airflow UI URL (e.g. http://jwst-stsci.localhost:6563)

# DAGs ship paused; unpause then trigger in order (or toggle them on in the UI):
for d in jwst_seed_postgres jwst_llm_label jwst_warehouse_load; do
  astro dev run dags unpause "$d"
done
astro dev run dags trigger jwst_seed_postgres    # ~765 rows -> raw.photos
astro dev run dags trigger jwst_llm_label        # local Gemma labels them (slow: ~50s/row)
astro dev run dags trigger jwst_warehouse_load   # ELT + DQ checks
```

Verify:

```bash
psql -h localhost -p 5432 -U jwst -d jwst -c \
  "SELECT label, n, pct FROM mart.label_distribution ORDER BY n DESC;"
psql -h localhost -p 5432 -U jwst -d jwst -c \
  "SELECT check_name, passed FROM mart.dq_results ORDER BY ts DESC LIMIT 4;"
```

### Optional: run the warehouse on Greenplum MPP

```bash
docker compose --profile greenplum up -d        # Greenplum (4 segments) on :5433
# set WAREHOUSE_TARGET=greenplum in .env, then re-run jwst_warehouse_load
# NOTE: Greenplum connects as gpadmin (no password), db `postgres`:
psql -h localhost -p 5433 -U gpadmin -d postgres -c \
  "SELECT gp_segment_id, count(*) FROM mart.photo_classification GROUP BY 1;"
```

The image is multi-arch (runs natively on Apple Silicon, no emulation) and
pre-initializes a 4-segment cluster, so the query above shows the fact table's
rows spread across segments — real MPP distribution by `photo_id`.

---

## How it works & why

A quick tour of the three things that make this a *senior*-shaped design, in
plain language.

### 1. Why two databases: `raw` (OLTP) vs. `mart` (warehouse)

`raw.*` is an **OLTP** ("online transaction processing") store — optimized for
writing and updating individual rows as data arrives. `mart.*` is the
**warehouse** — optimized for reading and aggregating, holding a denormalized,
query-friendly shape of the same data.

Keeping them separate means ingestion and analytics don't fight over the same
tables, and you can rebuild the warehouse without touching the source of truth.
This is the **ELT** ("extract, load, transform") pattern: land raw data first,
then transform it into marts inside the database.

### 2. What MPP / Greenplum / `DISTRIBUTED BY` actually do

A normal database keeps a table on one machine. An **MPP** ("massively parallel
processing") engine like Greenplum splits one logical table across many
**segments**, each holding a slice of the rows, so a query runs on all slices in
parallel and the results are combined.

How does it decide which row goes where? The **distribution key**. We use
`DISTRIBUTED BY (photo_id)` so rows are spread evenly by photo. The
`SELECT gp_segment_id, count(*) ... GROUP BY 1` query above *proves* the rows are
distributed — you'll see counts across multiple segments.

> Honest note: this runs a small 4-segment Greenplum in one container (a
> community multi-arch image, native on Apple Silicon). The distribution and DDL
> are real; the parallelism just isn't dramatic at 765 rows. Postgres is the
> default target because it needs no extra image; Greenplum is an opt-in profile
> for when you want to see real segment distribution.

### 3. The Docker / Astro plumbing

- The DAGs run **inside** an Airflow container (managed by the Astro CLI), while
  Postgres/Greenplum/Ollama run on the **host**. From inside the container the
  host is `host.docker.internal`, not `localhost` — hence `PG_HOST`/`GP_HOST` in
  `.env` point there. (Connection details come from env vars, not Airflow
  Connections — this runtime drops the fields of a `postgres` conn type.)
- Astro only mounts `dags/ plugins/ include/ tests/`. The source DuckDB therefore
  had to be **copied** into `include/jwst_source.duckdb` (a symlink to a path
  outside the mount root wouldn't resolve in the container).
- The image files are **not** duplicated — `include/images` is a symlink to the
  already-downloaded photo set. (The labeler is text-only and doesn't read them.)

---

## Tests

```bash
pytest tests/      # pure-Python DQ + LLM-parsing logic, no DB/model needed
```

## Layout

```
dags/    jwst_seed_postgres · jwst_llm_label · jwst_warehouse_load
include/ db.py (DuckDB source) · pg.py (engines) · llm_label.py · dq_checks.py
sql/     01_raw_schema · 02_mart_schema · 03_marts · tuning/
tests/   test_dq_checks · test_llm_label
```

## Prior iteration

An earlier version of this dataset lived entirely in DuckDB with image
embeddings, ResNet/XGBoost classifiers, and tag-rule labeling. This project
re-platforms onto a Postgres/Greenplum + Airflow stack and replaces the brittle
tag rules with LLM-from-text labeling; the ML training pieces were intentionally
dropped to keep the focus on data engineering.
