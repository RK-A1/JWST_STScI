# JWST_STScI — an end-to-end data pipeline for a space-telescope image archive

![Python](https://img.shields.io/badge/Python-3.12-blue)
![Postgres](https://img.shields.io/badge/PostgreSQL-16-336791)
![Greenplum](https://img.shields.io/badge/Greenplum-MPP-orange)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3-017CEE)
![Tests](https://img.shields.io/badge/tests-passing-brightgreen)

**What this is, in one sentence:** an automated pipeline that takes 765 James Webb
Space Telescope images, has a locally-run AI model read each image's description and
sort it into a category, and loads the organized results into an analytics database —
with automatic quality checks that stop the pipeline if anything looks wrong.

**Why it matters:** this is the day-to-day shape of work behind a public science
archive like [MAST](https://archive.stsci.edu/) — reliable ingestion, enrichment, and
serving of scientific data. It demonstrates the core skills hands-on: **PostgreSQL,
Greenplum (MPP), Apache Airflow, Python, SQL performance tuning, and data-quality
monitoring** — deliberately at small scale so the *engineering* is the point, not the
data volume.

> Built on real JWST imagery metadata from NASA's public Flickr archive. The AI
> labeling runs **entirely on a local machine** (no cloud, no API keys).

---

## Results at a glance

| | |
|---|---|
| **Images processed** | 765 (filtered from ~4,300 to real space imagery only) |
| **Labeled by** | self-hosted Gemma model, reading text descriptions |
| **Avg. confidence** | 0.97 · only 5 rows flagged low-confidence |
| **Data-quality checks** | 4/4 passing (row parity, no-nulls, valid-category, no-orphans) |
| **Pipeline** | 3 Airflow DAGs, fully idempotent, runs end-to-end |

**Category distribution the pipeline produced** (replaces an earlier, messier
11-category scheme — see [The labeling story](#the-labeling-story-why-an-llm)):

| Category | Count | Share |
|---|---:|---:|
| galaxy | 251 | 32.8% |
| other | 247 | 32.3% |
| solar_system | 119 | 15.6% |
| nebula | 116 | 15.2% |
| star_or_cluster | 32 | 4.2% |

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source (read-only)"]
        DUCK[("DuckDB extract<br/>765 photos + descriptions")]
    end

    subgraph AF["Apache Airflow (Astro) — 3 DAGs"]
        D1["jwst_seed_postgres"]
        D2["jwst_llm_label"]
        D3["jwst_warehouse_load"]
    end

    subgraph OLTP["PostgreSQL — operational store"]
        RP[("raw.photos")]
        RL[("raw.photo_labels")]
    end

    subgraph WH["Warehouse — Postgres (default) or Greenplum MPP"]
        PC[("mart.photo_classification")]
        LD[("mart.label_distribution")]
        DQ[("mart.dq_results")]
    end

    OLLAMA["Self-hosted Gemma<br/>(Ollama, text-only)"]

    DUCK --> D1 --> RP
    D2 -->|reads title+description| OLLAMA
    OLLAMA -->|category + confidence| RL
    RP --> D2
    D3 --> PC --> LD
    D3 -->|quality gate, fails DAG on violation| DQ
```

**The flow:** extract into an operational store → enrich with an AI label →
transform into a query-optimized warehouse, with a data-quality gate at the end.
This is the **ELT** pattern (extract, load, transform) used across modern data
platforms.

```mermaid
flowchart LR
    A["seed_postgres<br/><i>load source data</i>"] --> B["llm_label<br/><i>AI categorization</i>"] --> C["warehouse_load<br/><i>ELT + quality checks</i>"]
```

---

## Skills demonstrated → where to find them

| Skill | In this repo |
|---|---|
| **PostgreSQL** | operational `raw.*` schema + default `mart.*` warehouse — [`sql/01_raw_schema.sql`](sql/01_raw_schema.sql), [`include/pg.py`](include/pg.py) |
| **Greenplum / MPP** | `DISTRIBUTED BY (photo_id)` across 4 segments — [`sql/02_mart_schema.sql`](sql/02_mart_schema.sql); see [Greenplum section](#optional-run-the-warehouse-on-greenplum-mpp) |
| **Apache Airflow** | 3 DAGs with task dependencies, idempotent re-runs — [`dags/`](dags/) |
| **Python** | connection/dialect layer + async LLM batching — [`include/llm_label.py`](include/llm_label.py) |
| **SQL performance tuning** | before/after `EXPLAIN ANALYZE` + index — [`sql/tuning/`](sql/tuning/) |
| **Data quality & observability** | checks that write an audit trail and **fail the DAG** on violation — [`include/dq_checks.py`](include/dq_checks.py) |
| **Pipeline design at scale** | OLTP→warehouse separation, swappable warehouse target — [`dags/jwst_warehouse_load.py`](dags/jwst_warehouse_load.py) |

---

## Quickstart

**Prerequisites:** Docker · [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli) ·
[Ollama](https://ollama.com) with `gemma4:e2b` pulled (`ollama pull gemma4:e2b`).

```bash
cp .env.example .env            # defaults work out of the box

docker compose up -d            # PostgreSQL on :5432
astro dev start                 # prints the Airflow UI URL (Astro reverse-proxy port)

# DAGs ship paused; unpause then trigger in order (or toggle them on in the UI):
for d in jwst_seed_postgres jwst_llm_label jwst_warehouse_load; do
  astro dev run dags unpause "$d"
done
astro dev run dags trigger jwst_seed_postgres    # ~765 rows -> raw.photos
astro dev run dags trigger jwst_llm_label        # local Gemma labels them (~50s/row)
astro dev run dags trigger jwst_warehouse_load   # ELT + data-quality checks
```

**See the results:**

```bash
psql -h localhost -p 5432 -U jwst -d jwst -c \
  "SELECT label, n, pct FROM mart.label_distribution ORDER BY n DESC;"
psql -h localhost -p 5432 -U jwst -d jwst -c \
  "SELECT check_name, passed FROM mart.dq_results ORDER BY ts DESC LIMIT 4;"
```

```bash
pytest tests/      # pure-Python data-quality + LLM-parsing logic, no DB/model needed
```

---

## How it works & why — the senior-level detail

Three design choices that are worth understanding, in plain language.

### 1. Two databases on purpose: operational (`raw`) vs. warehouse (`mart`)

`raw.*` is an **OLTP** store — tuned for *writing* individual rows as data arrives.
`mart.*` is the **warehouse** — tuned for *reading and aggregating*, holding a
denormalized, query-friendly copy. Separating them means ingestion and analytics
don't contend for the same tables, and the warehouse can be rebuilt without touching
the source of truth. The warehouse load is **truncate-and-reload and idempotent** —
re-running any DAG is always safe.

### 2. Greenplum MPP and `DISTRIBUTED BY`

A normal database keeps a table on one machine. An **MPP** ("massively parallel
processing") engine like Greenplum splits one logical table across many **segments**,
each holding a slice of the rows, so queries run on all slices in parallel. The
**distribution key** decides which row lands on which segment — here `DISTRIBUTED BY
(photo_id)`. The pipeline is **warehouse-target-agnostic**: the same DAG code writes
to either Postgres or Greenplum, chosen by one env var, with the dialect difference
isolated to a single template token.

### 3. Data quality as a first-class step

The final task runs four checks (row-count parity between operational and warehouse
stores, no NULL labels, every category within the allowed set, no orphaned rows),
**writes every result to an audit table** (`mart.dq_results`), and **raises to fail the
DAG** on any violation — turning a silent data problem into a visible, alertable
incident. The check logic is pure Python and unit-tested independently of any database.

### The labeling story (why an LLM)

An earlier iteration labeled images with hand-written tag rules, which produced ~11
overlapping, lopsided categories dominated by an "unclassified" bucket. This version
asks a **small self-hosted language model** to read each image's title + description
and pick exactly one of five clean categories, constrained by a tool-call schema with
a JSON-parsing fallback so it never crashes the batch and never emits an off-list
label. The result is the tidy 5-category distribution shown above — at 0.97 average
confidence.

### Optional: run the warehouse on Greenplum MPP

```bash
docker compose --profile greenplum up -d        # Greenplum (4 segments) on :5433
# set WAREHOUSE_TARGET=greenplum in .env, then re-run jwst_warehouse_load
psql -h localhost -p 5433 -U gpadmin -d postgres -c \
  "SELECT gp_segment_id, count(*) FROM mart.photo_classification GROUP BY 1;"
```

The image is multi-arch (runs natively on Apple Silicon, no emulation) and
pre-initializes a 4-segment cluster, so the query above shows the fact table's rows
spread across segments — real MPP distribution by `photo_id`.

---

## Repository layout

```
dags/    jwst_seed_postgres · jwst_llm_label · jwst_warehouse_load
include/ db.py (DuckDB source) · pg.py (engines/dialect) · llm_label.py · dq_checks.py
sql/     01_raw_schema · 02_mart_schema · 03_marts · tuning/ (EXPLAIN ANALYZE)
tests/   test_dq_checks · test_llm_label
```

A few engineering details worth noting: the DAGs run inside an Airflow container while
Postgres/Greenplum/Ollama run on the host (reached via `host.docker.internal`);
connection details come from environment variables; the source DuckDB is copied into
`include/` (Astro only mounts that path); and the image files themselves are **not**
duplicated — `include/images` is a symlink, and the labeler is text-only so it never
needs the pixels.

## Scope

Intentionally focused on **data engineering**. A prior version of this dataset included
ResNet/XGBoost image classifiers and embeddings; those were dropped here so the project
stays a clean, readable demonstration of pipeline, database, and orchestration skills
rather than an ML project.
