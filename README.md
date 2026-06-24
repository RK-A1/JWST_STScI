# JWST_STScI — an end-to-end data pipeline for a space-telescope image archive

![Python](https://img.shields.io/badge/Python-3.12-blue)
![Postgres](https://img.shields.io/badge/PostgreSQL-16-336791)
![Greenplum](https://img.shields.io/badge/Greenplum-MPP-orange)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3-017CEE)
![Tests](https://img.shields.io/badge/tests-passing-brightgreen)

An automated pipeline that takes 765 James Webb Space Telescope images, has a
**locally-run AI model** read each image's description and sort it into a category,
and loads the organized results into an analytics database — with **data-quality
checks that fail the pipeline if anything looks wrong**.

It mirrors the day-to-day work behind a public science archive like
[MAST](https://archive.stsci.edu/): reliable ingestion, enrichment, and serving of
scientific data. Hands-on with **PostgreSQL, Greenplum (MPP), Apache Airflow, Python,
SQL performance tuning, and data-quality monitoring** — deliberately small-scale so the
*engineering* is the point. The AI labeling runs entirely on a local machine (no cloud,
no API keys).

---

## Results at a glance

| | | | |
|---|---|---|---|
| **765** images | **0.97** avg confidence | **4/4** quality checks pass | **3** idempotent Airflow DAGs |

The AI reads each image's text description and assigns one of five categories —
replacing an earlier, messier 11-category scheme:

![Example classifications](assets/classification_examples.png)

| galaxy | other | solar_system | nebula | star_or_cluster |
|---:|---:|---:|---:|---:|
| 251 (32.8%) | 247 (32.3%) | 119 (15.6%) | 116 (15.2%) | 32 (4.2%) |

---

## Architecture

```mermaid
flowchart LR
    DUCK[("DuckDB extract<br/>765 photos + text")]
    subgraph AF["Apache Airflow — 3 DAGs"]
        D1["seed_postgres"] --> D2["llm_label"] --> D3["warehouse_load"]
    end
    OLLAMA["Self-hosted Gemma<br/>(Ollama, text-only)"]
    subgraph OLTP["PostgreSQL — operational"]
        RP[("raw.photos")]
        RL[("raw.photo_labels")]
    end
    subgraph WH["Warehouse — Postgres or Greenplum MPP"]
        PC[("photo_classification")]
        DQ[("dq_results")]
    end
    DUCK --> D1 --> RP --> D2
    D2 <-->|title+description → category| OLLAMA
    D2 --> RL
    D3 --> PC
    D3 -->|quality gate, fails on violation| DQ
```

Extract into an operational store → enrich with an AI label → transform into a
query-optimized warehouse, with a data-quality gate at the end — the **ELT** pattern.

---

## Skills demonstrated → where to find them

| Skill | In this repo |
|---|---|
| **PostgreSQL** | operational `raw.*` + `mart.*` warehouse — [`sql/01_raw_schema.sql`](sql/01_raw_schema.sql), [`include/pg.py`](include/pg.py) |
| **Greenplum / MPP** | `DISTRIBUTED BY (photo_id)` across 4 segments — [`sql/02_mart_schema.sql`](sql/02_mart_schema.sql) |
| **Apache Airflow** | 3 DAGs, task dependencies, idempotent re-runs — [`dags/`](dags/) |
| **Python** | dialect layer + async LLM batching — [`include/llm_label.py`](include/llm_label.py) |
| **SQL performance tuning** | before/after `EXPLAIN ANALYZE` + index — [`sql/tuning/`](sql/tuning/) |
| **Data quality & observability** | checks that audit-log and **fail the DAG** — [`include/dq_checks.py`](include/dq_checks.py) |

---

## Quickstart

**Prerequisites:** Docker · [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli) ·
[Ollama](https://ollama.com) with `gemma4:e2b` (`ollama pull gemma4:e2b`).

```bash
cp .env.example .env
docker compose up -d            # PostgreSQL on :5432
astro dev start                 # prints the Airflow UI URL

# DAGs ship paused — unpause then trigger in order (or use the UI):
for d in jwst_seed_postgres jwst_llm_label jwst_warehouse_load; do
  astro dev run dags unpause "$d"
done
astro dev run dags trigger jwst_seed_postgres    # ~765 rows -> raw.photos
astro dev run dags trigger jwst_llm_label        # local Gemma labels them (~50s/row)
astro dev run dags trigger jwst_warehouse_load   # ELT + data-quality checks

# See the results:
psql -h localhost -p 5432 -U jwst -d jwst -c \
  "SELECT label, n, pct FROM mart.label_distribution ORDER BY n DESC;"
pytest tests/                   # pure-Python logic, no DB/model needed
```

---

## Design notes — the senior-level detail

**Operational vs. warehouse, on purpose.** `raw.*` is an OLTP store tuned for *writing*
rows as data arrives; `mart.*` is a warehouse tuned for *reading and aggregating*.
Separating them keeps ingestion and analytics from contending, and lets the warehouse
be rebuilt without touching the source of truth. The warehouse load is
truncate-and-reload and idempotent — re-running any DAG is always safe.

**Greenplum MPP.** An MPP engine splits one logical table across many *segments* so
queries run in parallel; the *distribution key* (`DISTRIBUTED BY (photo_id)`) decides
which segment each row lands on. The pipeline is target-agnostic — the same DAG writes
to Postgres or Greenplum, chosen by one env var, with the dialect difference isolated
to a single template token.

**Data quality as a first-class step.** The final task runs four checks (row-count
parity between stores, no NULL labels, every category in the allowed set, no orphans),
writes every result to an audit table, and **raises to fail the DAG** on any violation —
turning a silent data problem into a visible incident. The check logic is pure Python
and unit-tested without a database.

**Why an LLM for labels.** An earlier version used hand-written tag rules that produced
~11 lopsided, overlapping categories. This version has a small self-hosted model read
each image's title + description and pick one of five clean categories, constrained by a
tool-call schema with a JSON fallback so it never crashes the batch or emits an off-list
label — yielding the tidy distribution above at 0.97 average confidence.

### Optional: run the warehouse on Greenplum MPP

```bash
docker compose --profile greenplum up -d        # Greenplum (4 segments) on :5433
# set WAREHOUSE_TARGET=greenplum in .env, then re-run jwst_warehouse_load
psql -h localhost -p 5433 -U gpadmin -d postgres -c \
  "SELECT gp_segment_id, count(*) FROM mart.photo_classification GROUP BY 1;"
```

The multi-arch image runs natively on Apple Silicon and pre-initializes a 4-segment
cluster, so the query shows rows spread across segments — real MPP distribution.

---

## Layout & scope

```
dags/    seed_postgres · llm_label · warehouse_load
include/ db.py (DuckDB source) · pg.py (engines/dialect) · llm_label.py · dq_checks.py
sql/     01_raw_schema · 02_mart_schema · 03_marts · tuning/
tests/   test_dq_checks · test_llm_label
```

DAGs run inside an Airflow container while Postgres/Greenplum/Ollama run on the host
(via `host.docker.internal`); connection details come from env vars; image files are
**not** duplicated (`include/images` is a symlink — the labeler is text-only).
Intentionally focused on data engineering: a prior version's ResNet/XGBoost image
classifiers were dropped to keep this a clean demonstration of pipeline, database, and
orchestration skills.
