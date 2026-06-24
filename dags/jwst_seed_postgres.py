"""
jwst_seed_postgres — one-time extract/load from the copied source DuckDB into
the Postgres OLTP store.

  ensure_schema   create raw.* tables (idempotent)
       │
  extract_load    read real-space-image rows from include/jwst_source.duckdb
                  (photo_id >= 52258025987) and upsert into raw.photos

Manual / @once: the source is a static extract, so there is nothing to poll.
Re-running is safe (upsert on conflict).
"""

import logging

from airflow.sdk import dag, task
from pendulum import datetime as pendulum_datetime

log = logging.getLogger(__name__)


@dag(
    dag_id="jwst_seed_postgres",
    start_date=pendulum_datetime(2024, 1, 1),
    schedule="@once",
    catchup=False,
    default_args={"owner": "jwst", "retries": 1},
    tags=["jwst", "seed", "postgres"],
    doc_md=__doc__,
)
def jwst_seed_postgres():

    @task
    def ensure_schema() -> None:
        from include.pg import get_oltp_engine, run_sql_file

        run_sql_file(get_oltp_engine(), "01_raw_schema.sql")
        log.info("raw.* schema ready")

    @task
    def extract_load() -> int:
        from sqlalchemy import Text, bindparam, text
        from sqlalchemy.dialects.postgresql import ARRAY

        from include.db import fetch_space_photos
        from include.pg import get_oltp_engine

        rows = fetch_space_photos()
        log.info("Extracted %d space photos from source DuckDB", len(rows))

        # Type the `tags` bind as a Postgres text[] so SQLAlchemy/psycopg adapt
        # the Python list correctly — including the empty list [] (65 rows have
        # no tags), which psycopg cannot type on its own.
        upsert = text(
            """
            INSERT INTO raw.photos
                (photo_id, title, description, tags, image_path, date_taken)
            VALUES
                (:photo_id, :title, :description, :tags, :image_path, :date_taken)
            ON CONFLICT (photo_id) DO UPDATE SET
                title       = EXCLUDED.title,
                description = EXCLUDED.description,
                tags        = EXCLUDED.tags,
                image_path  = EXCLUDED.image_path,
                date_taken  = EXCLUDED.date_taken
            """
        ).bindparams(bindparam("tags", type_=ARRAY(Text)))

        engine = get_oltp_engine()
        with engine.begin() as conn:
            for r in rows:
                conn.execute(upsert, r)
        log.info("Upserted %d rows into raw.photos", len(rows))
        return len(rows)

    ensure_schema() >> extract_load()


jwst_seed_postgres()
