"""
jwst_warehouse_load — ELT from the Postgres OLTP store into the warehouse.

  ensure_warehouse_schema   create mart.* (with DISTRIBUTED BY on Greenplum)
       │
  load_classification       join raw.photos + raw.photo_labels in Postgres,
                            truncate+reload mart.photo_classification
       │
  refresh_marts             rebuild mart.label_distribution
       │
  run_data_quality_checks   parity / null / enum / orphan checks; write to
                            mart.dq_results and RAISE if any fail

Target is chosen by WAREHOUSE_TARGET (postgres default, greenplum opt-in).
Manual / @once — the inputs are static after seeding + labeling.
"""

import logging
import uuid

from airflow.sdk import dag, task
from pendulum import datetime as pendulum_datetime

log = logging.getLogger(__name__)


@dag(
    dag_id="jwst_warehouse_load",
    start_date=pendulum_datetime(2024, 1, 1),
    schedule="@once",
    catchup=False,
    default_args={"owner": "jwst", "retries": 1},
    tags=["jwst", "warehouse", "mpp", "dq"],
    doc_md=__doc__,
)
def jwst_warehouse_load():

    @task
    def ensure_warehouse_schema() -> None:
        from include.pg import get_warehouse_engine, run_sql_file, warehouse_target

        run_sql_file(get_warehouse_engine(), "02_mart_schema.sql", distribution=True)
        log.info("mart.* schema ready on target=%s", warehouse_target())

    @task
    def load_classification() -> int:
        from sqlalchemy import text

        from include.pg import get_oltp_engine, get_warehouse_engine

        # Read the denormalized fact rows from the OLTP store.
        with get_oltp_engine().connect() as oltp:
            rows = oltp.execute(
                text(
                    """
                    SELECT
                        p.photo_id,
                        l.label,
                        l.confidence,
                        (l.confidence < 0.6)                  AS is_low_confidence,
                        p.title,
                        p.date_taken,
                        EXTRACT(YEAR FROM p.date_taken)::INT  AS year_taken
                    FROM raw.photos p
                    JOIN raw.photo_labels l USING (photo_id)
                    ORDER BY p.photo_id
                    """
                )
            ).mappings().all()

        # Truncate + reload into the warehouse (idempotent at demo scale).
        insert = text(
            """
            INSERT INTO mart.photo_classification
                (photo_id, label, confidence, is_low_confidence,
                 title, date_taken, year_taken)
            VALUES
                (:photo_id, :label, :confidence, :is_low_confidence,
                 :title, :date_taken, :year_taken)
            """
        )
        wh = get_warehouse_engine()
        with wh.begin() as conn:
            conn.execute(text("TRUNCATE mart.photo_classification"))
            for r in rows:
                conn.execute(insert, dict(r))
        log.info("Loaded %d rows into mart.photo_classification", len(rows))
        return len(rows)

    @task
    def refresh_marts(loaded: int) -> None:
        from include.pg import get_warehouse_engine, run_sql_file

        run_sql_file(get_warehouse_engine(), "03_marts.sql")
        log.info("Refreshed mart.label_distribution")

    @task
    def run_data_quality_checks(loaded: int) -> None:
        from sqlalchemy import text

        from include import dq_checks as dq
        from include.pg import get_oltp_engine, get_warehouse_engine

        run_id = uuid.uuid4().hex[:12]

        with get_oltp_engine().connect() as oltp:
            raw_labeled = oltp.execute(
                text(
                    """
                    SELECT count(*) FROM raw.photos p
                    JOIN raw.photo_labels l USING (photo_id)
                    """
                )
            ).scalar_one()
            raw_ids = {
                r[0]
                for r in oltp.execute(text("SELECT photo_id FROM raw.photos")).all()
            }

        wh = get_warehouse_engine()
        with wh.connect() as conn:
            wh_count = conn.execute(
                text("SELECT count(*) FROM mart.photo_classification")
            ).scalar_one()
            null_labels = conn.execute(
                text(
                    "SELECT count(*) FROM mart.photo_classification "
                    "WHERE label IS NULL"
                )
            ).scalar_one()
            observed_labels = {
                r[0]
                for r in conn.execute(
                    text("SELECT DISTINCT label FROM mart.photo_classification")
                ).all()
            }
            wh_ids = {
                r[0]
                for r in conn.execute(
                    text("SELECT photo_id FROM mart.photo_classification")
                ).all()
            }

        orphans = len(wh_ids - raw_ids)

        results = [
            dq.check_row_count_parity(raw_labeled, wh_count),
            dq.check_no_null_labels(null_labels),
            dq.check_labels_in_enum(observed_labels),
            dq.check_no_orphan_facts(orphans),
        ]

        # Record every result (pass or fail) to the audit trail.
        ins = text(
            """
            INSERT INTO mart.dq_results
                (run_id, check_name, passed, observed, expected)
            VALUES (:run_id, :check_name, :passed, :observed, :expected)
            """
        )
        with wh.begin() as conn:
            for res in results:
                conn.execute(
                    ins,
                    {
                        "run_id": run_id,
                        "check_name": res.check_name,
                        "passed": res.passed,
                        "observed": res.observed,
                        "expected": res.expected,
                    },
                )

        failed = [r for r in results if not r.passed]
        for r in results:
            log.info(
                "DQ %-18s %s (observed=%s expected=%s)",
                r.check_name,
                "PASS" if r.passed else "FAIL",
                r.observed,
                r.expected,
            )
        if failed:
            # Raising turns a data problem into a visible Airflow failure/alert.
            names = ", ".join(r.check_name for r in failed)
            raise ValueError(f"Data quality checks failed: {names} (run_id={run_id})")

    # Schema must exist before the load; the load result feeds refresh and DQ.
    loaded = load_classification()
    ensure_warehouse_schema() >> loaded
    refresh_marts(loaded) >> run_data_quality_checks(loaded)


jwst_warehouse_load()
