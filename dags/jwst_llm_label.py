"""
jwst_llm_label — classify unlabeled photos with a self-hosted Gemma model.

  fetch_pending   raw.photos LEFT JOIN raw.photo_labels WHERE label IS NULL
       │
  label_and_write classify each from title+description (text-only), upsert
                  into raw.photo_labels

Manual / @once, but naturally incremental: it only labels rows that lack a
label, so re-runs are cheap and safe. Reads OLLAMA_HOST / MODEL from the env.
"""

import asyncio
import logging

from airflow.sdk import dag, task
from pendulum import datetime as pendulum_datetime

log = logging.getLogger(__name__)


@dag(
    dag_id="jwst_llm_label",
    start_date=pendulum_datetime(2024, 1, 1),
    schedule="@once",
    catchup=False,
    default_args={"owner": "jwst", "retries": 1},
    tags=["jwst", "llm", "label"],
    doc_md=__doc__,
)
def jwst_llm_label():

    @task
    def fetch_pending() -> list[dict]:
        from sqlalchemy import text

        from include.pg import get_oltp_engine

        engine = get_oltp_engine()
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT p.photo_id, p.title, p.description
                    FROM raw.photos p
                    LEFT JOIN raw.photo_labels l USING (photo_id)
                    WHERE l.photo_id IS NULL
                    ORDER BY p.photo_id
                    """
                )
            ).mappings().all()
        pending = [dict(r) for r in rows]
        log.info("%d photos pending labeling", len(pending))
        return pending

    @task
    def label_and_write(rows: list[dict]) -> int:
        if not rows:
            log.info("Nothing to label.")
            return 0

        from sqlalchemy import text

        from include.llm_label import classify_batch
        from include.pg import get_oltp_engine

        results = asyncio.run(classify_batch(rows))

        upsert = text(
            """
            INSERT INTO raw.photo_labels
                (photo_id, label, confidence, reasoning, model)
            VALUES
                (:photo_id, :label, :confidence, :reasoning, :model)
            ON CONFLICT (photo_id) DO UPDATE SET
                label      = EXCLUDED.label,
                confidence = EXCLUDED.confidence,
                reasoning  = EXCLUDED.reasoning,
                model      = EXCLUDED.model,
                labeled_at = now()
            """
        )
        engine = get_oltp_engine()
        with engine.begin() as conn:
            for r in results:
                conn.execute(upsert, r)
        log.info("Wrote %d labels", len(results))
        return len(results)

    label_and_write(fetch_pending())


jwst_llm_label()
