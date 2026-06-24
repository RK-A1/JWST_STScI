-- OLTP / "operational" layer (Postgres).
--
-- This is where raw ingested rows land, one row per source record. It is the
-- write side of the pipeline: the seed DAG upserts photos here and the LLM DAG
-- writes labels here. Query-optimized aggregates live separately in the `mart`
-- schema (see 02_mart_schema.sql) — that OLTP/warehouse split is deliberate.

CREATE SCHEMA IF NOT EXISTS raw;

-- One row per JWST photo (already filtered to real space images upstream).
CREATE TABLE IF NOT EXISTS raw.photos (
    photo_id      BIGINT PRIMARY KEY,
    title         TEXT,
    description   TEXT,
    tags          TEXT[],
    image_path    TEXT,                 -- host-resolved path under include/images/
    date_taken    TIMESTAMP,
    date_ingested TIMESTAMP NOT NULL DEFAULT now()
);

-- One row per photo once the LLM has classified it. Separate table (not a
-- column on raw.photos) so labeling is an independent, re-runnable step and the
-- model output keeps its own provenance (confidence, reasoning, model name).
CREATE TABLE IF NOT EXISTS raw.photo_labels (
    photo_id   BIGINT PRIMARY KEY REFERENCES raw.photos (photo_id),
    label      TEXT NOT NULL,
    confidence DOUBLE PRECISION,
    reasoning  TEXT,
    model      TEXT,
    labeled_at TIMESTAMP NOT NULL DEFAULT now()
);
