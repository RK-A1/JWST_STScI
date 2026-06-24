-- Warehouse / analytics layer.
--
-- One flat fact table (no star schema — at 765 rows that would be ceremony).
-- It denormalizes the photo + its label into the shape queries actually want.
--
-- Greenplum note: the {{DISTRIBUTION}} token is replaced at runtime by
-- include/pg.py — with "DISTRIBUTED BY (photo_id)" on Greenplum (so rows are
-- spread across segments by photo_id and queries run in parallel), and with an
-- empty string on plain Postgres (which has no such clause). This is the one
-- piece of dialect that differs between the two warehouse targets.

CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS mart.photo_classification (
    photo_id          BIGINT,
    label             TEXT,
    confidence        DOUBLE PRECISION,
    is_low_confidence BOOLEAN,          -- confidence < 0.6
    title             TEXT,
    date_taken        TIMESTAMP,
    year_taken        INTEGER
) {{DISTRIBUTION}};

-- Data-quality results: every warehouse run appends pass/fail rows here, giving
-- a queryable audit trail (the "observability / incident response" surface).
CREATE TABLE IF NOT EXISTS mart.dq_results (
    run_id     TEXT,
    check_name TEXT,
    passed     BOOLEAN,
    observed   TEXT,
    expected   TEXT,
    ts         TIMESTAMP NOT NULL DEFAULT now()
) {{DISTRIBUTION_DQ}};
