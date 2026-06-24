-- SQL performance tuning demonstration.
--
-- A common access pattern is "give me all photos with a given label". Without
-- an index on `label`, the planner must sequentially scan every row; a btree
-- index on `label` gives it the *option* of an index scan.
--
-- Honest note on scale: at 765 rows with only a handful of labels, Postgres may
-- still prefer a Seq Scan even with the index (a seq scan of a tiny table is
-- cheap). The `enable_seqscan = off` toggle below forces the planner to show
-- the index path so you can see the plan shape it WOULD use as the table grows.
-- The point of this artifact is the reasoning + the plan shape, not wall-clock.
--
-- Run this top-to-bottom against the warehouse and compare the plans:
--     psql -h localhost -p 5432 -U jwst -d jwst -f sql/tuning/label_lookup_tuning.sql
-- (use -p 5433 for the Greenplum target). Capture the output next to this file.

\echo '===== BEFORE: no index on label (expect a sequential scan) ====='
EXPLAIN ANALYZE
SELECT photo_id, title
FROM mart.photo_classification
WHERE label = 'nebula';

\echo '===== adding index ====='
CREATE INDEX IF NOT EXISTS idx_photo_classification_label
    ON mart.photo_classification (label);
ANALYZE mart.photo_classification;

\echo '===== AFTER: with index, planner free to choose ====='
EXPLAIN ANALYZE
SELECT photo_id, title
FROM mart.photo_classification
WHERE label = 'nebula';

\echo '===== AFTER (forced): index path the planner WOULD use at scale ====='
SET enable_seqscan = off;
EXPLAIN ANALYZE
SELECT photo_id, title
FROM mart.photo_classification
WHERE label = 'nebula';
RESET enable_seqscan;
