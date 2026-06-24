-- Aggregate mart: label distribution. Rebuilt each warehouse run.
-- A plain table (not a view) so it materializes the counts and a reviewer can
-- query it directly; refreshed with TRUNCATE + INSERT for idempotency.

CREATE TABLE IF NOT EXISTS mart.label_distribution (
    label TEXT,
    n     BIGINT,
    pct   NUMERIC(5, 2)
);

TRUNCATE mart.label_distribution;

INSERT INTO mart.label_distribution (label, n, pct)
SELECT
    label,
    count(*)                                              AS n,
    round(100.0 * count(*) / sum(count(*)) OVER (), 2)    AS pct
FROM mart.photo_classification
GROUP BY label
ORDER BY n DESC;
