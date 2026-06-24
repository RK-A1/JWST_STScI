# SQL performance tuning

`label_lookup_tuning.sql` demonstrates a before/after index tuning pass on the
warehouse's most common filter — "all photos with label X".

## How to run

```bash
# Postgres warehouse (default)
psql -h localhost -p 5432 -U jwst -d jwst -f label_lookup_tuning.sql

# Greenplum warehouse (with --profile greenplum running)
psql -h localhost -p 5433 -U jwst -d jwst -f label_lookup_tuning.sql
```

## What to look for

- **Before:** the plan shows a `Seq Scan on photo_classification` with a `Filter`
  on `label` — every row is read and tested.
- **After (planner free):** with `idx_photo_classification_label` in place, the
  planner *may still* pick a Seq Scan — at 765 rows scanning the whole tiny table
  is genuinely cheaper than an index lookup. That's the planner being correct,
  not a failure.
- **After (forced, `enable_seqscan = off`):** this reveals the `Index Scan` /
  `Bitmap Heap Scan` path the planner *would* choose once the table is large
  enough for it to win. On Greenplum the index applies per segment, on top of the
  parallelism from `DISTRIBUTED BY`.

The takeaway is the **plan shape** and the reasoning, not wall-clock at toy
scale. Paste the captured `EXPLAIN ANALYZE` output here after running.

> Honest scale note: this is a laptop-scale demo. The same reasoning —
> identify the hot filter, check the plan, add the right index, re-check —
> is what SQL performance tuning looks like at archive scale.
