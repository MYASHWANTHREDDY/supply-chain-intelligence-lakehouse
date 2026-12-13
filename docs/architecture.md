# Architecture

```
local generator (src/generator)
      |  deterministic seeded CSV batches -> data/generated/ (gitignored, regenerate locally)
      v
databricks fs cp  ->  /Volumes/workspace/scil_bronze/raw_batches/<batch>/<entity>.csv
      v
Bronze notebook (notebooks/bronze/ingest_bronze.py)
  - checksum file against scil_audit.file_manifest (dedupe by checksum, not batch path)
  - append raw + source metadata to workspace.scil_bronze.<entity>
      v
Silver notebook (notebooks/silver/merge_silver.py)
  - full re-scan of Bronze for the entity, window-dedup to latest row per business key
  - validate; invalid rows -> workspace.scil_silver.<entity>_quarantine
  - MERGE into workspace.scil_silver.<entity> (newer-updated_at-wins)
      v
Gold notebook (notebooks/gold/<table>.py)
  - dimensions: SCD2 for supplier/product (effective_from/to, current_flag vs. Silver's
    current snapshot); plain upsert for location (no history); generated for date
  - facts/snapshots: as-of joins to dimension history (not current-dimension join)
      v
Quality gate (notebooks/quality/reconcile_*.py)
  - asserts invariants (exactly one current version per key, contiguous non-overlapping
    intervals, inventory reconciliation identity); failure blocks commit_run
      v
commit_run: only runs if every upstream task succeeded -> pipeline_run = SUCCESS
      v
Databricks SQL warehouse: ad-hoc queries, KPIs (sql/analytics/kpis.sql)
```

Orchestration: one Lakeflow Job (`resources/full_pipeline_job.yml`, deployed via DABs) - a
~29-task DAG over serverless compute, `{{job.run_id}}` threaded through every audit row as
the run identifier. `init_run` writes a `RUNNING` row to `pipeline_run`. Bronze tasks for all
8 entities run in parallel after `init_run`; Silver tasks depend on their own Bronze task
plus the Silver tasks of any entity they foreign-key-check against (so `silver_product` and
`silver_location` complete before `silver_sales_line`, which validates both FKs). Gold
dimensions depend on their Silver table; Gold facts depend on the dimensions they as-of-join
plus their own Silver table. `commit_run` (the only task with every terminal node as a
dependency, default `run_if: ALL_SUCCESS`) is the single point that flips `pipeline_run` to
`SUCCESS`; `mark_failed` (`run_if: AT_LEAST_ONE_FAILED`, depends on everything) flips it to
`FAILED` on any failure, leaving whatever was already published in place untouched (no
cross-table atomicity is assumed or needed, since nothing is considered "final" until
`commit_run` runs). A smaller `resources/vertical_slice_job.yml` (supplier only) is kept as a
fast single-entity regression check.

A batch directory does not have to contain every entity's file - Bronze treats a missing
file for an entity as `NO_FILE` (nothing to do this run), not a failure, since a corrections
batch typically only uploads the entities that actually changed.

## Why schemas in `workspace`, not a dedicated catalog

See `docs/decisions.md` — Free Edition's catalog-creation API needs an explicit storage
root the CLI couldn't resolve automatically; four schemas (`scil_bronze`, `scil_silver`,
`scil_gold`, `scil_audit`) inside the existing `workspace` catalog were used instead.
Functionally equivalent for everything this project does with Unity Catalog (managed Delta,
grants, volumes, lineage).

## Compute

Serverless only: `Serverless Starter Warehouse` (SQL) and serverless notebook tasks (Jobs).
No classic clusters, no instance types or autoscale configuration anywhere in this repo.

## Idempotency and replay

- **Bronze**: append-only; a duplicate file (same checksum) is detected before the append
  and skipped.
- **Silver**: MERGE keyed on business key with a strict "source version greater than
  target version" update condition. Rerunning with the same Bronze content is a no-op
  (the computed "latest row per key" set doesn't change).
- **Gold (SCD2)**: a new version is created only when the attribute hash of the latest
  Silver row differs from the current Gold version's hash. Rerunning with unchanged Silver
  input writes zero rows.
- **Gold (facts)**: upserted by their natural grain key (e.g. `sale_id, line_id`), so
  reprocessing the same Silver rows replaces the same fact rows rather than duplicating them.

This was exercised for real, not just by design: `batch_01_initial`, `batch_02_corrections`
and `batch_03_invalid` were each run through the full 29-task job; `batch_03_invalid`'s
`sales_line.csv` was (due to a harness retry) actually submitted as two separate job runs
against the identical file, and both produced the same final state - Bronze reported
`SKIPPED_DUPLICATE` on the second, Silver still rejected exactly the 2 bad rows, Gold's
`fact_sales` still held exactly 3000 rows, not 6000. See `docs/resume-evidence.md`.
