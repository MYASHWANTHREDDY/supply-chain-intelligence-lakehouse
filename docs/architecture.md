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
  - dimensions: SCD2 (effective_from/to, current_flag) vs. Silver's current snapshot
  - facts/snapshots: as-of joins to dimension history (not current-dimension join)
      v
Quality gate (notebooks/quality/reconcile_*.py)
  - asserts invariants (exactly one current version per key, contiguous non-overlapping
    intervals, reconciliation identity); only on pass does pipeline_run reach SUCCESS
      v
Databricks SQL warehouse: ad-hoc queries, KPIs, dashboard
```

Orchestration: one Lakeflow Job per vertical slice (`resources/*.yml`, deployed via DABs),
sequential tasks on serverless compute, `{{job.run_id}}` as the run identifier threaded
through every audit row. `init_run` writes a `RUNNING` row to `pipeline_run`; the last task
on the success path (`reconcile_*`) flips it to `SUCCESS`; a `mark_failed` task
(`run_if: AT_LEAST_ONE_FAILED`) flips it to `FAILED` on any upstream failure, leaving
whatever was already published in place (no cross-table atomicity is assumed or needed,
since nothing commits a "final" state until reconciliation passes).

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

This means the vertical slice's three test runs — initial load, a correction batch, and a
byte-identical duplicate batch — are safe to run in that order, or to retry any one of them,
without manual cleanup.
