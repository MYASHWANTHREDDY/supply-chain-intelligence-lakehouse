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
stage_gold_snapshot: scil_gold_staging.<table> <- CREATE OR REPLACE ... AS SELECT * FROM
                     scil_gold.<table>, for all 9 tables (seeds staging from last publish)
      v
Gold notebook (notebooks/gold/<table>.py), targeting scil_gold_staging via `gold_schema`
  - dimensions: SCD2 for supplier/product (effective_from/to, current_flag vs. Silver's
    current snapshot, single atomic MERGE - see "Gold publication" below); plain upsert for
    location (no history); generated for date
  - facts/snapshots: as-of joins to dimension history (not current-dimension join)
      v
Quality gate (notebooks/quality/reconcile_*.py), validating scil_gold_staging
  - asserts invariants (exactly one current version per key, contiguous non-overlapping
    intervals, inventory reconciliation identity); failure blocks publish_gold/commit_run
      v
publish_gold: scil_gold.<table> <- CREATE OR REPLACE ... AS SELECT * FROM
              scil_gold_staging.<table>, for all 9 tables, only if every Gold/quality task
              succeeded (see "Gold publication" below)
      v
commit_run: only runs if publish_gold succeeded -> pipeline_run = SUCCESS
      v
Databricks SQL warehouse: ad-hoc queries, KPIs (sql/analytics/kpis.sql), dashboard - all read
scil_gold directly, so they only ever see the last successfully published state
```

## Gold publication: staging schema, atomic per-table publish

Every Gold notebook used to `MERGE` straight into the live `scil_gold.*` tables mid-run, with
nothing stopping a consumer from reading a partially-updated or not-yet-validated table. A
parallel `scil_gold_staging` schema (same 9 tables) now sits between Gold-compute and
`scil_gold`:

1. `stage_gold_snapshot` (right after `init_run`) seeds `scil_gold_staging` from the current
   `scil_gold` via `CREATE OR REPLACE TABLE ... AS SELECT`.
2. Every Gold/quality notebook takes a `gold_schema` parameter (`scil_gold_staging` in the
   job's default; `scil_gold` if run ad hoc/locally) and reads and writes exclusively within
   that schema for the rest of the run - including the as-of dimension reads every fact
   notebook does against `dim_product`/`dim_supplier`.
3. `publish_gold` runs only once every Gold/quality task has succeeded (the same dependency
   set `commit_run` used to have directly), and swaps each of the 9 tables from staging into
   `scil_gold`, one `CREATE OR REPLACE TABLE ... AS SELECT` per table, in dependency order.
4. `commit_run` now depends only on `publish_gold`.

**This is atomic per table, not across all 9 tables as one transaction** - Unity Catalog/Delta
has no multi-table transaction primitive. If `publish_gold` fails partway through, `scil_gold`
is left in a mixed state until retried. The guarantee that matters in practice: a run that
fails *anywhere before* `publish_gold` starts - Bronze, Silver, Gold-compute, or either
quality gate, which is every failure mode this pipeline has actually hit - leaves `scil_gold`
completely untouched. This per-table/mixed-state/clean-retry behavior was verified, not just
asserted: a test run against an isolated schema with `publish_gold.py`'s `fail_after_n_tables`
test hook stopped after exactly 3 of 9 tables, and a clean rerun then published all 9 - see
`docs/decisions.md`'s "mid-failure/recovery test" entry.

**Concurrency and schema-override protection**: `max_concurrent_runs: 1` on `full_pipeline_job`
prevents two overlapping runs of *that job* from trampling the shared `scil_gold_staging`
schema - a platform-level guard, not custom locking code. This alone does not stop a
*different* job from racing the same tables; round 3 closed that gap by retiring
`resources/vertical_slice_job.yml` (see "Retired: `scil_vertical_slice`" below) rather than
maintaining two jobs that could run concurrently against the same live Bronze/Silver/Gold
tables. Every notebook that takes a `gold_schema` (and, for `dim_scd2.py`/`merge_silver.py`,
`silver_schema`/`bronze_schema`) parameter validates it against a static allow-list before
touching any table, so a mistyped or overridden value fails immediately with a clear error
instead of deep in the DAG. `full_pipeline_job.yml` additionally hardcodes `gold_schema:
scil_gold_staging` as a literal in every Gold/quality task (no job-level parameter exists for
it anymore) - there is no `--params` lever left in production that can redirect Gold-compute
output to write directly over published `scil_gold`; only the isolated-schema regression test
job (which never touches real schemas) retains an overridable schema parameter.

**Retired: `scil_vertical_slice`**. The supplier-only fast-regression job that used to write
directly to live `scil_bronze`/`scil_silver`/`scil_gold` was removed in round 3 - it shared
those exact physical tables with `scil_full_pipeline`, and nothing prevented the two jobs from
running concurrently and racing writes against them. `scil_full_pipeline` already covers the
same Bronze->Silver->Gold path more safely (via staging, not direct-to-Gold) for all 8 entities,
and `scil_scd2_regression_test` already covers isolated Gold/Silver-logic testing without
touching live data - isolating the vertical slice into its own schema set would have meant
adding new schema-parameterization to two notebooks (`ingest_bronze.py`, `merge_silver.py`)
that had none, for a job whose remaining purpose was already a strict subset of the other two.
Its historical verification runs remain recorded in `docs/resume-evidence.md` as what was true
when they ran; the job itself no longer exists.

**Unity Catalog lineage note**: because `stage_gold_snapshot` reads Gold and writes staging at
the *start* of a run, and `publish_gold` reads staging and writes Gold at the *end* of the same
run, every `scil_gold.<table>`/`scil_gold_staging.<table>` pair has edges in both directions.
That's expected - a seed-then-swap safety buffer, not a real circular dependency - but a static
lineage graph has no time axis, so it renders as bidirectional. Unity Catalog's Lineage tab
only draws one of those two directions when viewed from the `scil_gold` table's own page (both
edges are recorded - the missing one is visible from the staging table's page instead), which
is a graph-rendering limitation of that UI, not a pipeline bug. `docs/screenshots/README.md`
captures the staging table's lineage view for this reason - it shows the fuller, more accurate
picture.

Orchestration: one Lakeflow Job (`resources/full_pipeline_job.yml`, deployed via DABs) - a
~32-task DAG over serverless compute, `{{job.run_id}}` threaded through every audit row as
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
`commit_run` runs).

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
- **Silver**: MERGE keyed on business key, updating when the source version is strictly
  newer, or when it's equal but the content differs (a genuinely conflicting equal-timestamp
  correction - round 3; previously a strict `>` silently rejected this case even though the
  dedup window had already picked it as the key's canonical winner). Rerunning with the same
  Bronze content is a no-op either way (the computed "latest row per key" set doesn't change).
  The dedup window's tie-break for equal-`updated_at` rows is Bronze's `_record_hash` (a pure
  function of row content), not `_ingested_at` (wall-clock insert time) - so the winner is the
  same regardless of what order a retry re-ingests rows in. Quarantine writes are a `MERGE`
  matched on every content column via null-safe equality, not a plain append, so replaying the
  same unresolved bad row doesn't duplicate it.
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
