# Design decisions

## Catalog creation blocked on Free Edition CLI; used schemas in `workspace` instead
`databricks catalogs create` failed: `Metastore storage root URL does not exist. Default
Storage is enabled in your account. You can use the UI to create a new catalog using
Default Storage, or please provide a storage location.` The metastore (`metastores
summary`) has no storage root configured at the metastore level — Free Edition's "Default
Storage" is applied per catalog through the UI, not through the `catalogs create` API used
without `--storage-root`. Rather than block on a UI step, four schemas were created inside
the existing `workspace` catalog: `scil_bronze`, `scil_silver`, `scil_gold`, `scil_audit`.
Alternative considered: create the catalog via the workspace UI first. Rejected for now
because it adds a manual step with no functional difference (Unity Catalog governance,
managed Delta, volumes all work identically inside a schema); documented as a known,
reversible simplification.

## File upload path: CLI `databricks fs cp` into a Unity Catalog volume
The spec requires "upload small CSV/JSON/Parquet batches to an authorized Unity Catalog
managed volume using the supported UI or CLI if available." `databricks fs cp` to a
`dbfs:/Volumes/...` path worked directly — no UI step needed, and it is scriptable/
reproducible from `docs/runbook.md`.

## Bronze/Silver are metadata-driven via an in-notebook Python dict, not an external config file
The spec asks for ingestion to be "parameterized... rather than duplicating notebooks" and
driven by per-entity metadata (primary key, watermark field, expected schema). `ENTITY_SCHEMAS`
/ `ENTITY_CONFIG` dicts keyed by entity name live directly in `ingest_bronze.py` /
`merge_silver.py`, rather than being read from `config/entities.json` at runtime. Reasoning:
a bundle-deployed notebook's working directory and relative-path file access inside Unity
Catalog Workspace Files is not guaranteed to be stable across deploy locations, and for 8
entities a literal dict is simpler to read, debug and extend than a path-dependent config
loader. `config/entities.json` remains the source of truth for the *contract itself* (used
by the generator and documented in `docs/data-contracts.md`); the notebook dicts are kept in
sync with it by hand as entities are onboarded. One generic notebook handles every entity
registered in its dict — only Gold is written per-table, because dimensional/fact modeling
genuinely differs table to table.

## Silver re-scans the full Bronze table every run, rather than reading only new rows
For the data volumes in this project (hundreds to low thousands of rows per entity), a full
re-scan of Bronze costs milliseconds to seconds of Spark time but removes an entire class of
incremental-watermark bugs: the final Silver state depends only on the *set* of
(business_key, version) rows ever ingested, not on how many times or in what order the job
ran. This makes duplicate-batch replay and reruns-after-partial-failure correct for free, at
the cost of reading more data than strictly necessary per run. Documented as a scale
tradeoff: `docs/decisions.md` should be revisited if/when row counts move into the 10K-50K+
range where a true incremental Silver read (bounded by the committed watermark) would be
needed to keep runtime bounded.

## Gold SCD2 effective_from uses business event time, not pipeline wall-clock time
`effective_from` for a new dimension version is the source row's `updated_at`, not
`current_timestamp()` at the time the Gold notebook ran. This keeps the pipeline idempotent:
rerunning Gold against unchanged Silver input produces zero new rows (the attribute_hash
comparison finds nothing changed), and a late-arriving correction is placed at the point in
business time it actually took effect, not at whatever time happens to process it.

## Found during testing: Bronze duplicate-file dedup was scoped to the wrong key
First implementation of the checksum dedup check in `ingest_bronze.py` filtered
`file_manifest` by `source = batch_path AND checksum = ...`, which only caught a replay of
the *same* batch folder. The spec's duplicate-file scenario is a byte-identical file
re-appearing under a *different* upload (e.g. `batch_04_duplicate/supplier.csv`, a copy of
`batch_01_initial/supplier.csv`) — this was not caught, and the file was re-ingested into
Bronze (10 redundant rows; `batch_04_duplicate` run showed `entity_run.status = SUCCESS`
instead of `SKIPPED_DUPLICATE`). Silver's dedup-by-latest-version logic absorbed the
redundant Bronze rows without corrupting Gold (`gold_dim_supplier` rows_written stayed 0 for
that run), so there was no incorrect business result, but the checksum-dedup requirement
itself was not met. Fixed by scoping the dedup check to `file_id (entity) + checksum`,
dropping `source` from the lookup. The bad run's Bronze/audit rows were deleted before
re-running the scenario cleanly. See `docs/resume-evidence.md` for the corrected run's
evidence.

## Found during testing: a missing entity file in a batch crashed, instead of no-op'ing
Widening the job to all 8 entities exposed that `batch_02_corrections` only uploads the 4
entities that actually have a known-difference scenario (product, supplier,
purchase_order_line, shipment_line) - it was never intended to re-upload the other 4
unchanged entities. The first run against it failed `bronze_location`, `bronze_sales_line`,
`bronze_inventory_movement` and `bronze_inventory_opening` with a `NameError` (a variable
used before assignment, from a hastily-ordered edit), which happened to be reached because
the file genuinely does not exist for those entities in that batch - the missing-file case
had no intentional handling at all. Fixed in two parts: (1) decided that a missing file for
an entity in a given batch is not an error - it means "no new data for this entity in this
run" - and added an explicit `NO_FILE` status/early-exit before any file I/O; (2) fixed the
variable-ordering bug this uncovered. The failed run was confirmed to have left
`pipeline_run` correctly `FAILED` (via `mark_failed`) with no partial Silver/Gold state
written for the entities that never got that far - re-running after the fix produced a clean
`SUCCESS`. See `docs/resume-evidence.md`.

## FactSales net_amount / cogs policy for cancelled and returned lines
A cancelled sale moved no money and consumed no inventory (the generator never emits a SALE
movement for it), so `net_amount = 0` and `cogs = 0`. A returned sale did complete and ship,
so it has both an original SALE movement and a later RETURN movement; its `net_amount` is
the *negative* of the gross amount (a refund) while `cogs` is still counted (the goods were
genuinely sold and cost was incurred, only the revenue was given back). A completed sale
counts both normally. This is a modeling choice made explicit here because the spec leaves
the exact cancellation/return revenue-recognition policy to the implementer.

## Supplier lead-time KPI uses an implied order date, not a stored one
The purchase_order_line contract (spec section 3) only requires `promised_date`, not an
order date - `order_date` is internal to the generator (used to compute `promised_date :=
order_date + supplier.lead_time_days`) but was never part of the exposed CSV columns. Rather
than widen the entity contract for one KPI, `sql/analytics/kpis.sql` reconstructs it as
`promised_date - supplier.lead_time_days`, which is mathematically exact for this generator.
Documented here so it is not mistaken for a stored, independently-sourced order date.

## Found via external audit: non-atomic SCD2 write, incomplete reconcile check, wrong turnover grain, unsafe Gold publication
A code-level audit (Phase 1 of a larger review prompt, independently verified against this
codebase before anything was changed) surfaced four real correctness gaps, fixed on the
`audit/critical-fixes-and-hardening` branch:

- **`dim_scd2.py` closed the old SCD2 version and inserted the new one as two separate Delta
  commits** (a `MERGE` then a separate `.write.mode("append")`). Between the two, a changed
  business key briefly had zero current rows in Gold. Fixed by rewriting it as a single
  `MERGE` using the standard Databricks SCD2-via-MERGE pattern: a staged source unions "close"
  rows (matched on key + `current_flag = true`) with "insert" rows tagged with a `_merge_key`
  of `NULL` so they can never match an existing target row and always fall through to the
  insert branch. One Delta commit now does both.
- **`reconcile_scd2.py` filtered to `current_flag = true` before grouping by key**, so a key
  with *zero* current rows (exactly what the bug above could produce) never appeared in the
  grouped result and was never flagged. Fixed to group over every row for the key first, then
  check the current-row count is exactly 1 - catching zero and multiple in one check. Also
  added: duplicate surrogate-key detection, null-required-field detection, and a check that
  every current row's `effective_to` is the sentinel end value.
- **Inventory turnover averaged `source_opening_value` across every individual
  product/location/day row**, which measures the average value of one product-location's
  stock, not the portfolio's average daily total inventory value - while the numerator
  (`total_cogs`) is portfolio-wide. Fixed in both `sql/analytics/kpis.sql` and the dashboard's
  `ds_kpis` dataset to sum opening value per calendar day first, then average across days.
- **Every Gold notebook wrote directly to the live `scil_gold.*` tables mid-run**, and
  `commit_run.py` only flipped an audit-table flag - it never gated what a consumer reading
  `scil_gold.*` directly (the dashboard, `kpis.sql`) could see. A run failing at
  `reconcile_inventory` (after Gold facts were already written) left partially-updated,
  unvalidated data fully visible. See the dedicated decision below for the fix.

## Safe Gold publication: staging schema + atomic per-table publish (not cross-table atomic)
Added a parallel `scil_gold_staging` schema (same 9 tables). A new `stage_gold_snapshot` task
seeds it from the current `scil_gold` at the start of every `scil_full_pipeline` run
(`CREATE OR REPLACE TABLE ... AS SELECT * FROM scil_gold.<t>`); every Gold/quality notebook
now takes a `gold_schema` parameter (`scil_gold_staging` in the job) and reads/writes
exclusively within that schema for the rest of the run. A new `publish_gold` task - depending
on everything `commit_run` used to depend on directly - runs only after every Gold/quality
task has succeeded, and atomically swaps each of the 9 tables from staging into `scil_gold`
(again via `CREATE OR REPLACE TABLE ... AS SELECT`, one Delta commit per table, in dependency
order). `commit_run` now depends only on `publish_gold`.

**This is atomic per table, not across all 9 tables as a single transaction** - Unity
Catalog/Delta has no multi-table transaction primitive, and this design does not claim one.
If `publish_gold` fails partway through, `scil_gold` is left in a mixed state until the batch
is retried; `mark_failed` still correctly leaves `pipeline_run` without a `SUCCESS` status.
The actual guarantee: a run that fails *before* `publish_gold` starts - which is every failure
mode this pipeline has hit in practice (schema drift, FK quarantine, reconciliation variance)
- leaves `scil_gold` completely untouched. Alternative considered and rejected: a
consumer-facing view using Delta `VERSION AS OF` keyed to a release-pointer table, which would
avoid the data-copy cost entirely - rejected because dynamic/correlated `VERSION AS OF` inside
a persisted `CREATE VIEW` is not confirmed-supported on this workspace's SQL warehouse, and
betting the whole publish-safety guarantee on an unverified feature risked an unverifiable
claim, which the audit explicitly warns against.

`resources/vertical_slice_job.yml` (the supplier-only fast regression check) was deliberately
**not** changed to use staging - adding a 9-table stage/publish cycle to a job that only ever
touches `dim_supplier` would add real overhead for no benefit, since it isn't the table
consumers (dashboard, `kpis.sql`) actually read from. It keeps writing directly to `scil_gold`
as before; this is a documented scope boundary, not an oversight.

## Parameterized SQL instead of f-string interpolation in every notebook's audit writes
Every notebook's audit-table writes (`pipeline_run`, `entity_run`, `file_manifest`) built SQL
via f-strings interpolating `run_id`, `entity`, `batch_path`, and computed row counts directly
into the statement text. These values are normally job-controlled, but `batch_path` in
particular is an operator-supplied `--params` override at `databricks bundle run` time, so the
pattern was a real (if narrow) SQL-injection surface, not just a style issue. Replaced with
Databricks Runtime's native named-parameter binding (`spark.sql("... :name ...", args={...})`)
everywhere - same statements, same behavior, values bound instead of interpolated. The fixed,
code-owned table-name lists in `stage_gold_snapshot.py`/`publish_gold.py` are still built with
f-strings deliberately - those names are literals in the file, never runtime input, so there
is nothing to parameterize there.

## Bronze hardening: UTF-8 BOM, empty files, duplicate header columns
Found while re-reading `ingest_bronze.py` for the publication fix (not from the original audit
prompt): a UTF-8 BOM at the start of a file would make the first core column look "missing"
and quarantine the whole file, since `raw_bytes.decode("utf-8")` leaves the BOM as a leading
`﻿` character on the first header name. Fixed by decoding with `utf-8-sig`. Also added:
an explicit `EMPTY_FILE` status (quarantined, clear error) for a 0-byte file, which previously
crashed on `.splitlines()[0]` with an unhandled `IndexError`; and an explicit duplicate-header-
column check (naming the duplicate) before the existing missing/undeclared-column checks,
which assume unique column names and would otherwise behave ambiguously on a repeated header.
