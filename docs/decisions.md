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
**not** changed to use staging in round 2 - adding a 9-table stage/publish cycle to a job that
only ever touches `dim_supplier` would add real overhead for no benefit, since it isn't the
table consumers (dashboard, `kpis.sql`) actually read from. It kept writing directly to
`scil_gold` as before. Round 3 then retired the job entirely for a different reason - see
"Round 3: retired `scil_vertical_slice`" below.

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

## Round 2: `dim_scd2.py` new-key regression (critical, confirmed and fixed)
The round-1 rewrite to a single staged Delta MERGE (previous entry) introduced a real bug: the
`changed` DataFrame matched both existing-changed keys *and* brand-new keys (a new key has no
`current_gold` row, so its `gold_attribute_hash` is null, which the `IS NULL OR hash differs`
filter treats as "changed"). `close_rows` was built unconditionally from all of `changed`,
including new keys - so a new key produced *two* rows headed into the MERGE: a correct insert
row, and a close row with every attribute/version/flag column `NULL` (nothing to close). The
close row has no matching target row (`current_flag = true`) for a key that never existed, so
it fell through to `whenNotMatchedInsert`, which was unconditional, and got inserted as garbage
alongside the correct row. On a fresh/empty-target load every key is "new," so this broke
*every* initial load, not just edge cases - only the round-1 verification runs (replaying
already-populated dimensions) happened never to exercise it.

Fixed by adding an `_is_new` column (`gold_attribute_hash.isNull()`) and building `close_rows`
only from `changed.filter(~F.col("_is_new"))` - a close row is now only ever generated for a
key that already has a current row to close. Added `condition="s.current_flag = true"` to
`whenNotMatchedInsert` as defense-in-depth, so even a close row that somehow still fails to
match is dropped rather than inserted. Verified with a dedicated isolated-schema regression
suite (see `docs/resume-evidence.md`) covering fresh initial load, new key against a populated
target, existing-key change, mixed new+changed, and unchanged replay - not just replays against
already-populated Gold tables, which is exactly how this bug went unnoticed the first time.

## Round 2: `gold_schema`/`silver_schema` allow-lists on every parameterized Gold/quality notebook
Every notebook that accepts a `gold_schema` (and, for `dim_scd2.py`, `silver_schema`) widget
now validates it against a static, code-owned set before touching any table, instead of letting
a typo'd or overridden value fail deep in the DAG with an opaque `TABLE_OR_VIEW_NOT_FOUND`. This
caught a real bug during this same round: `publish_gold.py`'s new `gold_schema`/`staging_schema`
widgets (added for isolated-schema testing) collided in name with the project's existing
job-level `gold_schema` parameter (`resources/full_pipeline_job.yml`, meaning "where Gold-
compute writes," almost always `scil_gold_staging`) - Databricks auto-fills a same-named widget
from a job-level parameter on any task that doesn't explicitly override it in `base_parameters`,
so `publish_gold` silently inherited `scil_gold_staging` as its own *publish target* too. The
allow-list rejected `'scil_gold_staging'` immediately with a clear `ValueError` on the very next
full-pipeline run, instead of silently leaving `scil_gold` never updated while every task still
reported success. Fixed by renaming `publish_gold.py`'s parameters to `publish_target_schema`/
`publish_source_schema` - names that don't collide with any existing job-level parameter - and
re-verified with a full `batch_01_initial` repair-run to `SUCCESS`.

## Round 2: isolated-schema regression testing instead of a local Spark harness
No local PySpark+Delta harness exists (see `docs/audit-backlog.md`), and the round-2 prompt
explicitly asked not to rely only on tests against already-populated Gold tables. Rather than
build a local harness in this pass, a throwaway `scil_test_scd2` (+`scil_test_scd2_staging`)
schema pair was created on the real workspace and a dedicated bundle-managed job
(`resources/scd2_regression_test_job.yml`) added to exercise `dim_scd2.py`, `reconcile_scd2.py`,
`reconcile_inventory.py`, and `publish_gold.py` against it with hand-written fixtures, then
dropped when done. Using `databricks jobs submit` (ad-hoc, non-persisted) for this was tried
first and rejected: it hit a Spark-Connect-only restriction
(`[NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE`) on `DataFrame.cache()` that a bundle-managed
job does not - every real pipeline run uses the same `.cache()` call successfully - so the test
job resource was kept as a real, reusable DABs resource instead of a one-off.

## Round 2: `publish_gold.py` mid-failure/recovery test
`fail_after_n_tables` (a test-only widget, default disabled, never set by the production job)
was added to let a test run interrupt `publish_gold` after publishing an exact number of the 9
Gold tables. Run against the isolated schema pair above with `fail_after_n_tables=3`: exactly
`dim_supplier`, `dim_product`, `dim_location` existed afterward (the first 3 of the fixed,
ordered `GOLD_TABLES` list) and the task raised as designed - confirming the per-table-atomic,
not cross-table-atomic, publication design actually behaves as documented. A clean rerun with
no failure injected then published all 9 tables, confirming a retry converges correctly from
that mixed state. This is a real, executed test of the recovery story, not just a restated
claim about per-table CTAS semantics.

## Round 2: `reconcile_inventory.py` null-safety, empty-population guard, and date-gap check
Three real gaps, confirmed by reading the code (not assumed from the prompt): `checkable_count
== 0` passed vacuously (an empty validation population was never actually checked);
`reconciliation_variance_qty != 0` silently excluded `NULL` variances via SQL three-valued
logic, so a null variance was never flagged even though it means the check never ran for that
row; and there was no check at all for a missing snapshot date in a product/location's daily
sequence. All three fixed and verified against the isolated schema above with deliberately
corrupted fixtures (a null variance on a checkable row, a one-day gap, and an empty table),
confirming each check fires on the bad case and the existing checks still pass cleanly on valid
data - not just confirming the code compiles.

## Round 2: KPI fixes verified live, but inert on the current dataset
The stockout-rate as-of join and fill-rate `LEFT JOIN`+`COALESCE` fixes (`sql/analytics/
kpis.sql` queries 1 and 5) were run live against real Gold data, side-by-side with their
pre-fix equivalents - both pairs returned **identical** numbers on this dataset, because the
generator never flips a product's `active` flag over time and never produces a non-cancelled
PO line with zero shipment rows (both confirmed directly by query). This does not mean the
bugs were fake: `tests/unit/test_kpi_fixtures.py`'s hand-computed fixtures independently prove
both the old and new logic differ on a case the real dataset just doesn't happen to contain
(fixed fill_rate 0.4 vs. old-buggy 0.6 on a fixture PO line with zero receipts). Reported here
rather than claiming a dashboard-visible numeric change that didn't actually occur.

## Round 3: retired `scil_vertical_slice`
`max_concurrent_runs: 1` (round 2) only serializes repeat runs of the *same* job - it did not
stop `scil_vertical_slice` and `scil_full_pipeline` from running concurrently and racing writes
against the exact same live `scil_bronze.supplier`/`scil_silver.supplier`/`scil_gold.dim_supplier`
tables, since the vertical slice wrote directly to them with no staging and no schema
parameterization in either `ingest_bronze.py` or `merge_silver.py`. Two fixes were available:
isolate the vertical slice into its own throwaway schema set, or retire it. Isolating it would
have meant adding brand-new schema-override parameters (and allow-lists) to two notebooks that
had none, plus duplicating Bronze/Silver/Gold DDL for a schema set used by nothing else -
real new surface area for a job whose remaining purpose (a fast single-entity sanity check) was
already a strict subset of what `scil_full_pipeline` does more safely and what
`scil_scd2_regression_test` already does for isolated-schema Gold/Silver-logic testing. Chose
retirement: deleted `resources/vertical_slice_job.yml`; `databricks bundle deploy -t dev`
confirmed the job removed from the workspace (`Deleted jobs.scil_vertical_slice` in the deploy
output, "Resources: ... 1 deleted"). Its historical verification runs remain recorded as fact
in `docs/resume-evidence.md` - what was true when they ran - with a note that the job no longer
exists.

## Round 3: removed the job-level `gold_schema` override from `full_pipeline_job.yml`
`full_pipeline_job.yml` had a job-level `gold_schema` parameter (default `scil_gold_staging`)
referenced by all 12 Gold-compute/quality tasks' `base_parameters`. Anyone running
`databricks bundle run scil_full_pipeline --params gold_schema=scil_gold` could redirect the
entire Gold-compute phase to write directly over published `scil_gold`, bypassing the staged
publish path round 2 added. Removed the job-level parameter entirely and hardcoded the literal
`gold_schema: scil_gold_staging` into all 12 task references - there is now no `--params` lever
in production that can touch where Gold-compute writes land. `publish_gold.py`'s own
`publish_target_schema`/`publish_source_schema` widgets (round 2) are unaffected, since they
were already named to avoid this exact collision. Each notebook's own allow-list (round 2) still
validates whatever literal it receives before any table I/O, so this is defense in depth, not a
replacement for it - removing the lever closes the gap at the source instead of relying solely
on the allow-list to catch a mistake after the fact (which is exactly what caught round 2's
`publish_gold` widget-name collision bug, described above). `resources/scd2_regression_test_job.yml`
is unaffected - it never used this job-level-parameter pattern; every task there already
hardcodes an isolated-schema literal directly.

## Round 3: `merge_silver.py` deterministic tie-break, MERGE-condition fix, null-safety, idempotent quarantine
Four real gaps, confirmed by reading the code: the dedup window's tie-break for equal-
`updated_at` rows was `_ingested_at` (wall-clock insert time, not a function of row content);
the MERGE's `whenMatchedUpdateAll` used a strict `>` on `updated_at`, which disagreed with the
window above (a genuinely conflicting equal-timestamp correction would be picked as the
window's winner, then silently rejected by the strict `>`); `is_valid` was not null-coalesced,
so a future entity's `validate` lambda producing a bare `NULL` could drop a row from both
`valid_df` and `invalid_df` with no disposition at all (not reachable today - every current
lambda happens to AND a risky comparison next to an `isNotNull()` guard for the same column -
but not structurally guaranteed); and quarantine writes were a plain `.write.mode("append")`,
duplicating the same unresolved bad row on every replay.

Fixed: the window now tie-breaks on Bronze's `_record_hash` (already computed in
`ingest_bronze.py`, a pure function of row content); the MERGE condition now also fires when
`source.updated_at = target.updated_at AND source.attribute_hash != target.attribute_hash`;
`is_valid` is wrapped in `F.coalesce(..., F.lit(False))`; quarantine writes are now a
`DeltaTable.merge()` matched on every content column via null-safe (`<=>`) equality with
`whenNotMatchedInsertAll()` only. A minimal, allow-listed `bronze_schema`/`silver_schema`
widget pair (default `scil_bronze`/`scil_silver`, mirroring `dim_scd2.py`'s existing pattern)
was added to `merge_silver.py` - it exists solely so this fix could be verified against an
isolated schema; no production job overrides it.

Verified live against a fresh throwaway schema pair (`scil_test_merge_bronze`/
`scil_test_merge_silver`, dropped after): (1) a clean initial load of one normal supplier row
plus one row for a `SUP-TIEBREAK` key loaded correctly; (2) a second Bronze row for
`SUP-TIEBREAK` with the *same* `updated_at` but different name/region/lead_time_days (and a
deliberately "larger" `_record_hash`) was added, and a second `merge_silver` run correctly
flipped Silver's `SUP-TIEBREAK` row from the first version to the second - the exact case the
old strict `>` MERGE condition would have silently rejected; (3) a `SUP-BAD` row with a null
`name` was quarantined with a clear reason; (4) a third, unchanged replay left Silver's two
rows untouched and the quarantine table still at exactly one `SUP-BAD` row (not duplicated),
confirming both idempotency claims. This is a real, executed test against serverless compute,
not a restated claim about the code.
