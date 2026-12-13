# Audit backlog

A 22-phase audit/hardening prompt was run against this repo. Phase 1 (4 critical correctness
fixes) plus two Phase 2/5 items were implemented and verified for real - see
`docs/decisions.md` and `docs/resume-evidence.md`. Everything below is the rest of that
prompt: real, named gaps, deliberately **not implemented** in that pass, recorded here instead
of being claimed as done or silently dropped.

## Immutable order-event timestamp for `purchase_order_line` (audit item #10)

`fact_purchase_order.py` as-of joins `DimSupplier`/`DimProduct` on `po.updated_at`, which is a
mutable correction timestamp (it changes every time a PO line is corrected), not an immutable
business event time. A correction to a PO line's quantity could shift which dimension version
it's joined against, even though the order itself was placed at a fixed point in time.

Fixing this needs a new immutable column on `purchase_order_line` (e.g. `order_date`, set once
by the generator at row creation and carried forward unchanged by any later correction row for
the same key) - a data-contract change, not just a notebook change. That means: updating
`config/entities.json`, the generator (`src/generator/`), `sql/ddl/purchase_order_line.sql`
(additive column), `notebooks/bronze/ingest_bronze.py`'s schema dict, `merge_silver.py`'s
`select_columns`, regenerating all four fixture batches, re-verifying `expected.json`, and
re-running the full real-workspace verification this project already did once for the
original row counts. Related: `docs/decisions.md`'s existing "Supplier lead-time KPI uses an
implied order date" note documents a narrower, already-accepted version of the same underlying
gap (a KPI formula reconstructing `order_date` from `promised_date`) - that one is left as-is
(mathematically exact for this generator, already documented), but the fact-join case is a
genuine, open correctness gap.

## Genuine incremental Silver processing

Silver still does a full Bronze rescan per entity per run (a deliberate, documented tradeoff
at this row-count scale - see `docs/decisions.md`). Replacing it with real incremental
processing (Delta Change Data Feed, or a committed source-file/offset tracker) would need: a
durable per-entity processing boundary that only advances after a successful run, correct
handling of late-arriving records relative to that boundary (not a single global watermark
that could drop an out-of-order row), and a full-rebuild mode kept for verification/recovery.
The existing `scil_audit.watermark` table is unused today; this is the work that would give it
a purpose, or it should be removed along with its documentation if this is never pursued.

## Genuine incremental Gold recomputation

Every Gold MERGE already only touches changed rows at the row level (so reruns on unchanged
input write zero rows - verified, see `docs/resume-evidence.md`), but each run still re-derives
its *input* DataFrame from a full read of the relevant Silver table(s) rather than scoping to
only the business keys actually affected by the current batch. At this project's data volume
that read is cheap; at real scale it would need to be bounded by the same incremental boundary
as item above, with explicit handling for corrections that affect both an old and a new date
bucket or dimension version (e.g. a late shipment correction moving a row from one day's
snapshot to another).

## dbt-databricks integration

Not attempted. The spec allows plain Spark SQL/PySpark for Gold as the non-dbt path, which is
what this repo uses throughout. Adding dbt would mean standing up a `dbt/` project (profiles,
`dbt-databricks` adapter, SQL Warehouse auth), re-expressing the serving/analytical layer as
`stg_*`/`int_*`/`mart_*` models with schema + custom business-rule tests, and verifying actual
adapter execution against this workspace (not just `dbt compile`). Worth doing specifically for
the analytical/KPI layer rather than re-implementing the already-working PySpark Bronze/Silver
transformations.

## Local PySpark + Delta test harness

None exists today. The only local tests are the pure-Python generator tests
(`tests/unit/test_generator.py`, stdlib only, no Spark). Every notebook change in this audit
pass (SCD2 merge logic, reconcile checks, Bronze parsing, Gold publication) could only be
verified by actually running `databricks bundle run` against the real workspace - there is no
way to unit-test a `DeltaTable.merge()` call or a `spark.read.csv()` schema-drift check without
Spark. Installing `pyspark` + `delta-spark` locally (both pure pip packages, no cluster needed
for local-master Spark with Delta enabled) would let at least the deterministic parts of
Bronze/Silver/Gold logic run under plain `unittest`, closing this gap for future changes.

## Phase 7 test-scenario expansion

The 20+ specific scenarios listed in the original prompt (duplicate-record handling beyond
file-level dedup, equal-timestamp conflicts, quarantine replay after a reference arrives late,
multiple SCD2 changes to the same key in one batch, empty quality-check populations, retry
recovery, etc.) were not added as automated tests. Several of these scenarios have already been
exercised manually against the real workspace at least once (see `docs/resume-evidence.md`'s
walkthroughs), but "exercised once manually" and "covered by an automated, re-runnable test"
are different claims - only the latter is a real regression guard. Blocked in the near term by
the lack of a local test harness (previous item); real-workspace versions of these could be
written as a parameterized integration-test script today, at the cost of real quota per test
run.

## GitHub Actions CI

Not set up. A lightweight workflow for the parts that need no cloud credentials (Python syntax,
the existing `unittest` suite, YAML/JSON validation for the job bundles and dashboard
definition, `databricks bundle validate` if a CLI + read-only profile can be made available to
CI safely) is realistic; a Databricks-credentialed integration-test job is a separate, explicit
opt-in workflow, not something that silently runs or silently no-ops on every PR.

## Performance measurement

No systematic pass over Spark actions (repeated `.count()` calls, join strategies, shuffle
behavior) was done. At this project's row counts (hundreds to low thousands per entity) none
of this is a bottleneck - the full pipeline's measured task durations are already recorded in
`docs/resume-evidence.md` - so there is nothing to optimize against yet. Worth revisiting only
alongside a genuine scale test (10K-50K+ rows), not as a resume-keyword exercise against
current fixture sizes.

## Lakeflow Job retry/concurrency hardening

Current job definitions rely on default retry behavior and don't set explicit concurrency
limits or custom timeout values per task. Worth reviewing once there's an actual recovery
scenario this project needs to demonstrate beyond the ones already evidenced (missing-file
crash, duplicate-run replay) - adding retry/timeout configuration without a concrete failure
mode to test it against would be unverified configuration, not a verified improvement.
