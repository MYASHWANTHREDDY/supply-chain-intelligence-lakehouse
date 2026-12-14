# Audit backlog

A 22-phase audit/hardening prompt was run against this repo. Phase 1 (4 critical correctness
fixes) plus two Phase 2/5 items were implemented and verified for real - see
`docs/decisions.md` and `docs/resume-evidence.md`. A second-round audit then found and fixed a
regression in that first pass's SCD2 rewrite (new dimension keys could insert a null-field
garbage row - see `docs/decisions.md`'s "dim_scd2.py new-key regression" entry) plus a scoped
set of P1 hardening items; that round's remaining backlog is folded in below. Everything below
is real, named gaps, deliberately **not implemented** in either pass, recorded here instead of
being claimed as done or silently dropped.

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

Round 3 re-examined this item (it was explicitly in scope, with an explicit opt-out: "if
feasible without destabilizing the existing project... otherwise, retain the accurately
documented limitation") and declined to implement it - the data-contract change above is larger
than anything else in that round, and round 3's own closing instruction was to finalize the
project rather than start another architectural revision. Decision: keep this backlogged.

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

Still no real local Spark harness. Round 2 added `tests/unit/test_bronze_validation.py` (a
deliberate pure-Python *mirror* of `ingest_bronze.py`'s header/BOM/duplicate-column logic, not
a shared import - see `src/bronze_validation.py`'s docstring) and
`tests/unit/test_kpi_fixtures.py` (hand-computed fixtures proving the fill-rate/stockout-rate
SQL fixes algorithmically, again as reimplementations, not executions, of the SQL). These close
the gap for logic that happens to be Spark-free; they do **not** test `DeltaTable.merge()` or
any real Spark execution. Every MERGE/Gold-compute/publish change this round was verified
instead by running the actual notebooks against an isolated throwaway schema
(`scil_test_scd2`) on the real workspace via a dedicated bundle-managed job
(`resources/scd2_regression_test_job.yml`) - real serverless compute, not a local substitute.
Installing `pyspark` + `delta-spark` locally remains the only way to close this for good.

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

Implemented in round 2 (`.github/workflows/ci.yml`): the `unittest` suite, a YAML parse check
over `resources/*.yml`, a JSON parse check over the dashboard and `config/entities.json`, and a
`py_compile` syntax pass over every notebook. All four steps were dry-run locally before being
committed. This is explicitly config/syntax validation only - there is no Databricks credential
in CI, so it cannot run `databricks bundle validate` or verify any actual Spark/Delta/Lakeflow
behavior; that still requires the real-workspace runs this project does by hand. Observing this
workflow pass on GitHub itself is still pending - it can only be seen green after the branch is
pushed, which needs separate approval.

## Performance measurement

No systematic pass over Spark actions (repeated `.count()` calls, join strategies, shuffle
behavior) was done. At this project's row counts (hundreds to low thousands per entity) none
of this is a bottleneck - the full pipeline's measured task durations are already recorded in
`docs/resume-evidence.md` - so there is nothing to optimize against yet. Worth revisiting only
alongside a genuine scale test (10K-50K+ rows), not as a resume-keyword exercise against
current fixture sizes.

## Lakeflow Job retry/concurrency hardening

`max_concurrent_runs: 1` was added to `resources/full_pipeline_job.yml` in round 2, preventing
two overlapping runs of that job from trampling the shared `scil_gold_staging` schema. Round 2
also added it to the now-retired `resources/vertical_slice_job.yml`, but that guard only
serialized repeat runs of *that* job - it did nothing to stop `scil_vertical_slice` and
`scil_full_pipeline` running concurrently and racing writes against the live Bronze/Silver/Gold
tables they both touched. Round 3 closed that gap at the root by retiring
`scil_vertical_slice` entirely (see `docs/decisions.md`'s "Retired: `scil_vertical_slice`"
entry) rather than adding cross-job locking - `scil_full_pipeline` and the isolated-schema
`scil_scd2_regression_test` job cover its purposes without sharing any live table between two
jobs that could run at once. Explicit per-task retry counts and custom timeout values are still
unset (default behavior). Worth reviewing once there's an actual retry-exhaustion or timeout
scenario this project needs to demonstrate beyond the ones already evidenced (missing-file
crash, duplicate-run replay, the mid-publish-failure test in `docs/decisions.md`) - adding that
configuration without a concrete failure mode to test it against would be unverified
configuration, not a verified improvement.
