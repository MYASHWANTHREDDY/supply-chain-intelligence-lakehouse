# Evidence ledger

Workspace: Databricks Free Edition, profile `free-edition`, host
`<redacted>.cloud.databricks.com`. Catalog `workspace`, schemas `scil_bronze` /
`scil_silver` / `scil_gold` / `scil_audit`. Environment: local generator on macOS, Python
3.9.6, no cloud credentials; Databricks side is actual serverless compute.

| Claim | Implementation | Verification command | Run ID | Result | Date | Status |
|---|---|---|---|---|---|---|
| Deterministic synthetic generator, all 8 entity contracts | `src/generator/` | `python3 -m unittest tests.unit.test_generator -v` | n/a (local) | 12/12 tests pass | 2026-12-11 | verified |
| No negative stock by construction | `src/generator/inventory.py` | same as above, `test_no_negative_balance_clips`, `test_no_opening_balance_ever_negative` | n/a | `negative_balance_clips: 0` on seed 42 | 2026-12-11 | verified |
| Inventory reconciliation identity (opening + movements = next opening) | generator ground truth | `test_opening_plus_movements_equals_next_opening` | n/a | passes over full day range, all active (product,location) pairs | 2026-12-11 | verified |
| Bronze ingestion from an uploaded volume file, with checksum/manifest dedupe | `notebooks/bronze/ingest_bronze.py` | `databricks bundle run scil_vertical_slice --params batch_path=batch_01_initial` | 404760146723798 | 10 rows read/written, SUCCESS | 2026-12-11 | verified |
| Silver MERGE: newer-updated_at wins, stale cannot overwrite | `notebooks/silver/merge_silver.py` | corrections batch run, `SELECT * FROM scil_silver.supplier WHERE supplier_id='SUP-001'` | 131307194558397 | SUP-001 shows fresh values (EU-WEST, lead_time 8); stale row (same business key, older updated_at) not applied | 2026-12-11 | verified |
| Gold SCD2: one current version per key, non-overlapping intervals, as-of history preserved | `notebooks/gold/dim_supplier_scd2.py`, `notebooks/quality/reconcile_supplier.py` | same run; `SELECT * FROM scil_gold.dim_supplier WHERE supplier_id='SUP-001' ORDER BY version_no` | 131307194558397 | v1 closed at 2026-10-15T00:00:00Z, v2 opens at the same instant, `reconcile_supplier` passed (no AssertionError) | 2026-12-11 | verified |
| Duplicate-file detection is checksum-based, not batch-path-based | `notebooks/bronze/ingest_bronze.py` | duplicate batch run (after fix) | 718837229703293 | `entity_run` BRONZE stage: `rows_read=0, rows_written=0, status=SKIPPED_DUPLICATE`; `scil_bronze.supplier` stayed at 12 rows | 2026-12-11 | verified |
| Lakeflow Job orchestration (DAG, sequential tasks, serverless, parameterized) | `resources/vertical_slice_job.yml`, deployed via DABs | `databricks bundle run scil_vertical_slice -t dev` x3 | see above | All 3 runs `TERMINATED SUCCESS`; `pipeline_run` shows `RUNNING`->`SUCCESS` per run | 2026-12-11 | verified |
| Idempotency / replay safety | design: Bronze append+dedupe, Silver full-rescan MERGE, Gold hash-compare | 3 sequential runs above (initial, correction, duplicate) in one job, no manual cleanup between them | see above | correct final state after all 3 | 2026-12-11 | verified |
| Bug found & fixed during testing: Bronze dedup was scoped by `batch_path`, missed cross-batch duplicates | `docs/decisions.md` | buggy run 143897415794471 (SUCCESS instead of SKIPPED_DUPLICATE, 10 redundant Bronze rows); fixed, bad rows deleted, re-run (718837229703293) correct | 143897415794471 (bad), 718837229703293 (fixed) | documented, corrected, re-verified | 2026-12-11 | verified |
| All 8 entities' Bronze/Silver, full initial load | `notebooks/bronze/ingest_bronze.py`, `notebooks/silver/merge_silver.py` (generalized) | `databricks bundle run scil_full_pipeline --params batch_path=batch_01_initial` | 522714102241994 | every entity's row count matches `expected.json` exactly (product 60, location 8, PO 220, shipment 252, sales 3000, movement 3876, opening 21150); 0 rejected | 2026-12-12 | verified |
| Gold dims (DimProduct SCD2, DimLocation, DimDate) + all 5 facts | `notebooks/gold/dim_scd2.py`, `dim_location.py`, `dim_date.py`, `fact_*.py` | same run | 522714102241994 | all 9 Gold tables populated at expected row counts; `reconcile_scd2`/`reconcile_inventory` passed | 2026-12-12 | verified |
| FactInventorySnapshot reconciliation vs. independent ground truth | `notebooks/gold/fact_inventory_snapshot.py`, `notebooks/quality/reconcile_inventory.py` | `SELECT count(*) FROM fact_inventory_snapshot WHERE source_closing_qty IS NOT NULL AND reconciliation_variance_qty != 0` | 522714102241994 | `0` violations out of `20680` checkable product/location/day rows | 2026-12-12 | verified |
| Corrected PO line propagates through to Gold fact | `notebooks/gold/fact_purchase_order.py` | `SELECT * FROM fact_purchase_order WHERE po_id='PO-00001'` | 836938633016241 | `ordered_qty=479` (original 429 + 50), `status='OPEN'`, `updated_at`=correction timestamp — stale version not present | 2026-12-12 | verified |
| Late-shipment correction propagates through to Gold fact | `notebooks/gold/fact_shipment.py` | `SELECT * FROM fact_shipment WHERE shipment_id='SHIP-00001'` | 836938633016241 | `receive_date` = `2026-09-27` (original `2026-09-17` + the scenario's 10-day push), `on_time_flag=false` | 2026-12-12 | verified |
| Additive schema drift (product.country) accepted, not modeled as an attribute change | `notebooks/bronze/ingest_bronze.py`, `notebooks/gold/dim_scd2.py` | `SELECT product_id, country FROM bronze.product WHERE country IS NOT NULL`; `SELECT rows_written FROM entity_run WHERE entity='product' AND stage='GOLD'` | 836938633016241 | 5 rows show `country='US'` in Bronze; Gold `dim_product` `rows_written=0` for this run (correctly not a tracked-attribute change) | 2026-12-12 | verified |
| Silver quarantine with a real invalid-FK row and a real invalid-quantity row | `notebooks/silver/merge_silver.py`, `sales_line_quarantine` | `databricks bundle run ... --params batch_path=batch_03_invalid`; `SELECT * FROM sales_line_quarantine` | 741213112908416 (and 253717900487863, see bug note below) | both `SALE-ANOM01` (missing FK `PROD-99999`) and `SALE-ANOM02` (`sold_qty=-3`) quarantined with reason; neither present in Silver or `fact_sales` | 2026-12-12 | verified |
| Duplicate-run / replay safety (general, not supplier-specific) | full job design | an unplanned duplicate trigger actually submitted `batch_03_invalid` as two separate job runs against the identical file | 253717900487863, 741213112908416 | both `TERMINATED SUCCESS`; 2nd run's Bronze reported `SKIPPED_DUPLICATE`; `fact_sales` held exactly 3000 rows after both runs, not 6000; quarantine table received one audit append per run (by design — see `docs/decisions.md`) | 2026-12-12 | verified |
| All 6 KPI queries run against real Gold data | `sql/analytics/kpis.sql` | `databricks experimental aitools tools query --file <kpi>.sql` | n/a (ad-hoc query) | stockout rate 10.10% (2109/20880); inventory turnover 80.29x; supplier lead time 5.1-23.5 days by supplier; on-time delivery 26.19% (66/252); fill rate 99.83% (52079/52168); reconciliation variance 0/20680 | 2026-12-12 | verified |
| Lakeflow Job orchestrating all 8 entities (~29 tasks, parallel Bronze/Silver, dependent Gold) | `resources/full_pipeline_job.yml`, DABs-deployed | `databricks bundle run scil_full_pipeline -t dev` x5 across 3 batches | 522714102241994, 855320119519767 (failed), 836938633016241, 253717900487863, 741213112908416 | 4/5 `TERMINATED SUCCESS`; 1 `SUCCESS_WITH_FAILURES` caught a real bug (below), fixed, re-run clean | 2026-12-12 | verified |
| Bug found & fixed: a batch with only some entities' files crashed instead of no-op'ing | `docs/decisions.md` | `bronze_location`/`bronze_sales_line`/`bronze_inventory_movement`/`bronze_inventory_opening` all `FAILED` with `NameError: name 'started_at' is not defined` | 855320119519767 (bad) | confirmed `pipeline_run` correctly left `FAILED` (via `mark_failed`), no partial Silver/Gold state; fixed (explicit `NO_FILE` status + variable-ordering fix), redeployed, re-run (836938633016241) `TERMINATED SUCCESS` | 2026-12-12 | verified |
| Databricks SQL (AI/BI) dashboard | `sql/analytics/dashboard.lvdash.json`, deployed via `databricks lakeview create`/`publish` | `databricks lakeview get 01f1f68c3aac1f27acb6e50cc2039026`; all 4 underlying dataset queries independently run via `tools query` before deploy | 01f1f68c3aac1f27acb6e50cc2039026 | `lifecycle_state=ACTIVE`, published to warehouse `c9bf0a5d4fe90d64`, no field-mismatch warnings on create; 4 KPI counters + 2 trend lines + supplier bar chart + category pie + reconciliation panel, all backed by real Gold data | 2026-12-13 | verified (deployment + query correctness; widget rendering not visually inspected - no browser tool this session) |
| dbt-databricks integration | — | — | — | — | — | planned |
| Row-level access tests with separate principals | — | — | — | — | — | blocked (single-owner Free Edition account; no second test principal available) |

## Audit/hardening pass (branch `audit/critical-fixes-and-hardening`)

An external audit prompt (senior DE/Databricks persona, 22 phases) was run against this repo.
Every "Phase 1 critical" claim was independently verified against the actual code before being
accepted (see `docs/decisions.md`). Scope for this pass: all 4 Phase-1 fixes plus 2 Phase-2/5
items (parameterized SQL, Bronze hardening); everything else is tracked, not implemented, in
`docs/audit-backlog.md`.

| Claim | Implementation | Verification command | Run ID | Result | Date | Status |
|---|---|---|---|---|---|---|
| Atomic SCD2 write (single MERGE, no zero-current-version window) | `notebooks/gold/dim_scd2.py` | `databricks bundle run scil_full_pipeline --params batch_path=batch_05_scd2_verify` (hand-crafted 1-row supplier correction, SUP-002 lead_time_days 10->15) | 443813715134193 | `dim_supplier` shows exactly one current version per key before and after; SUP-002 v1 (`current_flag=false`, `effective_to=2026-11-01`) and v2 (`current_flag=true`, `effective_from=2026-11-01`, `lead_time_days=15`) both present, contiguous interval, correct surrogate keys `SUP-002-v1`/`SUP-002-v2`; `dim_supplier_scd2` entity_run `rows_written=1` | 2026-12-13 | verified |
| Completed `reconcile_scd2.py` (zero-current-version, duplicate-SK, null-field, sentinel-end checks) | `notebooks/quality/reconcile_scd2.py` | same run | 443813715134193 | `reconcile_dim_supplier`/`reconcile_dim_product` both passed (required for `publish_gold`/`commit_run` to run at all; `pipeline_run.status='SUCCESS'`) | 2026-12-13 | verified |
| Corrected inventory turnover grain (daily portfolio total, not per-row average) | `sql/analytics/kpis.sql`, `sql/analytics/dashboard.lvdash.json` (`ds_kpis`) | corrected query run directly via `tools query` against live Gold | n/a (ad-hoc query) | `total_cogs=1,154,553.09`, `avg_inventory_value=6,758,725.71` (daily-total average, not per-row), `inventory_turnover=0.171` - vs. the old (wrong) grain's `80.29`; reconciliation unaffected: still `0/20,680` violations | 2026-12-13 | verified (query logic only - the live Lakeview dashboard artifact itself was not redeployed from this branch; see note below) |
| Safe Gold publication (staging schema + atomic per-table publish) - positive path | `notebooks/gold/stage_gold_snapshot.py`, `publish_gold.py`, every Gold/quality notebook's `gold_schema` param, `resources/full_pipeline_job.yml` | `databricks bundle run scil_full_pipeline --params batch_path=batch_01_initial` (pure replay) then `...batch_path=batch_05_scd2_verify` (real change) | 500988849171505, 443813715134193 | both `TERMINATED SUCCESS`; `publish_gold` entity_run shows `rows_written=9` (all 9 tables swapped) both times; all non-supplier row counts identical across both runs and to the pre-existing historical baseline (product 60, location 8, PO 220, shipment 252, sales 3000, movement 3876, snapshot 21150) | 2026-12-13 | verified |
| Safe Gold publication - negative path (a run that fails before `publish_gold` leaves `scil_gold` untouched) | same | `databricks bundle run scil_full_pipeline --params batch_path=batch_01_initial,gold_schema=scil_gold_staging_bogus` (deliberate, safe failure - no real data corrupted) | 878330392630745 | `TERMINATED SUCCESS_WITH_FAILURES`; `gold_dim_supplier`/`gold_dim_product`/`gold_dim_location`/`gold_dim_date` `FAILED` (table-not-found on the bogus schema); every downstream task incl. `publish_gold` and `commit_run` `SKIPPED`/`UPSTREAM_FAILED`; `mark_failed` `SUCCESS`, `pipeline_run.status='FAILED'`, `error_code='UPSTREAM_TASK_FAILED'`; `scil_gold` row counts identical before/after (12/60/8/153/3000/220/252/3876/21150) and SUP-002 still shows the prior run's correction, not reverted or corrupted | 2026-12-13 | verified |
| Parameterized SQL (no f-string interpolation of `run_id`/`entity`/`batch_path` in audit writes) | every notebook in `notebooks/` | exercised by every run above (all audit-table inserts/updates use `spark.sql(..., args={...})`) | 500988849171505, 443813715134193, 878330392630745 | all audit rows written correctly across 3 real runs, no SQL errors | 2026-12-13 | verified |
| Bronze hardening (UTF-8 BOM, empty-file, duplicate-header) | `notebooks/bronze/ingest_bronze.py` | code review + exercised indirectly (existing, non-BOM, non-empty, non-duplicate-header fixtures still ingest correctly across all 3 runs above) | 500988849171505 | Bronze `SKIPPED_DUPLICATE` on every entity for the unchanged `batch_01_initial` replay, exactly as before - confirms the rewritten checksum/header logic didn't regress the existing path | 2026-12-13 | verified (existing-path regression only - no BOM/empty/duplicate-header fixture was constructed to positively exercise the new branches; would need a dedicated malformed-file test, not done in this pass) |
| dbt-databricks integration, genuine incremental processing, local test harness, CI, performance pass | — | — | — | — | — | planned (see `docs/audit-backlog.md`) |
| Immutable `order_date` for `fact_purchase_order` historical dimension join | — | — | — | — | — | planned (see `docs/audit-backlog.md`) |

Note on the dashboard: the corrected turnover query was verified by running it directly
against live Gold tables (same result the dashboard would show), but the deployed Lakeview
dashboard artifact (`dashboard_id=01f1f68c3aac1f27acb6e50cc2039026`) was **not** redeployed
from this branch - it's a live, previously-shared resource, and redeploying it from an
unmerged feature branch was deliberately avoided. Redeploy with `databricks lakeview update`
(see `docs/runbook.md`) once this branch is merged.

## Owner walkthrough (traced example)

1. **Source record**: `data/generated/batch_02_corrections/supplier.csv` contains two rows
   for `SUP-001` — a stale one (`updated_at=2026-09-01T00:00Z`, unchanged attributes) and a
   fresh one (`updated_at=2026-10-15T00:00Z`, `region` changed `US-EAST`->`EU-WEST`,
   `lead_time_days` changed `3`->`8`).
2. **Transformation**: Bronze appends both rows as-is (job run `131307194558397`). Silver's
   window-dedup keeps only the fresh row per `supplier_id` (`ORDER BY updated_at DESC`).
   Gold's SCD2 merge sees the Silver attribute_hash differ from Gold's current version,
   closes `SUP-001-v1` at `effective_to = 2026-10-15T00:00Z`, and inserts `SUP-001-v2` with
   `effective_from` at the same instant.
3. **Target record**: `workspace.scil_gold.dim_supplier` now holds both versions; querying
   `current_flag = true` returns only v2; an as-of query for any date before 2026-10-15
   would still correctly join to v1 (not implemented as a fact yet in this slice, but the
   dimension history needed for it is in place and reconciliation-tested).
4. **Failure/recovery walkthrough**: the bug described above is the real one encountered —
   a dedup key that was too narrow let a duplicate file back in. Recovery was: diagnose via
   `entity_run` showing `SUCCESS` where `SKIPPED_DUPLICATE` was expected, fix the notebook,
   delete the specific bad rows by `_run_id`/`run_id` (not a blanket re-run), redeploy, and
   re-run the scenario — demonstrating that a bad run's blast radius is contained to rows
   tagged with its own run_id.
5. **Rerun the demonstration**: see `docs/runbook.md` steps 3-5.

## Second walkthrough: inventory reconciliation (the capstone KPI)

1. **Source record**: `data/generated/batch_01_initial/inventory_opening.csv` is the
   generator's *independent* ground truth - computed directly from the same movement list
   that also gets uploaded as `inventory_movement.csv`, but written to a separate file and
   never joined to it inside the generator itself.
2. **Transformation**: `fact_inventory_movement.py` builds a Gold fact from the movements;
   `fact_inventory_snapshot.py` independently re-aggregates that fact by
   (product, location, day) and adds it to the *source's own* opening balance, producing
   `computed_closing_qty`. It separately reads the source's opening balance for the *next*
   day as `source_closing_qty`. These two numbers were computed through entirely different
   code paths (one via Bronze/Silver/Gold movement processing, one via a straight read of
   the independent snapshot file) and must still agree.
3. **Target record**: `reconciliation_variance_qty = computed_closing_qty - source_closing_qty`
   is `0` for all `20680` checkable rows (run `522714102241994`) - not approximately zero,
   exactly zero, because the underlying data has no noise by construction.
4. **Enforcement, not just reporting**: `notebooks/quality/reconcile_inventory.py` raises an
   `AssertionError` (failing the task, blocking `commit_run`) if any checkable row has a
   nonzero variance - this was wired as a release gate specifically so a future regression
   in the movement-sign logic would be caught by the pipeline itself, not just by eyeballing
   a dashboard.
5. **Rerun the demonstration**:
   `databricks bundle run scil_full_pipeline --params batch_path=batch_01_initial`, then
   query `workspace.scil_gold.fact_inventory_snapshot` or run KPI query 6
   (`sql/analytics/kpis.sql`).

## Third walkthrough: the missing-file failure/recovery (widening to all entities)

1. **What happened**: widening Bronze/Silver to all 8 entities and running against
   `batch_02_corrections` (which intentionally only uploads 4 of the 8 entities' files)
   exposed that a missing file had no defined behavior - it hit a `NameError` instead of a
   deliberate no-op, because `started_at` was referenced before it was assigned in a hastily
   ordered edit.
2. **Diagnosis**: `databricks jobs get-run-output <failed task's run_id>` showed the exact
   Python traceback; `databricks jobs get-run <job run id>` showed exactly which 4 Bronze
   tasks failed (location, sales_line, inventory_movement, inventory_opening - precisely the
   4 entities with no file in that batch) and that everything downstream of them was
   correctly `SKIPPED` (`UPSTREAM_FAILED`), not silently run against stale data.
3. **Recovery**: confirmed `pipeline_run` for the bad run (`855320119519767`) was left
   `FAILED` by `mark_failed`, with zero rows written to any table for the entities that never
   got past the crash - fixed the variable ordering, added an explicit `NO_FILE` status/
   early-exit, redeployed, and re-ran the same batch. The entities that *had* already
   succeeded in the failed run (product, supplier, purchase_order_line, shipment_line, via
   checksum dedup) were not reprocessed; the 4 that failed now correctly report `NO_FILE` and
   the run reaches `commit_run`.
4. **Rerun the demonstration**: `databricks bundle run scil_full_pipeline --params
   batch_path=batch_02_corrections`; compare `entity_run.status` across runs
   `855320119519767` (bad) and `836938633016241` (fixed).
