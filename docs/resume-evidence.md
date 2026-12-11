# Evidence ledger

Workspace: Databricks Free Edition, profile `free-edition`, host
`dbc-4f2db9e4-c919.cloud.databricks.com`. Catalog `workspace`, schemas `scil_bronze` /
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
| Remaining 7 entities' Bronze/Silver/Gold (product, location, PO, shipment, sales, movement, inventory snapshot) | generator output exists; notebooks not yet written | — | — | — | — | planned |
| KPI SQL / dashboard | — | — | — | — | — | planned |
| dbt-databricks integration | — | — | — | — | — | planned |
| Row-level access tests with separate principals | — | — | — | — | — | blocked (single-owner Free Edition account; no second test principal available) |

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
