# Implementation plan — gap analysis

Spec: `03_databricks_supply_chain.md`. Workspace: Databricks Free Edition, profile
`free-edition`, host `<redacted>.cloud.databricks.com`, catalog `workspace`
(catalog creation needs a storage root the CLI can't resolve on Free Edition's
account-level default storage — schemas inside the existing `workspace` catalog
were used instead: `scil_bronze`, `scil_silver`, `scil_gold`, `scil_audit`).

Status values: `existing-verified`, `planned`, `implemented-unverified`, `verified`, `blocked`.

## Preflight (Phase 1)

| Requirement | Current state | Status |
|---|---|---|
| Confirm Free Edition workspace, re-auth | `databricks current-user me --profile free-edition` succeeded after OAuth login | verified |
| Catalog/schema/volume available | Created `workspace.scil_bronze/scil_silver/scil_gold/scil_audit` + `workspace.scil_bronze.raw_batches` volume via CLI | verified |
| SQL warehouse available | `Serverless Starter Warehouse` (2X-Small, serverless) present, state STOPPED (starts on first query) | existing-verified |
| No classic clusters / external locations | `databricks clusters list` returns none; no external locations created | verified |

## Source data contracts and generator (spec §3)

| Requirement | Current state | Status |
|---|---|---|
| All 8 entity contracts (product, supplier, location, purchase_order_line, shipment_line, sales_line, inventory_movement, inventory_opening) | `src/generator/` produces all 8 as deterministic seeded CSVs; columns documented in `config/entities.json` | verified (local) |
| Referential consistency (PO→supplier/product, shipment→PO, movement signs, transfer pairing) | Enforced by construction + asserted in `tests/unit/test_generator.py` (12/12 passing) | verified (local) |
| No negative stock unless flagged anomaly | Demand-driven transfer sizing achieves 0 clips on seed 42 (`negative_balance_clips: 0` in `expected.json`); clip safety net still in code | verified (local) |
| Known-difference batches: duplicate file, schema drift, late shipment, corrected order, supplier attribute change, missing FK, invalid quantity | All 7 generated into `batch_02_corrections`, `batch_03_invalid`, `batch_04_duplicate`; all 7 run through real ingestion (see evidence ledger) | verified |
| Seeded runs reproduce checksums/aggregates | `tests/unit/test_generator.py::TestDeterminism` — same seed ⇒ identical file checksums | verified (local) |
| API extraction (suppliers, pagination/cursor, 429/5xx simulation) | Not built — file-batch path is the primary path per spec; API path is explicitly optional | planned |

## Ingestion / Bronze / Silver / Gold (spec §4–§6) — all 8 entities

| Requirement | Current state | Status |
|---|---|---|
| Upload batch to volume | `databricks fs cp` to `/Volumes/workspace/scil_bronze/raw_batches/<batch>/`, all batches/entities uploaded | verified |
| Audit tables (`pipeline_run`, `entity_run`, `watermark`, `file_manifest`) | created and written every run; `watermark` table exists but still unused (full-Bronze-rescan design means it is not needed at this scale - see `docs/decisions.md`) | verified except `watermark` use: planned |
| Parameterized Bronze notebook, all 8 entities (checksum/manifest dedupe, additive schema drift policy, missing-file-is-not-failure) | `notebooks/bronze/ingest_bronze.py`, one generic notebook, run against `batch_01_initial`/`batch_02_corrections`/`batch_03_invalid` | verified — see `docs/resume-evidence.md` |
| Silver MERGE, all 8 entities (dedup by key+version, newer-wins, FK validation, quarantine) | `notebooks/silver/merge_silver.py` | verified: newer-wins (supplier, PO correction, late shipment), FK quarantine exercised with real invalid sales rows (missing FK + negative qty), 0 rejects on valid batches |
| Gold dimensional model: SCD2 (supplier, product), plain dims (location, date) | `notebooks/gold/dim_scd2.py`, `dim_location.py`, `dim_date.py` + `notebooks/quality/reconcile_scd2.py` | verified: one current version per key, non-overlapping intervals, correct historical version from a stale/newer update, idempotent reruns write 0 rows |
| Gold facts (Sales, PurchaseOrder, Shipment, InventoryMovement) | `notebooks/gold/fact_*.py` | verified: row counts match generator `expected.json` exactly; corrected PO line and late-shipment correction both verified to propagate through to the fact row by direct query |
| FactInventorySnapshot + reconciliation against the independent ground-truth `inventory_opening` | `notebooks/gold/fact_inventory_snapshot.py` + `notebooks/quality/reconcile_inventory.py` | verified: 0/20680 checkable rows have nonzero variance on the initial-load batch |
| Lakeflow Job orchestrating the full chain | `resources/full_pipeline_job.yml` (~32 tasks), DABs-deployed (the earlier `resources/vertical_slice_job.yml` fast supplier-only check was retired in round 3 - see `docs/decisions.md`) | verified: 5 real runs across 3 batches, all `TERMINATED SUCCESS` (one `SUCCESS_WITH_FAILURES` caught a real bug, fixed, re-verified) |

## KPIs (spec §7)

`sql/analytics/kpis.sql` - all 6 metrics run against real Gold tables with real numbers
recorded in `docs/resume-evidence.md`: stockout rate, inventory turnover, supplier lead time
(per supplier), on-time delivery rate, fill rate, reconciliation variance. Status: **verified**.

Dashboard: **verified** - `sql/analytics/dashboard.lvdash.json` deployed via `databricks
lakeview create` + `publish` as dashboard `01f1f68c3aac1f27acb6e50cc2039026`. 4 datasets (KPI
summary, inventory/stockout trend, supplier lead time, sales by category), all SQL tested
via CLI before deploy; 4 KPI counters, 2 trend lines, a supplier bar chart, a category pie
chart, and a reconciliation-variance panel. Widget-level visual rendering was not inspected
in a browser (no browser tool in this session) - the server accepted the definition with no
field-mismatch warnings, and every underlying query was independently verified to return the
expected data before being wired into the dashboard.

## Governance / dbt

- Table comments, schema lineage docs: **verified** (every DDL statement has a `COMMENT`;
  `docs/architecture.md`/`docs/data-contracts.md` document lineage).
- Row-level access tests with a separate test principal: **blocked** - single-owner Free
  Edition account, no second principal available.
- dbt-databricks integration: **planned, not attempted** - Gold is plain PySpark/Spark SQL,
  which the spec explicitly allows as the non-dbt path.

## Scope decision and what's next

All 8 entities now run end-to-end through Bronze -> Silver -> Gold on real Free Edition
serverless compute: dimensions (2 SCD2, 1 plain, 1 generated), 5 facts, inventory
reconciliation, and all 6 KPIs - evidenced with real run IDs and query results in
`docs/resume-evidence.md`. Two real bugs were found and fixed while widening scope (see
`docs/decisions.md`): a missing-file-in-a-partial-batch crash, and (from the earlier vertical
slice) a too-narrow duplicate-file dedup key.

Remaining, explicitly deferred rather than claimed done: dbt-databricks integration,
row-level access tests (blocked, not just undone), and active `watermark` table usage (the
full-Bronze-rescan design makes it currently redundant at this data volume).
