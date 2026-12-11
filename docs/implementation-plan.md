# Implementation plan — gap analysis

Spec: `03_databricks_supply_chain.md`. Workspace: Databricks Free Edition, profile
`free-edition`, host `dbc-4f2db9e4-c919.cloud.databricks.com`, catalog `workspace`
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
| Known-difference batches: duplicate file, schema drift, late shipment, corrected order, supplier attribute change, missing FK, invalid quantity | All 7 generated into `batch_02_corrections`, `batch_03_invalid`, `batch_04_duplicate` with an `expected.json` per batch | implemented-unverified (not yet run through ingestion) |
| Seeded runs reproduce checksums/aggregates | `tests/unit/test_generator.py::TestDeterminism` — same seed ⇒ identical file checksums | verified (local) |
| API extraction (suppliers, pagination/cursor, 429/5xx simulation) | Not built — file-batch path is the primary path per spec; API path is explicitly optional | planned |

## Ingestion / Bronze / Silver / Gold (spec §4–§6) — vertical slice: `supplier` only

| Requirement | Current state | Status |
|---|---|---|
| Upload batch to volume | `databricks fs cp` to `/Volumes/workspace/scil_bronze/raw_batches/<batch>/` | verified |
| Audit tables (`pipeline_run`, `entity_run`, `watermark`, `file_manifest`) | created, `watermark` not yet written to (not needed until incremental-bounds entities land) | implemented-unverified (watermark table itself: existing-verified; its use: planned) |
| Parameterized Bronze notebook (checksum/manifest dedupe, additive schema drift policy) | `notebooks/bronze/ingest_bronze.py`, run 3x (initial/correction/duplicate) | verified — see `docs/resume-evidence.md` |
| Silver MERGE (dedup by key+version, newer-wins, quarantine) | `notebooks/silver/merge_silver.py` | verified for newer-wins; quarantine path implemented but not yet exercised against a real invalid-supplier row (see gap below) |
| Gold dimensional model: SCD2 | `notebooks/gold/dim_supplier_scd2.py` + `notebooks/quality/reconcile_supplier.py` | verified: one current version per key, non-overlapping intervals, correct historical version created from a stale/newer update |
| Lakeflow Job orchestrating the chain | `resources/vertical_slice_job.yml`, DABs-deployed | verified: 3 real runs, all `TERMINATED SUCCESS` |
| Facts, inventory snapshot reconciliation, remaining 7 entities | generator output exists; notebooks not written | planned |
| Silver quarantine path exercised with an actual invalid row | code path exists (`invalid_df` branch) but no supplier batch in this repo currently fails `validate()` | implemented-unverified |

## KPIs, dashboard, governance, dbt

All **planned** — not started. Will not be claimed done until run against the actual
workspace with recorded row counts and query results.

## Scope decision and what's next

Vertical slice complete and verified end-to-end on real Free Edition compute: one entity
(`supplier`) through Bronze -> Silver -> Gold (SCD2) -> quality gate -> SQL query, plus the
three required replay scenarios (initial load, corrected/newer-wins update, duplicate-file
dedupe). A real bug (dedup key scoped too narrowly) was found and fixed during this slice;
see `docs/decisions.md` and `docs/resume-evidence.md`.

Next, in priority order per the spec's phase plan: (1) widen Bronze/Silver to the remaining
reference + transaction entities using the same pattern, (2) build the fact tables and
`FactInventorySnapshot` reconciliation against the generator's independent ground truth,
(3) KPI SQL and a small dashboard, (4) governance/evidence polish. Not started in this
session; left as `planned` rather than claimed done.
