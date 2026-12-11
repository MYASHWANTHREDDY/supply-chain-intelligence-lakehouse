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

## Ingestion / Bronze / Silver / Gold (spec §4–§6)

| Requirement | Current state | Status |
|---|---|---|
| Upload batch to volume | planned next | planned |
| Metadata-driven ingestion config, audit tables (`pipeline_run`, `entity_run`, `watermark`, `file_manifest`) | planned next | planned |
| Parameterized Bronze notebook (checksum/manifest dedupe, schema drift policy) | planned next | planned |
| Silver MERGE (dedup by key+version, newer-wins, quarantine) | planned next | planned |
| Gold dimensional model (SCD2 dims, facts, inventory snapshot reconciliation) | planned | planned |
| Lakeflow Job orchestrating the chain | planned | planned |

## KPIs, dashboard, governance, evidence ledger

All **planned** — not started. Will not be claimed done until run against the actual
workspace with recorded row counts and query results.

## Scope decision

Following the spec's own priority ("deliver a working vertical slice before expanding
scale"): build one entity (`supplier`, smallest/simplest contract) end-to-end through
Bronze → Silver → Gold → a SQL query on actual Databricks compute first, verify it,
then widen to the remaining 7 entities using the same parameterized notebook pattern.
