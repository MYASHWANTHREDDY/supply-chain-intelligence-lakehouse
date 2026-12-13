# Supply Chain Intelligence Lakehouse — Databricks Free Edition

A synthetic supply-chain lakehouse (sales, inventory, suppliers, shipments, purchase
orders) built on a real Databricks Free Edition workspace: zero-cost, serverless-only,
Unity Catalog, medallion architecture, SCD2 dimensions, Lakeflow Jobs orchestration.

## Problem

Demonstrate incremental Delta processing, dimensional modeling (SCD2), data quality gates
and inventory reconciliation on Databricks, without any paid resources — contrasting with
an earlier Microsoft Fabric version of this portfolio project. No Fabric, ADF, ADLS, Azure
deployment or Power BI Direct Lake involved.

## Architecture

See `docs/architecture.md`. In short: local deterministic generator -> CSV batch uploaded
to a Unity Catalog volume -> parameterized Bronze notebook -> Silver MERGE (dedup,
validate, newer-wins) -> Gold (SCD2 dimensions / facts) -> quality gate -> SQL warehouse.
Orchestrated by one ~29-task Lakeflow Job covering all 8 entities, deployed via Databricks
Asset Bundles.

## Status

**All 8 entities verified end-to-end on actual Databricks serverless compute**: Bronze ->
Silver -> Gold for product, supplier, location, purchase orders, shipments, sales,
inventory movements and the independent inventory-opening snapshot. Gold holds 2 SCD2
dimensions (supplier, product), 2 plain dimensions (location, date), 5 fact tables, and an
inventory-reconciliation fact that checks out to exactly zero variance against the
generator's independent ground truth. All 6 KPI queries from the spec run against real data
with recorded results. Orchestrated by one ~29-task Lakeflow Job
(`resources/full_pipeline_job.yml`), run 5 times across 3 different batches (initial load,
corrections, invalid rows) - every known-difference scenario in the spec (duplicate file,
schema drift, stale-vs-newer update, corrected order, late shipment, missing FK, invalid
quantity) was exercised against real ingestion, not just unit-tested locally.

See `docs/resume-evidence.md` for run IDs and results, `docs/implementation-plan.md` for the
full gap analysis (what's verified vs. planned), and `docs/decisions.md` for design
tradeoffs, including two real bugs found and fixed during testing.

A Databricks AI/BI dashboard (`sql/analytics/dashboard.lvdash.json`) is deployed and
published, with 4 KPI counters, 2 trend charts, a supplier bar chart, a category pie chart
and a reconciliation panel, all backed by the same Gold tables.

**Not built**: dbt-databricks integration, and row-level access tests (blocked -
single-owner account, no second test principal).

## Setup

```bash
databricks auth login --host <your-free-edition-workspace-url> --profile free-edition
```

See `docs/runbook.md` for one-time catalog/schema/volume/table setup (already done for this
workspace) and `.env.example` for configuration variable names (no secrets in it).

## Run

```bash
python3 -m src.generator.main --seed 42 --scale small --out data/generated
python3 -m unittest tests.unit.test_generator -v

databricks bundle deploy -t dev --profile free-edition
databricks bundle run scil_full_pipeline -t dev --profile free-edition --params batch_path=batch_01_initial
```

Full command sequence, including upload and the follow-up scenario batches, in
`docs/runbook.md`. `scil_vertical_slice` (supplier only) is a faster single-entity
regression job kept alongside the full pipeline.

## Tests

`tests/unit/test_generator.py` — 12 tests, no cloud credentials needed: determinism
(same seed -> identical file checksums), referential integrity, inventory movement sign
conventions, transfer-pair reconciliation, and the opening-balance identity
(`opening[day] + movements[day] == opening[day+1]`) across the full simulated calendar.

```bash
python3 -m unittest tests.unit.test_generator -v
```

No integration tests against live Databricks compute yet beyond the manual verification
recorded in `docs/resume-evidence.md` — automating those (e.g. a CLI-driven assertion
script that queries Gold after each job run) is planned, not done.

## Repository layout

```
src/generator/        deterministic synthetic source batches (stdlib only, no dependencies)
notebooks/             Bronze/Silver/Gold/quality notebooks, deployed via DABs
sql/ddl/               Delta table DDL for all 8 entities + Gold dims/facts
sql/analytics/kpis.sql the 6 spec KPI queries, run against real Gold tables
resources/             Databricks Asset Bundle job definitions (see jobs/README.md)
config/entities.json   source-of-truth entity contracts
tests/unit/            generator unit tests
docs/                  architecture, data contracts, decisions, runbook, evidence ledger, this plan
```

## Known limitations

- Catalog creation via CLI failed on Free Edition's default-storage model; used schemas
  inside the existing `workspace` catalog instead (see `docs/decisions.md`).
- No separate test principal available to verify row-level access denial; documented as
  blocked, not claimed.
- Silver re-scans the full Bronze table per entity per run rather than reading only new
  rows — a deliberate scale tradeoff for a small fixture, documented in `docs/decisions.md`.
- No dbt-databricks integration attempted; Gold is plain Spark SQL / PySpark.
- `watermark` audit table exists but is unused — redundant at this row-count scale given the
  full-Bronze-rescan design (see `docs/decisions.md`).

## Interview talking points

Managed storage vs. SQL Warehouse compute; Delta transaction boundaries and why Gold
assumes no cross-table atomicity; idempotent MERGE with a strict "newer version wins"
condition; SCD2 effective_from/effective_to semantics (and why effective_from is business
event time, not pipeline wall-clock time); as-of (event-time) fact-to-dimension joins vs.
current-dimension joins, and why it matters for historical correctness; inventory
reconciliation as an *enforced* release gate, not just a reported number, against an
independently-computed ground truth; two real bugs found and fixed during testing (a
too-narrow duplicate-file dedup key, and a missing-file-in-a-partial-batch crash) and how
each was diagnosed without corrupting already-published Gold rows; Free Edition's
serverless-only, catalog-storage-root constraints.
