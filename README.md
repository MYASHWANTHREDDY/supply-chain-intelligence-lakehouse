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
Orchestrated by one Lakeflow Job per vertical slice, deployed via Databricks Asset Bundles.

## Status

**Vertical slice verified end-to-end on actual Databricks compute** for the `supplier`
entity: initial load, a corrected/newer-wins attribute update (SCD2), and a duplicate-file
replay (checksum dedupe) all ran as real job runs with recorded row counts. See
`docs/resume-evidence.md` for run IDs and results, `docs/implementation-plan.md` for the
full gap analysis (what's verified vs. planned), and `docs/decisions.md` for design
tradeoffs, including a dedup bug found and fixed during testing.

The remaining 7 source entities, fact tables, inventory-snapshot reconciliation, KPI SQL
and dashboard are **not yet built** — the generator already produces their fixtures
(`src/generator/`), but Bronze/Silver/Gold notebooks for them are planned, not implemented.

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
databricks bundle run scil_vertical_slice -t dev --profile free-edition --params batch_path=batch_01_initial
```

Full command sequence, including the two follow-up scenario runs, in `docs/runbook.md`.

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
script that queries `scil_gold.dim_supplier` after each job run) is planned, not done.

## Repository layout

```
src/generator/      deterministic synthetic source batches (stdlib only, no dependencies)
notebooks/           Bronze/Silver/Gold/quality notebooks, deployed via DABs
sql/ddl/             Delta table DDL for audit + supplier (vertical slice)
resources/           Databricks Asset Bundle job definitions (see jobs/README.md)
config/entities.json source-of-truth entity contracts
tests/unit/          generator unit tests
docs/                architecture, data contracts, decisions, runbook, evidence ledger, this plan
```

## Known limitations

- Catalog creation via CLI failed on Free Edition's default-storage model; used schemas
  inside the existing `workspace` catalog instead (see `docs/decisions.md`).
- No separate test principal available to verify row-level access denial; documented as
  blocked, not claimed.
- Silver re-scans the full Bronze table per entity per run rather than reading only new
  rows — a deliberate scale tradeoff for a small fixture, documented in `docs/decisions.md`.
- No dbt-databricks integration attempted yet; Gold is plain Spark SQL / PySpark.

## Interview talking points

Managed storage vs. SQL Warehouse compute; Delta transaction boundaries and why Gold
assumes no cross-table atomicity; idempotent MERGE with a strict "newer version wins"
condition; SCD2 effective_from/effective_to semantics (and why effective_from is business
event time, not pipeline wall-clock time); a real bug found in checksum-based dedup
(scoped by batch path instead of checksum+entity) and how it was diagnosed and fixed
without corrupting already-published Gold rows; Free Edition's serverless-only, catalog-
storage-root constraints.
