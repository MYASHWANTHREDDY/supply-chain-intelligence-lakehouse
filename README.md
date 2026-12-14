# Supply Chain Intelligence Lakehouse

![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-Medallion_Architecture-00ADD8)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-Governed-blue)
![Compute](https://img.shields.io/badge/Compute-Serverless_only-green)
![Entities](https://img.shields.io/badge/Entities-8%2F8_verified-brightgreen)

A synthetic supply-chain lakehouse (sales, inventory, suppliers, shipments, purchase
orders) built on Databricks: serverless compute, Unity Catalog, medallion architecture,
SCD2 dimensions, Lakeflow Jobs orchestration.

## Problem

Supply chain data — suppliers, purchase orders, shipments, sales, inventory movements —
typically lives in disconnected, inconsistent sources, making it hard to trust historical
answers (what was a supplier's lead time *as of* a given order?) or catch bad records
before they corrupt downstream numbers. This project builds a governed lakehouse that
unifies all 8 entities through Bronze/Silver/Gold, enforces data quality and inventory
reconciliation as pipeline gates rather than after-the-fact reports, and models
slowly-changing dimensions (SCD2) so historical facts join against dimension values as
they were at the time.

## Architecture

```mermaid
flowchart TD
    GEN["Local generator\nsrc/generator/"] -->|"deterministic seeded CSVs\n(8 entities)"| VOL["Unity Catalog volume\nscil_bronze.raw_batches"]
    VOL --> BRONZE["Bronze notebook\nchecksum/manifest dedupe, append raw + metadata"]
    BRONZE --> SILVER["Silver notebook\nfull rescan, dedup by key+version,\nFK validation, MERGE newer-wins"]
    SILVER -->|quarantine| QUAR[("sales_line_quarantine\net al.")]
    SILVER --> GOLD["Gold notebooks\nSCD2 dims, plain dims, 5 facts"]
    GOLD --> QUALITY["Quality gate\nreconcile_scd2 / reconcile_inventory"]
    QUALITY -->|all pass| COMMIT["commit_run\npipeline_run = SUCCESS"]
    QUALITY -.->|any fail| FAILED["mark_failed\npipeline_run = FAILED"]
    COMMIT --> SQL["SQL Warehouse\nKPIs + Lakeview dashboard"]

    style GEN fill:#094074,color:#fff
    style VOL fill:#3C6997,color:#fff
    style BRONZE fill:#CD8800,color:#fff
    style SILVER fill:#9B5DE5,color:#fff
    style GOLD fill:#FFDD4A,color:#000
    style QUALITY fill:#FE9000,color:#fff
    style COMMIT fill:#2E8B57,color:#fff
    style FAILED fill:#B22222,color:#fff
    style SQL fill:#00BBF9,color:#000
```

Full detail (DAG task dependencies, idempotency design, why schemas live inside the
`workspace` catalog) in `docs/architecture.md`. Orchestrated by one ~32-task Lakeflow Job
covering all 8 entities, deployed via Databricks Asset Bundles.

## Dashboard

Deployed Lakeview AI/BI dashboard (`sql/analytics/dashboard.lvdash.json`) — 4 KPI counters,
2 trend charts, a supplier lead-time bar chart, a category sales pie chart, and a
reconciliation-variance panel, all backed by live Gold tables.

![Dashboard overview](docs/screenshots/dashboard-overview.png)

<sub>No screenshot yet? See `docs/screenshots/README.md` for exact capture steps.</sub>

## Status

<table>
<tr><th>Area</th><th>Result</th></tr>
<tr><td>Generator (8 entities)</td><td>✅ verified — 12/12 unit tests, deterministic checksums, 0 negative-stock clips</td></tr>
<tr><td>Bronze → Silver → Gold, all 8 entities</td><td>✅ verified end-to-end on real serverless compute</td></tr>
<tr><td>SCD2 dimensions (supplier, product)</td><td>✅ verified — one current version per key, non-overlapping intervals, correct historical join</td></tr>
<tr><td>5 Gold facts + inventory reconciliation</td><td>✅ verified — row counts match generator ground truth exactly; 0/20,680 variance</td></tr>
<tr><td>Lakeflow Job orchestration</td><td>✅ verified — 5 real runs across 3 batches; 1 real bug caught, fixed, re-verified</td></tr>
<tr><td>All 6 spec KPIs</td><td>✅ verified against real Gold data with recorded numbers</td></tr>
<tr><td>Lakeview dashboard</td><td>✅ deployed + query-verified</td></tr>
<tr><td>dbt-databricks integration</td><td>⏳ planned, not attempted (Gold is plain Spark SQL/PySpark, which the spec allows)</td></tr>
<tr><td>Row-level access tests</td><td>🚫 blocked — single-owner account, no second test principal</td></tr>
</table>

See `docs/resume-evidence.md` for run IDs and recorded results, `docs/implementation-plan.md`
for the full requirement-by-requirement gap analysis, and `docs/decisions.md` for design
tradeoffs, including two real bugs found and fixed during testing.

## Pipeline in action

<table>
<tr>
<td width="50%">

**Job run — DAG view**

![Job run graph](docs/screenshots/job-run-graph.png)

</td>
<td width="50%">

**Job run — task detail**

![Job run tasks](docs/screenshots/job-run-tasks.png)

</td>
</tr>
<tr>
<td width="50%">

**KPI query result (Gold)**

![Gold query result](docs/screenshots/gold-query-result.png)

</td>
<td width="50%">

**Unity Catalog lineage** (`scil_gold_staging.fact_inventory_snapshot`, showing the
Silver → staging → Gold publish chain)

![Unity Catalog lineage](docs/screenshots/unity-catalog-lineage.png)

</td>
</tr>
</table>

## Setup

```bash
databricks auth login --host <your-workspace-url> --profile free-edition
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
`docs/runbook.md`. A separate `scil_scd2_regression_test` job exists for isolated-schema
regression testing (never touches live data) - see `docs/runbook.md`.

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
docs/screenshots/      pipeline/dashboard screenshots referenced above + capture guide
```

<details>
<summary><strong>Known limitations</strong></summary>

- Catalog creation via CLI failed on this workspace's default-storage model; used schemas
  inside the existing `workspace` catalog instead (see `docs/decisions.md`).
- No separate test principal available to verify row-level access denial; documented as
  blocked, not claimed.
- Silver re-scans the full Bronze table per entity per run rather than reading only new
  rows — a deliberate scale tradeoff for a small fixture, documented in `docs/decisions.md`.
- No dbt-databricks integration attempted; Gold is plain Spark SQL / PySpark.
- `watermark` audit table exists but is unused — redundant at this row-count scale given the
  full-Bronze-rescan design (see `docs/decisions.md`).

</details>

<details>
<summary><strong>Interview talking points</strong></summary>

Managed storage vs. SQL Warehouse compute; Delta transaction boundaries and why Gold
assumes no cross-table atomicity; idempotent MERGE with a strict "newer version wins"
condition; SCD2 effective_from/effective_to semantics (and why effective_from is business
event time, not pipeline wall-clock time); as-of (event-time) fact-to-dimension joins vs.
current-dimension joins, and why it matters for historical correctness; inventory
reconciliation as an *enforced* release gate, not just a reported number, against an
independently-computed ground truth; two real bugs found and fixed during testing (a
too-narrow duplicate-file dedup key, and a missing-file-in-a-partial-batch crash) and how
each was diagnosed without corrupting already-published Gold rows; this workspace's
serverless-only, catalog-storage-root constraints.

</details>
