# Screenshot capture guide

The main README references five images from this folder. None are committed yet — capture
each on your own signed-in workspace session and drop the PNG in with the exact filename
below; the README will pick it up automatically (no further edits needed).

| File | What to capture | Where |
|---|---|---|
| `dashboard-overview.png` | The full "Overview" page: 4 KPI counters, 2 trend charts, supplier bar chart, category pie chart, reconciliation panel | Open the dashboard URL in `docs/runbook.md` ("Deploy the dashboard" section), full-page screenshot |
| `job-run-graph.png` | The Lakeflow Job run's Graph/DAG view for a `TERMINATED SUCCESS` run of `scil_full_pipeline` | Workspace → Jobs & Pipelines → `scil_full_pipeline` → a completed run → "Graph" tab |
| `job-run-tasks.png` | The task list for the same run, showing per-task duration and status | Same run → "Matrix" or "List" tab |
| `gold-query-result.png` | A SQL editor result grid for one KPI query (e.g. `sql/analytics/kpis.sql`) against `workspace.scil_gold` | SQL Editor → paste a query from `sql/analytics/kpis.sql` → run against the Serverless Starter Warehouse |
| `unity-catalog-lineage.png` | The Catalog Explorer lineage graph for `scil_gold_staging.fact_inventory_snapshot`, showing upstream Silver/staging tables feeding it and the Gold table it publishes into | Catalog Explorer → `workspace.scil_gold_staging.fact_inventory_snapshot` → "Lineage" tab |

Crop out any account email, workspace hostname, or billing info before saving — the rest of
this repo redacts those (see `docs/decisions.md`).

Note on `unity-catalog-lineage.png`: capture it from `scil_gold_staging`'s own Lineage tab, not
`scil_gold`'s. Both tables have edges in both directions between them (`stage_gold_snapshot`
reads Gold → writes staging at the start of a run; `publish_gold` reads staging → writes Gold
at the end) — a seed-then-swap safety buffer, not a real cycle. Unity Catalog's Lineage tab
only renders one direction of that pair when viewed from Gold's page, even though both edges
are recorded (see `docs/architecture.md`). Staging's page shows the fuller, more accurate
picture, including the Silver sources.
