# Runbook

## Prerequisites

- Databricks CLI >= v1.0.0 (tested with v1.30.0), profile `free-edition` authenticated
  (`databricks auth login --host <workspace-url> --profile free-edition`).
- Python 3.9+ (stdlib only for the generator; no extra packages to install).

## 1. Generate fixtures locally

```bash
python3 -m src.generator.main --seed 42 --scale small --out data/generated
python3 -m unittest tests.unit.test_generator -v
```

Produces `data/generated/batch_01_initial` (full load), `batch_02_corrections` (schema
drift, stale-vs-newer supplier, corrected PO line, late shipment correction),
`batch_03_invalid` (missing FK + invalid qty), `batch_04_duplicate` (byte-identical replay),
each with an `expected.json`, plus a top-level `manifest.json` of file checksums.

## 2. One-time workspace setup (already done for this workspace; repeatable for a fresh one)

```bash
databricks schemas create scil_bronze workspace --profile free-edition
databricks schemas create scil_silver workspace --profile free-edition
databricks schemas create scil_gold workspace --profile free-edition
databricks schemas create scil_gold_staging workspace --profile free-edition
databricks schemas create scil_audit workspace --profile free-edition
databricks volumes create workspace scil_bronze raw_batches MANAGED --profile free-edition

# one statement per file; see sql/ddl/*.sql
databricks experimental aitools tools query --file sql/ddl/audit.sql ... --output json --profile free-edition
```

## 3. Upload a batch

Upload every CSV the batch directory actually has (a batch does not need every entity's
file - see `docs/data-contracts.md`):

```bash
BATCH=batch_01_initial
databricks fs mkdir "dbfs:/Volumes/workspace/scil_bronze/raw_batches/${BATCH}" --profile free-edition
for f in data/generated/${BATCH}/*.csv; do
  databricks fs cp "$f" "dbfs:/Volumes/workspace/scil_bronze/raw_batches/${BATCH}/$(basename "$f")" \
    --overwrite --profile free-edition
done
```

## 4. Deploy and run the job

```bash
databricks bundle validate -t dev --profile free-edition
databricks bundle deploy -t dev --profile free-edition
databricks bundle run scil_full_pipeline -t dev --profile free-edition --params batch_path=batch_01_initial
```

Re-run with `batch_path=batch_02_corrections`, then `batch_03_invalid`, then
`batch_04_duplicate` to exercise the correction/SCD2-change, invalid-row-quarantine and
duplicate-dedupe scenarios against the same job. For an isolated, non-production-data
regression check instead of a real batch run, see section 8 (`scil_scd2_regression_test`).

## 5. Inspect results

```bash
databricks experimental aitools tools query \
  "SELECT * FROM workspace.scil_audit.pipeline_run ORDER BY started_at DESC" \
  --output json --profile free-edition

databricks experimental aitools tools query \
  "SELECT * FROM workspace.scil_audit.entity_run WHERE run_id = '<run_id>' ORDER BY entity, stage" \
  --output json --profile free-edition
```

Or the Jobs UI: the run URL is printed by `bundle run`.

## 6. Run the KPI queries

```bash
# one statement per file (the CLI accepts one SQL statement per --file); see sql/analytics/kpis.sql
databricks experimental aitools tools query --file <split-statement>.sql --profile free-edition
```

## 6b. Deploy the dashboard

```bash
databricks workspace mkdirs /Workspace/Users/<you>/dashboards --profile free-edition

databricks lakeview create \
  --display-name "Supply Chain Intelligence Lakehouse" \
  --warehouse-id "<warehouse-id>" \
  --dataset-catalog "workspace" --dataset-schema "scil_gold" \
  --serialized-dashboard "$(cat sql/analytics/dashboard.lvdash.json)" \
  --json '{"parent_path": "/Workspace/Users/<you>/dashboards"}' \
  -o json --profile free-edition

databricks lakeview publish <dashboard_id> --warehouse-id "<warehouse-id>" --profile free-edition
```

To update it later: rebuild `sql/analytics/dashboard.lvdash.json`, then `databricks lakeview
update <dashboard_id> --dataset-catalog workspace --dataset-schema scil_gold
--serialized-dashboard "$(cat sql/analytics/dashboard.lvdash.json)"`, then `publish` again.

## 7. Reprocessing a selected batch

Bronze dedupes by file checksum (`file_id` + `checksum` in `scil_audit.file_manifest`), not
by batch path or run id — re-running the job with the same `batch_path` is always safe. To
force a true re-ingest of an already-processed file (e.g. after fixing a bad upload), delete
its row from `scil_audit.file_manifest` first; Bronze will then treat the next run as new.

## 8. Running the `dim_scd2` / `merge_silver` / publish regression suite (isolated schema)

`resources/scd2_regression_test_job.yml` deploys `scil_scd2_regression_test`, which runs
`dim_scd2.py`, `reconcile_scd2.py`, `reconcile_inventory.py`, `publish_gold.py`, and (round 3)
`merge_silver.py` against throwaway schema pairs - never `scil_bronze`/`scil_silver`/
`scil_gold`/`scil_gold_staging`. Create the schemas first (shapes must match `sql/ddl/*.sql`'s
Bronze/Silver/Gold/fact column lists):

```bash
databricks experimental aitools tools query "CREATE SCHEMA IF NOT EXISTS workspace.scil_test_scd2" --profile free-edition
databricks experimental aitools tools query "CREATE SCHEMA IF NOT EXISTS workspace.scil_test_scd2_staging" --profile free-edition
databricks experimental aitools tools query "CREATE SCHEMA IF NOT EXISTS workspace.scil_test_merge_bronze" --profile free-edition
databricks experimental aitools tools query "CREATE SCHEMA IF NOT EXISTS workspace.scil_test_merge_silver" --profile free-edition
# ... CREATE TABLE workspace.scil_test_scd2.supplier / dim_supplier / fact_inventory_snapshot,
# workspace.scil_test_scd2_staging.<each of the 9 Gold table names>,
# workspace.scil_test_merge_bronze.supplier, and
# workspace.scil_test_merge_silver.supplier / supplier_quarantine, matching sql/ddl/supplier.sql.
```

Then run a scenario:

```bash
databricks bundle run scil_scd2_regression_test -t dev --profile free-edition \
  --params entity=supplier,run_id=<scenario-name>
```

The `silver_dedup_test` task always runs `merge_silver.py` against
`scil_test_merge_bronze`/`scil_test_merge_silver` regardless of what's seeded there - seed
Bronze fixture rows for the scenario you want (e.g. two rows for one key with equal
`updated_at` and different content, to exercise the tie-break) before triggering the job run.

To test a mid-publish failure, add `fail_after_n_tables=<n>`. Drop both schemas
(`DROP SCHEMA ... CASCADE`) when done - they are throwaway, never meant to persist.

## 9. Stopping a run / cleanup

```bash
databricks jobs cancel-run <run-id> --profile free-edition          # stop an in-flight run
databricks bundle destroy -t dev --profile free-edition             # remove the deployed job + notebooks (does not drop tables)
```

Dropping data (only if you want to reset the whole project):

```sql
DROP SCHEMA workspace.scil_bronze CASCADE;
DROP SCHEMA workspace.scil_silver CASCADE;
DROP SCHEMA workspace.scil_gold CASCADE;
DROP SCHEMA workspace.scil_audit CASCADE;
```
