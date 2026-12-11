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
databricks schemas create scil_audit workspace --profile free-edition
databricks volumes create workspace scil_bronze raw_batches MANAGED --profile free-edition

# one statement per file; see sql/ddl/*.sql
databricks experimental aitools tools query --file sql/ddl/audit.sql ... --output json --profile free-edition
```

## 3. Upload a batch

```bash
BATCH=batch_01_initial
databricks fs mkdirs "dbfs:/Volumes/workspace/scil_bronze/raw_batches/${BATCH}" --profile free-edition
databricks fs cp "data/generated/${BATCH}/supplier.csv" \
  "dbfs:/Volumes/workspace/scil_bronze/raw_batches/${BATCH}/supplier.csv" --profile free-edition
```

## 4. Deploy and run the job

```bash
databricks bundle validate -t dev --profile free-edition
databricks bundle deploy -t dev --profile free-edition
databricks bundle run scil_vertical_slice -t dev --profile free-edition --params batch_path=batch_01_initial
```

Re-run with `batch_path=batch_02_corrections` then `batch_path=batch_04_duplicate` to
exercise the SCD2-change and duplicate-dedupe scenarios against the same job.

## 5. Inspect results

```bash
databricks experimental aitools tools query \
  "SELECT * FROM workspace.scil_audit.pipeline_run ORDER BY started_at DESC" \
  "SELECT * FROM workspace.scil_gold.dim_supplier ORDER BY supplier_id, version_no" \
  --output json --profile free-edition
```

Or the Jobs UI: the run URL is printed by `bundle run`.

## 6. Reprocessing a selected batch

Bronze dedupes by file checksum (`file_id` + `checksum` in `scil_audit.file_manifest`), not
by batch path or run id — re-running the job with the same `batch_path` is always safe. To
force a true re-ingest of an already-processed file (e.g. after fixing a bad upload), delete
its row from `scil_audit.file_manifest` first; Bronze will then treat the next run as new.

## 7. Stopping a run / cleanup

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
