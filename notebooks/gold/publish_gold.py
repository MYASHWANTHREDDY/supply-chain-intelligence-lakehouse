# Databricks notebook source
# MAGIC %md
# MAGIC # Publish Gold
# MAGIC Runs only after every Gold/quality task has succeeded (same dependency set `commit_run`
# MAGIC previously had directly). Atomically swaps each of the 9 Gold tables from
# MAGIC `scil_gold_staging` into `scil_gold` via `CREATE OR REPLACE TABLE ... AS SELECT` - one
# MAGIC Delta commit per table, in dependency order (dimensions before facts) to minimize any
# MAGIC inconsistency window.
# MAGIC
# MAGIC This is atomic **per table**, not across all 9 tables as a single transaction - Unity
# MAGIC Catalog/Delta has no multi-table transaction primitive, and this notebook does not claim
# MAGIC one. If this task fails partway through, `scil_gold` is left in a mixed state (some
# MAGIC tables published, some not) until the batch is retried; `mark_failed` still correctly
# MAGIC leaves `pipeline_run` without a `SUCCESS` status in that case. The guarantee this design
# MAGIC actually provides is the one that matters for every failure mode this pipeline has
# MAGIC actually hit in practice: a run that fails *before* this task starts (anywhere in Bronze,
# MAGIC Silver, Gold-compute, or the quality gates) leaves `scil_gold` completely untouched.

# COMMAND ----------
dbutils.widgets.text("run_id", "local-test")
# fail_after_n_tables is a test-only hook (default "" = disabled): set to a small integer to
# make this task raise after publishing exactly that many tables, so a mid-publish failure can
# be exercised deliberately without waiting for a real fault. The production job never sets it.
dbutils.widgets.text("fail_after_n_tables", "")
# publish_target_schema/publish_source_schema default to the real production schemas. They
# exist so a test run can redirect both sides to an isolated pair of throwaway schemas instead
# of live scil_gold/scil_gold_staging - the production job never overrides either. Deliberately
# NOT named gold_schema/staging_schema: the job already has a job-level `gold_schema` parameter
# (meaning "where Gold-compute writes", almost always scil_gold_staging) that Databricks
# auto-fills into any same-named widget on a task that doesn't override it in base_parameters -
# reusing that name here silently redirected this task's publish target to staging in
# production. Keep these names distinct from every job-level parameter name.
dbutils.widgets.text("publish_target_schema", "scil_gold")
dbutils.widgets.text("publish_source_schema", "scil_gold_staging")
run_id = dbutils.widgets.get("run_id")
fail_after_n_tables = dbutils.widgets.get("fail_after_n_tables")
publish_target_schema = dbutils.widgets.get("publish_target_schema")
publish_source_schema = dbutils.widgets.get("publish_source_schema")
CATALOG = "workspace"

ALLOWED_TARGET_SCHEMAS = {"scil_gold", "scil_test_scd2"}
ALLOWED_SOURCE_SCHEMAS = {"scil_gold_staging", "scil_test_scd2_staging"}
if publish_target_schema not in ALLOWED_TARGET_SCHEMAS:
    raise ValueError(f"Unsupported publish_target_schema '{publish_target_schema}', must be one of {ALLOWED_TARGET_SCHEMAS}")
if publish_source_schema not in ALLOWED_SOURCE_SCHEMAS:
    raise ValueError(f"Unsupported publish_source_schema '{publish_source_schema}', must be one of {ALLOWED_SOURCE_SCHEMAS}")

# Same fixed, code-owned list as stage_gold_snapshot.py, in dependency order.
GOLD_TABLES = [
    "dim_supplier", "dim_product", "dim_location", "dim_date",
    "fact_sales", "fact_purchase_order", "fact_shipment",
    "fact_inventory_movement", "fact_inventory_snapshot",
]

published = 0
for table in GOLD_TABLES:
    if fail_after_n_tables and published >= int(fail_after_n_tables):
        raise RuntimeError(
            f"Deliberate test failure: stopped after publishing {published}/{len(GOLD_TABLES)} "
            f"tables (fail_after_n_tables={fail_after_n_tables})"
        )
    spark.sql(f"""
        CREATE OR REPLACE TABLE {CATALOG}.{publish_target_schema}.{table}
        AS SELECT * FROM {CATALOG}.{publish_source_schema}.{table}
    """)
    published += 1

spark.sql(
    "INSERT INTO workspace.scil_audit.entity_run VALUES "
    "(:run_id, 'ALL', 'GOLD', 'publish_gold', 0, :rows_written, 0, 'SUCCESS', "
    "current_timestamp(), current_timestamp())",
    args={"run_id": run_id, "rows_written": len(GOLD_TABLES)},
)
dbutils.jobs.taskValues.set(key="publish_gold_status", value="SUCCESS")
print(f"Published {len(GOLD_TABLES)} Gold tables: scil_gold_staging -> scil_gold (run {run_id})")
