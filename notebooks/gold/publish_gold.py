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
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"

# Same fixed, code-owned list as stage_gold_snapshot.py, in dependency order.
GOLD_TABLES = [
    "dim_supplier", "dim_product", "dim_location", "dim_date",
    "fact_sales", "fact_purchase_order", "fact_shipment",
    "fact_inventory_movement", "fact_inventory_snapshot",
]

for table in GOLD_TABLES:
    spark.sql(f"""
        CREATE OR REPLACE TABLE {CATALOG}.scil_gold.{table}
        AS SELECT * FROM {CATALOG}.scil_gold_staging.{table}
    """)

spark.sql(
    "INSERT INTO workspace.scil_audit.entity_run VALUES "
    "(:run_id, 'ALL', 'GOLD', 'publish_gold', 0, :rows_written, 0, 'SUCCESS', "
    "current_timestamp(), current_timestamp())",
    args={"run_id": run_id, "rows_written": len(GOLD_TABLES)},
)
dbutils.jobs.taskValues.set(key="publish_gold_status", value="SUCCESS")
print(f"Published {len(GOLD_TABLES)} Gold tables: scil_gold_staging -> scil_gold (run {run_id})")
