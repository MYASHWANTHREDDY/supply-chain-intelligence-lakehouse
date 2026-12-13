# Databricks notebook source
# MAGIC %md
# MAGIC # Quality gate: inventory reconciliation
# MAGIC Parameters: `run_id`, `gold_schema`. Fails the task if any day with a known source
# MAGIC closing balance (`source_closing_qty IS NOT NULL`, i.e. not the last day in the feed) has
# MAGIC a nonzero `reconciliation_variance_qty`. This is the KPI contract's "Reconciliation
# MAGIC variance" metric, enforced as a release gate rather than just reported.

# COMMAND ----------
dbutils.widgets.text("run_id", "local-test")
dbutils.widgets.text("gold_schema", "scil_gold")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")
CATALOG = "workspace"

snapshot = spark.table(f"{CATALOG}.{gold_schema}.fact_inventory_snapshot")

# COMMAND ----------
checkable = snapshot.filter("source_closing_qty IS NOT NULL")
violations = checkable.filter("reconciliation_variance_qty != 0")
violation_count = violations.count()
checkable_count = checkable.count()

if violation_count > 0:
    sample = violations.limit(5).collect()
    raise AssertionError(
        f"Inventory reconciliation failed: {violation_count}/{checkable_count} "
        f"product/location/day rows have nonzero variance. Sample: {sample}"
    )

print(f"Reconciliation passed for run {run_id}: 0/{checkable_count} rows have nonzero variance.")
