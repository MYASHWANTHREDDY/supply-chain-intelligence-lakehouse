# Databricks notebook source
# MAGIC %md
# MAGIC # Quality gate: inventory reconciliation
# MAGIC Parameters: `run_id`, `gold_schema`. Fails the task if any day with a known source
# MAGIC closing balance (`source_closing_qty IS NOT NULL`, i.e. not the last day in the feed) has
# MAGIC a nonzero *or null* `reconciliation_variance_qty`, if the checkable population is empty
# MAGIC (a vacuous pass would mean nothing was actually validated), or if any product/location's
# MAGIC date sequence has a gap. This is the KPI contract's "Reconciliation variance" metric,
# MAGIC enforced as a release gate rather than just reported.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("run_id", "local-test")
dbutils.widgets.text("gold_schema", "scil_gold")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")
CATALOG = "workspace"

ALLOWED_GOLD_SCHEMAS = {"scil_gold", "scil_gold_staging", "scil_test_scd2"}
if gold_schema not in ALLOWED_GOLD_SCHEMAS:
    raise ValueError(f"Unsupported gold_schema '{gold_schema}', must be one of {ALLOWED_GOLD_SCHEMAS}")

snapshot = spark.table(f"{CATALOG}.{gold_schema}.fact_inventory_snapshot")
snapshot.cache()

# COMMAND ----------
checkable = snapshot.filter("source_closing_qty IS NOT NULL")
checkable_count = checkable.count()

# An empty checkable population (e.g. every row happens to be the feed's last day, or the
# table is empty) would otherwise let this gate pass vacuously without validating anything.
if checkable_count == 0:
    raise AssertionError(
        "Inventory reconciliation failed: 0 checkable rows (every row has a null "
        "source_closing_qty, or the table is empty) - nothing was actually validated"
    )

# `!= 0` in SQL excludes NULL (three-valued logic: NULL != 0 is NULL, not true), so a null
# reconciliation_variance_qty among checkable rows would silently pass unless checked for
# explicitly - treat it as a violation, same as a nonzero one.
violations = checkable.filter("reconciliation_variance_qty IS NULL OR reconciliation_variance_qty != 0")
violation_count = violations.count()

if violation_count > 0:
    sample = violations.limit(5).collect()
    raise AssertionError(
        f"Inventory reconciliation failed: {violation_count}/{checkable_count} "
        f"product/location/day rows have a nonzero or null variance. Sample: {sample}"
    )

# COMMAND ----------
# Missing snapshot dates: each product/location's date sequence should be a contiguous run of
# calendar days (same style as reconcile_scd2's interval-contiguity check) - a gap means a day
# was silently dropped somewhere upstream instead of surfacing as a reconciliation failure.
window = Window.partitionBy("product_id", "location_id").orderBy("date")
with_gap = snapshot.withColumn("prev_date", F.lag("date").over(window)) \
                    .withColumn("day_gap", F.datediff("date", "prev_date"))
date_gaps = with_gap.filter(F.col("prev_date").isNotNull() & (F.col("day_gap") != 1))
gap_count = date_gaps.count()
if gap_count > 0:
    sample = date_gaps.limit(5).collect()
    raise AssertionError(
        f"Inventory reconciliation failed: {gap_count} product/location(s) have a gap in "
        f"their snapshot date sequence. Sample: {sample}"
    )

print(f"Reconciliation passed for run {run_id}: 0/{checkable_count} rows have nonzero/null variance, no date gaps.")
