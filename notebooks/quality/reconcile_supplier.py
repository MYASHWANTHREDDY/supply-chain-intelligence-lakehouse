# Databricks notebook source
# MAGIC %md
# MAGIC # Quality gate: DimSupplier SCD2 invariants
# MAGIC Fails the run (and leaves `pipeline_run` without a `SUCCESS` status, so the watermark is
# MAGIC not advanced) if any SCD2 invariant is violated: more than one current version per
# MAGIC business key, a zero-length or overlapping interval, or a duplicate version number.

# COMMAND ----------
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

gold = spark.table(f"{CATALOG}.scil_gold.dim_supplier")

# COMMAND ----------
current_counts = gold.filter("current_flag = true").groupBy("supplier_id").count()
violations = current_counts.filter("count != 1")
if violations.count() > 0:
    raise AssertionError(f"SCD2 violation: {violations.count()} supplier_id(s) without exactly one current version")

zero_or_negative = gold.filter(F.col("effective_from") >= F.col("effective_to"))
if zero_or_negative.count() > 0:
    raise AssertionError("SCD2 violation: zero-length or inverted effective interval found")

dup_versions = gold.groupBy("supplier_id", "version_no").count().filter("count != 1")
if dup_versions.count() > 0:
    raise AssertionError("SCD2 violation: duplicate version_no for a supplier_id")

window = Window.partitionBy("supplier_id").orderBy("version_no")
ordered = gold.withColumn("prev_effective_to", F.lag("effective_to").over(window))
gap_or_overlap = ordered.filter(F.col("prev_effective_to").isNotNull() & (F.col("prev_effective_to") != F.col("effective_from")))
if gap_or_overlap.count() > 0:
    raise AssertionError("SCD2 violation: version intervals are not contiguous (gap or overlap)")

# COMMAND ----------
spark.sql(f"""
    UPDATE {CATALOG}.scil_audit.pipeline_run
    SET status = 'SUCCESS', ended_at = current_timestamp()
    WHERE run_id = '{run_id}'
""")
print(f"Reconciliation passed for run {run_id}: all SCD2 invariants hold.")
