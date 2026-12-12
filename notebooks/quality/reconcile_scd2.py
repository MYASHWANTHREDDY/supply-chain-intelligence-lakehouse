# Databricks notebook source
# MAGIC %md
# MAGIC # Quality gate: SCD2 invariants (generic, metadata-driven)
# MAGIC Parameters: `entity` (`supplier` or `product`), `run_id`. Fails the task (and leaves
# MAGIC `pipeline_run` without a `SUCCESS` status, so the watermark is not advanced) if any SCD2
# MAGIC invariant is violated: more than one current version per business key, a zero-length or
# MAGIC overlapping interval, or a duplicate version number.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("entity", "supplier")
dbutils.widgets.text("run_id", "local-test")
entity = dbutils.widgets.get("entity")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"

DIM_KEY = {"supplier": "supplier_id", "product": "product_id"}
if entity not in DIM_KEY:
    raise ValueError(f"No SCD2 reconciliation config registered for entity '{entity}'")
key = DIM_KEY[entity]
gold = spark.table(f"{CATALOG}.scil_gold.dim_{entity}")

# COMMAND ----------
current_counts = gold.filter("current_flag = true").groupBy(key).count()
violations = current_counts.filter("count != 1")
if violations.count() > 0:
    raise AssertionError(f"SCD2 violation: {violations.count()} {key}(s) without exactly one current version")

zero_or_negative = gold.filter(F.col("effective_from") >= F.col("effective_to"))
if zero_or_negative.count() > 0:
    raise AssertionError("SCD2 violation: zero-length or inverted effective interval found")

dup_versions = gold.groupBy(key, "version_no").count().filter("count != 1")
if dup_versions.count() > 0:
    raise AssertionError(f"SCD2 violation: duplicate version_no for a {key}")

window = Window.partitionBy(key).orderBy("version_no")
ordered = gold.withColumn("prev_effective_to", F.lag("effective_to").over(window))
gap_or_overlap = ordered.filter(F.col("prev_effective_to").isNotNull() & (F.col("prev_effective_to") != F.col("effective_from")))
if gap_or_overlap.count() > 0:
    raise AssertionError("SCD2 violation: version intervals are not contiguous (gap or overlap)")

print(f"Reconciliation passed for run {run_id}, entity {entity}: all SCD2 invariants hold.")
