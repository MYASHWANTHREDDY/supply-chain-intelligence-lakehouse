# Databricks notebook source
# MAGIC %md
# MAGIC # Quality gate: SCD2 invariants (generic, metadata-driven)
# MAGIC Parameters: `entity` (`supplier` or `product`), `run_id`, `gold_schema`. Fails the task
# MAGIC (and leaves `pipeline_run` without a `SUCCESS` status) if any SCD2 invariant is violated:
# MAGIC zero or more than one current version per business key, a duplicate surrogate key, a
# MAGIC null required field, a current row whose `effective_to` isn't the sentinel end value, a
# MAGIC zero-length/inverted interval, a duplicate version number, or a gap/overlap between
# MAGIC consecutive versions.
# MAGIC
# MAGIC The "zero current versions" case matters specifically because it's exactly what a bug in
# MAGIC the atomic-MERGE SCD2 write (`dim_scd2.py`) would produce if the merge logic regressed -
# MAGIC so this check must look at every business key that exists in Gold, not just the ones that
# MAGIC happen to still have a `current_flag = true` row (filtering to `current_flag = true`
# MAGIC *before* grouping, as an earlier version of this notebook did, makes a key with zero
# MAGIC current rows invisible to the check entirely).

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("entity", "supplier")
dbutils.widgets.text("run_id", "local-test")
dbutils.widgets.text("gold_schema", "scil_gold")
entity = dbutils.widgets.get("entity")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")
CATALOG = "workspace"
SENTINEL_END = "9999-12-31T00:00:00Z"

ALLOWED_GOLD_SCHEMAS = {"scil_gold", "scil_gold_staging", "scil_test_scd2"}
if gold_schema not in ALLOWED_GOLD_SCHEMAS:
    raise ValueError(f"Unsupported gold_schema '{gold_schema}', must be one of {ALLOWED_GOLD_SCHEMAS}")

DIM_KEY = {"supplier": "supplier_id", "product": "product_id"}
if entity not in DIM_KEY:
    raise ValueError(f"No SCD2 reconciliation config registered for entity '{entity}'")
key = DIM_KEY[entity]
sk = {"supplier": "supplier_sk", "product": "product_sk"}[entity]
gold = spark.table(f"{CATALOG}.{gold_schema}.dim_{entity}")
gold.cache()

# COMMAND ----------
# Exactly one current version per key - grouped over ALL rows (not pre-filtered to
# current_flag = true), so a key with zero current rows is still counted (as 0, not absent).
current_counts = gold.groupBy(key).agg(
    F.sum(F.when(F.col("current_flag"), 1).otherwise(0)).alias("current_count")
)
violations = current_counts.filter("current_count != 1")
violation_count = violations.count()
if violation_count > 0:
    sample = violations.limit(5).collect()
    raise AssertionError(
        f"SCD2 violation: {violation_count} {key}(s) without exactly one current version. "
        f"Sample: {sample}"
    )

# COMMAND ----------
dup_sk = gold.groupBy(sk).count().filter("count != 1")
if dup_sk.count() > 0:
    raise AssertionError(f"SCD2 violation: duplicate surrogate key ({sk}) found")

required_cols = [key, "effective_from", "effective_to", "version_no", "current_flag"]
null_required = gold.filter(F.greatest(*[F.col(c).isNull().cast("int") for c in required_cols]) == 1)
if null_required.count() > 0:
    raise AssertionError(f"SCD2 violation: null value in a required column {required_cols}")

bad_current_end = gold.filter(
    (F.col("current_flag") == True)  # noqa: E712
    & (F.col("effective_to") != F.lit(SENTINEL_END).cast("timestamp"))
)
if bad_current_end.count() > 0:
    raise AssertionError("SCD2 violation: a current-flagged row does not end at the sentinel timestamp")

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
