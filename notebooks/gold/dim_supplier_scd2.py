# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: DimSupplier (SCD Type 2)
# MAGIC Parameter: `run_id`. Compares Silver's current snapshot against Gold's current
# MAGIC (`current_flag = true`) rows. A changed or brand-new `attribute_hash` closes the old
# MAGIC version (`effective_to` = the new row's `effective_from`, taken from the business
# MAGIC `updated_at`, not wall-clock time) and inserts a new current version. No change -> no
# MAGIC rows written, so reruns on unchanged input are a no-op (idempotent).

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")

CATALOG = "workspace"
SILVER_TABLE = f"{CATALOG}.scil_silver.supplier"
GOLD_TABLE = f"{CATALOG}.scil_gold.dim_supplier"
SENTINEL_END = "9999-12-31T00:00:00Z"
started_at = datetime.now(timezone.utc)

# COMMAND ----------
silver_df = spark.table(SILVER_TABLE)
current_gold = (
    spark.table(GOLD_TABLE)
    .filter("current_flag = true")
    .select(
        "supplier_id",
        F.col("attribute_hash").alias("gold_attribute_hash"),
        F.col("version_no").alias("gold_version_no"),
    )
)

changed = (
    silver_df.join(current_gold, "supplier_id", "left")
    .filter(F.col("gold_attribute_hash").isNull() | (F.col("gold_attribute_hash") != F.col("attribute_hash")))
    .withColumn("version_no", F.coalesce(F.col("gold_version_no"), F.lit(0)) + 1)
    .withColumn("effective_from", F.col("updated_at"))
    .select("supplier_id", "name", "region", "lead_time_days", "attribute_hash", "version_no", "effective_from")
)
changed.cache()
change_count = changed.count()

# COMMAND ----------
if change_count > 0:
    target = DeltaTable.forName(spark, GOLD_TABLE)
    (
        target.alias("t")
        .merge(changed.select("supplier_id", "effective_from").alias("s"), "t.supplier_id = s.supplier_id AND t.current_flag = true")
        .whenMatchedUpdate(set={"current_flag": "false", "effective_to": "s.effective_from"})
        .execute()
    )

    new_rows = changed.select(
        F.concat(F.col("supplier_id"), F.lit("-v"), F.col("version_no").cast("string")).alias("supplier_sk"),
        "supplier_id", "name", "region", "lead_time_days", "attribute_hash", "version_no",
        "effective_from",
        F.lit(SENTINEL_END).cast("timestamp").alias("effective_to"),
        F.lit(True).alias("current_flag"),
        F.lit(run_id).alias("_source_run_id"),
    )
    new_rows.write.mode("append").saveAsTable(GOLD_TABLE)

rows_written = change_count

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', 'supplier', 'GOLD', 'dim_supplier_scd2', {silver_df.count()}, {rows_written}, 0, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key="gold_status", value="SUCCESS")
dbutils.jobs.taskValues.set(key="gold_rows_written", value=rows_written)
print(f"Gold: DimSupplier -> {rows_written} new/changed version rows (run {run_id})")
