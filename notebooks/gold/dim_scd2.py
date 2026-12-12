# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: SCD Type 2 dimension (generic, metadata-driven)
# MAGIC Parameters: `entity` (`supplier` or `product`), `run_id`. Compares Silver's current
# MAGIC snapshot against Gold's current (`current_flag = true`) rows. A changed or brand-new
# MAGIC `attribute_hash` closes the old version (`effective_to` = the new row's `effective_from`,
# MAGIC taken from the business `updated_at`, not wall-clock time) and inserts a new current
# MAGIC version. No change -> no rows written, so reruns on unchanged input are a no-op (idempotent).

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("entity", "supplier")
dbutils.widgets.text("run_id", "local-test")
entity = dbutils.widgets.get("entity")
run_id = dbutils.widgets.get("run_id")

CATALOG = "workspace"
SENTINEL_END = "9999-12-31T00:00:00Z"
started_at = datetime.now(timezone.utc)

DIM_CONFIG = {
    "supplier": {
        "key": "supplier_id", "sk": "supplier_sk",
        "attrs": ["name", "region", "lead_time_days"],
        "silver_table": f"{CATALOG}.scil_silver.supplier",
        "gold_table": f"{CATALOG}.scil_gold.dim_supplier",
    },
    "product": {
        "key": "product_id", "sk": "product_sk",
        "attrs": ["sku", "category", "unit_cost", "active"],
        "silver_table": f"{CATALOG}.scil_silver.product",
        "gold_table": f"{CATALOG}.scil_gold.dim_product",
    },
}

if entity not in DIM_CONFIG:
    raise ValueError(f"No SCD2 dimension config registered for entity '{entity}'")
cfg = DIM_CONFIG[entity]
key, attrs = cfg["key"], cfg["attrs"]

# COMMAND ----------
silver_df = spark.table(cfg["silver_table"])
current_gold = (
    spark.table(cfg["gold_table"])
    .filter("current_flag = true")
    .select(key, F.col("attribute_hash").alias("gold_attribute_hash"), F.col("version_no").alias("gold_version_no"))
)

changed = (
    silver_df.join(current_gold, key, "left")
    .filter(F.col("gold_attribute_hash").isNull() | (F.col("gold_attribute_hash") != F.col("attribute_hash")))
    .withColumn("version_no", F.coalesce(F.col("gold_version_no"), F.lit(0)) + 1)
    .withColumn("effective_from", F.col("updated_at"))
    .select(key, *attrs, "attribute_hash", "version_no", "effective_from")
)
changed.cache()
change_count = changed.count()

# COMMAND ----------
if change_count > 0:
    target = DeltaTable.forName(spark, cfg["gold_table"])
    (
        target.alias("t")
        .merge(changed.select(key, "effective_from").alias("s"), f"t.{key} = s.{key} AND t.current_flag = true")
        .whenMatchedUpdate(set={"current_flag": "false", "effective_to": "s.effective_from"})
        .execute()
    )

    new_rows = changed.select(
        F.concat(F.col(key), F.lit("-v"), F.col("version_no").cast("string")).alias(cfg["sk"]),
        key, *attrs, "attribute_hash", "version_no",
        "effective_from",
        F.lit(SENTINEL_END).cast("timestamp").alias("effective_to"),
        F.lit(True).alias("current_flag"),
        F.lit(run_id).alias("_source_run_id"),
    )
    new_rows.write.mode("append").saveAsTable(cfg["gold_table"])

rows_written = change_count

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', '{entity}', 'GOLD', 'dim_{entity}_scd2', {silver_df.count()}, {rows_written}, 0, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key=f"gold_{entity}_status", value="SUCCESS")
dbutils.jobs.taskValues.set(key=f"gold_{entity}_rows_written", value=rows_written)
print(f"Gold: Dim{entity.capitalize()} -> {rows_written} new/changed version rows (run {run_id})")
