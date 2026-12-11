# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: dedup, validate, MERGE (generic, metadata-driven)
# MAGIC Parameters: `entity`, `run_id`. Rescans the entity's full Bronze table each run (small
# MAGIC fixture scale, so this stays cheap) and keeps exactly one row per business key — the one
# MAGIC with the highest `updated_at`. This makes the stage idempotent and replay-safe by
# MAGIC construction: a duplicate Bronze append changes nothing, and a stale correction can never
# MAGIC beat an already-loaded newer version. Rows failing validation are quarantined, never
# MAGIC silently dropped.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("entity", "supplier")
dbutils.widgets.text("run_id", "local-test")
entity = dbutils.widgets.get("entity")
run_id = dbutils.widgets.get("run_id")

CATALOG = "workspace"

ENTITY_CONFIG = {
    "supplier": {
        "bronze_table": f"{CATALOG}.scil_bronze.supplier",
        "silver_table": f"{CATALOG}.scil_silver.supplier",
        "quarantine_table": f"{CATALOG}.scil_silver.supplier_quarantine",
        "business_key": ["supplier_id"],
        "version_field": "updated_at",
        "attribute_columns": ["name", "region", "lead_time_days"],
        "validate": lambda df: (
            F.col("supplier_id").isNotNull()
            & F.col("name").isNotNull()
            & F.col("region").isNotNull()
            & F.col("lead_time_days").isNotNull()
            & (F.col("lead_time_days") > 0)
        ),
    },
}

if entity not in ENTITY_CONFIG:
    raise ValueError(f"No Silver config registered for entity '{entity}'")
cfg = ENTITY_CONFIG[entity]
started_at = datetime.now(timezone.utc)

# COMMAND ----------
bronze_df = spark.table(cfg["bronze_table"])
rows_read = bronze_df.count()

key_cols = cfg["business_key"]
window = Window.partitionBy(*key_cols).orderBy(F.col(cfg["version_field"]).desc(), F.col("_ingested_at").desc())
latest_per_key = (
    bronze_df
    .withColumn("_rank", F.row_number().over(window))
    .filter(F.col("_rank") == 1)
    .drop("_rank")
)

is_valid = cfg["validate"](latest_per_key)
valid_df = latest_per_key.filter(is_valid)
invalid_df = latest_per_key.filter(~is_valid)

# COMMAND ----------
attr_cols = cfg["attribute_columns"]
silver_df = (
    valid_df
    .withColumn("attribute_hash", F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in attr_cols]), 256))
    .withColumn("_source_run_id", F.lit(run_id))
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select(*key_cols, *attr_cols, cfg["version_field"], "attribute_hash", "_source_run_id", "_silver_loaded_at")
)

target = DeltaTable.forName(spark, cfg["silver_table"])
merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in key_cols])
(
    target.alias("target")
    .merge(silver_df.alias("source"), merge_condition)
    .whenMatchedUpdateAll(condition=f"source.{cfg['version_field']} > target.{cfg['version_field']}")
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = silver_df.count()

# COMMAND ----------
rejected = invalid_df.count()
if rejected > 0:
    (
        invalid_df
        .withColumn("lead_time_days", F.col("lead_time_days").cast("string"))
        .withColumn("updated_at", F.col("updated_at").cast("string"))
        .withColumn("reason", F.lit("failed validation: missing required field or lead_time_days <= 0"))
        .withColumn("_source_run_id", F.lit(run_id))
        .withColumn("_quarantined_at", F.current_timestamp())
        .select("supplier_id", "name", "region", "lead_time_days", "updated_at", "reason", "_source_run_id", "_quarantined_at")
        .write.mode("append").saveAsTable(cfg["quarantine_table"])
    )

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', '{entity}', 'SILVER', 'full_bronze_sweep', {rows_read}, {rows_written}, {rejected}, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key="silver_status", value="SUCCESS")
dbutils.jobs.taskValues.set(key="silver_rows_written", value=rows_written)
print(f"Silver: {entity} -> {rows_written} current rows, {rejected} quarantined (run {run_id})")
