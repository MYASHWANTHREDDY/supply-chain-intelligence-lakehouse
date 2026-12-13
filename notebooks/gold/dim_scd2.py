# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: SCD Type 2 dimension (generic, metadata-driven)
# MAGIC Parameters: `entity` (`supplier` or `product`), `run_id`, `gold_schema` (target schema -
# MAGIC `scil_gold_staging` when run inside the job, `scil_gold` for an ad-hoc/local run).
# MAGIC Compares Silver's current snapshot against Gold's current (`current_flag = true`) rows. A
# MAGIC changed or brand-new `attribute_hash` closes the old version (`effective_to` = the new
# MAGIC row's `effective_from`, taken from the business `updated_at`, not wall-clock time) and
# MAGIC inserts a new current version. No change -> no rows written, so reruns on unchanged input
# MAGIC are a no-op (idempotent).
# MAGIC
# MAGIC The close (old version) and insert (new version) happen in a **single Delta MERGE**, using
# MAGIC the standard SCD2-via-MERGE pattern: the source is two unioned row-sets, "close" rows that
# MAGIC match the existing current row on business key and "insert" rows tagged with a `_merge_key`
# MAGIC of `NULL` so they can never match any existing target row and always fall through to the
# MAGIC insert branch. This guarantees there is never a committed state where a changed key has
# MAGIC zero current rows (the previous two-transaction close-then-append design had exactly that
# MAGIC gap between its two separate commits).

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("entity", "supplier")
dbutils.widgets.text("run_id", "local-test")
dbutils.widgets.text("gold_schema", "scil_gold")
entity = dbutils.widgets.get("entity")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")

CATALOG = "workspace"
SENTINEL_END = "9999-12-31T00:00:00Z"
started_at = datetime.now(timezone.utc)

DIM_CONFIG = {
    "supplier": {
        "key": "supplier_id", "sk": "supplier_sk",
        "attrs": ["name", "region", "lead_time_days"],
        "silver_table": f"{CATALOG}.scil_silver.supplier",
        "gold_table": f"{CATALOG}.{gold_schema}.dim_supplier",
    },
    "product": {
        "key": "product_id", "sk": "product_sk",
        "attrs": ["sku", "category", "unit_cost", "active"],
        "silver_table": f"{CATALOG}.scil_silver.product",
        "gold_table": f"{CATALOG}.{gold_schema}.dim_product",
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
    # "close" rows: just the key + new effective_from, used to flip the existing current row.
    close_rows = changed.select(
        F.col(key).alias("_merge_key"),
        key, "effective_from",
        *[F.lit(None).alias(c) for c in attrs],
        F.lit(None).cast("string").alias("attribute_hash"),
        F.lit(None).cast("long").alias("version_no"),
        F.lit(None).cast("timestamp").alias("effective_to"),
        F.lit(None).cast("boolean").alias("current_flag"),
    )
    # "insert" rows: the full new version, _merge_key = NULL so it can never match an existing
    # target row (forces whenNotMatchedInsert regardless of the key already being present).
    insert_rows = changed.select(
        F.lit(None).cast("string").alias("_merge_key"),
        key, "effective_from",
        *attrs,
        "attribute_hash", "version_no",
        F.lit(SENTINEL_END).cast("timestamp").alias("effective_to"),
        F.lit(True).alias("current_flag"),
    )
    staged = close_rows.unionByName(insert_rows)

    target = DeltaTable.forName(spark, cfg["gold_table"])
    (
        target.alias("t")
        .merge(staged.alias("s"), f"t.{key} = s._merge_key AND t.current_flag = true")
        .whenMatchedUpdate(set={"current_flag": "false", "effective_to": "s.effective_from"})
        .whenNotMatchedInsert(values={
            cfg["sk"]: F.concat(F.col(f"s.{key}"), F.lit("-v"), F.col("s.version_no").cast("string")),
            key: f"s.{key}",
            **{c: f"s.{c}" for c in attrs},
            "attribute_hash": "s.attribute_hash",
            "version_no": "s.version_no",
            "effective_from": "s.effective_from",
            "effective_to": "s.effective_to",
            "current_flag": "s.current_flag",
            "_source_run_id": F.lit(run_id),
        })
        .execute()
    )

rows_written = change_count

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, :entity, 'GOLD', :task_name, :rows_read, :rows_written, 0, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={
        "run_id": run_id, "entity": entity, "task_name": f"dim_{entity}_scd2",
        "rows_read": silver_df.count(), "rows_written": rows_written,
        "started_at": started_at,
    },
)
dbutils.jobs.taskValues.set(key=f"gold_{entity}_status", value="SUCCESS")
dbutils.jobs.taskValues.set(key=f"gold_{entity}_rows_written", value=rows_written)
print(f"Gold: Dim{entity.capitalize()} -> {rows_written} new/changed version rows (run {run_id})")
