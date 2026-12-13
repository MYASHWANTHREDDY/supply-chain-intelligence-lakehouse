# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: SCD Type 2 dimension (generic, metadata-driven)
# MAGIC Parameters: `entity` (`supplier` or `product`), `run_id`, `gold_schema` (target schema -
# MAGIC `scil_gold_staging` when run inside the job, `scil_gold` for an ad-hoc/local run),
# MAGIC `silver_schema` (source schema - `scil_silver` normally; only ever overridden by the
# MAGIC isolated SCD2 regression-test harness, never by the real job). Both are checked against a
# MAGIC static allow-list so a mistyped/overridden parameter fails fast instead of silently
# MAGIC reading or writing the wrong schema.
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
dbutils.widgets.text("silver_schema", "scil_silver")
entity = dbutils.widgets.get("entity")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")
silver_schema = dbutils.widgets.get("silver_schema")

CATALOG = "workspace"
SENTINEL_END = "9999-12-31T00:00:00Z"
started_at = datetime.now(timezone.utc)

# scil_test_scd2 is the isolated regression-test schema (see docs/audit-backlog.md /
# decisions.md) - never used by the real job, only by a deliberate, manual test-harness
# invocation. Anything else (e.g. a mistyped or maliciously overridden job parameter) fails
# fast here instead of silently reading/writing the wrong schema deep in the DAG.
ALLOWED_GOLD_SCHEMAS = {"scil_gold", "scil_gold_staging", "scil_test_scd2"}
ALLOWED_SILVER_SCHEMAS = {"scil_silver", "scil_test_scd2"}
if gold_schema not in ALLOWED_GOLD_SCHEMAS:
    raise ValueError(f"Unsupported gold_schema '{gold_schema}', must be one of {ALLOWED_GOLD_SCHEMAS}")
if silver_schema not in ALLOWED_SILVER_SCHEMAS:
    raise ValueError(f"Unsupported silver_schema '{silver_schema}', must be one of {ALLOWED_SILVER_SCHEMAS}")

DIM_CONFIG = {
    "supplier": {
        "key": "supplier_id", "sk": "supplier_sk",
        "attrs": ["name", "region", "lead_time_days"],
        "silver_table": f"{CATALOG}.{silver_schema}.supplier",
        "gold_table": f"{CATALOG}.{gold_schema}.dim_supplier",
    },
    "product": {
        "key": "product_id", "sk": "product_sk",
        "attrs": ["sku", "category", "unit_cost", "active"],
        "silver_table": f"{CATALOG}.{silver_schema}.product",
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
    .withColumn("_is_new", F.col("gold_attribute_hash").isNull())
    .withColumn("version_no", F.coalesce(F.col("gold_version_no"), F.lit(0)) + 1)
    .withColumn("effective_from", F.col("updated_at"))
    .select(key, *attrs, "attribute_hash", "version_no", "effective_from", "_is_new")
)
changed.cache()
change_count = changed.count()

# COMMAND ----------
if change_count > 0:
    # "close" rows: just the key + new effective_from, used to flip the existing current row.
    # Only generated for keys that already have a current Gold row - a brand-new key has nothing
    # to close, and generating one anyway would fail to match in the MERGE below (no existing
    # current row with that key) and fall through to whenNotMatchedInsert as a garbage row with
    # every attribute/version/flag column null.
    close_rows = changed.filter(~F.col("_is_new")).select(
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
        .whenNotMatchedInsert(
            condition="s.current_flag = true",
            values={
                cfg["sk"]: F.concat(F.col(f"s.{key}"), F.lit("-v"), F.col("s.version_no").cast("string")),
                key: f"s.{key}",
                **{c: f"s.{c}" for c in attrs},
                "attribute_hash": "s.attribute_hash",
                "version_no": "s.version_no",
                "effective_from": "s.effective_from",
                "effective_to": "s.effective_to",
                "current_flag": "s.current_flag",
                "_source_run_id": F.lit(run_id),
            },
        )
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
