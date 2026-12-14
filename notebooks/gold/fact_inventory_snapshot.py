# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: FactInventorySnapshot (reconciliation)
# MAGIC Grain: product/location/day. `source_opening_qty`/`source_opening_value` come straight
# MAGIC from the generator's independent ground-truth `inventory_opening` feed (Silver). This
# MAGIC notebook independently recomputes `computed_closing_qty` as
# MAGIC `source_opening_qty + sum(signed_qty for that product/location/day)` from
# MAGIC `FactInventoryMovement`, then compares it to `source_closing_qty` (next day's source
# MAGIC opening, from the same independent feed). `reconciliation_variance_qty` is that
# MAGIC difference - the KPI contract calls for it to be driven to zero; a nonzero value here
# MAGIC means Silver movements and the independent snapshot disagree and must be investigated,
# MAGIC not silently averaged away.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("run_id", "local-test")
dbutils.widgets.text("gold_schema", "scil_gold")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

ALLOWED_GOLD_SCHEMAS = {"scil_gold", "scil_gold_staging"}
if gold_schema not in ALLOWED_GOLD_SCHEMAS:
    raise ValueError(f"Unsupported gold_schema '{gold_schema}', must be one of {ALLOWED_GOLD_SCHEMAS}")

opening = spark.table(f"{CATALOG}.scil_silver.inventory_opening").select(
    "product_id", "location_id", F.col("date"),
    F.col("opening_qty").alias("source_opening_qty"),
    F.col("opening_value").alias("source_opening_value"),
)
movements = spark.table(f"{CATALOG}.{gold_schema}.fact_inventory_movement")
rows_read = opening.count()

# COMMAND ----------
movement_daily = (
    movements
    .withColumn("date", F.to_date(F.col("date_sk").cast("string"), "yyyyMMdd"))
    .groupBy("product_id", "location_id", "date")
    .agg(
        F.sum("signed_qty").alias("movement_qty_sum"),
        F.sum("value").alias("movement_value_sum"),
    )
)

joined = (
    opening.alias("o")
    .join(movement_daily.alias("m"), ["product_id", "location_id", "date"], "left")
    .select(
        "o.product_id", "o.location_id", "o.date", "o.source_opening_qty", "o.source_opening_value",
        F.coalesce(F.col("m.movement_qty_sum"), F.lit(0)).alias("movement_qty_sum"),
        F.coalesce(F.col("m.movement_value_sum"), F.lit(0).cast("decimal(14,2)")).alias("movement_value_sum"),
    )
    .withColumn("computed_closing_qty", F.col("source_opening_qty") + F.col("movement_qty_sum"))
    .withColumn("computed_closing_value", (F.col("source_opening_value") + F.col("movement_value_sum")).cast("decimal(14,2)"))
)

# The independent ground truth for "closing" on day d is the source's own opening for day d+1.
# The last day in the feed has no d+1 row, so its source_closing is unknown (left null), not zero.
window = Window.partitionBy("product_id", "location_id").orderBy("date")
with_next = joined.withColumn("source_closing_qty", F.lead("source_opening_qty", 1).over(window)) \
                   .withColumn("source_closing_value", F.lead("source_opening_value", 1).over(window))

fact_df = (
    with_next
    .withColumn("date_sk", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("reconciliation_variance_qty", F.col("computed_closing_qty") - F.col("source_closing_qty"))
    .withColumn("reconciliation_variance_value", F.col("computed_closing_value") - F.col("source_closing_value"))
    .withColumn("_source_run_id", F.lit(run_id))
    .select(
        "product_id", "location_id", "date", "date_sk",
        "source_opening_qty", "source_opening_value", "movement_qty_sum", "movement_value_sum",
        "computed_closing_qty", "computed_closing_value",
        "source_closing_qty", "source_closing_value",
        "reconciliation_variance_qty", "reconciliation_variance_value", "_source_run_id",
    )
)

target = DeltaTable.forName(spark, f"{CATALOG}.{gold_schema}.fact_inventory_snapshot")
(
    target.alias("t")
    .merge(fact_df.alias("s"), "t.product_id = s.product_id AND t.location_id = s.location_id AND t.date = s.date")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = fact_df.count()

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, 'inventory_opening', 'GOLD', 'fact_inventory_snapshot', :rows_read, :rows_written, 0, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={"run_id": run_id, "rows_read": rows_read, "rows_written": rows_written, "started_at": started_at},
)
dbutils.jobs.taskValues.set(key="gold_fact_snapshot_status", value="SUCCESS")
print(f"Gold: FactInventorySnapshot -> {rows_written} rows upserted (run {run_id})")
