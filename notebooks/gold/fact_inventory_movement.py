# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: FactInventoryMovement
# MAGIC Grain: inventory_movement (`movement_id`). Signed quantity per the spec's sign
# MAGIC convention (receipts/returns/transfers-in positive; sales/transfers-out negative;
# MAGIC adjustments signed as generated). `value` is valued at the as-of `DimProduct.unit_cost`
# MAGIC on the movement's `event_ts`. This fact feeds `FactInventorySnapshot`'s reconciliation.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

movements = spark.table(f"{CATALOG}.scil_silver.inventory_movement")
dim_product = spark.table(f"{CATALOG}.scil_gold.dim_product")
rows_read = movements.count()

# COMMAND ----------
as_of_product = (
    movements.alias("m")
    .join(
        dim_product.alias("p"),
        (F.col("m.product_id") == F.col("p.product_id"))
        & (F.col("m.event_ts") >= F.col("p.effective_from"))
        & (F.col("m.event_ts") < F.col("p.effective_to")),
        "left",
    )
    .select("m.*", F.col("p.product_sk").alias("product_sk"), F.col("p.unit_cost").alias("unit_cost"))
)

fact_df = (
    as_of_product
    .withColumn("date_sk", F.date_format("event_ts", "yyyyMMdd").cast("int"))
    .withColumn("value", (F.col("signed_qty") * F.col("unit_cost")).cast("decimal(14,2)"))
    .withColumn("_source_run_id", F.lit(run_id))
    .select(
        "movement_id", "product_id", "product_sk", "location_id", "movement_type",
        "signed_qty", "unit_cost", "value", "event_ts", "date_sk", "reference_id", "transfer_ref", "_source_run_id",
    )
)

target = DeltaTable.forName(spark, f"{CATALOG}.scil_gold.fact_inventory_movement")
(
    target.alias("t")
    .merge(fact_df.alias("s"), "t.movement_id = s.movement_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = fact_df.count()

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', 'inventory_movement', 'GOLD', 'fact_inventory_movement', {rows_read}, {rows_written}, 0, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key="gold_fact_movement_status", value="SUCCESS")
print(f"Gold: FactInventoryMovement -> {rows_written} rows upserted (run {run_id})")
