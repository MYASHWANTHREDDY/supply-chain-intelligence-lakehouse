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
dbutils.widgets.text("gold_schema", "scil_gold")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

ALLOWED_GOLD_SCHEMAS = {"scil_gold", "scil_gold_staging"}
if gold_schema not in ALLOWED_GOLD_SCHEMAS:
    raise ValueError(f"Unsupported gold_schema '{gold_schema}', must be one of {ALLOWED_GOLD_SCHEMAS}")

movements = spark.table(f"{CATALOG}.scil_silver.inventory_movement")
dim_product = spark.table(f"{CATALOG}.{gold_schema}.dim_product")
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

# Fact-to-dimension integrity: a null product_sk means the as-of join found no dimension
# version covering this movement's event_ts - also leaves unit_cost/value null, which would
# silently corrupt the inventory-reconciliation gate this fact feeds. Fail loudly instead.
unresolved = fact_df.filter(F.col("product_sk").isNull()).count()
if unresolved > 0:
    raise AssertionError(f"FactInventoryMovement: {unresolved} row(s) failed to as-of resolve a product_sk")

target = DeltaTable.forName(spark, f"{CATALOG}.{gold_schema}.fact_inventory_movement")
(
    target.alias("t")
    .merge(fact_df.alias("s"), "t.movement_id = s.movement_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = fact_df.count()

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, 'inventory_movement', 'GOLD', 'fact_inventory_movement', :rows_read, :rows_written, 0, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={"run_id": run_id, "rows_read": rows_read, "rows_written": rows_written, "started_at": started_at},
)
dbutils.jobs.taskValues.set(key="gold_fact_movement_status", value="SUCCESS")
print(f"Gold: FactInventoryMovement -> {rows_written} rows upserted (run {run_id})")
