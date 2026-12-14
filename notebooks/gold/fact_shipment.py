# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: FactShipment
# MAGIC Grain: shipment_line (`shipment_id`, `line_id`). Carries the originating PO line's
# MAGIC `promised_date` (needed for the on-time-delivery KPI) and the per-line fill rate
# MAGIC (`received_qty / shipped_qty`, null when `shipped_qty = 0` rather than divide-by-zero).
# MAGIC As-of joined to `DimProduct` on `ship_date`. Upserted by key so a late-shipment
# MAGIC correction (newer `updated_at`, pushed-out `receive_date`) replaces the row in place.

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

shipments = spark.table(f"{CATALOG}.scil_silver.shipment_line")
po = spark.table(f"{CATALOG}.scil_silver.purchase_order_line").select(
    F.col("po_id"), F.col("line_id").alias("po_line_id"), F.col("promised_date")
)
dim_product = spark.table(f"{CATALOG}.{gold_schema}.dim_product")
rows_read = shipments.count()

# COMMAND ----------
with_promised = (
    shipments.alias("sh")
    .join(po.alias("po"), (F.col("sh.po_id") == F.col("po.po_id")) & (F.col("sh.po_line_id") == F.col("po.po_line_id")), "left")
    .select("sh.*", F.col("po.promised_date").alias("promised_date"))
)

as_of_product = (
    with_promised.alias("sh")
    .join(
        dim_product.alias("prod"),
        (F.col("sh.product_id") == F.col("prod.product_id"))
        & (F.col("sh.ship_date") >= F.col("prod.effective_from"))
        & (F.col("sh.ship_date") < F.col("prod.effective_to")),
        "left",
    )
    .select("sh.*", F.col("prod.product_sk").alias("product_sk"))
)

fact_df = (
    as_of_product
    .withColumn("ship_date_sk", F.date_format("ship_date", "yyyyMMdd").cast("int"))
    .withColumn("receive_date_sk", F.date_format("receive_date", "yyyyMMdd").cast("int"))
    .withColumn(
        "on_time_flag",
        F.when(F.col("receive_date").isNotNull() & F.col("promised_date").isNotNull(), F.col("receive_date") <= F.col("promised_date")),
    )
    .withColumn("fill_rate_line", F.when(F.col("shipped_qty") > 0, F.col("received_qty") / F.col("shipped_qty")))
    .withColumn("_source_run_id", F.lit(run_id))
    .select(
        "shipment_id", "line_id", "po_id", "po_line_id", "product_id", "product_sk",
        "shipped_qty", "received_qty", "ship_date", "ship_date_sk", "receive_date", "receive_date_sk",
        "promised_date", "on_time_flag", "fill_rate_line", "_source_run_id",
    )
)

# Fact-to-dimension integrity: a null product_sk means the as-of join found no dimension
# version covering this shipment's ship_date - would otherwise silently degrade downstream joins.
unresolved = fact_df.filter(F.col("product_sk").isNull()).count()
if unresolved > 0:
    raise AssertionError(f"FactShipment: {unresolved} row(s) failed to as-of resolve a product_sk")

target = DeltaTable.forName(spark, f"{CATALOG}.{gold_schema}.fact_shipment")
(
    target.alias("t")
    .merge(fact_df.alias("s"), "t.shipment_id = s.shipment_id AND t.line_id = s.line_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = fact_df.count()

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, 'shipment_line', 'GOLD', 'fact_shipment', :rows_read, :rows_written, 0, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={"run_id": run_id, "rows_read": rows_read, "rows_written": rows_written, "started_at": started_at},
)
dbutils.jobs.taskValues.set(key="gold_fact_shipment_status", value="SUCCESS")
print(f"Gold: FactShipment -> {rows_written} rows upserted (run {run_id})")
