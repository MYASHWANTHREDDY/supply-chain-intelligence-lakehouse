# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: FactPurchaseOrder
# MAGIC Grain: purchase_order_line (`po_id`, `line_id`). As-of joined to `DimSupplier` and
# MAGIC `DimProduct` on the line's own `updated_at` falling inside each dimension version's
# MAGIC `[effective_from, effective_to)`. Upserted by key so a correction (newer `updated_at`,
# MAGIC changed `ordered_qty`/`status` from Silver's MERGE) replaces the fact row in place.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

po = spark.table(f"{CATALOG}.scil_silver.purchase_order_line")
dim_supplier = spark.table(f"{CATALOG}.scil_gold.dim_supplier")
dim_product = spark.table(f"{CATALOG}.scil_gold.dim_product")
rows_read = po.count()

# COMMAND ----------
as_of = (
    po.alias("po")
    .join(
        dim_supplier.alias("sup"),
        (F.col("po.supplier_id") == F.col("sup.supplier_id"))
        & (F.col("po.updated_at") >= F.col("sup.effective_from"))
        & (F.col("po.updated_at") < F.col("sup.effective_to")),
        "left",
    )
    .join(
        dim_product.alias("prod"),
        (F.col("po.product_id") == F.col("prod.product_id"))
        & (F.col("po.updated_at") >= F.col("prod.effective_from"))
        & (F.col("po.updated_at") < F.col("prod.effective_to")),
        "left",
    )
    .select(
        "po.po_id", "po.line_id", "po.supplier_id", F.col("sup.supplier_sk").alias("supplier_sk"),
        "po.product_id", F.col("prod.product_sk").alias("product_sk"), "po.destination_id",
        "po.ordered_qty", "po.promised_date", "po.status", "po.updated_at",
    )
)

fact_df = (
    as_of
    .withColumn("promised_date_sk", F.date_format("promised_date", "yyyyMMdd").cast("int"))
    .withColumn("_source_run_id", F.lit(run_id))
)

target = DeltaTable.forName(spark, f"{CATALOG}.scil_gold.fact_purchase_order")
(
    target.alias("t")
    .merge(fact_df.alias("s"), "t.po_id = s.po_id AND t.line_id = s.line_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = fact_df.count()

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', 'purchase_order_line', 'GOLD', 'fact_purchase_order', {rows_read}, {rows_written}, 0, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key="gold_fact_po_status", value="SUCCESS")
print(f"Gold: FactPurchaseOrder -> {rows_written} rows upserted (run {run_id})")
