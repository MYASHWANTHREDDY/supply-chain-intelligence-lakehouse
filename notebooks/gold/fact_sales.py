# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: FactSales
# MAGIC Grain: sales_line (`sale_id`, `line_id`). As-of joined to `DimProduct` on `sale_ts` falling
# MAGIC inside the product version's `[effective_from, effective_to)` interval - never to "current
# MAGIC product", per the spec's as-of-join rule for historical facts. `net_amount` reflects the
# MAGIC cancellation/return policy: a cancelled sale moved no money, a return refunds it.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

sales = spark.table(f"{CATALOG}.scil_silver.sales_line")
dim_product = spark.table(f"{CATALOG}.scil_gold.dim_product")
rows_read = sales.count()

# COMMAND ----------
as_of_product = (
    sales.alias("s")
    .join(
        dim_product.alias("p"),
        (F.col("s.product_id") == F.col("p.product_id"))
        & (F.col("s.sale_ts") >= F.col("p.effective_from"))
        & (F.col("s.sale_ts") < F.col("p.effective_to")),
        "left",
    )
    .select("s.*", F.col("p.product_sk").alias("product_sk"))
)

fact_df = (
    as_of_product
    .withColumn("date_sk", F.date_format("sale_ts", "yyyyMMdd").cast("int"))
    .withColumn("gross_amount", (F.col("sold_qty") * F.col("unit_price")).cast("decimal(14,2)"))
    .withColumn("cogs", F.when(F.col("status") == "COMPLETED", F.col("sold_qty") * F.col("unit_cost")).otherwise(F.lit(0)).cast("decimal(14,2)"))
    .withColumn(
        "net_amount",
        F.when(F.col("status") == "COMPLETED", F.col("gross_amount"))
        .when(F.col("status") == "RETURNED", -F.col("gross_amount"))
        .otherwise(F.lit(0)).cast("decimal(14,2)"),
    )
    .select(
        "sale_id", "line_id", "product_id", "product_sk", "location_id", "date_sk",
        "sold_qty", "unit_price", "unit_cost", "gross_amount", "cogs", "net_amount",
        "sale_ts", "status", F.lit(run_id).alias("_source_run_id"),
    )
)

target = DeltaTable.forName(spark, f"{CATALOG}.scil_gold.fact_sales")
(
    target.alias("t")
    .merge(fact_df.alias("s"), "t.sale_id = s.sale_id AND t.line_id = s.line_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = fact_df.count()

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', 'sales_line', 'GOLD', 'fact_sales', {rows_read}, {rows_written}, 0, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key="gold_fact_sales_status", value="SUCCESS")
print(f"Gold: FactSales -> {rows_written} rows upserted (run {run_id})")
