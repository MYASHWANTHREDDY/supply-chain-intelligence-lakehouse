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
dbutils.widgets.text("gold_schema", "scil_gold")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

ALLOWED_GOLD_SCHEMAS = {"scil_gold", "scil_gold_staging"}
if gold_schema not in ALLOWED_GOLD_SCHEMAS:
    raise ValueError(f"Unsupported gold_schema '{gold_schema}', must be one of {ALLOWED_GOLD_SCHEMAS}")

po = spark.table(f"{CATALOG}.scil_silver.purchase_order_line")
dim_supplier = spark.table(f"{CATALOG}.{gold_schema}.dim_supplier")
dim_product = spark.table(f"{CATALOG}.{gold_schema}.dim_product")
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

# Fact-to-dimension integrity: an as-of LEFT JOIN produces a null surrogate key if the line's
# updated_at falls outside every version's [effective_from, effective_to) interval (e.g. a
# dimension row missing its earliest version). That should never happen for valid data and
# would otherwise silently degrade every downstream join on this fact - fail loudly instead.
unresolved = fact_df.filter(F.col("supplier_sk").isNull() | F.col("product_sk").isNull()).count()
if unresolved > 0:
    raise AssertionError(
        f"FactPurchaseOrder: {unresolved} row(s) failed to as-of resolve a supplier_sk/product_sk"
    )

target = DeltaTable.forName(spark, f"{CATALOG}.{gold_schema}.fact_purchase_order")
(
    target.alias("t")
    .merge(fact_df.alias("s"), "t.po_id = s.po_id AND t.line_id = s.line_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = fact_df.count()

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, 'purchase_order_line', 'GOLD', 'fact_purchase_order', :rows_read, :rows_written, 0, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={"run_id": run_id, "rows_read": rows_read, "rows_written": rows_written, "started_at": started_at},
)
dbutils.jobs.taskValues.set(key="gold_fact_po_status", value="SUCCESS")
print(f"Gold: FactPurchaseOrder -> {rows_written} rows upserted (run {run_id})")
