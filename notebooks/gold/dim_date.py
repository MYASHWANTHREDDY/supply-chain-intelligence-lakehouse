# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: DimDate
# MAGIC Parameters: `run_id`, `start_date`, `end_date`. A plain calendar dimension generated
# MAGIC directly in Spark SQL (no source entity) and merged by `date` so reruns with the same
# MAGIC range are a no-op. The default range covers the generator's fixed simulation window
# MAGIC (`SIM_START = 2026-09-01`) plus margin for the late-shipment correction scenario.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("run_id", "local-test")
dbutils.widgets.text("start_date", "2026-08-01")
dbutils.widgets.text("end_date", "2026-12-31")
run_id = dbutils.widgets.get("run_id")
start_date = dbutils.widgets.get("start_date")
end_date = dbutils.widgets.get("end_date")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

# COMMAND ----------
calendar_df = (
    spark.sql(f"SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS date")
    .withColumn("date_sk", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.quarter("date"))
    .withColumn("month", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("day_of_month", F.dayofmonth("date"))
    .withColumn("day_of_week", F.date_format("date", "EEEE"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
)
rows_read = calendar_df.count()

target = DeltaTable.forName(spark, f"{CATALOG}.scil_gold.dim_date")
(
    target.alias("t")
    .merge(calendar_df.alias("s"), "t.date = s.date")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', 'date', 'GOLD', 'dim_date', {rows_read}, {rows_read}, 0, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key="gold_date_status", value="SUCCESS")
print(f"Gold: DimDate -> {rows_read} calendar days upserted ({start_date}..{end_date}, run {run_id})")
