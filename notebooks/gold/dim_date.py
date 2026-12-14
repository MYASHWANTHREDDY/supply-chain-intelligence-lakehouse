# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: DimDate
# MAGIC Parameters: `run_id`, `start_date`, `end_date`, `gold_schema` (target schema -
# MAGIC `scil_gold_staging` when run inside the job, `scil_gold` for an ad-hoc/local run). A plain
# MAGIC calendar dimension generated directly in Spark SQL (no source entity) and merged by `date`
# MAGIC so reruns with the same range are a no-op. The default range covers the generator's fixed
# MAGIC simulation window (`SIM_START = 2026-09-01`) plus margin for the late-shipment correction
# MAGIC scenario.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("run_id", "local-test")
dbutils.widgets.text("start_date", "2026-08-01")
dbutils.widgets.text("end_date", "2026-12-31")
dbutils.widgets.text("gold_schema", "scil_gold")
run_id = dbutils.widgets.get("run_id")
start_date = dbutils.widgets.get("start_date")
end_date = dbutils.widgets.get("end_date")
gold_schema = dbutils.widgets.get("gold_schema")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

ALLOWED_GOLD_SCHEMAS = {"scil_gold", "scil_gold_staging"}
if gold_schema not in ALLOWED_GOLD_SCHEMAS:
    raise ValueError(f"Unsupported gold_schema '{gold_schema}', must be one of {ALLOWED_GOLD_SCHEMAS}")

# COMMAND ----------
calendar_df = (
    spark.sql(
        "SELECT explode(sequence(to_date(:start_date), to_date(:end_date), interval 1 day)) AS date",
        args={"start_date": start_date, "end_date": end_date},
    )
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

target = DeltaTable.forName(spark, f"{CATALOG}.{gold_schema}.dim_date")
(
    target.alias("t")
    .merge(calendar_df.alias("s"), "t.date = s.date")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, 'date', 'GOLD', 'dim_date', :rows_read, :rows_read, 0, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={"run_id": run_id, "rows_read": rows_read, "started_at": started_at},
)
dbutils.jobs.taskValues.set(key="gold_date_status", value="SUCCESS")
print(f"Gold: DimDate -> {rows_read} calendar days upserted ({start_date}..{end_date}, run {run_id})")
