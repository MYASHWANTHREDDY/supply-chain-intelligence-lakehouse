# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: DimLocation
# MAGIC Parameters: `run_id`, `gold_schema` (target schema - `scil_gold_staging` when run inside
# MAGIC the job, `scil_gold` for an ad-hoc/local run). Location attributes (type/region/timezone)
# MAGIC never change in this fixture, so DimLocation is a plain upsert keyed by `location_id`, not
# MAGIC SCD2 - there is no history to version. If a location's attributes ever changed, this is
# MAGIC the table to extend to SCD2 using the same pattern as `dim_scd2.py`.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable

dbutils.widgets.text("run_id", "local-test")
dbutils.widgets.text("gold_schema", "scil_gold")
run_id = dbutils.widgets.get("run_id")
gold_schema = dbutils.widgets.get("gold_schema")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

ALLOWED_GOLD_SCHEMAS = {"scil_gold", "scil_gold_staging"}
if gold_schema not in ALLOWED_GOLD_SCHEMAS:
    raise ValueError(f"Unsupported gold_schema '{gold_schema}', must be one of {ALLOWED_GOLD_SCHEMAS}")

silver_df = spark.table(f"{CATALOG}.scil_silver.location").select(
    "location_id", "type", "region", "timezone"
)
rows_read = silver_df.count()

target = DeltaTable.forName(spark, f"{CATALOG}.{gold_schema}.dim_location")
(
    target.alias("t")
    .merge(silver_df.alias("s"), "t.location_id = s.location_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, 'location', 'GOLD', 'dim_location', :rows_read, :rows_read, 0, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={"run_id": run_id, "rows_read": rows_read, "started_at": started_at},
)
dbutils.jobs.taskValues.set(key="gold_location_status", value="SUCCESS")
print(f"Gold: DimLocation -> {rows_read} rows upserted (run {run_id})")
