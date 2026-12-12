# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: DimLocation
# MAGIC Parameter: `run_id`. Location attributes (type/region/timezone) never change in this
# MAGIC fixture, so DimLocation is a plain upsert keyed by `location_id`, not SCD2 - there is no
# MAGIC history to version. If a location's attributes ever changed, this is the table to extend
# MAGIC to SCD2 using the same pattern as `dim_scd2.py`.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable

dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"
started_at = datetime.now(timezone.utc)

silver_df = spark.table(f"{CATALOG}.scil_silver.location").select(
    "location_id", "type", "region", "timezone"
)
rows_read = silver_df.count()

target = DeltaTable.forName(spark, f"{CATALOG}.scil_gold.dim_location")
(
    target.alias("t")
    .merge(silver_df.alias("s"), "t.location_id = s.location_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', 'location', 'GOLD', 'dim_location', {rows_read}, {rows_read}, 0, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key="gold_location_status", value="SUCCESS")
print(f"Gold: DimLocation -> {rows_read} rows upserted (run {run_id})")
