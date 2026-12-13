# Databricks notebook source
# MAGIC %md
# MAGIC # Initialize pipeline run
# MAGIC First task in the DAG: records a `RUNNING` row in `pipeline_run` keyed by the job's own
# MAGIC `run_id`, so every downstream `entity_run` row traces back to one orchestrated run.

# COMMAND ----------
dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"

spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.pipeline_run VALUES "
    "(:run_id, current_timestamp(), NULL, 'RUNNING', NULL)",
    args={"run_id": run_id},
)
print(f"pipeline_run started: {run_id}")
