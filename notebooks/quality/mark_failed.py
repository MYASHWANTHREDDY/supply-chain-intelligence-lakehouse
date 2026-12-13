# Databricks notebook source
# MAGIC %md
# MAGIC # Mark run failed
# MAGIC Runs only if an upstream task failed (`run_if: AT_LEAST_ONE_FAILED` in the job
# MAGIC definition). Leaves committed Bronze/Silver/Gold state untouched; only records that this
# MAGIC `run_id` did not reach `SUCCESS`, so the watermark is not advanced and the batch can be
# MAGIC safely retried.

# COMMAND ----------
dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"

spark.sql(
    f"UPDATE {CATALOG}.scil_audit.pipeline_run "
    "SET status = 'FAILED', ended_at = current_timestamp(), error_code = 'UPSTREAM_TASK_FAILED' "
    "WHERE run_id = :run_id",
    args={"run_id": run_id},
)
print(f"pipeline_run marked FAILED: {run_id}")
