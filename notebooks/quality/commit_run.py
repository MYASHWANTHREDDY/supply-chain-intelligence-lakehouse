# Databricks notebook source
# MAGIC %md
# MAGIC # Commit run
# MAGIC Final task in the DAG: runs only if every upstream Bronze/Silver/Gold/reconcile task
# MAGIC succeeded (`run_if: ALL_SUCCESS`, the default). Marks `pipeline_run` as `SUCCESS` - the
# MAGIC single point where the run's state is considered durably published. A failure anywhere
# MAGIC upstream means this task never executes, so `pipeline_run` is left without a `SUCCESS`
# MAGIC status and the watermark is not advanced (see `mark_failed.py` for the explicit failure path).

# COMMAND ----------
dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"

spark.sql(
    f"UPDATE {CATALOG}.scil_audit.pipeline_run "
    "SET status = 'SUCCESS', ended_at = current_timestamp() WHERE run_id = :run_id",
    args={"run_id": run_id},
)
print(f"Run {run_id} committed: pipeline_run.status = SUCCESS")
