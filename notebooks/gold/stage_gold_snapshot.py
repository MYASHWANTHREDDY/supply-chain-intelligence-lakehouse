# Databricks notebook source
# MAGIC %md
# MAGIC # Stage Gold snapshot
# MAGIC Seeds `scil_gold_staging` from the current (last-published) `scil_gold` state, once per
# MAGIC run, before any Gold notebook writes. Every Gold/quality task in this run then reads and
# MAGIC writes `scil_gold_staging` exclusively (via the `gold_schema` task parameter) -
# MAGIC `scil_gold` itself is never touched until `publish_gold` runs, after every quality gate
# MAGIC has passed. This is what gives a consumer reading `scil_gold.*` directly (the dashboard,
# MAGIC `sql/analytics/kpis.sql`) the guarantee that it never sees an in-progress or failed run's
# MAGIC output - see `docs/architecture.md` for the full publication-boundary design and its
# MAGIC documented limitation (per-table, not cross-table, atomicity).

# COMMAND ----------
dbutils.widgets.text("run_id", "local-test")
run_id = dbutils.widgets.get("run_id")
CATALOG = "workspace"

# Fixed, code-owned list - not sourced from any runtime parameter, so no identifier-injection
# surface here despite the f-string (every name below is a literal in this file).
GOLD_TABLES = [
    "dim_supplier", "dim_product", "dim_location", "dim_date",
    "fact_sales", "fact_purchase_order", "fact_shipment",
    "fact_inventory_movement", "fact_inventory_snapshot",
]

for table in GOLD_TABLES:
    spark.sql(f"""
        CREATE OR REPLACE TABLE {CATALOG}.scil_gold_staging.{table}
        AS SELECT * FROM {CATALOG}.scil_gold.{table}
    """)

print(f"Staged {len(GOLD_TABLES)} Gold tables into scil_gold_staging (run {run_id})")
