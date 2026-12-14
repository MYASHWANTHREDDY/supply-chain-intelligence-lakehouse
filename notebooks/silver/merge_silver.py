# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: dedup, validate, MERGE (generic, metadata-driven)
# MAGIC Parameters: `entity`, `run_id`, plus `bronze_schema`/`silver_schema` (default
# MAGIC `scil_bronze`/`scil_silver`; isolated-schema overrides exist only for regression testing -
# MAGIC see the allow-lists below). Rescans the entity's full Bronze table each run (small
# MAGIC fixture scale, so this stays cheap) and keeps exactly one row per business key: the one
# MAGIC with the highest `updated_at`, tie-broken by Bronze's `_record_hash` (a pure function of
# MAGIC row content, not wall-clock ingestion order - so a retry that re-ingests the same rows in
# MAGIC a different order always converges on the same winner). This makes the stage idempotent
# MAGIC and replay-safe by construction: a duplicate Bronze append changes nothing, and a stale
# MAGIC correction can never beat an already-loaded newer version. The MERGE's update condition
# MAGIC also fires on an equal-`updated_at`-but-different-content row (a genuinely conflicting
# MAGIC correction with the same declared timestamp), matching what the dedup window already
# MAGIC decided - previously the MERGE's strict `>` would silently reject it. Rows failing
# MAGIC validation (including a foreign-key check against an already-loaded Silver table) are
# MAGIC quarantined via an idempotent MERGE (replaying the same unresolved bad row does not
# MAGIC duplicate it), never silently dropped - `is_valid` is coalesced to `False` so no row can
# MAGIC vanish from both the valid and quarantine paths even if a future entity's `validate`
# MAGIC lambda ever produced a bare `NULL`.

# COMMAND ----------
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("entity", "supplier")
dbutils.widgets.text("run_id", "local-test")
# bronze_schema/silver_schema default to the real production schemas. No production job
# overrides either - they exist solely so a regression test can redirect both sides to an
# isolated schema pair (see resources/scd2_regression_test_job.yml's pattern from round 2).
dbutils.widgets.text("bronze_schema", "scil_bronze")
dbutils.widgets.text("silver_schema", "scil_silver")
entity = dbutils.widgets.get("entity")
run_id = dbutils.widgets.get("run_id")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")

CATALOG = "workspace"

ALLOWED_BRONZE_SCHEMAS = {"scil_bronze", "scil_test_merge_bronze"}
ALLOWED_SILVER_SCHEMAS = {"scil_silver", "scil_test_merge_silver"}
if bronze_schema not in ALLOWED_BRONZE_SCHEMAS:
    raise ValueError(f"Unsupported bronze_schema '{bronze_schema}', must be one of {ALLOWED_BRONZE_SCHEMAS}")
if silver_schema not in ALLOWED_SILVER_SCHEMAS:
    raise ValueError(f"Unsupported silver_schema '{silver_schema}', must be one of {ALLOWED_SILVER_SCHEMAS}")

# select_columns: every non-key, non-version attribute carried into Silver/quarantine (in order).
# fk_checks: (local_column, referenced Silver table, referenced column) - the referenced entity's
# Silver MERGE must have already run in this job (see resources/*.yml task dependencies).
ENTITY_CONFIG = {
    "product": {
        "business_key": ["product_id"],
        "select_columns": ["sku", "category", "unit_cost", "active"],
        "validate": lambda df: (
            F.col("product_id").isNotNull() & F.col("sku").isNotNull()
            & F.col("category").isNotNull() & F.col("unit_cost").isNotNull()
            & (F.col("unit_cost") > 0) & F.col("active").isNotNull()
        ),
        "fk_checks": [],
    },
    "supplier": {
        "business_key": ["supplier_id"],
        "select_columns": ["name", "region", "lead_time_days"],
        "validate": lambda df: (
            F.col("supplier_id").isNotNull() & F.col("name").isNotNull()
            & F.col("region").isNotNull() & F.col("lead_time_days").isNotNull()
            & (F.col("lead_time_days") > 0)
        ),
        "fk_checks": [],
    },
    "location": {
        "business_key": ["location_id"],
        "select_columns": ["type", "region", "timezone"],
        "validate": lambda df: (
            F.col("location_id").isNotNull() & F.col("type").isNotNull() & F.col("region").isNotNull()
        ),
        "fk_checks": [],
    },
    "purchase_order_line": {
        "business_key": ["po_id", "line_id"],
        "select_columns": ["supplier_id", "product_id", "destination_id", "ordered_qty", "promised_date", "status"],
        "validate": lambda df: (
            F.col("po_id").isNotNull() & F.col("line_id").isNotNull() & F.col("supplier_id").isNotNull()
            & F.col("product_id").isNotNull() & F.col("ordered_qty").isNotNull() & (F.col("ordered_qty") > 0)
        ),
        "fk_checks": [
            ("supplier_id", f"{CATALOG}.{silver_schema}.supplier", "supplier_id"),
            ("product_id", f"{CATALOG}.{silver_schema}.product", "product_id"),
        ],
    },
    "shipment_line": {
        "business_key": ["shipment_id", "line_id"],
        "select_columns": ["po_id", "po_line_id", "product_id", "shipped_qty", "received_qty", "ship_date", "receive_date"],
        "validate": lambda df: (
            F.col("shipment_id").isNotNull() & F.col("product_id").isNotNull()
            & F.col("shipped_qty").isNotNull() & (F.col("shipped_qty") >= 0)
            & F.col("received_qty").isNotNull() & (F.col("received_qty") >= 0)
            & (F.col("received_qty") <= F.col("shipped_qty"))
        ),
        "fk_checks": [("product_id", f"{CATALOG}.{silver_schema}.product", "product_id")],
    },
    "sales_line": {
        "business_key": ["sale_id", "line_id"],
        "select_columns": ["product_id", "location_id", "sold_qty", "unit_price", "unit_cost", "sale_ts", "status"],
        "validate": lambda df: (
            F.col("sale_id").isNotNull() & F.col("product_id").isNotNull() & F.col("location_id").isNotNull()
            & F.col("sold_qty").isNotNull() & (F.col("sold_qty") > 0)
        ),
        "fk_checks": [
            ("product_id", f"{CATALOG}.{silver_schema}.product", "product_id"),
            ("location_id", f"{CATALOG}.{silver_schema}.location", "location_id"),
        ],
    },
    "inventory_movement": {
        "business_key": ["movement_id"],
        "select_columns": ["product_id", "location_id", "movement_type", "signed_qty", "event_ts", "reference_id", "transfer_ref"],
        "validate": lambda df: (
            F.col("movement_id").isNotNull() & F.col("product_id").isNotNull()
            & F.col("location_id").isNotNull() & F.col("movement_type").isNotNull()
            & F.col("signed_qty").isNotNull() & (F.col("signed_qty") != 0)
        ),
        "fk_checks": [
            ("product_id", f"{CATALOG}.{silver_schema}.product", "product_id"),
            ("location_id", f"{CATALOG}.{silver_schema}.location", "location_id"),
        ],
    },
    "inventory_opening": {
        "business_key": ["product_id", "location_id", "date"],
        "select_columns": ["opening_qty", "opening_value"],
        "validate": lambda df: (
            F.col("product_id").isNotNull() & F.col("location_id").isNotNull()
            & F.col("date").isNotNull() & F.col("opening_qty").isNotNull()
        ),
        "fk_checks": [
            ("product_id", f"{CATALOG}.{silver_schema}.product", "product_id"),
            ("location_id", f"{CATALOG}.{silver_schema}.location", "location_id"),
        ],
    },
}

if entity not in ENTITY_CONFIG:
    raise ValueError(f"No Silver config registered for entity '{entity}'")
cfg = ENTITY_CONFIG[entity]
cfg["bronze_table"] = f"{CATALOG}.{bronze_schema}.{entity}"
cfg["silver_table"] = f"{CATALOG}.{silver_schema}.{entity}"
cfg["quarantine_table"] = f"{CATALOG}.{silver_schema}.{entity}_quarantine"
cfg["version_field"] = "updated_at"
started_at = datetime.now(timezone.utc)

# COMMAND ----------
bronze_df = spark.table(cfg["bronze_table"])
rows_read = bronze_df.count()

key_cols = cfg["business_key"]
# Tie-break on _record_hash (a pure function of row content), not _ingested_at (wall-clock
# insert time) - two equal-updated_at rows for the same key always resolve to the same winner
# regardless of what order a retry re-ingests them in.
window = Window.partitionBy(*key_cols).orderBy(F.col(cfg["version_field"]).desc(), F.col("_record_hash").desc())
latest_per_key = (
    bronze_df
    .withColumn("_rank", F.row_number().over(window))
    .filter(F.col("_rank") == 1)
    .drop("_rank")
)

# COMMAND ----------
# Foreign-key checks join against another entity's Silver table (must already be current in this run).
fk_valid = F.lit(True)
for i, (local_col, ref_table, ref_col) in enumerate(cfg["fk_checks"]):
    ref_keys = spark.table(ref_table).select(F.col(ref_col).alias(f"_ref_{i}")).distinct()
    latest_per_key = (
        latest_per_key
        .join(ref_keys, latest_per_key[local_col] == ref_keys[f"_ref_{i}"], "left")
        .withColumn(f"_fk_ok_{i}", F.col(f"_ref_{i}").isNotNull())
        .drop(f"_ref_{i}")
    )
    fk_valid = fk_valid & F.col(f"_fk_ok_{i}")

# Coalesced to False: no future validate lambda can produce a bare NULL that would make both
# filter(is_valid) and filter(~is_valid) drop the row, silently losing it from both outcomes.
is_valid = F.coalesce(cfg["validate"](latest_per_key) & fk_valid, F.lit(False))
valid_df = latest_per_key.filter(is_valid)
invalid_df = latest_per_key.filter(~is_valid)

# COMMAND ----------
attr_cols = cfg["select_columns"]
silver_df = (
    valid_df
    .withColumn("attribute_hash", F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in attr_cols]), 256))
    .withColumn("_source_run_id", F.lit(run_id))
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select(*key_cols, *attr_cols, cfg["version_field"], "attribute_hash", "_source_run_id", "_silver_loaded_at")
)

target = DeltaTable.forName(spark, cfg["silver_table"])
merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in key_cols])
version_field = cfg["version_field"]
# Also fires when the source and target share the same declared version but differ in content -
# a genuinely conflicting equal-timestamp correction - matching the dedup window's own tie-break
# decision above. A strictly older source row still never matches either disjunct.
update_condition = (
    f"source.{version_field} > target.{version_field} OR "
    f"(source.{version_field} = target.{version_field} AND source.attribute_hash != target.attribute_hash)"
)
(
    target.alias("target")
    .merge(silver_df.alias("source"), merge_condition)
    .whenMatchedUpdateAll(condition=update_condition)
    .whenNotMatchedInsertAll()
    .execute()
)
rows_written = silver_df.count()

# COMMAND ----------
rejected = invalid_df.count()
if rejected > 0:
    reject_select = [F.col(c).cast("string").alias(c) for c in key_cols + attr_cols + [cfg["version_field"]]]
    reject_df = (
        invalid_df
        .select(*reject_select)
        .withColumn("reason", F.lit("failed validation: missing required field, out-of-range value, or unresolved foreign key"))
        .withColumn("_source_run_id", F.lit(run_id))
        .withColumn("_quarantined_at", F.current_timestamp())
    )
    # Idempotent: matched on every content column (not _source_run_id/_quarantined_at, which are
    # run-specific audit metadata) via null-safe equality, since a null business-key value is
    # itself a common quarantine reason. Replaying the same unresolved bad row inserts nothing
    # new; a genuinely different bad row (any content column different) still gets its own entry.
    content_cols = key_cols + attr_cols + [cfg["version_field"], "reason"]
    quarantine_merge_condition = " AND ".join(f"target.{c} <=> source.{c}" for c in content_cols)
    quarantine_target = DeltaTable.forName(spark, cfg["quarantine_table"])
    (
        quarantine_target.alias("target")
        .merge(reject_df.alias("source"), quarantine_merge_condition)
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, :entity, 'SILVER', 'full_bronze_sweep', :rows_read, :rows_written, :rejected, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={
        "run_id": run_id, "entity": entity, "rows_read": rows_read,
        "rows_written": rows_written, "rejected": rejected, "started_at": started_at,
    },
)
dbutils.jobs.taskValues.set(key="silver_status", value="SUCCESS")
dbutils.jobs.taskValues.set(key="silver_rows_written", value=rows_written)
print(f"Silver: {entity} -> {rows_written} current rows, {rejected} quarantined (run {run_id})")
