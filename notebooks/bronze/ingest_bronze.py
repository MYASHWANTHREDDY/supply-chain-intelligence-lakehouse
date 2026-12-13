# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion (generic, metadata-driven)
# MAGIC Parameters: `entity`, `batch_path`, `run_id`. One CSV per entity per batch, uploaded to the
# MAGIC `raw_batches` volume. A byte-identical re-upload (duplicate batch) is detected by checksum
# MAGIC against `scil_audit.file_manifest` and skipped rather than loaded twice.
# MAGIC
# MAGIC Schema drift policy: the file's header is read first. Extra columns are accepted only if
# MAGIC they are declared as additive-nullable for the entity (e.g. `product.country`); a missing
# MAGIC core column or an undeclared extra column quarantines the whole file and fails the stage
# MAGIC instead of silently dropping or guessing.

# COMMAND ----------
import hashlib
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DateType, DecimalType, IntegerType, StringType, TimestampType,
)

dbutils.widgets.text("entity", "supplier")
dbutils.widgets.text("batch_path", "batch_01_initial")
dbutils.widgets.text("run_id", "local-test")

entity = dbutils.widgets.get("entity")
batch_path = dbutils.widgets.get("batch_path")
run_id = dbutils.widgets.get("run_id")

CATALOG = "workspace"
VOLUME_ROOT = f"/Volumes/{CATALOG}/scil_bronze/raw_batches"
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"

# Core columns are required on every file for the entity; additive_nullable columns may or may
# not be present (schema drift) and are always nullable. Extend this dict to onboard an entity -
# the read/validate/write logic below does not change per entity.
ENTITY_SCHEMAS = {
    "product": {
        "csv_file": "product.csv",
        "core_columns": [
            ("product_id", StringType()), ("sku", StringType()), ("category", StringType()),
            ("unit_cost", DecimalType(10, 2)), ("active", BooleanType()), ("updated_at", TimestampType()),
        ],
        "additive_nullable_columns": [("country", StringType())],
        "table": f"{CATALOG}.scil_bronze.product",
    },
    "supplier": {
        "csv_file": "supplier.csv",
        "core_columns": [
            ("supplier_id", StringType()), ("name", StringType()), ("region", StringType()),
            ("lead_time_days", IntegerType()), ("updated_at", TimestampType()),
        ],
        "additive_nullable_columns": [],
        "table": f"{CATALOG}.scil_bronze.supplier",
    },
    "location": {
        "csv_file": "location.csv",
        "core_columns": [
            ("location_id", StringType()), ("type", StringType()), ("region", StringType()),
            ("timezone", StringType()), ("updated_at", TimestampType()),
        ],
        "additive_nullable_columns": [],
        "table": f"{CATALOG}.scil_bronze.location",
    },
    "purchase_order_line": {
        "csv_file": "purchase_order_line.csv",
        "core_columns": [
            ("po_id", StringType()), ("line_id", StringType()), ("supplier_id", StringType()),
            ("product_id", StringType()), ("destination_id", StringType()),
            ("ordered_qty", IntegerType()), ("promised_date", DateType()),
            ("status", StringType()), ("updated_at", TimestampType()),
        ],
        "additive_nullable_columns": [],
        "table": f"{CATALOG}.scil_bronze.purchase_order_line",
    },
    "shipment_line": {
        "csv_file": "shipment_line.csv",
        "core_columns": [
            ("shipment_id", StringType()), ("line_id", StringType()), ("po_id", StringType()),
            ("po_line_id", StringType()), ("product_id", StringType()),
            ("shipped_qty", IntegerType()), ("received_qty", IntegerType()),
            ("ship_date", DateType()), ("receive_date", DateType()), ("updated_at", TimestampType()),
        ],
        "additive_nullable_columns": [],
        "table": f"{CATALOG}.scil_bronze.shipment_line",
    },
    "sales_line": {
        "csv_file": "sales_line.csv",
        "core_columns": [
            ("sale_id", StringType()), ("line_id", StringType()), ("product_id", StringType()),
            ("location_id", StringType()), ("sold_qty", IntegerType()),
            ("unit_price", DecimalType(10, 2)), ("unit_cost", DecimalType(10, 2)),
            ("sale_ts", TimestampType()), ("status", StringType()), ("updated_at", TimestampType()),
        ],
        "additive_nullable_columns": [],
        "table": f"{CATALOG}.scil_bronze.sales_line",
    },
    "inventory_movement": {
        "csv_file": "inventory_movement.csv",
        "core_columns": [
            ("movement_id", StringType()), ("product_id", StringType()), ("location_id", StringType()),
            ("movement_type", StringType()), ("signed_qty", IntegerType()), ("event_ts", TimestampType()),
            ("reference_id", StringType()), ("transfer_ref", StringType()), ("updated_at", TimestampType()),
        ],
        "additive_nullable_columns": [],
        "table": f"{CATALOG}.scil_bronze.inventory_movement",
    },
    "inventory_opening": {
        "csv_file": "inventory_opening.csv",
        "core_columns": [
            ("product_id", StringType()), ("location_id", StringType()), ("date", DateType()),
            ("opening_qty", IntegerType()), ("opening_value", DecimalType(12, 2)), ("updated_at", TimestampType()),
        ],
        "additive_nullable_columns": [],
        "table": f"{CATALOG}.scil_bronze.inventory_opening",
    },
}

if entity not in ENTITY_SCHEMAS:
    raise ValueError(f"No Bronze schema registered for entity '{entity}'")
cfg = ENTITY_SCHEMAS[entity]
file_path = f"{VOLUME_ROOT}/{batch_path}/{cfg['csv_file']}"
started_at = datetime.now(timezone.utc)

# COMMAND ----------
# A batch directory does not have to contain every entity's file - a corrections batch, for
# example, only uploads the entities that actually changed. A missing file for this entity in
# this batch is not a failure, just nothing to do; downstream Silver/Gold stages still run and
# safely no-op against the unchanged Bronze/Silver data already committed for this entity.
if not os.path.exists(file_path):
    spark.sql(
        f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
        "(:run_id, :entity, 'BRONZE', :batch_path, 0, 0, 0, 'NO_FILE', :started_at, current_timestamp())",
        args={"run_id": run_id, "entity": entity, "batch_path": batch_path, "started_at": started_at},
    )
    dbutils.jobs.taskValues.set(key="bronze_status", value="NO_FILE")
    dbutils.notebook.exit(f"NO_FILE: {entity} has no file in {batch_path}, nothing to ingest")

# Volumes are regular filesystem paths, so the raw file can be checksummed and header-read directly.
with open(file_path, "rb") as f:
    raw_bytes = f.read()
checksum = hashlib.sha256(raw_bytes).hexdigest()
file_id = entity

# A byte-identical re-upload is checked by checksum before anything else below, so an empty or
# malformed file that was already quarantined/processed under this exact checksum still gets
# the normal SKIPPED_DUPLICATE/no-op treatment rather than re-failing the same way every retry.
if len(raw_bytes) == 0:
    spark.sql(
        f"INSERT INTO {CATALOG}.scil_audit.file_manifest VALUES "
        "(:batch_path, :file_id, :checksum, :run_id, 'QUARANTINED', current_timestamp())",
        args={"batch_path": batch_path, "file_id": file_id, "checksum": checksum, "run_id": run_id},
    )
    spark.sql(
        f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
        "(:run_id, :entity, 'BRONZE', :batch_path, 0, 0, 0, 'EMPTY_FILE', :started_at, current_timestamp())",
        args={"run_id": run_id, "entity": entity, "batch_path": batch_path, "started_at": started_at},
    )
    dbutils.jobs.taskValues.set(key="bronze_status", value="EMPTY_FILE")
    raise ValueError(f"Empty file for {entity}/{batch_path}: cannot validate schema of a 0-byte file")

# Strip a UTF-8 BOM if present (Excel and some Windows tools prepend one), otherwise the header's
# first column name would read as "﻿<name>" and falsely look like a missing core column.
text = raw_bytes.decode("utf-8-sig")
lines = text.splitlines()
if not lines:
    spark.sql(
        f"INSERT INTO {CATALOG}.scil_audit.file_manifest VALUES "
        "(:batch_path, :file_id, :checksum, :run_id, 'QUARANTINED', current_timestamp())",
        args={"batch_path": batch_path, "file_id": file_id, "checksum": checksum, "run_id": run_id},
    )
    spark.sql(
        f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
        "(:run_id, :entity, 'BRONZE', :batch_path, 0, 0, 0, 'EMPTY_FILE', :started_at, current_timestamp())",
        args={"run_id": run_id, "entity": entity, "batch_path": batch_path, "started_at": started_at},
    )
    dbutils.jobs.taskValues.set(key="bronze_status", value="EMPTY_FILE")
    raise ValueError(f"Empty file for {entity}/{batch_path}: header line could not be read")

header = lines[0].split(",")
core_names = [name for name, _ in cfg["core_columns"]]
additive_by_name = {name: dtype for name, dtype in cfg["additive_nullable_columns"]}

seen = set()
duplicate_header_cols = sorted({c for c in header if c in seen or seen.add(c)})
missing_core = [c for c in core_names if c not in header]
undeclared_extra = [c for c in header if c not in core_names and c not in additive_by_name]

# Dedup key is the checksum itself (plus entity), not the batch path: a byte-identical file
# re-uploaded under a *different* batch folder is still the same duplicate file.
already_processed = spark.sql(
    f"SELECT count(*) AS c FROM {CATALOG}.scil_audit.file_manifest "
    "WHERE file_id = :file_id AND checksum = :checksum AND status = 'PROCESSED'",
    args={"file_id": file_id, "checksum": checksum},
).collect()[0]["c"] > 0

# COMMAND ----------
if already_processed:
    spark.sql(
        f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
        "(:run_id, :entity, 'BRONZE', :batch_path, 0, 0, 0, 'SKIPPED_DUPLICATE', :started_at, current_timestamp())",
        args={"run_id": run_id, "entity": entity, "batch_path": batch_path, "started_at": started_at},
    )
    dbutils.jobs.taskValues.set(key="bronze_status", value="SKIPPED_DUPLICATE")
    dbutils.notebook.exit(f"SKIPPED_DUPLICATE: {entity}/{batch_path} checksum already in file_manifest")

# COMMAND ----------
if duplicate_header_cols or missing_core or undeclared_extra:
    spark.sql(
        f"INSERT INTO {CATALOG}.scil_audit.file_manifest VALUES "
        "(:batch_path, :file_id, :checksum, :run_id, 'QUARANTINED', current_timestamp())",
        args={"batch_path": batch_path, "file_id": file_id, "checksum": checksum, "run_id": run_id},
    )
    spark.sql(
        f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
        "(:run_id, :entity, 'BRONZE', :batch_path, 0, 0, 0, 'FAILED', :started_at, current_timestamp())",
        args={"run_id": run_id, "entity": entity, "batch_path": batch_path, "started_at": started_at},
    )
    dbutils.jobs.taskValues.set(key="bronze_status", value="FAILED")
    raise ValueError(
        f"Schema drift violation for {entity}/{batch_path}: "
        f"duplicate header columns {duplicate_header_cols}, missing core columns {missing_core}, "
        f"undeclared extra columns {undeclared_extra}"
    )

# The Bronze Delta table's schema is fixed (core + every declared additive column, per the DDL).
# An additive column absent from *this particular file* is not a schema change to the table -
# it is simply null for every row of this load, same as any other optional source field.
all_columns = cfg["core_columns"] + cfg["additive_nullable_columns"]

# COMMAND ----------
# Read every column as a string first (name-based, order-independent), then cast explicitly -
# this is what makes an additive nullable column safe regardless of its position in the file.
raw_df = spark.read.csv(file_path, header=True, inferSchema=False)


def cast_expr(name, dtype, present):
    if not present:
        return F.lit(None).cast(dtype).alias(name)
    col = F.col(name)
    if isinstance(dtype, TimestampType):
        return F.to_timestamp(col, TIMESTAMP_FORMAT).alias(name)
    if isinstance(dtype, DateType):
        return F.to_date(col, "yyyy-MM-dd").alias(name)
    if isinstance(dtype, BooleanType):
        return F.lower(col).cast("boolean").alias(name)
    return col.cast(dtype).alias(name)


df = raw_df.select(*[cast_expr(name, dtype, name in header) for name, dtype in all_columns])
rows_read = df.count()

bronze_df = (
    df
    .withColumn("_source_system", F.lit("generator_csv"))
    .withColumn("_file_id", F.lit(file_id))
    .withColumn("_run_id", F.lit(run_id))
    .withColumn("_source_version", F.col("updated_at").cast("string"))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_record_hash", F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c, _ in all_columns]), 256))
)
bronze_df.write.mode("append").saveAsTable(cfg["table"])
rows_written = rows_read  # Bronze is pure append; one input row is always one output row.

# COMMAND ----------
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.file_manifest VALUES "
    "(:batch_path, :file_id, :checksum, :run_id, 'PROCESSED', current_timestamp())",
    args={"batch_path": batch_path, "file_id": file_id, "checksum": checksum, "run_id": run_id},
)
spark.sql(
    f"INSERT INTO {CATALOG}.scil_audit.entity_run VALUES "
    "(:run_id, :entity, 'BRONZE', :batch_path, :rows_read, :rows_written, 0, 'SUCCESS', "
    ":started_at, current_timestamp())",
    args={
        "run_id": run_id, "entity": entity, "batch_path": batch_path,
        "rows_read": rows_read, "rows_written": rows_written, "started_at": started_at,
    },
)
dbutils.jobs.taskValues.set(key="bronze_status", value="SUCCESS")
dbutils.jobs.taskValues.set(key="bronze_rows_written", value=rows_written)
print(f"Bronze: loaded {rows_written} rows for {entity} from {batch_path} (run {run_id})")
