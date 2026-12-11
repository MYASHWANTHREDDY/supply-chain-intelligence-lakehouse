# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion (generic, metadata-driven)
# MAGIC Parameters: `entity`, `batch_path`, `run_id`. One CSV per entity per batch, uploaded to the
# MAGIC `raw_batches` volume. A byte-identical re-upload (duplicate batch) is detected by checksum
# MAGIC against `scil_audit.file_manifest` and skipped rather than loaded twice.

# COMMAND ----------
import hashlib
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

dbutils.widgets.text("entity", "supplier")
dbutils.widgets.text("batch_path", "batch_01_initial")
dbutils.widgets.text("run_id", "local-test")

entity = dbutils.widgets.get("entity")
batch_path = dbutils.widgets.get("batch_path")
run_id = dbutils.widgets.get("run_id")

CATALOG = "workspace"
VOLUME_ROOT = f"/Volumes/{CATALOG}/scil_bronze/raw_batches"
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"

# Per-entity Bronze schema. Extend this dict (not the notebook logic) to onboard a new entity.
ENTITY_SCHEMAS = {
    "supplier": {
        "csv_file": "supplier.csv",
        "spark_schema": StructType([
            StructField("supplier_id", StringType()),
            StructField("name", StringType()),
            StructField("region", StringType()),
            StructField("lead_time_days", IntegerType()),
            StructField("updated_at", TimestampType()),
        ]),
        "table": f"{CATALOG}.scil_bronze.supplier",
    },
}

if entity not in ENTITY_SCHEMAS:
    raise ValueError(f"No Bronze schema registered for entity '{entity}'")
cfg = ENTITY_SCHEMAS[entity]
file_path = f"{VOLUME_ROOT}/{batch_path}/{cfg['csv_file']}"

# COMMAND ----------
# Volumes are regular filesystem paths, so the raw file can be checksummed directly.
with open(file_path, "rb") as f:
    checksum = hashlib.sha256(f.read()).hexdigest()
file_id = entity
started_at = datetime.now(timezone.utc)

# Dedup key is the checksum itself (plus entity), not the batch path: a byte-identical file
# re-uploaded under a *different* batch folder is still the same duplicate file.
already_processed = spark.sql(f"""
    SELECT count(*) AS c FROM {CATALOG}.scil_audit.file_manifest
    WHERE file_id = '{file_id}' AND checksum = '{checksum}' AND status = 'PROCESSED'
""").collect()[0]["c"] > 0

# COMMAND ----------
if already_processed:
    spark.sql(f"""
        INSERT INTO {CATALOG}.scil_audit.entity_run
        VALUES ('{run_id}', '{entity}', 'BRONZE', '{batch_path}', 0, 0, 0, 'SKIPPED_DUPLICATE',
                timestamp('{started_at.isoformat()}'), current_timestamp())
    """)
    dbutils.jobs.taskValues.set(key="bronze_status", value="SKIPPED_DUPLICATE")
    dbutils.notebook.exit(f"SKIPPED_DUPLICATE: {entity}/{batch_path} checksum already in file_manifest")

# COMMAND ----------
df = spark.read.csv(file_path, header=True, schema=cfg["spark_schema"], timestampFormat=TIMESTAMP_FORMAT)
rows_read = df.count()

bronze_df = (
    df
    .withColumn("_source_system", F.lit("generator_csv"))
    .withColumn("_file_id", F.lit(file_id))
    .withColumn("_run_id", F.lit(run_id))
    .withColumn("_source_version", F.col("updated_at").cast("string"))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_record_hash", F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in df.columns]), 256))
)
bronze_df.write.mode("append").saveAsTable(cfg["table"])
rows_written = rows_read  # Bronze is pure append; one input row is always one output row.

# COMMAND ----------
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.file_manifest
    VALUES ('{batch_path}', '{file_id}', '{checksum}', '{run_id}', 'PROCESSED', current_timestamp())
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.scil_audit.entity_run
    VALUES ('{run_id}', '{entity}', 'BRONZE', '{batch_path}', {rows_read}, {rows_written}, 0, 'SUCCESS',
            timestamp('{started_at.isoformat()}'), current_timestamp())
""")
dbutils.jobs.taskValues.set(key="bronze_status", value="SUCCESS")
dbutils.jobs.taskValues.set(key="bronze_rows_written", value=rows_written)
print(f"Bronze: loaded {rows_written} rows for {entity} from {batch_path} (run {run_id})")
