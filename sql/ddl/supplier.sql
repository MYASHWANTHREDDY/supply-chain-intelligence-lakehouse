-- Vertical slice: supplier entity, Bronze -> Silver -> Gold (SCD2).

CREATE TABLE IF NOT EXISTS workspace.scil_bronze.supplier (
  supplier_id      STRING,
  name             STRING,
  region           STRING,
  lead_time_days   INT,
  updated_at       TIMESTAMP,
  _source_system   STRING,
  _file_id         STRING,
  _run_id          STRING,
  _source_version  STRING,
  _ingested_at     TIMESTAMP,
  _record_hash     STRING
) COMMENT 'Bronze: raw supplier rows as uploaded, one append per batch file, never mutated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.supplier (
  supplier_id      STRING NOT NULL,
  name             STRING,
  region           STRING,
  lead_time_days   INT,
  updated_at       TIMESTAMP NOT NULL,
  attribute_hash   STRING NOT NULL,
  _source_run_id   STRING,
  _silver_loaded_at TIMESTAMP
) COMMENT 'Silver: one current canonical row per supplier_id (latest updated_at wins).';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.supplier_quarantine (
  supplier_id      STRING,
  name             STRING,
  region           STRING,
  lead_time_days   STRING,
  updated_at       STRING,
  reason           STRING NOT NULL,
  _source_run_id   STRING,
  _quarantined_at  TIMESTAMP
) COMMENT 'Rows that failed Silver validation; never silently dropped.';

CREATE TABLE IF NOT EXISTS workspace.scil_gold.dim_supplier (
  supplier_sk      STRING NOT NULL,
  supplier_id      STRING NOT NULL,
  name             STRING,
  region           STRING,
  lead_time_days   INT,
  attribute_hash   STRING NOT NULL,
  version_no       INT NOT NULL,
  effective_from   TIMESTAMP NOT NULL,
  effective_to     TIMESTAMP NOT NULL,
  current_flag     BOOLEAN NOT NULL,
  _source_run_id   STRING
) COMMENT 'Gold SCD2 dimension: exactly one current_flag=true row per supplier_id; effective_from inclusive, effective_to exclusive.';
