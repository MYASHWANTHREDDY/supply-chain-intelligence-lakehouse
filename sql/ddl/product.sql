-- Product entity: Bronze -> Silver -> Gold (SCD2).

CREATE TABLE IF NOT EXISTS workspace.scil_bronze.product (
  product_id       STRING,
  sku              STRING,
  category         STRING,
  unit_cost        DECIMAL(10,2),
  active           BOOLEAN,
  updated_at       TIMESTAMP,
  country          STRING COMMENT 'additive nullable column introduced in batch_02_corrections',
  _source_system   STRING,
  _file_id         STRING,
  _run_id          STRING,
  _source_version  STRING,
  _ingested_at     TIMESTAMP,
  _record_hash     STRING
) COMMENT 'Bronze: raw product rows as uploaded, one append per batch file, never mutated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.product (
  product_id       STRING NOT NULL,
  sku              STRING,
  category         STRING,
  unit_cost        DECIMAL(10,2),
  active           BOOLEAN,
  updated_at       TIMESTAMP NOT NULL,
  attribute_hash   STRING NOT NULL,
  _source_run_id   STRING,
  _silver_loaded_at TIMESTAMP
) COMMENT 'Silver: one current canonical row per product_id (latest updated_at wins).';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.product_quarantine (
  product_id       STRING,
  sku              STRING,
  category         STRING,
  unit_cost        STRING,
  active           STRING,
  updated_at       STRING,
  reason           STRING NOT NULL,
  _source_run_id   STRING,
  _quarantined_at  TIMESTAMP
) COMMENT 'Rows that failed Silver validation; never silently dropped.';

CREATE TABLE IF NOT EXISTS workspace.scil_gold.dim_product (
  product_sk       STRING NOT NULL,
  product_id       STRING NOT NULL,
  sku              STRING,
  category         STRING,
  unit_cost        DECIMAL(10,2),
  active           BOOLEAN,
  attribute_hash   STRING NOT NULL,
  version_no       INT NOT NULL,
  effective_from   TIMESTAMP NOT NULL,
  effective_to     TIMESTAMP NOT NULL,
  current_flag     BOOLEAN NOT NULL,
  _source_run_id   STRING
) COMMENT 'Gold SCD2 dimension: exactly one current_flag=true row per product_id; effective_from inclusive, effective_to exclusive.';
