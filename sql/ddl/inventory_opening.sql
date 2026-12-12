-- Inventory opening entity (independent ground-truth daily snapshot from the generator):
-- Bronze -> Silver. Gold's FactInventorySnapshot (see gold_facts.sql) reconciles against it.

CREATE TABLE IF NOT EXISTS workspace.scil_bronze.inventory_opening (
  product_id       STRING,
  location_id      STRING,
  date             DATE,
  opening_qty      INT,
  opening_value    DECIMAL(12,2),
  updated_at       TIMESTAMP,
  _source_system   STRING,
  _file_id         STRING,
  _run_id          STRING,
  _source_version  STRING,
  _ingested_at     TIMESTAMP,
  _record_hash     STRING
) COMMENT 'Bronze: raw independent daily opening-balance snapshot as uploaded, never mutated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.inventory_opening (
  product_id       STRING NOT NULL,
  location_id      STRING NOT NULL,
  date             DATE NOT NULL,
  opening_qty      INT,
  opening_value    DECIMAL(12,2),
  updated_at       TIMESTAMP NOT NULL,
  attribute_hash   STRING NOT NULL,
  _source_run_id   STRING,
  _silver_loaded_at TIMESTAMP
) COMMENT 'Silver: one current canonical row per (product_id, location_id, date). The reconciliation ground truth.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.inventory_opening_quarantine (
  product_id       STRING,
  location_id      STRING,
  date             STRING,
  opening_qty      STRING,
  opening_value    STRING,
  updated_at       STRING,
  reason           STRING NOT NULL,
  _source_run_id   STRING,
  _quarantined_at  TIMESTAMP
) COMMENT 'Rows that failed Silver validation; never silently dropped.';
