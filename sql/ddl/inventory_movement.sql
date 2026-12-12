-- Inventory movement entity: Bronze -> Silver -> Gold fact.

CREATE TABLE IF NOT EXISTS workspace.scil_bronze.inventory_movement (
  movement_id      STRING,
  product_id       STRING,
  location_id      STRING,
  movement_type    STRING,
  signed_qty       INT,
  event_ts         TIMESTAMP,
  reference_id     STRING,
  transfer_ref     STRING,
  updated_at       TIMESTAMP,
  _source_system   STRING,
  _file_id         STRING,
  _run_id          STRING,
  _source_version  STRING,
  _ingested_at     TIMESTAMP,
  _record_hash     STRING
) COMMENT 'Bronze: raw inventory movement rows as uploaded, one append per batch file, never mutated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.inventory_movement (
  movement_id      STRING NOT NULL,
  product_id       STRING,
  location_id      STRING,
  movement_type    STRING,
  signed_qty       INT,
  event_ts         TIMESTAMP,
  reference_id     STRING,
  transfer_ref     STRING,
  updated_at       TIMESTAMP NOT NULL,
  attribute_hash   STRING NOT NULL,
  _source_run_id   STRING,
  _silver_loaded_at TIMESTAMP
) COMMENT 'Silver: one current canonical row per movement_id. Sign convention: receipts/returns/transfers-in positive, sales/transfers-out negative, adjustments as generated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.inventory_movement_quarantine (
  movement_id      STRING,
  product_id       STRING,
  location_id      STRING,
  movement_type    STRING,
  signed_qty       STRING,
  event_ts         STRING,
  reference_id     STRING,
  transfer_ref     STRING,
  updated_at       STRING,
  reason           STRING NOT NULL,
  _source_run_id   STRING,
  _quarantined_at  TIMESTAMP
) COMMENT 'Rows that failed Silver validation (e.g. zero signed_qty, unresolved product_id/location_id FK); never silently dropped.';

CREATE TABLE IF NOT EXISTS workspace.scil_gold.fact_inventory_movement (
  movement_id        STRING NOT NULL,
  product_id         STRING,
  product_sk         STRING,
  location_id        STRING,
  movement_type      STRING,
  signed_qty         INT,
  unit_cost          DECIMAL(10,2),
  value              DECIMAL(14,2),
  event_ts           TIMESTAMP,
  date_sk            INT,
  reference_id       STRING,
  transfer_ref       STRING,
  _source_run_id     STRING
) COMMENT 'Gold fact, grain = movement_id. value is signed_qty valued at the as-of DimProduct.unit_cost.';
