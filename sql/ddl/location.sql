-- Location entity: Bronze -> Silver -> Gold. No SCD2: attributes are treated as static
-- in this fixture (see notebooks/gold/dim_location.py), so Gold is a plain upsert.

CREATE TABLE IF NOT EXISTS workspace.scil_bronze.location (
  location_id      STRING,
  type             STRING,
  region           STRING,
  timezone         STRING,
  updated_at       TIMESTAMP,
  _source_system   STRING,
  _file_id         STRING,
  _run_id          STRING,
  _source_version  STRING,
  _ingested_at     TIMESTAMP,
  _record_hash     STRING
) COMMENT 'Bronze: raw location rows as uploaded, one append per batch file, never mutated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.location (
  location_id      STRING NOT NULL,
  type             STRING,
  region           STRING,
  timezone         STRING,
  updated_at       TIMESTAMP NOT NULL,
  attribute_hash   STRING NOT NULL,
  _source_run_id   STRING,
  _silver_loaded_at TIMESTAMP
) COMMENT 'Silver: one current canonical row per location_id (latest updated_at wins).';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.location_quarantine (
  location_id      STRING,
  type             STRING,
  region           STRING,
  timezone         STRING,
  updated_at       STRING,
  reason           STRING NOT NULL,
  _source_run_id   STRING,
  _quarantined_at  TIMESTAMP
) COMMENT 'Rows that failed Silver validation; never silently dropped.';

CREATE TABLE IF NOT EXISTS workspace.scil_gold.dim_location (
  location_id      STRING NOT NULL,
  type             STRING,
  region           STRING,
  timezone         STRING
) COMMENT 'Gold: warehouse/store hierarchy and region, keyed by location_id. Plain upsert (no history).';
