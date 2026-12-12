-- Sales line entity: Bronze -> Silver -> Gold fact.

CREATE TABLE IF NOT EXISTS workspace.scil_bronze.sales_line (
  sale_id          STRING,
  line_id          STRING,
  product_id       STRING,
  location_id      STRING,
  sold_qty         INT,
  unit_price       DECIMAL(10,2),
  unit_cost        DECIMAL(10,2),
  sale_ts          TIMESTAMP,
  status           STRING,
  updated_at       TIMESTAMP,
  _source_system   STRING,
  _file_id         STRING,
  _run_id          STRING,
  _source_version  STRING,
  _ingested_at     TIMESTAMP,
  _record_hash     STRING
) COMMENT 'Bronze: raw sales line rows as uploaded, one append per batch file, never mutated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.sales_line (
  sale_id          STRING NOT NULL,
  line_id          STRING NOT NULL,
  product_id       STRING,
  location_id      STRING,
  sold_qty         INT,
  unit_price       DECIMAL(10,2),
  unit_cost        DECIMAL(10,2),
  sale_ts          TIMESTAMP,
  status           STRING,
  updated_at       TIMESTAMP NOT NULL,
  attribute_hash   STRING NOT NULL,
  _source_run_id   STRING,
  _silver_loaded_at TIMESTAMP
) COMMENT 'Silver: one current canonical row per (sale_id, line_id).';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.sales_line_quarantine (
  sale_id          STRING,
  line_id          STRING,
  product_id       STRING,
  location_id      STRING,
  sold_qty         STRING,
  unit_price       STRING,
  unit_cost        STRING,
  sale_ts          STRING,
  status           STRING,
  updated_at       STRING,
  reason           STRING NOT NULL,
  _source_run_id   STRING,
  _quarantined_at  TIMESTAMP
) COMMENT 'Rows that failed Silver validation: invalid sold_qty<=0, or unresolved product_id/location_id FK (e.g. missing-FK and invalid-quantity scenarios).';

CREATE TABLE IF NOT EXISTS workspace.scil_gold.fact_sales (
  sale_id            STRING NOT NULL,
  line_id            STRING NOT NULL,
  product_id         STRING,
  product_sk         STRING,
  location_id        STRING,
  date_sk            INT,
  sold_qty           INT,
  unit_price         DECIMAL(10,2),
  unit_cost          DECIMAL(10,2),
  gross_amount       DECIMAL(14,2),
  cogs               DECIMAL(14,2),
  net_amount         DECIMAL(14,2),
  sale_ts            TIMESTAMP,
  status             STRING,
  _source_run_id     STRING
) COMMENT 'Gold fact, grain = sales line. product_sk is an as-of (event-time) DimProduct join. net_amount: full gross for COMPLETED, 0 for CANCELLED, -gross for RETURNED.';
