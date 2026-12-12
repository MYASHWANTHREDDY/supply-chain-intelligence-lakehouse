-- DimDate (plain calendar dimension) and FactInventorySnapshot (the reconciliation capstone).

CREATE TABLE IF NOT EXISTS workspace.scil_gold.dim_date (
  date             DATE NOT NULL,
  date_sk          INT NOT NULL,
  year             INT,
  quarter          INT,
  month            INT,
  month_name       STRING,
  day_of_month     INT,
  day_of_week      STRING,
  is_weekend       BOOLEAN
) COMMENT 'Gold: plain calendar dimension, generated directly (no source entity). Keyed by date.';

CREATE TABLE IF NOT EXISTS workspace.scil_gold.fact_inventory_snapshot (
  product_id                      STRING NOT NULL,
  location_id                     STRING NOT NULL,
  date                             DATE NOT NULL,
  date_sk                          INT,
  source_opening_qty               INT,
  source_opening_value             DECIMAL(12,2),
  movement_qty_sum                 BIGINT,
  movement_value_sum               DECIMAL(14,2),
  computed_closing_qty             BIGINT,
  computed_closing_value           DECIMAL(14,2),
  source_closing_qty               INT COMMENT 'next day''s independent source opening; null on the last day in the feed',
  source_closing_value             DECIMAL(12,2),
  reconciliation_variance_qty      BIGINT COMMENT 'computed_closing_qty - source_closing_qty; must be 0 (enforced by reconcile_inventory.py)',
  reconciliation_variance_value    DECIMAL(14,2),
  _source_run_id                   STRING
) COMMENT 'Gold fact, grain = product/location/day. The inventory-reconciliation KPI capstone.';
