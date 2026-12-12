-- Purchase order line entity: Bronze -> Silver -> Gold fact.

CREATE TABLE IF NOT EXISTS workspace.scil_bronze.purchase_order_line (
  po_id            STRING,
  line_id          STRING,
  supplier_id      STRING,
  product_id       STRING,
  destination_id   STRING,
  ordered_qty      INT,
  promised_date    DATE,
  status           STRING,
  updated_at       TIMESTAMP,
  _source_system   STRING,
  _file_id         STRING,
  _run_id          STRING,
  _source_version  STRING,
  _ingested_at     TIMESTAMP,
  _record_hash     STRING
) COMMENT 'Bronze: raw PO line rows as uploaded, one append per batch file, never mutated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.purchase_order_line (
  po_id            STRING NOT NULL,
  line_id          STRING NOT NULL,
  supplier_id      STRING,
  product_id       STRING,
  destination_id   STRING,
  ordered_qty      INT,
  promised_date    DATE,
  status           STRING,
  updated_at       TIMESTAMP NOT NULL,
  attribute_hash   STRING NOT NULL,
  _source_run_id   STRING,
  _silver_loaded_at TIMESTAMP
) COMMENT 'Silver: one current canonical row per (po_id, line_id) - latest updated_at wins, e.g. a corrected order.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.purchase_order_line_quarantine (
  po_id            STRING,
  line_id          STRING,
  supplier_id      STRING,
  product_id       STRING,
  destination_id   STRING,
  ordered_qty      STRING,
  promised_date    STRING,
  status           STRING,
  updated_at       STRING,
  reason           STRING NOT NULL,
  _source_run_id   STRING,
  _quarantined_at  TIMESTAMP
) COMMENT 'Rows that failed Silver validation (including unresolved supplier_id/product_id FK); never silently dropped.';

CREATE TABLE IF NOT EXISTS workspace.scil_gold.fact_purchase_order (
  po_id              STRING NOT NULL,
  line_id            STRING NOT NULL,
  supplier_id        STRING,
  supplier_sk        STRING,
  product_id         STRING,
  product_sk         STRING,
  destination_id     STRING,
  ordered_qty        INT,
  promised_date      DATE,
  promised_date_sk   INT,
  status             STRING,
  updated_at         TIMESTAMP,
  _source_run_id     STRING
) COMMENT 'Gold fact, grain = PO line. supplier_sk/product_sk are as-of (event-time) dimension joins, not current-dimension joins.';
