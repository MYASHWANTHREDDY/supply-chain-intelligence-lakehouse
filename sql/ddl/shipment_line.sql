-- Shipment line entity: Bronze -> Silver -> Gold fact.

CREATE TABLE IF NOT EXISTS workspace.scil_bronze.shipment_line (
  shipment_id      STRING,
  line_id          STRING,
  po_id            STRING,
  po_line_id       STRING,
  product_id       STRING,
  shipped_qty      INT,
  received_qty     INT,
  ship_date        DATE,
  receive_date     DATE,
  updated_at       TIMESTAMP,
  _source_system   STRING,
  _file_id         STRING,
  _run_id          STRING,
  _source_version  STRING,
  _ingested_at     TIMESTAMP,
  _record_hash     STRING
) COMMENT 'Bronze: raw shipment line rows as uploaded, one append per batch file, never mutated.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.shipment_line (
  shipment_id      STRING NOT NULL,
  line_id          STRING NOT NULL,
  po_id            STRING,
  po_line_id       STRING,
  product_id       STRING,
  shipped_qty      INT,
  received_qty     INT,
  ship_date        DATE,
  receive_date     DATE,
  updated_at       TIMESTAMP NOT NULL,
  attribute_hash   STRING NOT NULL,
  _source_run_id   STRING,
  _silver_loaded_at TIMESTAMP
) COMMENT 'Silver: one current canonical row per (shipment_id, line_id) - latest updated_at wins, e.g. a late-receipt correction.';

CREATE TABLE IF NOT EXISTS workspace.scil_silver.shipment_line_quarantine (
  shipment_id      STRING,
  line_id          STRING,
  po_id            STRING,
  po_line_id       STRING,
  product_id       STRING,
  shipped_qty      STRING,
  received_qty     STRING,
  ship_date        STRING,
  receive_date     STRING,
  updated_at       STRING,
  reason           STRING NOT NULL,
  _source_run_id   STRING,
  _quarantined_at  TIMESTAMP
) COMMENT 'Rows that failed Silver validation (e.g. received_qty > shipped_qty, unresolved product FK); never silently dropped.';

CREATE TABLE IF NOT EXISTS workspace.scil_gold.fact_shipment (
  shipment_id        STRING NOT NULL,
  line_id            STRING NOT NULL,
  po_id              STRING,
  po_line_id         STRING,
  product_id         STRING,
  product_sk         STRING,
  shipped_qty        INT,
  received_qty       INT,
  ship_date          DATE,
  ship_date_sk       INT,
  receive_date       DATE,
  receive_date_sk    INT,
  promised_date      DATE,
  on_time_flag       BOOLEAN,
  fill_rate_line     DOUBLE,
  _source_run_id     STRING
) COMMENT 'Gold fact, grain = shipment line. on_time_flag/fill_rate_line feed the on-time-delivery and fill-rate KPIs.';
