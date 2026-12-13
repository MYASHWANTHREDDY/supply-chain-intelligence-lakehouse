# Data contracts

Source of truth: `config/entities.json` (grain, version/watermark field, extraction mode,
columns). This file documents the semantics behind those columns.

## Entities

| Entity | Grain | Notes |
|---|---|---|
| product | product_id | `active` retires a product without deleting it |
| supplier | supplier_id | SCD2-tracked in Gold: name, region, lead_time_days |
| location | location_id | WAREHOUSE or STORE |
| purchase_order_line | po_id + line_id | status: OPEN, PARTIALLY_RECEIVED, RECEIVED, CANCELLED |
| shipment_line | shipment_id + line_id | received_qty <= shipped_qty always |
| sales_line | sale_id + line_id | status: COMPLETED, CANCELLED, RETURNED |
| inventory_movement | movement_id | signed; see sign convention below |
| inventory_opening | product_id + location_id + date | independent ground-truth daily balance, used for reconciliation |

## Version / update semantics

Every mutable entity carries `updated_at` as its version field and the business key as tie
breaker. Silver keeps exactly one row per business key: the one with the highest
`updated_at` seen across every Bronze batch loaded so far (ties broken by ingestion order).
A row with an older `updated_at` than what Silver already holds is never applied — it is not
an error, just a no-op (the MERGE condition `source.updated_at > target.updated_at` simply
does not match).

## Inventory movement sign convention

| movement_type | sign |
|---|---|
| RECEIPT | + |
| RETURN | + |
| TRANSFER_IN | + |
| TRANSFER_OUT | - |
| SALE | - |
| ADJUSTMENT | +/- (either, by construction) |

Invariant: `opening_qty[day] + sum(movements on day) == opening_qty[day + 1]` for every
(product, location). Enforced in the generator by construction (demand-driven transfer
sizing) and asserted in `tests/unit/test_generator.py::test_opening_plus_movements_equals_next_opening`.
A balance that would otherwise go negative is clipped to zero as a safety net
(`negative_balance_clips` in each batch's `expected.json`); on the seed-42 small fixture this
is 0 — the invariant holds without needing the clip.

A CANCELLED sales_line never produces a movement (it was never fulfilled). A RETURNED
sales_line produces both the original SALE (negative, at the original sale date) and a
RETURN (positive, at a later date) — a refund/cancellation never implies a stock return by
itself; only an actual RETURN movement does.

## Status lifecycles

- `purchase_order_line.status`: OPEN -> {CANCELLED, PARTIALLY_RECEIVED, RECEIVED}. Terminal
  once CANCELLED/RECEIVED in the base fixture; `batch_02_corrections` demonstrates a
  corrected re-open (newer `updated_at`, different `ordered_qty`/status) replacing an
  already-loaded line.
- `sales_line.status`: COMPLETED / CANCELLED / RETURNED, assigned once at generation time
  (no further transitions in the base fixture).

## Known-difference batches (generator output, `data/generated/`)

| Batch | Exercises |
|---|---|
| `batch_01_initial` | full initial load, all 8 entities |
| `batch_02_corrections` | additive schema drift (product `country` column), stale-vs-newer supplier update, corrected PO line, late shipment correction |
| `batch_03_invalid` | missing FK (`sales_line.product_id` not in `product`), invalid quantity (negative `sold_qty`) — must quarantine, never silently drop |
| `batch_04_duplicate` | byte-identical re-upload of `batch_01_initial/supplier.csv` under a different batch path — must dedupe by checksum, not by batch path |

Each batch directory has an `expected.json` with the row counts / aggregates / scenario
parameters a test or manual check should assert against. A batch does not need every
entity's file - Bronze treats a missing file as `NO_FILE` (nothing to do), not a failure.

## Gold tables

| Table | Grain | Notes |
|---|---|---|
| DimSupplier | supplier_id + version | SCD2: name, region, lead_time_days |
| DimProduct | product_id + version | SCD2: sku, category, unit_cost, active (`country` accepted at Bronze/Silver, not modeled here - see decisions.md) |
| DimLocation | location_id | plain upsert, no history (attributes never change in this fixture) |
| DimDate | date | generated calendar, not sourced from an entity |
| FactSales | sale_id + line_id | as-of joined to DimProduct on `sale_ts`; `net_amount` = gross for COMPLETED, 0 for CANCELLED, -gross for RETURNED |
| FactPurchaseOrder | po_id + line_id | as-of joined to DimSupplier/DimProduct on the line's own `updated_at` |
| FactShipment | shipment_id + line_id | carries the PO line's `promised_date`; `on_time_flag` = receive_date <= promised_date; `fill_rate_line` = received_qty/shipped_qty |
| FactInventoryMovement | movement_id | as-of joined to DimProduct for `unit_cost`; `value` = signed_qty * unit_cost |
| FactInventorySnapshot | product_id + location_id + date | the reconciliation capstone - see below |

## Silver quarantine tables

One `<entity>_quarantine` table per entity, append-only: every Silver run that finds invalid
rows appends another record of the rejection, it does not deduplicate across runs. This
mirrors `file_manifest`/`entity_run`'s per-run audit design - quarantine is an audit log of
*attempts*, not a deduplicated current state. Verified with real invalid rows (missing FK,
negative quantity) in `sales_line_quarantine`; see `docs/resume-evidence.md`.

## KPI contract (spec section 7, implemented in `sql/analytics/kpis.sql`)

| Metric | Source | Notes |
|---|---|---|
| Stockout rate | FactInventorySnapshot x DimProduct(active) | `computed_closing_qty <= 0` |
| Inventory turnover | FactSales(cogs) / FactInventorySnapshot(source_opening_value) | avg inventory valued at the independent ground truth |
| Supplier lead time | FactPurchaseOrder x FactShipment x DimSupplier | `order_date` is not part of the purchase_order_line contract (only `promised_date` is) - reconstructed as `promised_date - supplier.lead_time_days`, which is exact for this generator |
| On-time delivery | FactShipment.on_time_flag | eligible = has both receive_date and promised_date |
| Fill rate | FactPurchaseOrder x FactShipment | CANCELLED PO lines excluded (never shipped, not a 0% fill) |
| Reconciliation variance | FactInventorySnapshot | enforced as a hard release gate in `notebooks/quality/reconcile_inventory.py`, not just reported |

All ratios use `try_divide` so a zero denominator returns `NULL`, per the spec's "handle
zero denominators as blank/null" rule.
