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
parameters a test or manual check should assert against.
