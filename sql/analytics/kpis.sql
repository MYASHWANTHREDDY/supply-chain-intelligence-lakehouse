-- KPI contract queries (spec section 7). Each query is self-contained and run individually
-- via the SQL warehouse; `try_divide` returns NULL (not an error) on a zero denominator, per
-- the spec's "handle zero denominators as blank/null" rule. Single currency, no conversion.

-- ============================================================================
-- 1. Stockout rate: active product/location/day with closing stock <= 0,
--    divided by eligible active product/location/day.
--    Eligibility (product.active) is evaluated as of the snapshot's own date, not the
--    product's current state - fact_inventory_snapshot has no as-of surrogate key of its own
--    (unlike fact_sales/fact_shipment/fact_purchase_order, which carry product_sk resolved at
--    Gold-compute time), so the as-of condition is applied directly here instead of joining on
--    current_flag = true, which would retroactively apply today's active flag to every
--    historical day.
-- ============================================================================
SELECT
  COUNT(*) AS eligible_product_location_days,
  COUNT_IF(s.computed_closing_qty <= 0) AS stockout_days,
  try_divide(COUNT_IF(s.computed_closing_qty <= 0), COUNT(*)) AS stockout_rate
FROM workspace.scil_gold.fact_inventory_snapshot s
JOIN workspace.scil_gold.dim_product p
  ON s.product_id = p.product_id
  AND s.date >= p.effective_from AND s.date < p.effective_to
WHERE p.active = true;

-- ============================================================================
-- 2. Inventory turnover: period COGS / average inventory value across comparable
--    daily snapshots. Average inventory value uses the independent source opening
--    value (not the computed one), so turnover is measured against ground truth.
--    Grain: the portfolio's TOTAL opening value per calendar day, averaged across days -
--    not the average of individual product/location/day rows, which would measure the
--    typical size of one product-location's stock rather than the whole portfolio's daily
--    inventory value (and wouldn't be comparable to a portfolio-wide COGS numerator).
--    Valuation convention: opening value (start-of-day), not closing - matches the
--    "ground truth" source snapshot already used elsewhere in this query.
--    Period alignment: both sides are bounded to the date range the two source tables have
--    in common, computed from the data itself rather than assumed - guards against the ratio
--    silently misaligning if fact_sales and fact_inventory_snapshot ever cover different spans.
-- ============================================================================
WITH shared_period AS (
  SELECT
    GREATEST((SELECT MIN(CAST(sale_ts AS DATE)) FROM workspace.scil_gold.fact_sales), (SELECT MIN(date) FROM workspace.scil_gold.fact_inventory_snapshot)) AS period_start,
    LEAST((SELECT MAX(CAST(sale_ts AS DATE)) FROM workspace.scil_gold.fact_sales), (SELECT MAX(date) FROM workspace.scil_gold.fact_inventory_snapshot)) AS period_end
),
period_cogs AS (
  SELECT SUM(cogs) AS total_cogs
  FROM workspace.scil_gold.fact_sales, shared_period
  WHERE CAST(sale_ts AS DATE) >= period_start AND CAST(sale_ts AS DATE) <= period_end
),
daily_inventory_value AS (
  SELECT date, SUM(source_opening_value) AS total_opening_value
  FROM workspace.scil_gold.fact_inventory_snapshot, shared_period
  WHERE source_opening_value IS NOT NULL AND date >= period_start AND date <= period_end
  GROUP BY date
),
avg_inventory AS (
  SELECT AVG(total_opening_value) AS avg_inventory_value FROM daily_inventory_value
)
SELECT
  c.total_cogs,
  i.avg_inventory_value,
  try_divide(c.total_cogs, i.avg_inventory_value) AS inventory_turnover
FROM period_cogs c, avg_inventory i;

-- ============================================================================
-- 3. Supplier lead time: receipt date minus order date, for defined received lines
--    (shipped_qty > 0, receive_date not null). A partial receipt contributes one row
--    per shipment leg (its own receive_date), documented rather than averaged away.
--    order_date is not part of the purchase_order_line contract (only promised_date
--    is); it is reconstructed as promised_date - supplier.lead_time_days, which is
--    exact for this generator (promised_day := order_day + supplier lead_time_days).
-- ============================================================================
SELECT
  po.supplier_id,
  AVG(datediff(sh.receive_date, date_sub(po.promised_date, s.lead_time_days))) AS avg_lead_time_days,
  COUNT(*) AS eligible_lines
FROM workspace.scil_gold.fact_purchase_order po
JOIN workspace.scil_gold.dim_supplier s ON po.supplier_sk = s.supplier_sk
JOIN workspace.scil_gold.fact_shipment sh
  ON po.po_id = sh.po_id AND po.line_id = sh.po_line_id
WHERE sh.shipped_qty > 0 AND sh.receive_date IS NOT NULL
GROUP BY po.supplier_id
ORDER BY po.supplier_id;

-- ============================================================================
-- 4. On-time delivery: eligible received lines on/before promised date, divided by
--    eligible received lines. Eligible = has both a receive_date and a promised_date
--    (fact_shipment.on_time_flag is null otherwise and so excluded by COUNT_IF).
-- ============================================================================
SELECT
  COUNT_IF(on_time_flag IS NOT NULL) AS eligible_lines,
  COUNT_IF(on_time_flag = true) AS on_time_lines,
  try_divide(COUNT_IF(on_time_flag = true), COUNT_IF(on_time_flag IS NOT NULL)) AS on_time_delivery_rate
FROM workspace.scil_gold.fact_shipment;

-- ============================================================================
-- 5. Fill rate: received quantity / ordered quantity for eligible lines.
--    Cancellation policy: a CANCELLED PO line was never shipped and is excluded
--    (not counted as a 0% fill), per spec "cancellation policy" requirement.
--    An eligible (non-cancelled) line with zero shipment rows (nothing received yet) must
--    still count toward the denominator at 0 received - a plain JOIN against `shipped` would
--    silently drop that line from both numerator and denominator instead, overstating fill
--    rate by excluding exactly the lines that are furthest from being filled.
-- ============================================================================
WITH shipped AS (
  SELECT po_id, po_line_id, SUM(received_qty) AS received_qty_total
  FROM workspace.scil_gold.fact_shipment
  GROUP BY po_id, po_line_id
)
SELECT
  SUM(po.ordered_qty) AS total_ordered_qty,
  SUM(COALESCE(shipped.received_qty_total, 0)) AS total_received_qty,
  try_divide(SUM(COALESCE(shipped.received_qty_total, 0)), SUM(po.ordered_qty)) AS fill_rate
FROM workspace.scil_gold.fact_purchase_order po
LEFT JOIN shipped ON po.po_id = shipped.po_id AND po.line_id = shipped.po_line_id
WHERE po.status != 'CANCELLED';

-- ============================================================================
-- 6. Reconciliation variance: computed closing quantity minus source closing
--    quantity. Enforced as a hard release gate in notebooks/quality/reconcile_inventory.py
--    (nonzero or null = fail the run); this query reports the same metric for a dashboard.
--    `!= 0` alone would silently exclude a null variance (SQL three-valued logic), so a
--    null is counted as a violation here too, matching the enforced gate.
-- ============================================================================
SELECT
  COUNT(*) AS total_product_location_days,
  COUNT_IF(source_closing_qty IS NOT NULL) AS checkable_rows,
  COUNT_IF(source_closing_qty IS NOT NULL AND (reconciliation_variance_qty IS NULL OR reconciliation_variance_qty != 0)) AS variance_violations,
  SUM(CASE WHEN source_closing_qty IS NOT NULL THEN reconciliation_variance_qty ELSE 0 END) AS total_variance_qty
FROM workspace.scil_gold.fact_inventory_snapshot;
