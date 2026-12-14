"""Hand-computed fixtures proving the fill-rate and stockout-rate query fixes in
sql/analytics/kpis.sql are correct, independent of a live Databricks run.

These are pure-Python mirrors of the SQL logic (LEFT JOIN + COALESCE for fill rate; an as-of
date-range join instead of current_flag=true for stockout rate), not executions of the SQL
itself - no local Spark/SQL engine is available (see docs/audit-backlog.md). They exist to
prove the *algorithm* is right on a small, independently-calculated-by-hand case; the live
Databricks runs in docs/resume-evidence.md confirm the actual deployed SQL behaves the same way
against real Gold tables.

Run: python3 -m unittest tests.unit.test_kpi_fixtures -v
"""
import unittest


def fill_rate(po_lines, shipments):
    """Mirrors kpis.sql query 5's fixed LEFT JOIN + COALESCE(0) logic."""
    shipped_totals = {}
    for s in shipments:
        key = (s["po_id"], s["po_line_id"])
        shipped_totals[key] = shipped_totals.get(key, 0) + s["received_qty"]
    total_ordered = total_received = 0
    for po in po_lines:
        if po["status"] == "CANCELLED":
            continue
        total_ordered += po["ordered_qty"]
        total_received += shipped_totals.get((po["po_id"], po["line_id"]), 0)
    return None if total_ordered == 0 else total_received / total_ordered


def fill_rate_old_buggy_inner_join(po_lines, shipments):
    """Mirrors the PRE-FIX behavior (INNER JOIN) - a non-cancelled PO line with zero shipment
    rows vanishes from both numerator and denominator instead of counting as 0 received."""
    shipped_totals = {}
    for s in shipments:
        key = (s["po_id"], s["po_line_id"])
        shipped_totals[key] = shipped_totals.get(key, 0) + s["received_qty"]
    total_ordered = total_received = 0
    for po in po_lines:
        if po["status"] == "CANCELLED":
            continue
        key = (po["po_id"], po["line_id"])
        if key not in shipped_totals:
            continue  # the bug: silently dropped instead of counted as 0
        total_ordered += po["ordered_qty"]
        total_received += shipped_totals[key]
    return None if total_ordered == 0 else total_received / total_ordered


def stockout_rate_as_of(snapshots, product_versions):
    """Mirrors kpis.sql query 1's fixed as-of date-range join."""
    eligible_days = stockout_days = 0
    for snap in snapshots:
        version = next(
            (v for v in product_versions
             if v["product_id"] == snap["product_id"]
             and v["effective_from"] <= snap["date"] < v["effective_to"]),
            None,
        )
        if version is None or not version["active"]:
            continue
        eligible_days += 1
        if snap["computed_closing_qty"] <= 0:
            stockout_days += 1
    return None if eligible_days == 0 else stockout_days / eligible_days


def stockout_rate_old_buggy_current_flag(snapshots, product_versions):
    """Mirrors the PRE-FIX behavior (current_flag=true) - every historical day is judged by
    the product's CURRENT active state, not the state at the time of that snapshot."""
    current = {v["product_id"]: v for v in product_versions if v["current_flag"]}
    eligible_days = stockout_days = 0
    for snap in snapshots:
        version = current.get(snap["product_id"])
        if version is None or not version["active"]:
            continue
        eligible_days += 1
        if snap["computed_closing_qty"] <= 0:
            stockout_days += 1
    return None if eligible_days == 0 else stockout_days / eligible_days


class TestFillRateFix(unittest.TestCase):
    def setUp(self):
        self.po_lines = [
            {"po_id": "PO-1", "line_id": "L1", "ordered_qty": 100, "status": "OPEN"},
            {"po_id": "PO-2", "line_id": "L1", "ordered_qty": 50, "status": "OPEN"},  # zero receipts
            {"po_id": "PO-3", "line_id": "L1", "ordered_qty": 200, "status": "CANCELLED"},
        ]
        self.shipments = [
            {"po_id": "PO-1", "po_line_id": "L1", "received_qty": 60},
        ]

    def test_fixed_fill_rate_counts_zero_receipt_line(self):
        # (60 received + 0) / (100 ordered + 50 ordered) = 60/150
        self.assertAlmostEqual(fill_rate(self.po_lines, self.shipments), 60 / 150)

    def test_old_buggy_logic_overstates_fill_rate(self):
        # PO-2 vanishes entirely from both sides: 60/100, not 60/150 - demonstrates the bug.
        self.assertAlmostEqual(
            fill_rate_old_buggy_inner_join(self.po_lines, self.shipments), 60 / 100
        )
        self.assertNotAlmostEqual(
            fill_rate_old_buggy_inner_join(self.po_lines, self.shipments),
            fill_rate(self.po_lines, self.shipments),
        )

    def test_cancelled_line_always_excluded(self):
        # PO-3 (cancelled, ordered_qty=200) must never appear in either version's denominator.
        self.assertLess(fill_rate(self.po_lines, self.shipments), 1.0)
        self.assertEqual(
            fill_rate([p for p in self.po_lines if p["status"] != "CANCELLED"], self.shipments),
            fill_rate(self.po_lines, self.shipments),
        )


class TestStockoutRateFix(unittest.TestCase):
    def setUp(self):
        # Product P-1 was active for days 1-9, then discontinued (active=False) from day 10 on -
        # that's its CURRENT state, which the old buggy query would apply to every historical day.
        self.product_versions = [
            {"product_id": "P-1", "effective_from": 0, "effective_to": 10, "active": True, "current_flag": False},
            {"product_id": "P-1", "effective_from": 10, "effective_to": 999, "active": False, "current_flag": True},
        ]
        # 9 eligible days (1-9) with stockouts on day 3 and day 7; days 10-15 while inactive.
        self.snapshots = [
            {"product_id": "P-1", "date": d, "computed_closing_qty": -5 if d in (3, 7) else 20}
            for d in range(1, 16)
        ]

    def test_fixed_as_of_logic_uses_historical_active_state(self):
        # 9 eligible days (1-9), 2 stockouts (day 3, day 7): 2/9
        self.assertAlmostEqual(stockout_rate_as_of(self.snapshots, self.product_versions), 2 / 9)

    def test_old_buggy_current_flag_logic_loses_the_whole_product(self):
        # Current state is active=False, so the old logic finds 0 eligible days for ALL 15
        # days of this product's history - not just a wrong rate, a vanished one.
        self.assertIsNone(
            stockout_rate_old_buggy_current_flag(self.snapshots, self.product_versions)
        )


if __name__ == "__main__":
    unittest.main()
