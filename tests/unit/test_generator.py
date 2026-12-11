"""Unit tests for the local synthetic data generator. No cloud credentials required.

Run: python3 -m pytest tests/unit/test_generator.py -v
"""
import csv
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from src.generator.main import generate  # noqa: E402

OUT_DIR = os.path.join(os.path.dirname(__file__), "_tmp_generated")


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


class TestDeterminism(unittest.TestCase):
    def test_same_seed_same_checksums(self):
        m1 = generate(42, "small", OUT_DIR + "_a")
        m2 = generate(42, "small", OUT_DIR + "_b")
        self.assertEqual(m1["batches"], m2["batches"])

    def test_different_seed_different_checksums(self):
        m1 = generate(42, "small", OUT_DIR + "_a")
        m2 = generate(7, "small", OUT_DIR + "_c")
        self.assertNotEqual(
            m1["batches"]["batch_01_initial"]["sales_line.csv"],
            m2["batches"]["batch_01_initial"]["sales_line.csv"],
        )


class TestInvariants(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.manifest = generate(42, "small", OUT_DIR)
        b1 = os.path.join(OUT_DIR, "batch_01_initial")
        cls.products = read_csv(os.path.join(b1, "product.csv"))
        cls.suppliers = read_csv(os.path.join(b1, "supplier.csv"))
        cls.locations = read_csv(os.path.join(b1, "location.csv"))
        cls.po_lines = read_csv(os.path.join(b1, "purchase_order_line.csv"))
        cls.shipments = read_csv(os.path.join(b1, "shipment_line.csv"))
        cls.sales = read_csv(os.path.join(b1, "sales_line.csv"))
        cls.movements = read_csv(os.path.join(b1, "inventory_movement.csv"))
        cls.opening = read_csv(os.path.join(b1, "inventory_opening.csv"))
        with open(os.path.join(b1, "expected.json")) as f:
            cls.expected = json.load(f)

    def test_row_counts_match_expected(self):
        self.assertEqual(len(self.products), self.expected["row_counts"]["product"])
        self.assertEqual(len(self.sales), self.expected["row_counts"]["sales_line"])
        self.assertEqual(len(self.movements), self.expected["row_counts"]["inventory_movement"])

    def test_no_negative_balance_clips(self):
        self.assertEqual(self.expected["negative_balance_clips"], 0)

    def test_purchase_order_fk_integrity(self):
        product_ids = {p["product_id"] for p in self.products}
        supplier_ids = {s["supplier_id"] for s in self.suppliers}
        location_ids = {l["location_id"] for l in self.locations}
        for po in self.po_lines:
            self.assertIn(po["product_id"], product_ids)
            self.assertIn(po["supplier_id"], supplier_ids)
            self.assertIn(po["destination_id"], location_ids)

    def test_sales_fk_integrity(self):
        product_ids = {p["product_id"] for p in self.products}
        location_ids = {l["location_id"] for l in self.locations}
        for s in self.sales:
            self.assertIn(s["product_id"], product_ids)
            self.assertIn(s["location_id"], location_ids)

    def test_shipment_received_not_exceed_shipped(self):
        for sl in self.shipments:
            self.assertLessEqual(int(sl["received_qty"]), int(sl["shipped_qty"]))

    def test_movement_sign_conventions(self):
        for m in self.movements:
            qty = int(m["signed_qty"])
            mtype = m["movement_type"]
            if mtype in ("RECEIPT", "RETURN", "TRANSFER_IN"):
                self.assertGreater(qty, 0, f"{mtype} must be positive: {m}")
            elif mtype in ("SALE", "TRANSFER_OUT"):
                self.assertLess(qty, 0, f"{mtype} must be negative: {m}")
            elif mtype == "ADJUSTMENT":
                self.assertNotEqual(qty, 0)
            else:
                self.fail(f"unexpected movement_type {mtype}")

    def test_transfer_pairs_reconcile(self):
        by_ref = {}
        for m in self.movements:
            if m["movement_type"] in ("TRANSFER_IN", "TRANSFER_OUT"):
                by_ref.setdefault(m["transfer_ref"], []).append(m)
        self.assertGreater(len(by_ref), 0)
        for ref, legs in by_ref.items():
            self.assertEqual(len(legs), 2, f"transfer {ref} must have exactly 2 legs")
            total = sum(int(leg["signed_qty"]) for leg in legs)
            self.assertEqual(total, 0, f"transfer {ref} must net to zero: {legs}")

    def test_cancelled_sales_have_no_movement(self):
        cancelled_refs = {f"{s['sale_id']}-{s['line_id']}" for s in self.sales if s["status"] == "CANCELLED"}
        movement_refs = {m["reference_id"] for m in self.movements}
        self.assertEqual(cancelled_refs & movement_refs, set())

    def test_opening_plus_movements_equals_next_opening(self):
        """opening[day] + sum(movements on day) == opening[day+1] for every (product, location)."""
        movement_sum_by_pair_day = {}
        for m in self.movements:
            key = (m["product_id"], m["location_id"], m["event_ts"][:10])
            movement_sum_by_pair_day[key] = movement_sum_by_pair_day.get(key, 0) + int(m["signed_qty"])

        by_pair = {}
        for row in self.opening:
            by_pair.setdefault((row["product_id"], row["location_id"]), []).append(row)

        checked = 0
        for pair, rows in by_pair.items():
            rows.sort(key=lambda r: r["date"])
            for i in range(len(rows) - 1):
                day_qty = int(rows[i]["opening_qty"])
                day_moves = movement_sum_by_pair_day.get((pair[0], pair[1], rows[i]["date"]), 0)
                next_qty = int(rows[i + 1]["opening_qty"])
                self.assertEqual(day_qty + day_moves, next_qty,
                                  f"{pair} {rows[i]['date']}: {day_qty} + {day_moves} != {next_qty}")
                checked += 1
        self.assertGreater(checked, 0)

    def test_no_opening_balance_ever_negative(self):
        for row in self.opening:
            self.assertGreaterEqual(int(row["opening_qty"]), 0)


if __name__ == "__main__":
    unittest.main()
