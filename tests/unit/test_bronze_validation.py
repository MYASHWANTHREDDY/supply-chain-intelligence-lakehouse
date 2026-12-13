"""Unit tests for src/bronze_validation.py - the pure-Python mirror of
notebooks/bronze/ingest_bronze.py's header/schema-drift checks. No cloud credentials required.

Run: python3 -m unittest tests.unit.test_bronze_validation -v
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from src.bronze_validation import (  # noqa: E402
    decode_and_split_lines,
    find_duplicate_header_columns,
    find_missing_core_columns,
    find_undeclared_extra_columns,
    validate_header,
)

CORE = ["product_id", "sku", "category", "unit_cost", "active", "updated_at"]
ADDITIVE = ["country"]


class TestBomHandling(unittest.TestCase):
    def test_bom_is_stripped_from_first_column(self):
        raw = "﻿product_id,sku\nP-1,SKU-1".encode("utf-8")
        lines = decode_and_split_lines(raw)
        header = lines[0].split(",")
        self.assertEqual(header[0], "product_id")

    def test_no_bom_is_unaffected(self):
        raw = "product_id,sku\nP-1,SKU-1".encode("utf-8")
        lines = decode_and_split_lines(raw)
        self.assertEqual(lines[0].split(",")[0], "product_id")


class TestDuplicateHeaderColumns(unittest.TestCase):
    def test_no_duplicates(self):
        self.assertEqual(find_duplicate_header_columns(CORE), [])

    def test_one_duplicate(self):
        header = CORE + ["sku"]
        self.assertEqual(find_duplicate_header_columns(header), ["sku"])

    def test_multiple_duplicates_sorted(self):
        header = CORE + ["sku", "category"]
        self.assertEqual(find_duplicate_header_columns(header), ["category", "sku"])


class TestMissingCoreColumns(unittest.TestCase):
    def test_nothing_missing(self):
        self.assertEqual(find_missing_core_columns(CORE, CORE), [])

    def test_one_missing(self):
        header = [c for c in CORE if c != "unit_cost"]
        self.assertEqual(find_missing_core_columns(header, CORE), ["unit_cost"])


class TestUndeclaredExtraColumns(unittest.TestCase):
    def test_additive_column_is_not_undeclared(self):
        header = CORE + ["country"]
        self.assertEqual(find_undeclared_extra_columns(header, CORE, ADDITIVE), [])

    def test_unknown_column_is_undeclared(self):
        header = CORE + ["warehouse_notes"]
        self.assertEqual(find_undeclared_extra_columns(header, CORE, ADDITIVE), ["warehouse_notes"])


class TestValidateHeader(unittest.TestCase):
    def test_clean_header_has_no_violations(self):
        result = validate_header(CORE + ["country"], CORE, ADDITIVE)
        self.assertEqual(result, {"duplicate_header_cols": [], "missing_core": [], "undeclared_extra": []})

    def test_all_three_violation_kinds_at_once(self):
        header = CORE + ["sku", "warehouse_notes"]
        header = [c for c in header if c != "active"]  # drop a core column too
        result = validate_header(header, CORE, ADDITIVE)
        self.assertEqual(result["duplicate_header_cols"], ["sku"])
        self.assertEqual(result["missing_core"], ["active"])
        self.assertEqual(result["undeclared_extra"], ["warehouse_notes"])


if __name__ == "__main__":
    unittest.main()
