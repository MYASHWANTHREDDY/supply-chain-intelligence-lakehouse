"""Unit tests for src/silver_dedup.py - the pure-Python mirror of
notebooks/silver/merge_silver.py's dedup tie-break and MERGE update-condition logic. No cloud
credentials required.

Run: python3 -m unittest tests.unit.test_silver_dedup -v
"""
import os
import random
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from src.silver_dedup import pick_latest_per_key, record_hash, should_update  # noqa: E402

KEY_COLS = ["supplier_id"]
VERSION_FIELD = "updated_at"
HASH_COLUMNS = ["supplier_id", "name", "region", "lead_time_days", "updated_at"]


class TestNewerTimestampWins(unittest.TestCase):
    def test_strictly_newer_updated_at_wins_regardless_of_order(self):
        older = {"supplier_id": "SUP-1", "name": "Old Name", "region": "US-EAST", "lead_time_days": 5, "updated_at": "2026-01-01"}
        newer = {"supplier_id": "SUP-1", "name": "New Name", "region": "US-WEST", "lead_time_days": 7, "updated_at": "2026-01-02"}
        for rows in ([older, newer], [newer, older]):
            winners = pick_latest_per_key(rows, KEY_COLS, VERSION_FIELD, HASH_COLUMNS)
            self.assertEqual(winners[("SUP-1",)]["name"], "New Name")


class TestEqualTimestampConflict(unittest.TestCase):
    """The actual determinism claim being fixed: two equal-updated_at, different-content rows
    for the same key must resolve to the same winner no matter what order they're processed in -
    not dependent on wall-clock ingestion order (which _ingested_at previously was)."""

    def test_hash_based_winner_is_stable_under_shuffled_order(self):
        row_a = {"supplier_id": "SUP-2", "name": "Name A", "region": "EU-WEST", "lead_time_days": 3, "updated_at": "2026-01-01"}
        row_b = {"supplier_id": "SUP-2", "name": "Name B", "region": "EU-EAST", "lead_time_days": 9, "updated_at": "2026-01-01"}
        self.assertEqual(row_a["updated_at"], row_b["updated_at"])  # genuine tie on the version field

        winners_forward = pick_latest_per_key([row_a, row_b], KEY_COLS, VERSION_FIELD, HASH_COLUMNS)
        winners_reversed = pick_latest_per_key([row_b, row_a], KEY_COLS, VERSION_FIELD, HASH_COLUMNS)
        self.assertEqual(winners_forward[("SUP-2",)]["name"], winners_reversed[("SUP-2",)]["name"])

        rows = [row_a, row_b]
        random.Random(42).shuffle(rows)
        winners_shuffled = pick_latest_per_key(rows, KEY_COLS, VERSION_FIELD, HASH_COLUMNS)
        self.assertEqual(winners_shuffled[("SUP-2",)]["name"], winners_forward[("SUP-2",)]["name"])

    def test_identical_content_tie_is_immaterial(self):
        row = {"supplier_id": "SUP-3", "name": "Same", "region": "US-EAST", "lead_time_days": 5, "updated_at": "2026-01-01"}
        duplicate = dict(row)
        winners = pick_latest_per_key([row, duplicate], KEY_COLS, VERSION_FIELD, HASH_COLUMNS)
        self.assertEqual(winners[("SUP-3",)]["name"], "Same")

    def test_record_hash_is_a_pure_function_of_content(self):
        row = {"supplier_id": "SUP-4", "name": "X", "region": "US-EAST", "lead_time_days": 5, "updated_at": "2026-01-01"}
        self.assertEqual(record_hash(row, HASH_COLUMNS), record_hash(dict(row), HASH_COLUMNS))
        different = dict(row, name="Y")
        self.assertNotEqual(record_hash(row, HASH_COLUMNS), record_hash(different, HASH_COLUMNS))


class TestShouldUpdate(unittest.TestCase):
    """Mirrors the MERGE's update_condition truth table."""

    def test_strictly_newer_source_updates(self):
        self.assertTrue(should_update("2026-01-02", "hashA", "2026-01-01", "hashB"))

    def test_strictly_older_source_never_updates(self):
        self.assertFalse(should_update("2026-01-01", "hashA", "2026-01-02", "hashB"))

    def test_equal_version_same_content_does_not_update(self):
        self.assertFalse(should_update("2026-01-01", "hashA", "2026-01-01", "hashA"))

    def test_equal_version_different_content_updates(self):
        # The bug this round fixes: a strict ">" MERGE condition would reject this, even though
        # the dedup window already picked this row as the canonical winner for its key.
        self.assertTrue(should_update("2026-01-01", "hashA", "2026-01-01", "hashB"))


if __name__ == "__main__":
    unittest.main()
