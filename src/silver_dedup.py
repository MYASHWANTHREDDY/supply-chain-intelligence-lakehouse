"""Pure-Python mirror of the dedup/tie-break/update logic in notebooks/silver/merge_silver.py,
extracted so it can be unit tested without Spark/Delta.

This is a deliberate mirror, not a shared import (same reasoning as src/bronze_validation.py's
docstring). Keep the two in sync by hand if the Silver logic changes - the notebook's own
correctness against real Delta MERGE semantics is verified by the live Databricks runs recorded
in docs/resume-evidence.md.
"""
from __future__ import annotations

import hashlib


def record_hash(row: dict, columns: list[str]) -> str:
    """Mirrors ingest_bronze.py's _record_hash: sha2(concat_ws("||", all columns)). A pure
    function of row content, not of when/in-what-order the row was ingested."""
    text = "||".join(str(row.get(c, "")) for c in columns)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def pick_latest_per_key(rows: list[dict], key_cols: list[str], version_field: str, hash_columns: list[str]) -> dict[tuple, dict]:
    """Mirrors the Window.partitionBy(*key_cols).orderBy(version_field desc, _record_hash desc)
    dedup: one winning row per business key, deterministic regardless of input order."""
    winners: dict[tuple, dict] = {}
    for row in rows:
        key = tuple(row[c] for c in key_cols)
        candidate = dict(row)
        candidate["_record_hash"] = record_hash(row, hash_columns)
        current = winners.get(key)
        if current is None:
            winners[key] = candidate
            continue
        candidate_rank = (candidate[version_field], candidate["_record_hash"])
        current_rank = (current[version_field], current["_record_hash"])
        if candidate_rank > current_rank:
            winners[key] = candidate
    return winners


def should_update(source_version, source_hash: str, target_version, target_hash: str) -> bool:
    """Mirrors the MERGE's whenMatchedUpdateAll condition: fires on a strictly newer version, or
    on an equal version with different content (a genuinely conflicting equal-timestamp
    correction) - not just a strictly-newer version, which would silently reject the latter."""
    if source_version > target_version:
        return True
    if source_version == target_version and source_hash != target_hash:
        return True
    return False
