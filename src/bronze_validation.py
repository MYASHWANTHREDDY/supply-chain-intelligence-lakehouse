"""Pure-Python mirror of the header/schema-drift validation logic in
notebooks/bronze/ingest_bronze.py, extracted so it can be unit tested without Spark/Delta.

This is a deliberate mirror, not a shared import: the notebook runs on Databricks serverless
compute and isn't wired to import from this package (no existing notebook in this repo imports
from src/, and adding that cross-dependency without a live Databricks run to verify the import
path resolves on serverless compute was judged riskier than the duplication). Keep the two in
sync by hand if the validation rules change - this module exists purely to let the exact
decode/parse/compare logic be unit tested locally; the notebook's own correctness is verified by
the live Databricks runs recorded in docs/resume-evidence.md.
"""
from __future__ import annotations


def decode_and_split_lines(raw_bytes: bytes) -> list[str]:
    """utf-8-sig strips a leading BOM so the first header column isn't misread as missing."""
    return raw_bytes.decode("utf-8-sig").splitlines()


def parse_header(first_line: str) -> list[str]:
    return first_line.split(",")


def find_duplicate_header_columns(header: list[str]) -> list[str]:
    seen: set[str] = set()
    return sorted({c for c in header if c in seen or seen.add(c)})  # noqa: ignore-add-return


def find_missing_core_columns(header: list[str], core_names: list[str]) -> list[str]:
    return [c for c in core_names if c not in header]


def find_undeclared_extra_columns(header: list[str], core_names: list[str], additive_names: list[str]) -> list[str]:
    declared = set(core_names) | set(additive_names)
    return [c for c in header if c not in declared]


def validate_header(header: list[str], core_names: list[str], additive_names: list[str]) -> dict:
    """Returns the three violation lists ingest_bronze.py checks before quarantining a file."""
    return {
        "duplicate_header_cols": find_duplicate_header_columns(header),
        "missing_core": find_missing_core_columns(header, core_names),
        "undeclared_extra": find_undeclared_extra_columns(header, core_names, additive_names),
    }
