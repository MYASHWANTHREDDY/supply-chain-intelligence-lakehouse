"""Known-difference batches: deliberately exercise the ingestion edge cases the
spec calls out (schema drift, stale vs newer update, missing FK, invalid qty,
corrected order, late shipment correction). Each batch is paired with an
`expected` block the tests assert against. Duplicate-file replay is handled by
the CLI (it just re-uploads/re-reads an already-written batch unchanged).
"""


def schema_drift_products(products, correction_day):
    """Additive nullable column ('country') on a later products batch. Bronze/Silver
    must accept this under the additive-nullable-field policy."""
    rows = []
    for p in products[:5]:
        rows.append({**p, "country": "US", "updated_at": p["updated_at"]})
    return rows, {"scenario": "schema_drift", "rows": len(rows), "new_nullable_column": "country"}


def supplier_attribute_change(suppliers, sim_start_iso, stale_iso, fresh_iso):
    """One supplier emitted twice in the same batch: a stale version (older updated_at)
    and a fresh version (newer updated_at, changed region/lead_time). Silver MERGE must
    keep only the fresh one regardless of file row order."""
    target = suppliers[0]
    stale = {**target, "updated_at": stale_iso}  # pre-dates the already-loaded row; must not win
    fresh = {
        **target, "region": "EU-WEST" if target["region"] != "EU-WEST" else "US-EAST",
        "lead_time_days": target["lead_time_days"] + 5, "updated_at": fresh_iso,
    }
    return [fresh, stale], {
        "scenario": "supplier_attribute_change", "supplier_id": target["supplier_id"],
        "expected_region": fresh["region"], "expected_lead_time_days": fresh["lead_time_days"],
    }


def corrected_order(po_lines, correction_iso):
    """Re-emit one existing PO line with a changed ordered_qty/status and a newer
    updated_at: tests that a correction to an already-loaded business key replaces it."""
    target = next(p for p in po_lines if p["status"] != "CANCELLED")
    corrected = dict(target)
    corrected["ordered_qty"] = target["ordered_qty"] + 50
    corrected["status"] = "OPEN"
    corrected["_updated_at_override"] = correction_iso
    return [corrected], {
        "scenario": "corrected_order", "po_id": target["po_id"], "line_id": target["line_id"],
        "expected_ordered_qty": corrected["ordered_qty"],
    }


def late_shipment_correction(shipment_lines, correction_iso, extra_days=10):
    """Re-emit one existing shipment line with a pushed-out receive_day and a newer
    updated_at: tests that late/corrected receipt dates replace the original and that
    the affected downstream day's inventory snapshot gets recomputed."""
    target = shipment_lines[0]
    corrected = dict(target)
    corrected["receive_day"] = target["receive_day"] + extra_days
    corrected["_updated_at_override"] = correction_iso
    return [corrected], {
        "scenario": "late_shipment_correction", "shipment_id": target["shipment_id"],
        "line_id": target["line_id"], "original_receive_day": target["receive_day"],
        "corrected_receive_day": corrected["receive_day"],
    }


def missing_fk_sale(sale_day_offset, event_iso):
    row = {
        "sale_id": "SALE-ANOM01", "line_id": "1", "product_id": "PROD-99999",
        "location_id": "ST-001", "sold_qty": 2, "unit_price": "19.99", "unit_cost": "9.99",
        "sale_day": sale_day_offset, "status": "COMPLETED", "updated_at_day": sale_day_offset,
    }
    return [row], {"scenario": "missing_fk", "sale_id": row["sale_id"], "bad_product_id": row["product_id"]}


def invalid_quantity_sale(sale_day_offset):
    row = {
        "sale_id": "SALE-ANOM02", "line_id": "1", "product_id": "PROD-00001",
        "location_id": "ST-001", "sold_qty": -3, "unit_price": "19.99", "unit_cost": "9.99",
        "sale_day": sale_day_offset, "status": "COMPLETED", "updated_at_day": sale_day_offset,
    }
    return [row], {"scenario": "invalid_quantity", "sale_id": row["sale_id"], "bad_sold_qty": row["sold_qty"]}
