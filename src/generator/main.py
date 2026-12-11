"""Deterministic synthetic data generator for the Supply Chain Intelligence
Lakehouse. Same --seed always produces byte-identical CSV batches (checksums
and expected aggregates are written alongside each batch for test assertions).

Usage:
    python3 -m src.generator.main --seed 42 --scale small --out data/generated
"""
import argparse
import os
import random
import shutil
from datetime import timedelta

from . import inventory, reference, scenarios, transactions
from .reference import SIM_START, iso
from .writer import sha256_of_file, write_csv, write_json

SCALE_PROFILES = {
    "small": dict(
        n_warehouses=3, n_stores=5, n_suppliers=10, n_products=60, n_days=45,
        n_po_lines=220, n_sales_lines=3000, n_transfers=40, n_adjustments=30,
    ),
}

COLUMNS = {
    "product": ["product_id", "sku", "category", "unit_cost", "active", "updated_at"],
    "supplier": ["supplier_id", "name", "region", "lead_time_days", "updated_at"],
    "location": ["location_id", "type", "region", "timezone", "updated_at"],
    "purchase_order_line": ["po_id", "line_id", "supplier_id", "product_id", "destination_id",
                             "ordered_qty", "promised_date", "status", "updated_at"],
    "shipment_line": ["shipment_id", "line_id", "po_id", "po_line_id", "product_id",
                       "shipped_qty", "received_qty", "ship_date", "receive_date", "updated_at"],
    "sales_line": ["sale_id", "line_id", "product_id", "location_id", "sold_qty",
                   "unit_price", "unit_cost", "sale_ts", "status", "updated_at"],
    "inventory_movement": ["movement_id", "product_id", "location_id", "movement_type",
                            "signed_qty", "event_ts", "reference_id", "transfer_ref", "updated_at"],
    "inventory_opening": ["product_id", "location_id", "date", "opening_qty", "opening_value", "updated_at"],
}


def date_str(day):
    return (SIM_START + timedelta(days=day)).strftime("%Y-%m-%d")


def ts_str(day, hour=12):
    return iso(SIM_START + timedelta(days=day, hours=hour))


def finalize_po_lines(po_lines):
    out = []
    for po in po_lines:
        updated_day = po.get("_updated_at_override_day", po["updated_at_day"])
        out.append({
            "po_id": po["po_id"], "line_id": po["line_id"], "supplier_id": po["supplier_id"],
            "product_id": po["product_id"], "destination_id": po["destination_id"],
            "ordered_qty": po["ordered_qty"], "promised_date": date_str(po["promised_day"]),
            "status": po["status"], "updated_at": ts_str(updated_day),
        })
    return out


def finalize_shipment_lines(shipment_lines):
    out = []
    for sl in shipment_lines:
        out.append({
            "shipment_id": sl["shipment_id"], "line_id": sl["line_id"], "po_id": sl["po_id"],
            "po_line_id": sl["po_line_id"], "product_id": sl["product_id"],
            "shipped_qty": sl["shipped_qty"], "received_qty": sl["received_qty"],
            "ship_date": date_str(sl["ship_day"]), "receive_date": date_str(sl["receive_day"]),
            "updated_at": ts_str(sl["updated_at_day"]),
        })
    return out


def finalize_sales(sales):
    out = []
    for s in sales:
        out.append({
            "sale_id": s["sale_id"], "line_id": s["line_id"], "product_id": s["product_id"],
            "location_id": s["location_id"], "sold_qty": s["sold_qty"],
            "unit_price": s["unit_price"], "unit_cost": s["unit_cost"],
            "sale_ts": ts_str(s["sale_day"]), "status": s["status"],
            "updated_at": ts_str(s["updated_at_day"]),
        })
    return out


def finalize_movements(movements):
    out = []
    for m in movements:
        out.append({
            "movement_id": m["movement_id"], "product_id": m["product_id"],
            "location_id": m["location_id"], "movement_type": m["movement_type"],
            "signed_qty": m["signed_qty"], "event_ts": ts_str(m["event_day"]),
            "reference_id": m["reference_id"], "transfer_ref": m["transfer_ref"],
            "updated_at": ts_str(m["event_day"]),
        })
    return out


def finalize_opening(rows):
    out = []
    for r in rows:
        out.append({
            "product_id": r["product_id"], "location_id": r["location_id"],
            "date": date_str(r["day"]), "opening_qty": r["opening_qty"],
            "opening_value": r["opening_value"], "updated_at": ts_str(r["day"]),
        })
    return out


def generate(seed, scale, out_dir):
    profile = SCALE_PROFILES[scale]
    rng = random.Random(seed)

    locations = reference.gen_locations(profile["n_warehouses"], profile["n_stores"])
    warehouses = [l for l in locations if l["type"] == "WAREHOUSE"]
    stores = [l for l in locations if l["type"] == "STORE"]
    suppliers = reference.gen_suppliers(rng, profile["n_suppliers"])
    products = reference.gen_products(rng, profile["n_products"])
    supplier_catalog = reference.gen_supplier_catalog(rng, suppliers, products)

    po_lines = transactions.gen_purchase_orders(
        rng, suppliers, supplier_catalog, warehouses, profile["n_po_lines"], profile["n_days"])
    shipment_lines = transactions.gen_shipments(rng, po_lines)
    sales = transactions.gen_sales(rng, products, stores, profile["n_sales_lines"], profile["n_days"])

    demand_by_product = {}
    for s in sales:
        if s["status"] in ("COMPLETED", "RETURNED"):
            demand_by_product[s["product_id"]] = demand_by_product.get(s["product_id"], 0) + s["sold_qty"]

    po_by_key = {(p["po_id"], p["line_id"]): p for p in po_lines}
    movements, counter = inventory.build_receipt_and_sale_movements(shipment_lines, po_by_key, sales)
    movements += inventory.build_seed_stock(products, warehouses, counter, demand_by_product)
    movements += inventory.build_demand_driven_transfers(rng, sales, warehouses, counter)
    movements += inventory.build_adjustments(rng, movements, counter, profile["n_adjustments"])
    movements, clipped_count = inventory.clip_negative_balances(movements)

    product_cost = {p["product_id"]: float(p["unit_cost"]) for p in products}
    opening_rows = inventory.compute_daily_opening(movements, product_cost, profile["n_days"])

    # ---- batch_01_initial: the vertical-slice / full initial load ----
    b1 = os.path.join(out_dir, "batch_01_initial")
    datasets = {
        "product": products,
        "supplier": suppliers,
        "location": locations,
        "purchase_order_line": finalize_po_lines(po_lines),
        "shipment_line": finalize_shipment_lines(shipment_lines),
        "sales_line": finalize_sales(sales),
        "inventory_movement": finalize_movements(movements),
        "inventory_opening": finalize_opening(opening_rows),
    }
    for name, rows in datasets.items():
        write_csv(os.path.join(b1, f"{name}.csv"), rows, COLUMNS[name])

    completed_sales_qty = sum(s["sold_qty"] for s in sales if s["status"] == "COMPLETED")
    expected_b1 = {
        "batch": "batch_01_initial",
        "row_counts": {name: len(rows) for name, rows in datasets.items()},
        "sum_ordered_qty": sum(p["ordered_qty"] for p in po_lines),
        "sum_completed_sold_qty": completed_sales_qty,
        "sum_completed_sales_gross_amount": round(
            sum(s["sold_qty"] * float(s["unit_price"]) for s in sales if s["status"] == "COMPLETED"), 2),
        "po_status_counts": _count_by(po_lines, "status"),
        "sales_status_counts": _count_by(sales, "status"),
        "movement_type_counts": _count_by(movements, "movement_type"),
        "negative_balance_clips": clipped_count,
    }
    write_json(os.path.join(b1, "expected.json"), expected_b1)

    # ---- batch_02_corrections: additive schema drift + stale/newer + corrected order + late shipment ----
    b2 = os.path.join(out_dir, "batch_02_corrections")
    drift_rows, drift_expected = scenarios.schema_drift_products(products, profile["n_days"] - 1)
    write_csv(os.path.join(b2, "product.csv"), drift_rows, COLUMNS["product"] + ["country"])

    stale_iso = ts_str(0, hour=0)
    fresh_iso = ts_str(profile["n_days"] - 1, hour=0)
    supplier_rows, supplier_expected = scenarios.supplier_attribute_change(suppliers, iso(SIM_START), stale_iso, fresh_iso)
    write_csv(os.path.join(b2, "supplier.csv"), supplier_rows, COLUMNS["supplier"])

    correction_iso_day = profile["n_days"] - 1
    corrected_rows, corrected_expected = scenarios.corrected_order(po_lines, ts_str(correction_iso_day))
    for row in corrected_rows:
        row["_updated_at_override_day"] = correction_iso_day
    write_csv(os.path.join(b2, "purchase_order_line.csv"), finalize_po_lines(corrected_rows), COLUMNS["purchase_order_line"])

    late_rows, late_expected = scenarios.late_shipment_correction(shipment_lines, ts_str(correction_iso_day))
    for row in late_rows:
        row["updated_at_day"] = correction_iso_day
    write_csv(os.path.join(b2, "shipment_line.csv"), finalize_shipment_lines(late_rows), COLUMNS["shipment_line"])

    write_json(os.path.join(b2, "expected.json"), {
        "batch": "batch_02_corrections",
        "schema_drift": drift_expected, "supplier_attribute_change": supplier_expected,
        "corrected_order": corrected_expected, "late_shipment_correction": late_expected,
    })

    # ---- batch_03_invalid: missing FK + invalid quantity (must quarantine, not load) ----
    b3 = os.path.join(out_dir, "batch_03_invalid")
    missing_fk_rows, missing_fk_expected = scenarios.missing_fk_sale(profile["n_days"] - 1, None)
    invalid_qty_rows, invalid_qty_expected = scenarios.invalid_quantity_sale(profile["n_days"] - 1)
    all_invalid = missing_fk_rows + invalid_qty_rows
    write_csv(os.path.join(b3, "sales_line.csv"), finalize_sales(all_invalid), COLUMNS["sales_line"])
    write_json(os.path.join(b3, "expected.json"), {
        "batch": "batch_03_invalid", "missing_fk": missing_fk_expected, "invalid_quantity": invalid_qty_expected,
    })

    # ---- batch_04_duplicate: byte-identical replay of an already-loaded file ----
    b4 = os.path.join(out_dir, "batch_04_duplicate")
    os.makedirs(b4, exist_ok=True)
    shutil.copyfile(os.path.join(b1, "supplier.csv"), os.path.join(b4, "supplier.csv"))
    write_json(os.path.join(b4, "expected.json"), {
        "batch": "batch_04_duplicate",
        "note": "byte-identical copy of batch_01_initial/supplier.csv; ingestion must dedupe via manifest checksum",
        "expected_checksum": sha256_of_file(os.path.join(b1, "supplier.csv")),
    })

    # ---- top-level manifest: checksum of every file in every batch ----
    manifest = {"seed": seed, "scale": scale, "batches": {}}
    for batch_dir in sorted(os.listdir(out_dir)):
        full = os.path.join(out_dir, batch_dir)
        if not os.path.isdir(full):
            continue
        manifest["batches"][batch_dir] = {
            fname: sha256_of_file(os.path.join(full, fname))
            for fname in sorted(os.listdir(full)) if fname.endswith(".csv")
        }
    write_json(os.path.join(out_dir, "manifest.json"), manifest)

    return manifest


def _count_by(rows, field):
    counts = {}
    for r in rows:
        counts[r[field]] = counts.get(r[field], 0) + 1
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--scale", default="small", choices=list(SCALE_PROFILES))
    parser.add_argument("--out", default="data/generated")
    args = parser.parse_args()

    manifest = generate(args.seed, args.scale, args.out)
    total_files = sum(len(files) for files in manifest["batches"].values())
    print(f"Generated {len(manifest['batches'])} batches, {total_files} files, seed={args.seed} scale={args.scale}")
    print(f"Output: {args.out}")


if __name__ == "__main__":
    main()
