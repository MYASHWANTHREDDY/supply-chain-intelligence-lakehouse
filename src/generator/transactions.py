"""Purchase orders, shipments and sales. Shipments and sales are generated
from, and stay referentially consistent with, the purchase orders / products
they point to.
"""
from datetime import timedelta

from .reference import iso


def gen_purchase_orders(rng, suppliers, supplier_catalog, warehouses, n_lines, n_days):
    """Each line: one supplier, one product that supplier carries, one warehouse destination."""
    po_lines = []
    po_counter = 0
    line_in_po = 0
    current_po = None
    for i in range(n_lines):
        # group ~1-4 lines per PO
        if current_po is None or line_in_po >= rng.randint(1, 4):
            po_counter += 1
            current_po = f"PO-{po_counter:05d}"
            line_in_po = 0
        line_in_po += 1

        supplier = rng.choice(suppliers)
        sid = supplier["supplier_id"]
        product_id = rng.choice(supplier_catalog[sid])
        destination = rng.choice(warehouses)["location_id"]
        order_day = rng.randint(0, n_days - 15)  # leave room for lead time + receipt
        order_date = order_day
        promised_day = order_date + supplier["lead_time_days"]
        ordered_qty = rng.randint(20, 500)

        po_lines.append({
            "po_id": current_po,
            "line_id": str(line_in_po),
            "supplier_id": sid,
            "product_id": product_id,
            "destination_id": destination,
            "ordered_qty": ordered_qty,
            "order_day": order_day,
            "promised_day": promised_day,
            "status": "OPEN",  # finalized after shipments are simulated
            "updated_at_day": order_day,
        })
    return po_lines


def gen_shipments(rng, po_lines):
    """Simulate fulfillment: some lines cancel before shipping, some partially receive
    across two shipments, most ship/receive in full close to the promised date."""
    shipment_lines = []
    shipment_counter = 0

    for po in po_lines:
        roll = rng.random()
        if roll < 0.04:
            po["status"] = "CANCELLED"
            po["updated_at_day"] = po["order_day"] + rng.randint(1, 3)
            continue

        ordered = po["ordered_qty"]
        partial = roll < 0.20  # ~16% of remaining lines get a partial, 2-shipment receipt
        shipment_counter += 1
        shipment_id = f"SHIP-{shipment_counter:05d}"

        ship_day_1 = po["order_day"] + max(1, po["promised_day"] - po["order_day"] - rng.randint(0, 3))
        late_bias = 3 if rng.random() < 0.15 else 0  # ~15% ship late -> on-time-delivery variety
        receive_day_1 = ship_day_1 + rng.randint(1, 4) + late_bias

        if partial:
            first_qty = int(ordered * rng.uniform(0.3, 0.7))
            second_qty = ordered - first_qty
            shipment_lines.append({
                "shipment_id": shipment_id, "line_id": "1",
                "po_id": po["po_id"], "po_line_id": po["line_id"],
                "product_id": po["product_id"],
                "shipped_qty": first_qty, "received_qty": first_qty,
                "ship_day": ship_day_1, "receive_day": receive_day_1,
                "updated_at_day": receive_day_1,
            })
            ship_day_2 = receive_day_1 + rng.randint(2, 6)
            receive_day_2 = ship_day_2 + rng.randint(1, 3)
            shipment_counter += 1
            shipment_lines.append({
                "shipment_id": f"SHIP-{shipment_counter:05d}", "line_id": "1",
                "po_id": po["po_id"], "po_line_id": po["line_id"],
                "product_id": po["product_id"],
                "shipped_qty": second_qty, "received_qty": second_qty,
                "ship_day": ship_day_2, "receive_day": receive_day_2,
                "updated_at_day": receive_day_2,
            })
            po["status"] = "RECEIVED"
            po["updated_at_day"] = receive_day_2
        else:
            damaged = rng.random() < 0.05
            received_qty = int(ordered * rng.uniform(0.9, 1.0)) if damaged else ordered
            shipment_lines.append({
                "shipment_id": shipment_id, "line_id": "1",
                "po_id": po["po_id"], "po_line_id": po["line_id"],
                "product_id": po["product_id"],
                "shipped_qty": ordered, "received_qty": received_qty,
                "ship_day": ship_day_1, "receive_day": receive_day_1,
                "updated_at_day": receive_day_1,
            })
            po["status"] = "RECEIVED" if received_qty >= ordered else "PARTIALLY_RECEIVED"
            po["updated_at_day"] = receive_day_1

    return shipment_lines


def gen_sales(rng, products, stores, n_lines, n_days):
    active_products = [p for p in products if p["active"] == "true"]
    sales = []
    sale_counter = 0
    line_in_sale = 0
    current_sale = None
    for i in range(n_lines):
        if current_sale is None or line_in_sale >= rng.randint(1, 3):
            sale_counter += 1
            current_sale = f"SALE-{sale_counter:06d}"
            line_in_sale = 0
        line_in_sale += 1

        product = rng.choice(active_products)
        location = rng.choice(stores)["location_id"]
        sale_day = rng.randint(5, n_days - 3)  # after warehouses have stock via transfer
        sold_qty = rng.randint(1, 8)
        unit_cost = float(product["unit_cost"])
        unit_price = round(unit_cost * rng.uniform(1.3, 2.2), 2)

        roll = rng.random()
        if roll < 0.05:
            status = "CANCELLED"
            event_day = sale_day
        elif roll < 0.10:
            status = "RETURNED"
            event_day = sale_day + rng.randint(1, 5)
        else:
            status = "COMPLETED"
            event_day = sale_day

        sales.append({
            "sale_id": current_sale, "line_id": str(line_in_sale),
            "product_id": product["product_id"], "location_id": location,
            "sold_qty": sold_qty, "unit_price": f"{unit_price:.2f}",
            "unit_cost": product["unit_cost"], "sale_day": sale_day,
            "status": status, "updated_at_day": event_day,
        })
    return sales


def day_to_iso(sim_start, day_offset, hour=12):
    return iso(sim_start + timedelta(days=day_offset, hours=hour))
