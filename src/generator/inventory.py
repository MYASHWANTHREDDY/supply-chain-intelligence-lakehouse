"""Inventory movements and the independent ground-truth daily balance
(inventory_opening) that downstream Gold reconciliation is checked against.

Sign convention: RECEIPT +, RETURN +, TRANSFER_IN +, TRANSFER_OUT -, SALE -,
ADJUSTMENT +/-.
"""


def build_receipt_and_sale_movements(shipment_lines, po_by_key, sales):
    movements = []
    counter = [0]

    def next_id():
        counter[0] += 1
        return f"MOV-{counter[0]:06d}"

    for sl in shipment_lines:
        if sl["received_qty"] > 0:
            po = po_by_key[(sl["po_id"], sl["po_line_id"])]
            movements.append({
                "movement_id": next_id(), "product_id": sl["product_id"],
                "location_id": po["destination_id"], "movement_type": "RECEIPT",
                "signed_qty": sl["received_qty"], "event_day": sl["receive_day"],
                "reference_id": f"{sl['shipment_id']}-{sl['line_id']}", "transfer_ref": "",
            })

    for s in sales:
        if s["status"] == "COMPLETED":
            movements.append({
                "movement_id": next_id(), "product_id": s["product_id"],
                "location_id": s["location_id"], "movement_type": "SALE",
                "signed_qty": -s["sold_qty"], "event_day": s["sale_day"],
                "reference_id": f"{s['sale_id']}-{s['line_id']}", "transfer_ref": "",
            })
        elif s["status"] == "RETURNED":
            movements.append({
                "movement_id": next_id(), "product_id": s["product_id"],
                "location_id": s["location_id"], "movement_type": "RETURN",
                "signed_qty": s["sold_qty"], "event_day": s["updated_at_day"],
                "reference_id": f"{s['sale_id']}-{s['line_id']}", "transfer_ref": "",
            })
        # CANCELLED sales never touch stock
    return movements, counter


def build_seed_stock(products, warehouses, counter, demand_by_product, buffer=1.5, floor_qty=80):
    """Day-0 opening count per warehouse, sized to comfortably cover that product's total
    downstream demand (sales + transfers), so later transfers/sales don't need clipping.
    Modeled as an ADJUSTMENT (initial stock-take), not a RECEIPT."""
    movements = []
    i = 0
    for p in products:
        pid = p["product_id"]
        qty = max(floor_qty, int(demand_by_product.get(pid, 0) * buffer))
        for w in warehouses:
            i += 1
            counter[0] += 1
            movements.append({
                "movement_id": f"MOV-{counter[0]:06d}", "product_id": pid, "location_id": w["location_id"],
                "movement_type": "ADJUSTMENT", "signed_qty": qty,
                "event_day": 0, "reference_id": f"SEED-{i:05d}", "transfer_ref": "",
            })
    return movements


def build_demand_driven_transfers(rng, sales, warehouses, counter, buffer=1.25):
    """One transfer per (product, store) that has completed/returned sales, sized to the
    store's total demand for that product and dated before its first sale, so stock is
    in place before it is sold rather than relying on balance clipping."""
    demand = {}
    for s in sales:
        if s["status"] in ("COMPLETED", "RETURNED"):
            key = (s["product_id"], s["location_id"])
            d = demand.setdefault(key, {"qty": 0, "min_day": s["sale_day"]})
            d["qty"] += s["sold_qty"]
            d["min_day"] = min(d["min_day"], s["sale_day"])

    transfers = []
    for i, ((pid, store_id), d) in enumerate(sorted(demand.items()), 1):
        ref = f"XFER-{i:05d}"
        qty = max(1, int(d["qty"] * buffer))
        out_day = max(0, d["min_day"] - 1)
        warehouse = rng.choice(warehouses)["location_id"]
        counter[0] += 1
        transfers.append({
            "movement_id": f"MOV-{counter[0]:06d}", "product_id": pid, "location_id": warehouse,
            "movement_type": "TRANSFER_OUT", "signed_qty": -qty, "event_day": out_day,
            "reference_id": ref, "transfer_ref": ref,
        })
        counter[0] += 1
        transfers.append({
            "movement_id": f"MOV-{counter[0]:06d}", "product_id": pid, "location_id": store_id,
            "movement_type": "TRANSFER_IN", "signed_qty": qty, "event_day": out_day,
            "reference_id": ref, "transfer_ref": ref,
        })
    return transfers


def build_adjustments(rng, movements, counter, n_adjustments):
    seen_pairs = sorted({(m["product_id"], m["location_id"]) for m in movements})
    pairs = rng.sample(seen_pairs, min(n_adjustments, len(seen_pairs)))
    adjustments = []
    for i, (pid, lid) in enumerate(pairs, 1):
        counter[0] += 1
        adjustments.append({
            "movement_id": f"MOV-{counter[0]:06d}", "product_id": pid, "location_id": lid,
            "movement_type": "ADJUSTMENT", "signed_qty": rng.choice([-5, -3, -2, -1, 1, 2, 3, 5]),
            "event_day": rng.randint(1, 40), "reference_id": f"ADJ-{i:05d}", "transfer_ref": "",
        })
    return adjustments


def clip_negative_balances(movements):
    """Enforce the no-negative-stock invariant by clipping outgoing movements that would
    overdraw a (product, location) balance. Returns (movements, clipped_count) so the
    caller can report how many rows were adjusted."""
    by_pair = {}
    for m in movements:
        by_pair.setdefault((m["product_id"], m["location_id"]), []).append(m)

    clipped_count = 0
    for pair_moves in by_pair.values():
        pair_moves.sort(key=lambda m: (m["event_day"], m["movement_id"]))
        balance = 0
        for m in pair_moves:
            qty = m["signed_qty"]
            if balance + qty < 0:
                qty = -balance
                clipped_count += 1
            m["signed_qty"] = qty
            balance += qty
    return movements, clipped_count


def compute_daily_opening(movements, product_cost, n_days):
    """Independent ground-truth per (product, location, date): opening_qty/opening_value
    before that day's movements apply. This is what Gold's FactInventorySnapshot
    reconciliation is checked against."""
    by_pair = {}
    for m in movements:
        by_pair.setdefault((m["product_id"], m["location_id"]), []).append(m)

    rows = []
    for (pid, lid), pair_moves in by_pair.items():
        moves_by_day = {}
        for m in pair_moves:
            moves_by_day.setdefault(m["event_day"], []).append(m)
        balance = 0
        cost = product_cost[pid]
        for day in range(n_days):
            opening_qty = balance
            rows.append({
                "product_id": pid, "location_id": lid, "day": day,
                "opening_qty": opening_qty, "opening_value": round(opening_qty * cost, 2),
            })
            for m in moves_by_day.get(day, []):
                balance += m["signed_qty"]
    return rows
