"""Reference (slowly-changing) entities: product, supplier, location.

Everything here is driven by a seeded random.Random so the same seed always
produces the same rows. The simulation calendar is anchored to a fixed date
(not datetime.now()) so output is reproducible independent of when it runs.
"""
from datetime import datetime, timedelta, timezone

SIM_START = datetime(2026, 9, 1, tzinfo=timezone.utc)

REGIONS = ["US-EAST", "US-WEST", "US-CENTRAL", "EU-WEST"]
TIMEZONES = {
    "US-EAST": "America/New_York",
    "US-WEST": "America/Los_Angeles",
    "US-CENTRAL": "America/Chicago",
    "EU-WEST": "Europe/Dublin",
}
CATEGORIES = [
    "ELECTRONICS", "APPAREL", "HOME_GOODS", "GROCERY", "TOOLS",
    "TOYS", "AUTOMOTIVE", "OFFICE",
]


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def gen_locations(n_warehouses, n_stores):
    """Warehouses hold PO receipts; stores sell to customers and receive via transfer."""
    locations = []
    for i in range(1, n_warehouses + 1):
        region = REGIONS[(i - 1) % len(REGIONS)]
        locations.append({
            "location_id": f"WH-{i:03d}",
            "type": "WAREHOUSE",
            "region": region,
            "timezone": TIMEZONES[region],
            "updated_at": iso(SIM_START),
        })
    for i in range(1, n_stores + 1):
        region = REGIONS[(i - 1) % len(REGIONS)]
        locations.append({
            "location_id": f"ST-{i:03d}",
            "type": "STORE",
            "region": region,
            "timezone": TIMEZONES[region],
            "updated_at": iso(SIM_START),
        })
    return locations


def gen_suppliers(rng, n_suppliers):
    suppliers = []
    for i in range(1, n_suppliers + 1):
        suppliers.append({
            "supplier_id": f"SUP-{i:03d}",
            "name": f"Supplier {i:03d} Inc.",
            "region": rng.choice(REGIONS),
            "lead_time_days": rng.randint(3, 21),
            "updated_at": iso(SIM_START),
        })
    return suppliers


def gen_products(rng, n_products):
    products = []
    for i in range(1, n_products + 1):
        category = CATEGORIES[(i - 1) % len(CATEGORIES)]
        unit_cost = round(rng.uniform(2.0, 180.0), 2)
        active = rng.random() > 0.05  # 5% retired products
        products.append({
            "product_id": f"PROD-{i:05d}",
            "sku": f"SKU{i:06d}",
            "category": category,
            "unit_cost": f"{unit_cost:.2f}",
            "active": "true" if active else "false",
            "updated_at": iso(SIM_START),
        })
    return products


def gen_supplier_catalog(rng, suppliers, products, min_products_per_supplier=4):
    """Which products each supplier can fulfill. Needed so purchase orders are referentially consistent."""
    catalog = {s["supplier_id"]: [] for s in suppliers}
    product_ids = [p["product_id"] for p in products]
    for supplier in suppliers:
        k = max(min_products_per_supplier, len(product_ids) // len(suppliers))
        catalog[supplier["supplier_id"]] = rng.sample(product_ids, min(k, len(product_ids)))
    # ensure every product has at least one eligible supplier
    covered = {pid for pids in catalog.values() for pid in pids}
    uncovered = [pid for pid in product_ids if pid not in covered]
    for pid in uncovered:
        s = rng.choice(suppliers)["supplier_id"]
        catalog[s].append(pid)
    return catalog
