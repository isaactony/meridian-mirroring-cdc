"""Deterministic starting data for the operational database.

The same seed always produces the same stores, customers, products and six months of order
history, so the numbers in the README can be reproduced and the tests can pin them down.
Nothing here touches a database: it only builds rows. deploy/deploy.py inserts them.
"""
import random
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

SEED = 42
HISTORY_START = datetime(2026, 6, 1)
HISTORY_DAYS = 180

REGIONS = {
    "North": ["Leeds", "York", "Newcastle", "Sheffield"],
    "South": ["Brighton", "Southampton", "Portsmouth", "Reading"],
    "East": ["Norwich", "Cambridge", "Ipswich", "Colchester"],
    "West": ["Bristol", "Bath", "Exeter", "Plymouth"],
    "Central": ["Birmingham", "Leicester", "Nottingham", "Coventry"],
}
SEGMENTS = [("Consumer", 0.7), ("Small Business", 0.2), ("Corporate", 0.1)]
CHANNELS = [("Online", 0.55), ("Store", 0.35), ("Phone", 0.10)]
CATEGORIES = {
    "Kitchen": (8, 120), "Garden": (5, 90), "Electronics": (25, 400),
    "Home": (6, 150), "Toys": (4, 60), "Sports": (10, 200),
}
FIRST_NAMES = ["Olivia", "Amelia", "Isla", "Ava", "Mia", "Noah", "Oliver", "George", "Leo", "Arthur",
               "Grace", "Freya", "Lily", "Ella", "Jack", "Harry", "Oscar", "Charlie", "Sofia", "Ivy"]
LAST_NAMES = ["Smith", "Jones", "Taylor", "Brown", "Williams", "Wilson", "Johnson", "Davies", "Patel",
              "Wright", "Chen", "Walker", "Evans", "Thomas", "Roberts", "Khan", "Lewis", "Hughes"]

N_STORES = 12
N_CUSTOMERS = 1500
N_PRODUCTS = 120
N_ORDERS = 12000


def _pick(rng, weighted):
    r, total = rng.random(), 0.0
    for value, weight in weighted:
        total += weight
        if r <= total:
            return value
    return weighted[-1][0]


def build(seed=SEED):
    """Returns a dict of table name -> list of row tuples, in the column order of 010_schema.sql."""
    rng = random.Random(seed)
    regions = list(REGIONS)

    stores = []
    for i in range(1, N_STORES + 1):
        region = regions[(i - 1) % len(regions)]
        city = REGIONS[region][(i - 1) // len(regions) % 4]
        stores.append((i, f"Meridian {city}", city, region, date(2018 + i % 6, 1 + i % 12, 1)))

    customers = []
    for i in range(1, N_CUSTOMERS + 1):
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        region = rng.choice(regions)
        created = HISTORY_START - timedelta(days=rng.randint(30, 900))
        customers.append((i, f"{first}.{last}.{i}@example.com".lower(), f"{first} {last}",
                          rng.choice(REGIONS[region]), region, _pick(rng, SEGMENTS), created, created))

    products = []
    for i in range(1, N_PRODUCTS + 1):
        category = list(CATEGORIES)[(i - 1) % len(CATEGORIES)]
        low, high = CATEGORIES[category]
        cost = round(rng.uniform(low, high), 2)
        price = round(cost * rng.uniform(1.3, 2.2), 2)
        products.append((i, f"SKU-{i:05d}", f"{category} item {i}", category, cost, price, True, HISTORY_START))

    price_of = {p[0]: p[5] for p in products}
    orders, lines = [], []
    end = HISTORY_START + timedelta(days=HISTORY_DAYS)
    for order_id in range(1, N_ORDERS + 1):
        ordered_at = HISTORY_START + timedelta(seconds=rng.randint(0, HISTORY_DAYS * 86400 - 1))
        age_days = (end - ordered_at).days
        if age_days < 2:
            status = rng.choice(["Placed", "Placed", "Shipped"])
        elif age_days < 5:
            status = rng.choice(["Shipped", "Delivered", "Delivered"])
        else:
            r = rng.random()
            status = "Cancelled" if r < 0.04 else "Returned" if r < 0.09 else "Delivered"
        updated = ordered_at + timedelta(hours=rng.randint(1, 96))
        orders.append((order_id, rng.randint(1, N_CUSTOMERS), rng.randint(1, N_STORES),
                       _pick(rng, CHANNELS), status, ordered_at, min(updated, end)))
        for line_number in range(1, rng.choice([1, 1, 2, 2, 3, 4]) + 1):
            product_id = rng.randint(1, N_PRODUCTS)
            discount = rng.choice([0, 0, 0, 0.05, 0.1, 0.15])
            lines.append((order_id, line_number, product_id, rng.randint(1, 4), price_of[product_id], discount))

    return {"stores": stores, "customers": customers, "products": products,
            "orders": orders, "order_lines": lines}


COLUMNS = {
    "stores": ["store_id", "store_name", "city", "region", "opened_on"],
    "customers": ["customer_id", "email", "full_name", "city", "region", "segment", "created_at", "updated_at"],
    "products": ["product_id", "sku", "product_name", "category", "unit_cost", "list_price", "is_active", "updated_at"],
    "orders": ["order_id", "customer_id", "store_id", "channel", "status", "ordered_at", "updated_at"],
    "order_lines": ["order_id", "line_number", "product_id", "quantity", "unit_price", "discount_pct"],
}
LOAD_ORDER = ["stores", "customers", "products", "orders", "order_lines"]


def booked_net_sales(data):
    """Net sales of orders that count as sales (Placed, Shipped, Delivered), rounded like the gold layer."""
    cent = Decimal("0.01")
    status = {o[0]: o[4] for o in data["orders"]}
    total = Decimal(0)
    for order_id, _, _, quantity, unit_price, discount in data["order_lines"]:
        if status[order_id] in ("Placed", "Shipped", "Delivered"):
            gross = (quantity * Decimal(str(unit_price))).quantize(cent, ROUND_HALF_UP)
            total += gross - (gross * Decimal(str(discount))).quantize(cent, ROUND_HALF_UP)
    return total
