"""Plays the part of the order application.

Every change goes through the stored procedures in 020_app_procedures.sql, the way a real app
would call them: new orders, carts, status moves, cancellations, customers moving house,
email fixes, price changes and the nightly purge of abandoned carts (hard deletes).

choose_action() is pure and seeded, so the mix of actions is testable without a database.
run() needs a DB-API cursor to the Fabric SQL database.
"""
import json
import random
import time

from seed import CHANNELS, REGIONS, _pick

ACTIONS = [
    ("place_order", 0.40),
    ("open_cart", 0.10),
    ("advance_order", 0.25),
    ("cancel_order", 0.05),
    ("move_customer", 0.06),
    ("fix_email", 0.04),
    ("change_price", 0.07),
    ("purge_carts", 0.03),
]

NEXT_STATUS = {"Cart": "Placed", "Placed": "Shipped", "Shipped": "Delivered", "Delivered": "Returned"}


def choose_action(rng):
    return _pick(rng, ACTIONS)


def _lines(rng, n_products):
    return json.dumps([{"product_id": rng.randint(1, n_products), "quantity": rng.randint(1, 4),
                        "discount_pct": rng.choice([0, 0, 0.05, 0.1])}
                       for _ in range(rng.choice([1, 1, 2, 3]))])


def _one(cur, sql, *params):
    cur.execute(sql, *params)
    row = cur.fetchone()
    return row[0] if row else None


def step(cur, rng, n_customers=1500, n_products=120, n_stores=12):
    """Runs one random action and returns a short description of what changed."""
    action = choose_action(rng)
    if action in ("place_order", "open_cart"):
        status = "Placed" if action == "place_order" else "Cart"
        cur.execute("EXEC sales.usp_place_order @customer_id=?, @store_id=?, @channel=?, @lines=?, @status=?",
                    rng.randint(1, n_customers), rng.randint(1, n_stores), _pick(rng, CHANNELS),
                    _lines(rng, n_products), status)
        return action, None
    if action in ("advance_order", "cancel_order"):
        current = "Placed" if action == "cancel_order" else rng.choice(["Cart", "Placed", "Placed", "Shipped", "Delivered"])
        order_id = _one(cur, "SELECT TOP 1 order_id FROM sales.orders WHERE status = ? ORDER BY NEWID()", current)
        if order_id is None:
            return action, None
        target = "Cancelled" if action == "cancel_order" else NEXT_STATUS[current]
        if target == "Returned" and rng.random() > 0.1:
            target = None  # only a few delivered orders come back
        if target:
            cur.execute("EXEC sales.usp_set_order_status @order_id=?, @status=?", order_id, target)
        return action, order_id
    if action == "move_customer":
        customer_id = rng.randint(1, n_customers)
        region = rng.choice(list(REGIONS))
        cur.execute("EXEC sales.usp_move_customer @customer_id=?, @city=?, @region=?",
                    customer_id, rng.choice(REGIONS[region]), region)
        return action, customer_id
    if action == "fix_email":
        customer_id = rng.randint(1, n_customers)
        cur.execute("EXEC sales.usp_fix_email @customer_id=?, @email=?",
                    customer_id, f"customer{customer_id}.{rng.randint(100, 999)}@example.org")
        return action, customer_id
    if action == "change_price":
        product_id = rng.randint(1, n_products)
        price, cost = cur.execute("SELECT list_price, unit_cost FROM sales.products WHERE product_id = ?",
                                  product_id).fetchone()
        new_price = round(float(price) * rng.choice([0.9, 0.95, 1.05, 1.1]), 2)
        if new_price >= float(cost):
            cur.execute("EXEC sales.usp_change_price @product_id=?, @list_price=?", product_id, new_price)
        return action, product_id
    deleted = _one(cur, "EXEC sales.usp_purge_carts @older_than_minutes = 0")
    return action, deleted


def run(cur, n_events=300, seed=7, pause_s=0.0):
    """Runs n_events actions and returns how many of each happened."""
    rng = random.Random(seed)
    counts = {}
    for _ in range(n_events):
        action, _ = step(cur, rng)
        counts[action] = counts.get(action, 0) + 1
        if pause_s:
            time.sleep(pause_s)
    return counts
