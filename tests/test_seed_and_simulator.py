"""The seed data and the simulator's action mix are deterministic and obey the schema's rules."""
import random
from collections import Counter
from decimal import Decimal

import seed
from simulator import ACTIONS, choose_action


def test_seed_is_deterministic_and_sized():
    a, b = seed.build(), seed.build()
    assert a == b
    assert {t: len(rows) for t, rows in a.items() if t != "order_lines"} == {
        "stores": seed.N_STORES, "customers": seed.N_CUSTOMERS, "products": seed.N_PRODUCTS, "orders": seed.N_ORDERS}
    assert 20000 < len(a["order_lines"]) < 35000


def test_rows_match_the_column_lists():
    data = seed.build()
    for table, cols in seed.COLUMNS.items():
        assert all(len(r) == len(cols) for r in data[table]), table


def test_seed_respects_the_check_constraints():
    data = seed.build()
    assert all(p[5] >= p[4] > 0 for p in data["products"])
    assert len({c[1] for c in data["customers"]}) == seed.N_CUSTOMERS  # unique emails
    assert {o[4] for o in data["orders"]} <= {"Placed", "Shipped", "Delivered", "Cancelled", "Returned"}
    assert all(0 <= line[5] <= 0.5 and line[3] > 0 for line in data["order_lines"])
    order_ids = {o[0] for o in data["orders"]}
    assert {line[0] for line in data["order_lines"]} <= order_ids


def test_booked_net_sales_is_stable():
    assert seed.booked_net_sales(seed.build()) == Decimal(EXPECTED_NET_SALES)


def test_action_mix_follows_the_weights():
    assert abs(sum(w for _, w in ACTIONS) - 1) < 1e-9
    rng = random.Random(1)
    counts = Counter(choose_action(rng) for _ in range(20000))
    for action, weight in ACTIONS:
        assert abs(counts[action] / 20000 - weight) < 0.02, action


EXPECTED_NET_SALES = "7905576.66"
