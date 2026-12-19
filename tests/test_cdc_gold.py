"""The gold layer's change capture and SCD2 logic, run on a local Spark session."""
from datetime import datetime
from decimal import Decimal as D

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from cdc_gold import (OPEN_END, apply_scd2, build_fact_lines, daily_sales, diff_snapshots,  # noqa: E402
                      merge_fact, status_changes, version_steps)

T0 = datetime(1900, 1, 1)
T1 = datetime(2026, 12, 1, 9, 0)
T2 = datetime(2026, 12, 2, 9, 0)
T3 = datetime(2026, 12, 3, 9, 0)
END = datetime.strptime(OPEN_END, "%Y-%m-%d %H:%M:%S")

CUST = "customer_id int, email string, full_name string, city string, region string, segment string"


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


def _rows(df, *cols):
    return sorted(tuple(r[c] for c in cols) for r in df.collect())


# ---------------------------------------------------------------- diff

def test_diff_finds_inserts_updates_and_deletes(spark):
    old = spark.createDataFrame([(1, "a", "York"), (2, "b", "Leeds"), (3, "c", "Bath")], "id int, name string, city string")
    new = spark.createDataFrame([(1, "a", "York"), (2, "b", "Bristol"), (4, "d", "Hull")], "id int, name string, city string")
    out = diff_snapshots(old, new, ["id"])
    assert _rows(out, "id", "_change_type", "city") == [(2, "U", "Bristol"), (3, "D", "Bath"), (4, "I", "Hull")]


def test_diff_with_composite_key_and_a_null_change(spark):
    schema = "order_id int, line_number int, qty int, note string"
    old = spark.createDataFrame([(1, 1, 2, "gift"), (1, 2, 1, None)], schema)
    new = spark.createDataFrame([(1, 1, 2, None), (1, 2, 1, None)], schema)
    out = diff_snapshots(old, new, ["order_id", "line_number"])
    assert _rows(out, "order_id", "line_number", "_change_type", "note") == [(1, 1, "U", None)]


def test_diff_tolerates_a_new_source_column(spark):
    old = spark.createDataFrame([(1, "a")], "id int, name string")
    new = spark.createDataFrame([(1, "a", "x")], "id int, name string, extra string")
    assert _rows(diff_snapshots(old, new, ["id"]), "id", "_change_type") == [(1, "U")]


def test_version_steps():
    assert version_steps(None, 5) == []
    assert version_steps(5, 5) == []
    assert version_steps(3, 6) == [(3, 4), (4, 5), (5, 6)]
    assert version_steps(0, 100, max_steps=20) == [(0, 100)]


# ---------------------------------------------------------------- SCD2

def _changes(spark, rows):
    return spark.createDataFrame(rows, CUST + ", _change_type string, _changed_at timestamp")


def _scd(spark, dim, rows):
    return apply_scd2(dim, _changes(spark, rows), "customer_id", "customer_sk",
                      ["city", "region", "segment"], ["email", "full_name"])


def test_first_load_opens_one_version_each(spark):
    dim = _scd(spark, None, [(1, "o@x", "Olivia", "York", "North", "Consumer", "I", T0),
                             (2, "g@x", "George", "Bath", "West", "Consumer", "I", T0)])
    assert _rows(dim, "customer_id", "city", "valid_from", "valid_to", "is_current") == [
        (1, "York", T0, END, True), (2, "Bath", T0, END, True)]


def test_move_opens_a_version_and_email_fix_does_not(spark):
    dim = _scd(spark, None, [(1, "o@x", "Olivia", "York", "North", "Consumer", "I", T0)])
    dim = _scd(spark, dim.localCheckpoint(), [
        (1, "o@x", "Olivia", "Bristol", "West", "Consumer", "U", T1),
        (1, "olivia@x", "Olivia", "Bristol", "West", "Consumer", "U", T2),   # email fix only
        (1, "olivia@x", "Olivia", "Brighton", "South", "Consumer", "U", T3)])
    assert _rows(dim, "city", "email", "valid_from", "valid_to", "is_current") == [
        ("Brighton", "olivia@x", T3, END, True),
        ("Bristol", "olivia@x", T1, T3, False),
        ("York", "olivia@x", T0, T1, False)]
    assert dim.select("customer_sk").distinct().count() == 3


def test_closed_versions_survive_a_later_run(spark):
    dim = _scd(spark, None, [(1, "o@x", "Olivia", "York", "North", "Consumer", "I", T0)])
    dim = _scd(spark, dim.localCheckpoint(), [(1, "o@x", "Olivia", "Leeds", "North", "Consumer", "U", T1)])
    dim = _scd(spark, dim.localCheckpoint(), [(1, "o@y", "Olivia", "Leeds", "North", "Consumer", "U", T2)])
    assert _rows(dim, "city", "email", "is_current") == [("Leeds", "o@y", True), ("York", "o@y", False)]


def test_delete_closes_the_current_version(spark):
    dim = _scd(spark, None, [(1, "o@x", "Olivia", "York", "North", "Consumer", "I", T0)])
    dim = _scd(spark, dim.localCheckpoint(), [(1, "o@x", "Olivia", "York", "North", "Consumer", "D", T2)])
    assert _rows(dim, "city", "valid_to", "is_current") == [("York", T2, False)]


# ---------------------------------------------------------------- facts and status

ORDERS = "order_id int, customer_id int, store_id int, channel string, status string, ordered_at timestamp, updated_at timestamp"
LINES = "order_id int, line_number int, product_id int, quantity int, unit_price decimal(10,2), discount_pct decimal(4,3)"


def _dims(spark):
    dc = _scd(spark, None, [(1, "o@x", "Olivia", "York", "North", "Consumer", "I", T0)])
    dc = _scd(spark, dc.localCheckpoint(), [(1, "o@x", "Olivia", "Bristol", "West", "Consumer", "U", T2)])
    dp = apply_scd2(None, spark.createDataFrame(
        [(10, "SKU-1", "Kettle", 5.0, True, 20.0, "Kitchen", "I", T0)],
        "product_id int, sku string, product_name string, unit_cost double, is_active boolean, "
        "list_price double, category string, _change_type string, _changed_at timestamp"),
        "product_id", "product_sk", ["list_price", "category"], ["sku", "product_name", "unit_cost", "is_active"])
    stores = spark.createDataFrame([(1, "Meridian Leeds", "Leeds", "North")], "store_id int, store_name string, city string, region string")
    return dc, dp, stores


def test_fact_uses_the_customer_version_of_the_order_time(spark):
    dc, dp, stores = _dims(spark)
    orders = spark.createDataFrame([(100, 1, 1, "Online", "Delivered", T1, T1), (101, 1, 1, "Online", "Placed", T3, T3),
                                    (102, 1, 1, "Online", "Cart", T3, T3), (103, 1, 1, "Store", "Cancelled", T3, T3)], ORDERS)
    lines = spark.createDataFrame([(100, 1, 10, 2, D("20"), D("0.1")), (101, 1, 10, 1, D("20"), D("0")),
                                   (102, 1, 10, 1, D("20"), D("0")), (103, 1, 10, 1, D("20"), D("0"))], LINES)
    fact = build_fact_lines(orders, lines, dc, dp, stores)
    city_of = {r["customer_sk"]: r["city"] for r in dc.collect()}
    got = {r["order_id"]: (city_of[r["customer_sk"]], float(r["net_sales"]), r["is_booked"]) for r in fact.collect()}
    assert got == {100: ("York", 36.0, True), 101: ("Bristol", 20.0, True), 103: ("Bristol", 20.0, False)}
    sales = daily_sales(fact).collect()
    assert round(sum(float(r["net_sales"]) for r in sales), 2) == 56.0


def test_merge_fact_replaces_only_affected_orders(spark):
    schema = "order_id int, line_number int, net_sales double"
    old = spark.createDataFrame([(1, 1, 10.0), (2, 1, 20.0), (3, 1, 30.0)], schema)
    new = spark.createDataFrame([(2, 1, 25.0), (2, 2, 5.0)], schema)
    affected = spark.createDataFrame([(2,), (3,)], "order_id int")  # order 3 was deleted at the source
    assert _rows(merge_fact(old, new, affected), "order_id", "line_number", "net_sales") == [
        (1, 1, 10.0), (2, 1, 25.0), (2, 2, 5.0)]


def test_status_history_records_only_real_changes(spark):
    changes = spark.createDataFrame([(1, "Placed", "U", T1), (1, "Shipped", "U", T2), (2, "Placed", "I", T1)],
                                    "order_id int, status string, _change_type string, updated_at timestamp")
    first = status_changes(None, changes).localCheckpoint()
    assert _rows(first, "order_id", "status") == [(1, "Placed"), (1, "Shipped"), (2, "Placed")]
    again = spark.createDataFrame([(1, "Shipped", "U", T2), (1, "Delivered", "U", T3), (2, "Placed", "D", T3)],
                                  "order_id int, status string, _change_type string, updated_at timestamp")
    assert _rows(status_changes(first, again), "order_id", "status", "changed_at") == [(1, "Delivered", T3)]
