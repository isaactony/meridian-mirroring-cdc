"""Turns the mirrored copy of the operational database into a gold star schema, incrementally.

Fabric mirroring keeps an up-to-date copy of each source table in OneLake as Delta, but it is a
copy of the current state only: change data feed is off, and an update simply replaces the row.
The history we need lives in the Delta log, which keeps a new version every time the mirror
applies a batch of changes (for 7 days).

So each run:
  1. reads the version of every mirrored table it processed last time (gold_cdc_state)
  2. diffs consecutive Delta versions with time travel, keyed on the primary key, to get
     inserts, updates and deletes, and appends them to gold_change_log
  3. applies them: SCD Type 2 for customers and products, type 1 for stores, a delete-and-insert
     of the affected orders in fact_order_lines, and an append-only order_status_history
  4. rebuilds the small daily_sales aggregate and records the run in gold_cdc_runs

The pure functions (diff_snapshots, apply_scd2, build_fact_lines, merge_fact, status_changes,
daily_sales) take and return DataFrames, so tests/test_cdc_gold.py runs them on a local Spark.
run_once() is the only part that touches OneLake.
"""
import json

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

TABLES = {
    "stores": ["store_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
    "orders": ["order_id"],
    "order_lines": ["order_id", "line_number"],
}

SCD2 = {
    "customers": {"key": "customer_id", "sk": "customer_sk",
                  "tracked": ["city", "region", "segment"],   # a change opens a new version
                  "type1": ["email", "full_name"]},           # a change corrects every version
    "products": {"key": "product_id", "sk": "product_sk",
                 "tracked": ["list_price", "category"],
                 "type1": ["sku", "product_name", "unit_cost", "is_active"]},
}

FIRST = "1900-01-01 00:00:00"
OPEN_END = "9999-12-31 00:00:00"
BOOKED = ("Placed", "Shipped", "Delivered")
MAX_VERSION_STEPS = 20  # more versions than this since the last run: diff only the two ends


# ---------------------------------------------------------------- change capture

def _hashed(df: DataFrame, keys) -> DataFrame:
    cols = sorted(c for c in df.columns if c not in keys)
    return df.withColumn("_hash", F.sha2(F.to_json(F.struct(*cols)), 256))


def diff_snapshots(old: DataFrame, new: DataFrame, keys) -> DataFrame:
    """Rows that differ between two snapshots of one table, with _change_type I, U or D.

    Inserts and updates carry the new row, deletes carry the last row seen before the delete.
    """
    for c in new.columns:
        if c not in old.columns:  # a column added at the source since the old snapshot
            old = old.withColumn(c, F.lit(None).cast(new.schema[c].dataType))
    old = old.select(*new.columns)
    o, n = _hashed(old, keys).alias("o"), _hashed(new, keys).alias("n")
    joined = o.join(n, on=keys, how="full_outer")
    change = (F.when(F.col("o._hash").isNull(), "I")
               .when(F.col("n._hash").isNull(), "D")
               .when(F.col("o._hash") != F.col("n._hash"), "U"))
    values = [F.when(F.col("n._hash").isNotNull(), F.col(f"n.{c}")).otherwise(F.col(f"o.{c}")).alias(c)
              for c in new.columns if c not in keys]
    return joined.select(*keys, *values, change.alias("_change_type")).where(F.col("_change_type").isNotNull())


def version_steps(last_version, current_version, max_steps=MAX_VERSION_STEPS):
    """The pairs of Delta versions to diff, oldest first.

    Diffing every consecutive pair catches intermediate states (Placed then Shipped between two
    runs). When a lot of versions piled up, only the two ends are compared.
    """
    if last_version is None or current_version <= last_version:
        return []
    if current_version - last_version > max_steps:
        return [(last_version, current_version)]
    return [(v, v + 1) for v in range(last_version, current_version)]


# ---------------------------------------------------------------- dimensions

def apply_scd2(dim, changes: DataFrame, key, sk, tracked, type1) -> DataFrame:
    """Returns the full dimension after applying a batch of changes.

    dim:     the current dimension (None on the first run), with sk, key, tracked, type1,
             valid_from, valid_to and is_current
    changes: rows with key, tracked, type1, _change_type and _changed_at, in any order. On the
             first run these are the initial snapshot, with _changed_at = 1900-01-01.

    A new version starts only when a tracked column changes. Type 1 columns take their latest
    value on every version, current or not. A delete closes the current version.
    """
    attrs = tracked + type1
    upserts = changes.where(F.col("_change_type") != "D").select(key, *attrs, F.col("_changed_at").alias("valid_from"))
    deletes = (changes.where(F.col("_change_type") == "D")
               .groupBy(key).agg(F.max("_changed_at").alias("deleted_at")))

    if dim is None:
        closed = None
        events = upserts
    else:
        closed = dim.where(~F.col("is_current"))
        events = dim.where(F.col("is_current")).select(key, *attrs, "valid_from").unionByName(upserts)

    # keep an event only when the tracked columns differ from the previous event of the same key
    w = Window.partitionBy(key).orderBy("valid_from")
    tracked_struct = F.to_json(F.struct(*tracked))
    events = (events.withColumn("_t", tracked_struct)
              .withColumn("_prev", F.lag("_t").over(w))
              .where(F.col("_prev").isNull() | (F.col("_prev") != F.col("_t")))
              .drop("_t", "_prev"))
    events = (events.withColumn("_next", F.lead("valid_from").over(w))
              .withColumn("valid_to", F.coalesce(F.col("_next"), F.lit(OPEN_END).cast("timestamp")))
              .withColumn("is_current", F.col("_next").isNull())
              .drop("_next"))

    full = events if closed is None else closed.drop(sk).unionByName(events)

    # type 1: the latest value of each type 1 column wins on every version of the key
    latest = (upserts.withColumn("_rn", F.row_number().over(Window.partitionBy(key).orderBy(F.col("valid_from").desc())))
              .where("_rn = 1").select(key, *[F.col(c).alias(f"_new_{c}") for c in type1]))
    full = full.join(latest, key, "left")
    for c in type1:
        full = full.withColumn(c, F.coalesce(F.col(f"_new_{c}"), F.col(c))).drop(f"_new_{c}")

    # deletes close the current version
    full = (full.join(deletes, key, "left")
            .withColumn("valid_to", F.when(F.col("is_current") & F.col("deleted_at").isNotNull(), F.col("deleted_at"))
                        .otherwise(F.col("valid_to")))
            .withColumn("is_current", F.col("is_current") & F.col("deleted_at").isNull())
            .drop("deleted_at"))

    full = full.withColumn(sk, F.xxhash64(F.col(key), F.col("valid_from")))
    return full.select(sk, key, *attrs, "valid_from", "valid_to", "is_current")


# ---------------------------------------------------------------- facts

def build_fact_lines(orders, lines, dim_customer, dim_product, stores, order_ids=None) -> DataFrame:
    """One row per order line, with surrogate keys looked up as of the order time.

    Carts are not sales yet, so they are left out. Cancelled and returned orders stay in, with
    is_booked = false, so they can be counted but never add to net sales.
    """
    o = orders.where(F.col("status") != "Cart")
    if order_ids is not None:
        o = o.join(order_ids, "order_id", "left_semi")
    c = dim_customer.select("customer_sk", F.col("customer_id").alias("c_id"),
                            F.col("valid_from").alias("c_from"), F.col("valid_to").alias("c_to"))
    p = dim_product.select("product_sk", F.col("product_id").alias("p_id"), "unit_cost",
                           F.col("valid_from").alias("p_from"), F.col("valid_to").alias("p_to"))
    s = stores.select("store_id", F.col("region").alias("store_region"))

    gross = F.round(F.col("quantity") * F.col("unit_price"), 2)
    rows = (lines.join(o, "order_id")
            .join(c, (F.col("c_id") == F.col("customer_id")) & (F.col("ordered_at") >= F.col("c_from"))
                  & (F.col("ordered_at") < F.col("c_to")), "left")
            .join(p, (F.col("p_id") == F.col("product_id")) & (F.col("ordered_at") >= F.col("p_from"))
                  & (F.col("ordered_at") < F.col("p_to")), "left")
            .join(s, "store_id", "left")
            .withColumn("gross_sales", gross)
            .withColumn("discount_amount", F.round(gross * F.col("discount_pct"), 2))
            .withColumn("net_sales", F.col("gross_sales") - F.col("discount_amount"))
            .withColumn("cost_amount", F.round(F.col("quantity") * F.col("unit_cost"), 2))
            .withColumn("gross_profit", F.col("net_sales") - F.col("cost_amount"))
            .withColumn("is_booked", F.col("status").isin(*BOOKED)))
    return rows.select("order_id", "line_number", F.to_date("ordered_at").alias("order_date"), "ordered_at",
                       "customer_id", "customer_sk", "product_id", "product_sk", "store_id", "store_region",
                       "channel", "status", "is_booked", "quantity", "unit_price", "discount_pct",
                       "gross_sales", "discount_amount", "net_sales", "cost_amount", "gross_profit")


def merge_fact(old_fact, new_rows: DataFrame, affected_order_ids: DataFrame) -> DataFrame:
    """Replaces every line of the affected orders. Orders that were deleted or became carts
    simply have no new rows, so they drop out."""
    if old_fact is None:
        return new_rows
    return old_fact.join(affected_order_ids, "order_id", "left_anti").unionByName(new_rows)


def status_changes(history, order_changes: DataFrame) -> DataFrame:
    """New rows for order_status_history: one per order each time its status actually changed.

    order_changes are captured changes to sales.orders. The time of a change is the source
    row's updated_at, which the database's own trigger keeps, not the time the mirror got it.
    """
    events = (order_changes.where(F.col("_change_type") != "D")
              .select("order_id", "status", F.col("updated_at").alias("changed_at"))
              .dropDuplicates(["order_id", "status", "changed_at"])
              .withColumn("_known", F.lit(False)))
    if history is not None:
        # a change seen again (a full reload, or two diffs that overlap) is not a new change
        events = events.join(history.select("order_id", "status", "changed_at"),
                             ["order_id", "status", "changed_at"], "left_anti")
        last = (history.withColumn("_rn", F.row_number().over(Window.partitionBy("order_id").orderBy(F.col("changed_at").desc())))
                .where("_rn = 1").select("order_id", "status", "changed_at").withColumn("_known", F.lit(True)))
        events = events.unionByName(last)
    w = Window.partitionBy("order_id").orderBy("changed_at", F.col("_known").desc())
    return (events.withColumn("_prev", F.lag("status").over(w))
            .where(~F.col("_known") & (F.col("_prev").isNull() | (F.col("_prev") != F.col("status"))))
            .select("order_id", "status", "changed_at"))


def daily_sales(fact: DataFrame) -> DataFrame:
    return (fact.where("is_booked")
            .groupBy("order_date", "store_region", "channel")
            .agg(F.countDistinct("order_id").alias("orders"),
                 F.sum("quantity").alias("units"),
                 F.round(F.sum("net_sales"), 2).alias("net_sales"),
                 F.round(F.sum("gross_profit"), 2).alias("gross_profit")))


# ---------------------------------------------------------------- the run

def mirror_path(ws, db, table):
    return f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{db}/Tables/sales/{table}"


def gold_path(ws, lh, table):
    return f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Tables/{table}"


def _exists(spark, path):
    try:
        spark.read.format("delta").load(path).limit(0).collect()
        return True
    except Exception:
        return False


def _history(spark, path):
    """version -> commit time of every version the Delta log still has."""
    return {int(r["version"]): r["timestamp"]
            for r in spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "timestamp").collect()}


def _at(spark, path, version):
    return spark.read.format("delta").option("versionAsOf", version).load(path)


def run_once(spark, ws, db, lh):
    """One incremental run. Returns a summary dict that is also appended to gold_cdc_runs."""
    started = spark.sql("SELECT current_timestamp() AS t").collect()[0]["t"]
    state_path = gold_path(ws, lh, "gold_cdc_state")
    state = ({r["table_name"]: r["last_version"] for r in spark.read.format("delta").load(state_path).collect()}
             if _exists(spark, state_path) else {})
    first_run = not state

    captured, new_state, summary = {}, [], {"first_run": first_run}
    for table, keys in TABLES.items():
        path = mirror_path(ws, db, table)
        history = _history(spark, path)
        current = max(history)
        committed = history[current]
        last = state.get(table)
        if last is None:
            snap = spark.read.format("delta").option("versionAsOf", current).load(path)
            changes = (snap.withColumn("_change_type", F.lit("I")).withColumn("_mirror_version", F.lit(current))
                       .withColumn("_mirror_committed_at", F.lit(committed)))
        else:
            parts = []
            for a, b in version_steps(last, current):
                try:
                    d = diff_snapshots(_at(spark, path, a), _at(spark, path, b), keys)
                except Exception:
                    # the old version is older than the Delta log keeps (7 days). Treat every row as
                    # updated: the dimensions only open versions for real changes and the affected
                    # orders are rebuilt, but deletes in that gap are missed.
                    d = _at(spark, path, b).withColumn("_change_type", F.lit("U"))
                parts.append(d.withColumn("_mirror_version", F.lit(b))
                             .withColumn("_mirror_committed_at", F.lit(history.get(b, committed))))
            changes = parts[0] if parts else None
            for p in parts[1:]:
                changes = changes.unionByName(p)
        if changes is not None:
            changes = changes.cache()
            captured[table] = changes
            summary[table] = {r["_change_type"]: r["count"] for r in changes.groupBy("_change_type").count().collect()}
        new_state.append((table, current, committed))

    def changes_of(table):
        return captured.get(table)

    # change log: one row per captured change, the raw material for any later audit
    log_rows = None
    for table, ch in captured.items():
        keys = TABLES[table]
        rows = ch.select(F.lit(table).alias("table_name"),
                         F.concat_ws("|", *[F.col(k).cast("string") for k in keys]).alias("row_key"),
                         "_change_type", "_mirror_version", "_mirror_committed_at",
                         F.to_json(F.struct(*[c for c in ch.columns if not c.startswith("_")])).alias("row_json"))
        log_rows = rows if log_rows is None else log_rows.unionByName(rows)
    if log_rows is not None:
        (log_rows.withColumn("captured_at", F.lit(started))
         .write.format("delta").mode("overwrite" if first_run else "append").save(gold_path(ws, lh, "gold_change_log")))

    # dimensions
    for table, cfg in SCD2.items():
        ch = changes_of(table)
        if ch is None:
            continue
        ch = ch.withColumn("_changed_at", F.lit(FIRST).cast("timestamp") if first_run
                           # the source trigger's updated_at is when the change really happened. A delete
                           # leaves no row behind, so its time is when the mirror applied it.
                           else F.when(F.col("_change_type") == "D", F.col("_mirror_committed_at"))
                           .otherwise(F.coalesce(F.col("updated_at"), F.col("_mirror_committed_at"))))
        dim_name = "dim_customer" if table == "customers" else "dim_product"
        old = None if first_run else spark.read.format("delta").load(gold_path(ws, lh, dim_name))
        new = apply_scd2(old, ch, cfg["key"], cfg["sk"], cfg["tracked"], cfg["type1"]).localCheckpoint()
        new.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_path(ws, lh, dim_name))

    mirror = {t: spark.read.format("delta").load(mirror_path(ws, db, t)) for t in TABLES}
    mirror["stores"].write.format("delta").mode("overwrite").save(gold_path(ws, lh, "dim_store"))

    dim_customer = spark.read.format("delta").load(gold_path(ws, lh, "dim_customer"))
    dim_product = spark.read.format("delta").load(gold_path(ws, lh, "dim_product"))

    # fact: rebuild only the orders that changed
    fact_path = gold_path(ws, lh, "fact_order_lines")
    if first_run:
        fact = build_fact_lines(mirror["orders"], mirror["order_lines"], dim_customer, dim_product, mirror["stores"])
    else:
        ids = None
        for t in ("orders", "order_lines"):
            if changes_of(t) is not None:
                part = changes_of(t).select("order_id")
                ids = part if ids is None else ids.unionByName(part)
        if ids is None:
            fact = spark.read.format("delta").load(fact_path)
        else:
            ids = ids.distinct().localCheckpoint()
            rows = build_fact_lines(mirror["orders"], mirror["order_lines"], dim_customer, dim_product, mirror["stores"], ids)
            fact = merge_fact(spark.read.format("delta").load(fact_path), rows, ids)
            summary["orders_rebuilt"] = ids.count()
    fact = fact.localCheckpoint()
    fact.write.format("delta").mode("overwrite").save(fact_path)
    daily_sales(fact).write.format("delta").mode("overwrite").save(gold_path(ws, lh, "agg_daily_sales"))

    # status history
    if changes_of("orders") is not None:
        hist_path = gold_path(ws, lh, "order_status_history")
        old_hist = None if first_run else spark.read.format("delta").load(hist_path)
        # checkpoint first: counted after the append, the anti-join would see its own rows
        new_hist = status_changes(old_hist, changes_of("orders")).localCheckpoint()
        new_hist.write.format("delta").mode("overwrite" if first_run else "append").save(hist_path)
        summary["status_changes"] = new_hist.count()

    # state and run log
    spark.createDataFrame(new_state, "table_name string, last_version long, committed_at timestamp") \
        .write.format("delta").mode("overwrite").save(state_path)
    finished = spark.sql("SELECT current_timestamp() AS t").collect()[0]["t"]
    summary["seconds"] = round((finished - started).total_seconds(), 1)
    spark.createDataFrame([(started, finished, json.dumps(summary, default=str))],
                          "started_at timestamp, finished_at timestamp, summary string") \
        .write.format("delta").mode("append").save(gold_path(ws, lh, "gold_cdc_runs"))
    return summary
