# Meridian Retail: mirroring an operational database into Microsoft Fabric

Most data platforms start with a production database somebody else owns. This project shows the full path out of one, on Microsoft Fabric, with no ingestion pipeline at all:

1. **An operational database.** A Fabric SQL database (`sqldb_ops`) holds Meridian Retail's order system: stores, customers, products, orders and order lines, with enforced keys, foreign keys, CHECK constraints, triggers and the stored procedures the app calls.
2. **Mirroring.** Fabric replicates every table to OneLake as Delta, on its own, about 25 seconds after each commit.
3. **Change capture.** The mirror only holds the current state and has no change data feed, so the gold job reads the Delta log instead. It diffs one table version against the next on the primary key and turns the difference into inserts, updates and deletes.
4. **Gold.** Those changes feed SCD2 dimensions, a fact table rebuilt only for the orders that changed, an order status history and a daily sales aggregate, all in the lakehouse `lh_gold`.

Gold reconciles with the source database to the penny after every run.

![Architecture](images/00_architecture.png)

## What is in the repo

| Path | What it is |
| --- | --- |
| `source/sql/010_schema.sql` | The OLTP schema. Every table has a primary key and avoids the types mirroring skips (`rowversion`, `datetime2(7)`, `xml`, `sql_variant`). |
| `source/sql/020_app_procedures.sql` | The app's stored procedures: place an order, move it through its life cycle, move a customer, fix an email, change a price, purge abandoned carts, write a heartbeat. |
| `source/seed.py` | Deterministic starting data: 12 stores, 1,500 customers, 120 products, 12,000 orders and 25,948 order lines over six months. |
| `source/simulator.py` | Plays the order application through the stored procedures, with a weighted mix of actions. |
| `gold/cdc_gold.py` | The gold layer. Pure DataFrame functions for the diff, SCD2, fact rebuild and status history, plus `run_once()` which runs one incremental pass. |
| `deploy/deploy.py` | Builds everything from a Fabric notebook with the notebook's own identity. |
| `tests/` | Spark tests for the change capture and SCD2 logic, plus checks on the seed, simulator and SQL scripts. |

## Run it

In any Fabric notebook on a workspace with capacity:

```python
import requests
exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-mirroring-cdc/main/deploy/deploy.py").text)
r = deploy()                          # workspace, SQL database, schema, seed, lakehouse, gold notebook
print(measure_latency(r["conn"], r["workspace"], r["sql_database"], samples=6))
print(run_gold(r))                    # first run: full snapshot into gold
print(simulate(r["conn"], n_events=400))
print(run_gold(r))                    # incremental run: only what changed
```

`deploy()` can run again at any time. Every script is create-if-missing or `CREATE OR ALTER`, the seed only runs on an empty database, and the gold notebook is updated in place.

## How the change capture works

Mirroring writes a new Delta version each time it applies a batch of source changes. Version 0 is the initial snapshot, version 1 a `ReplaceTable`, and every later version a `Merge`. Change data feed is off on mirrored tables (`delta.enableChangeDataFeed = false`) and they are read-only, so it cannot be switched on.

So each run of `nb_cdc_to_gold` does this for every table:

1. Read the last processed version from `gold_cdc_state`.
2. For each version after it, read version N−1 and version N with time travel, hash the non-key columns, and full-outer-join on the primary key. A missing old row is an insert, a missing new row is a delete, and a different hash is an update. If more than 20 versions piled up, it compares only the two ends.
3. Append every change to `gold_change_log`, with the mirror version and its commit time.
4. Apply the changes:
   * `dim_customer` and `dim_product` are SCD2. A change to a tracked column (city, region, segment for customers; list price and category for products) closes the current version and opens a new one at the source row's `updated_at`. A change to a type 1 column (email, name, SKU, cost) corrects every version in place. A delete closes the current version.
   * `fact_order_lines` deletes and re-inserts only the orders whose `orders` or `order_lines` rows changed. Surrogate keys are looked up as of the order time, so an old order keeps the city its customer lived in when they bought.
   * `order_status_history` gets one row per real status change, timed by the source trigger's `updated_at`.
   * `agg_daily_sales` is rebuilt from the fact.
5. Save the new versions to `gold_cdc_state` and a summary to `gold_cdc_runs`.

## Results

### Mirroring latency

`measure_latency()` writes a heartbeat row at the source and polls the mirrored Delta table until the new value is visible.

| | Seconds |
| --- | --- |
| min | 24.3 |
| median | 25.2 |
| p90 / max | 40.9 |

All six tables were in OneLake within 13 seconds of the schema being created, and the 12,000 seeded orders matched row for row.

![Deploy, latency and the first gold run](images/03_deploy_latency_first_gold.png)

### Gold reconciles with the source

Booked net sales (Placed, Shipped and Delivered orders) computed in T-SQL on the source and in Spark on gold:

| Moment | Source | Gold | Booked lines |
| --- | --- | --- | --- |
| After the first gold run | £7,905,576.66 | £7,905,576.66 | 23,754 |
| After 400 simulated app events and one incremental run | £7,995,905.07 | £7,995,905.07 | 24,025 |

The incremental run picked up 37 customer updates, 19 product updates, 186 new orders, 45 order updates and 318 new order lines, and rebuilt 231 orders in the fact. 20 customers who moved now have two versions in `dim_customer`, while the 16 email fixes changed the existing version without opening a new one.

![The incremental run reconciled](images/05_incremental_run_reconciled.png)

### Watching single changes arrive, including deletes

To see each kind of change on its own, the second round waits for the mirror between steps: one order placed, five carts opened, the order shipped, then delivered, then the carts purged with a hard `DELETE`.

| Change at the source | Visible in OneLake after |
| --- | --- |
| Insert one order | 11.3 s |
| Insert five carts | 15.0 s |
| Update to Shipped | 30.0 s |
| Update to Delivered | 29.9 s |
| Delete the carts | 29.4 s |

The mirror's own commits land on a 15 to 30 second cycle (03:34:44, 03:34:59, 03:35:29, 03:35:59, 03:36:29), which is where those numbers come from.

![Changes arriving one by one](images/04_watch_changes_arrive.png)

The next gold run found 6 inserted orders, 2 updated, 8 deleted, 12 new and 17 deleted order lines, rebuilt 9 orders and wrote 8 status changes. `gold_change_log` shows every change with the mirror version that carried it:

![The change log, deletes included](images/06_change_log_with_deletes.png)

Order 1000223 has its whole life in `order_status_history`, timed by the source database, the purged carts are gone from the fact, and gold still matches the source: £7,996,593.57 over 24,027 booked lines.

![Status history and the reconciliation](images/07_status_history_reconciled.png)

### In Fabric

The workspace holds four items: the SQL database (with its SQL analytics endpoint), the gold lakehouse and the gold notebook.

![Workspace items](images/01_workspace_items.png)

The SQL database's Replication tab shows mirroring running for every table, with the rows replicated so far.

![Replication monitor](images/02_replication_monitor.png)

The same orders seen at the source, in the SQL database's query editor. The carts 1000224 to 1000228 are gone because the app purged them.

![The source database](images/08_source_query.png)

And the gold tables in `lh_gold`.

![Gold tables](images/09_lh_gold_tables.png)

## Things I learned about mirroring

* **It batches.** The 400 simulated events took 3 seconds and landed as a single `Merge` per table. An order that went from Placed to Shipped inside one batch only ever shows up as Shipped, and a cart opened and purged inside one batch never shows up at all. Change capture from the mirror sees what the mirror saw, not every commit. If you need every intermediate state, the source has to keep it (an audit table, temporal tables or CDC on the source).
* **There is no change data feed.** Mirrored tables are read-only and CDF is off, so incremental processing has to come from the Delta log with time travel.
* **The Delta log is the retention limit.** Mirrored tables keep 7 days of log (`delta.logRetentionDuration = 168 hours`). A gold job that does not run for a week falls back to treating every row as updated, which keeps the dimensions right but misses deletes in that gap.
* **Types matter.** `rowversion` and `datetime2(7)` columns are left out of the mirror, and tables without a primary key are not mirrored at all, so the schema uses `datetime2(3)` and keys everywhere.
* **Shortcuts need more than a notebook token.** Creating OneLake shortcuts through the REST API from a notebook returns `403 InsufficientScopes`, so `deploy()` treats them as optional and gold reads the mirror's OneLake paths directly.
* **Diffing every version has a cost.** Each version step reads the table twice. That is fine at this size (the incremental runs took 2.5 to 6 minutes as Fabric jobs, most of it Spark start-up and per-step overhead), but a busy table should be diffed only at its two ends, which `MAX_VERSION_STEPS` controls.
* **Collation differs from the Warehouse.** The SQL database is `SQL_Latin1_General_CP1_CI_AS` (case-insensitive), unlike a Fabric Warehouse.

## CI

GitHub Actions runs `ruff`, checks every SQL script splits into batches and is re-runnable, and runs the Spark tests on a local Spark session.
