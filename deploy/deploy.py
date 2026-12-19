"""Deploys the whole project from a Fabric notebook, with the notebook's own identity.

    import requests
    exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-mirroring-cdc/main/deploy/deploy.py").text)
    r = deploy()

What deploy() does, and why each step is safe to run again:
  1. creates the workspace "Meridian Mirroring (CDC)" on the notebook's capacity, if missing
  2. creates the Fabric SQL database sqldb_ops (Fabric starts mirroring it to OneLake at once)
     and the lakehouse lh_gold
  3. runs source/sql/*.sql in order (every statement is create-if-missing or CREATE OR ALTER)
  4. seeds the database from source/seed.py, only when sales.orders is empty
  5. adds OneLake shortcuts in lh_gold to each mirrored table, when the identity is allowed to
     (a notebook token is not, so gold reads the mirror's OneLake paths directly)
  6. creates the notebook nb_cdc_to_gold, which runs gold/cdc_gold.py once per call

Helpers for the demo: measure_latency(), simulate(), run_gold() and wait_for_mirror().
No secrets: REST calls and the SQL connection use the notebook's Entra token.
"""
import base64
import json
import struct
import time
import types

import requests

REPO = "isaactony/meridian-mirroring-cdc"
WORKSPACE_NAME = "Meridian Mirroring (CDC)"
SQL_DATABASE = "sqldb_ops"
LAKEHOUSE = "lh_gold"
NOTEBOOK = "nb_cdc_to_gold"
MIRRORED = ["stores", "customers", "products", "orders", "order_lines", "heartbeat"]


# ---------------------------------------------------------------- files from GitHub

def _raw(path, ref):
    r = requests.get(f"https://raw.githubusercontent.com/{REPO}/{ref}/{path}", timeout=60)
    r.raise_for_status()
    return r.text


def sql_files(ref="main"):
    r = requests.get(f"https://api.github.com/repos/{REPO}/contents/source/sql?ref={ref}", timeout=60)
    r.raise_for_status()
    return [(f["name"], _raw(f"source/sql/{f['name']}", ref))
            for f in sorted(r.json(), key=lambda f: f["name"]) if f["name"].endswith(".sql")]


def load_module(name, path, ref="main", extra=None):
    """Loads one of the repo's Python files as a module, so the notebook runs the committed code."""
    module = types.ModuleType(name)
    module.__dict__.update(extra or {})
    exec(compile(_raw(path, ref), path, "exec"), module.__dict__)
    return module


def split_batches(sql_text):
    """Splits a script on lines that hold only GO, the way SSMS and sqlcmd do."""
    batches, current = [], []
    for line in sql_text.splitlines():
        if line.strip().upper() == "GO":
            batches.append("\n".join(current))
            current = []
        else:
            current.append(line)
    batches.append("\n".join(current))
    return [b for b in batches if any(ln.strip() and not ln.strip().startswith("--") for ln in b.splitlines())]


# ---------------------------------------------------------------- Fabric items

def _client():
    import sempy.fabric as fabric
    return fabric, fabric.FabricRestClient()


def _wait(client, response, what):
    if response.status_code == 202:
        location = response.headers.get("Location")
        for _ in range(120):
            time.sleep(5)
            token = notebookutils.credentials.getToken("pbi")  # noqa: F821 (exists inside Fabric)
            status = requests.get(location, headers={"Authorization": f"Bearer {token}"}).json().get("status")
            if status in ("Succeeded", "Failed"):
                if status == "Failed":
                    raise RuntimeError(f"creating {what} failed")
                return
    elif response.status_code >= 300:
        raise RuntimeError(f"creating {what}: HTTP {response.status_code} {response.text[:300]}")


def ensure_workspace(client, fabric):
    for w in client.get("/v1/workspaces").json()["value"]:
        if w["displayName"] == WORKSPACE_NAME:
            return w["id"]
    capacity = client.get(f"/v1/workspaces/{fabric.get_workspace_id()}").json()["capacityId"]
    return client.post("/v1/workspaces", json={
        "displayName": WORKSPACE_NAME, "capacityId": capacity,
        "description": "Meridian Retail order system in a Fabric SQL database, mirrored to OneLake, with an incremental gold layer"
    }).json()["id"]


def ensure_item(client, ws, kind, name, endpoint, body=None):
    def find():
        hits = [i for i in client.get(f"/v1/workspaces/{ws}/items?type={kind}").json()["value"] if i["displayName"] == name]
        return hits[0]["id"] if hits else None
    if not find():
        _wait(client, client.post(f"/v1/workspaces/{ws}/{endpoint}", json=body or {"displayName": name}), name)
    for _ in range(60):
        item = find()
        if item:
            return item
        time.sleep(5)
    raise RuntimeError(f"{name} did not appear")


def ensure_shortcuts(client, ws, lh, db):
    existing = {s["name"] for s in client.get(f"/v1/workspaces/{ws}/items/{lh}/shortcuts").json().get("value", [])}
    for table in MIRRORED:
        name = f"ops_{table}"
        if name not in existing:
            client.post(f"/v1/workspaces/{ws}/items/{lh}/shortcuts", json={
                "path": "Tables", "name": name,
                "target": {"oneLake": {"workspaceId": ws, "itemId": db, "path": f"Tables/sales/{table}"}}})


def notebook_definition(ws, db, lh, ref):
    code = _raw("gold/cdc_gold.py", ref)
    run = (f'WS, DB, LH = "{ws}", "{db}", "{lh}"\n'
           "summary = run_once(spark, WS, DB, LH)\n"
           "print(json.dumps(summary, indent=2, default=str))")
    def cell(src):
        return {"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None,
                "source": src.splitlines(keepends=True)}
    nb = {"nbformat": 4, "nbformat_minor": 5, "cells": [
        {"cell_type": "markdown", "metadata": {}, "source": [
            "# Mirror to gold, incrementally\n",
            f"Generated by deploy/deploy.py from github.com/{REPO} at `{ref}`. Edit the repo, not this notebook.\n"]},
        cell(code), cell(run)],
        "metadata": {"language_info": {"name": "python"},
                     "dependencies": {"lakehouse": {"default_lakehouse": lh, "default_lakehouse_name": LAKEHOUSE,
                                                    "default_lakehouse_workspace_id": ws}}}}
    payload = base64.b64encode(json.dumps(nb).encode()).decode()
    return {"format": "ipynb", "parts": [{"path": "notebook-content.ipynb", "payload": payload, "payloadType": "InlineBase64"}]}


def ensure_notebook(client, ws, db, lh, ref):
    definition = notebook_definition(ws, db, lh, ref)
    hits = [i for i in client.get(f"/v1/workspaces/{ws}/items?type=Notebook").json()["value"] if i["displayName"] == NOTEBOOK]
    if hits:
        _wait(client, client.post(f"/v1/workspaces/{ws}/notebooks/{hits[0]['id']}/updateDefinition",
                                  json={"definition": definition}), NOTEBOOK)
        return hits[0]["id"]
    return ensure_item(client, ws, "Notebook", NOTEBOOK, "notebooks", {"displayName": NOTEBOOK, "definition": definition})


def run_notebook(client, ws, nb, timeout_s=1800):
    """Runs nb_cdc_to_gold as a Fabric job and waits for it."""
    r = client.post(f"/v1/workspaces/{ws}/items/{nb}/jobs/instances?jobType=RunNotebook")
    location = r.headers["Location"]
    started = time.time()
    while time.time() - started < timeout_s:
        time.sleep(15)
        token = notebookutils.credentials.getToken("pbi")  # noqa: F821
        job = requests.get(location, headers={"Authorization": f"Bearer {token}"}).json()
        if job.get("status") in ("Completed", "Failed", "Cancelled"):
            return job.get("status"), round(time.time() - started), job.get("failureReason")
    return "Timeout", timeout_s, None


# ---------------------------------------------------------------- the source database

def connect(server, database):
    import pyodbc
    token = notebookutils.credentials.getToken("https://database.windows.net/").encode("utf-16-le")  # noqa: F821
    packed = struct.pack(f"<I{len(token)}s", len(token), token)
    return pyodbc.connect(f"Driver={{ODBC Driver 18 for SQL Server}};Server={server};Database={database};Encrypt=yes;",
                          attrs_before={1256: packed}, autocommit=True)


def run_script(conn, name, text):
    cur = conn.cursor()
    batches = split_batches(text)
    for i, batch in enumerate(batches, 1):
        try:
            cur.execute(batch)
            while cur.nextset():
                pass
        except Exception as e:
            raise RuntimeError(f"{name}, batch {i}: {e}") from e
    print(f"  {name}: {len(batches)} batches")


def seed_database(conn, seed_module):
    cur = conn.cursor()
    if cur.execute("SELECT COUNT(*) FROM sales.orders").fetchone()[0] > 0:
        print("  seed: skipped, sales.orders already has rows")
        return False
    data = seed_module.build()
    cur.fast_executemany = True
    for table in seed_module.LOAD_ORDER:
        cols = seed_module.COLUMNS[table]
        sql = f"INSERT INTO sales.{table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
        rows = data[table]
        for i in range(0, len(rows), 5000):
            cur.executemany(sql, rows[i:i + 5000])
        print(f"  seed: {table} {len(rows)} rows")
    cur.execute("EXEC sales.usp_beat @sequence_no = 0")
    return True


def query(conn, sql, *params):
    cur = conn.cursor()
    cur.execute(sql, *params)
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


# ---------------------------------------------------------------- watching the mirror

def mirror_path(ws, db, table):
    return f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{db}/Tables/sales/{table}"


def wait_for_mirror(ws, db, tables=MIRRORED, timeout_s=600):
    """Waits until every source table has a Delta copy in OneLake."""
    started = time.time()
    missing = list(tables)
    while missing and time.time() - started < timeout_s:
        for t in list(missing):
            try:
                spark.read.format("delta").load(mirror_path(ws, db, t)).limit(1).collect()  # noqa: F821
                missing.remove(t)
            except Exception:
                pass
        if missing:
            time.sleep(10)
    return round(time.time() - started), missing


def measure_latency(conn, ws, db, samples=10, poll_s=1.0, timeout_s=300):
    """Writes a new heartbeat at the source and times how long it takes to show up in OneLake.

    The time is measured from the commit at the source to the moment a Spark read of the mirrored
    Delta table returns the new value, so it includes the read itself (about a second).
    """
    cur = conn.cursor()
    path = mirror_path(ws, db, "heartbeat")
    start_seq = cur.execute("SELECT ISNULL(MAX(sequence_no), 0) FROM sales.heartbeat").fetchone()[0]
    results = []
    for n in range(start_seq + 1, start_seq + 1 + samples):
        cur.execute("EXEC sales.usp_beat @sequence_no = ?", n)
        written = time.time()
        while time.time() - written < timeout_s:
            row = spark.read.format("delta").load(path).collect()  # noqa: F821
            if row and row[0]["sequence_no"] == n:
                results.append(round(time.time() - written, 1))
                break
            time.sleep(poll_s)
        else:
            results.append(None)
        time.sleep(5)
    seen = sorted(r for r in results if r is not None)
    stats = {"samples": results}
    if seen:
        stats.update(min=seen[0], median=seen[len(seen) // 2], p90=seen[min(len(seen) - 1, int(len(seen) * 0.9))], max=seen[-1])
    return stats


def simulate(conn, n_events=300, seed=7, ref="main", pause_s=0.0):
    seed_module = load_module("seed", "source/seed.py", ref)
    import sys
    sys.modules["seed"] = seed_module
    sim = load_module("simulator", "source/simulator.py", ref)
    return sim.run(conn.cursor(), n_events=n_events, seed=seed, pause_s=pause_s)


# ---------------------------------------------------------------- everything

def deploy(ref="main", seed=True):
    fabric, client = _client()
    ws = ensure_workspace(client, fabric)
    db = ensure_item(client, ws, "SQLDatabase", SQL_DATABASE, "sqlDatabases")
    lh = ensure_item(client, ws, "Lakehouse", LAKEHOUSE, "lakehouses")
    props = client.get(f"/v1/workspaces/{ws}/sqlDatabases/{db}").json()["properties"]
    print("workspace", ws, "\nsql database", db, props["databaseName"], "\nlakehouse", lh)

    conn = connect(props["serverFqdn"], props["databaseName"])
    for name, text in sql_files(ref):
        run_script(conn, name, text)
    if seed:
        seed_database(conn, load_module("seed", "source/seed.py", ref))

    waited, missing = wait_for_mirror(ws, db)
    print(f"mirror: all tables in OneLake after {waited}s" if not missing else f"mirror: still missing {missing}")
    try:
        ensure_shortcuts(client, ws, lh, db)
    except Exception as e:  # the notebook's token has no shortcut scope; gold reads the mirror paths directly
        print("shortcuts: skipped,", str(e).split("\n")[0][:120])
    nb = ensure_notebook(client, ws, db, lh, ref)
    print("notebook", nb)
    return {"workspace": ws, "sql_database": db, "lakehouse": lh, "notebook": nb,
            "server": props["serverFqdn"], "database": props["databaseName"], "conn": conn, "client": client}


def run_gold(r):
    """Runs nb_cdc_to_gold once as a job and returns (status, seconds, failure)."""
    return run_notebook(r["client"], r["workspace"], r["notebook"])
