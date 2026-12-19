"""The deploy script's pure helpers, and the SQL scripts it runs."""
import glob
import os

from deploy import split_batches

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_split_on_go_lines_only():
    text = "CREATE TABLE a (x int);\nGO\n-- comment only\nGO\nSELECT 'GO' AS word;\n  go  \nSELECT 1"
    assert split_batches(text) == ["CREATE TABLE a (x int);", "SELECT 'GO' AS word;", "SELECT 1"]


def test_every_script_is_rerunnable():
    """Each object is created only if missing, or with CREATE OR ALTER, so deploy can run again."""
    for path in sorted(glob.glob(os.path.join(ROOT, "source", "sql", "*.sql"))):
        for batch in split_batches(open(path).read()):
            code = "\n".join(line for line in batch.splitlines() if not line.strip().startswith("--")).upper()
            if "CREATE TABLE" in code or "CREATE SEQUENCE" in code or "CREATE SCHEMA" in code:
                assert "IF NOT EXISTS" in code or "IS NULL" in code, (path, code[:80])
            for kind in ("PROCEDURE", "TRIGGER", "VIEW"):
                if f"CREATE {kind}" in code:
                    raise AssertionError(f"{path}: use CREATE OR ALTER {kind}")


def test_schema_avoids_types_mirroring_skips():
    text = open(os.path.join(ROOT, "source", "sql", "010_schema.sql")).read().lower()
    code = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    for bad in ("rowversion", "timestamp ", "sql_variant", " xml", "datetime2(7)", "datetime2 "):
        assert bad not in code, bad
