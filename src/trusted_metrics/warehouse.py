"""Local warehouse with write-audit-publish (SPEC-001 AC-2, AC-3, AC-4).

SQLite stands in for Iceberg locally so the behaviour can be tested anywhere:
  write   -> rows land in a staging table, never in the published table
  audit   -> contract checks; failures go to quarantine with reasons
  publish -> DELETE the ds partition + INSERT in ONE transaction (= Iceberg overwritePartitions)
The production equivalent (Spark + Iceberg) is in jobs/publish_partition_spark.py.
"""
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from .contracts import Contract, validate_batch

ROOT = Path(__file__).resolve().parents[2]
DB_PATH = ROOT / "data" / "warehouse.db"

SQL_TYPES = {"string": "TEXT", "int": "INTEGER", "float": "REAL", "date": "TEXT"}


def connect(path=DB_PATH) -> sqlite3.Connection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path)
    con.executescript("""
    CREATE TABLE IF NOT EXISTS _batches(feed TEXT, ds TEXT, status TEXT, rows INTEGER, contract_version TEXT,
                                        reasons TEXT, loaded_at TEXT);
    CREATE TABLE IF NOT EXISTS _quarantine(feed TEXT, ds TEXT, reasons TEXT, payload TEXT, quarantined_at TEXT);
    """)
    return con


def connect_readonly(path=DB_PATH) -> sqlite3.Connection:
    """Read-only handle for agents: writes fail at the database layer, not just in our code."""
    con = sqlite3.connect(f"file:{Path(path)}?mode=ro", uri=True)
    con.execute("PRAGMA query_only = ON")
    return con


def ensure_table(con, contract: Contract):
    cols = ", ".join(f"{c.name} {SQL_TYPES[c.type]}" for c in contract.columns if not c.pii)
    con.execute(f"CREATE TABLE IF NOT EXISTS {contract.name} ({cols}, _batch_loaded_at TEXT)")


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def write_audit_publish(con, df: pd.DataFrame, contract: Contract, ds: str, loaded_at: str | None = None) -> dict:
    """Returns {"status": "published"|"quarantined", "rows": n, "reasons": [...]}."""
    loaded_at = loaded_at or _now()
    ensure_table(con, contract)
    # WRITE: staging only
    staging = f"_stg_{contract.name}"
    df.to_sql(staging, con, if_exists="replace", index=False)
    # AUDIT
    staged = pd.read_sql(f"SELECT * FROM {staging}", con)
    reasons = validate_batch(staged, contract, ds)
    con.execute(f"DROP TABLE IF EXISTS {staging}")
    if reasons:
        with con:
            con.execute("INSERT INTO _quarantine VALUES (?,?,?,?,?)",
                        (contract.name, ds, json.dumps(reasons), staged.head(50).to_json(orient="records"), loaded_at))
            con.execute("INSERT INTO _batches VALUES (?,?,?,?,?,?,?)",
                        (contract.name, ds, "quarantined", len(staged), contract.version, json.dumps(reasons), loaded_at))
        return {"status": "quarantined", "rows": len(staged), "reasons": reasons}
    # PUBLISH: drop PII, replace exactly this partition atomically
    out = staged[contract.published_columns].copy()
    for c in contract.columns:
        if c.type == "int" and c.name in out:
            out[c.name] = out[c.name].astype("int64")
    out["_batch_loaded_at"] = loaded_at
    cols = list(out.columns)
    placeholders = ",".join("?" * len(cols))
    rows = [tuple(None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in r)
            for r in out.itertuples(index=False)]
    with con:  # one transaction: readers see the old partition or the new one, never a mix
        con.execute(f"DELETE FROM {contract.name} WHERE {contract.partition_key} = ?", (ds,))
        con.executemany(f"INSERT INTO {contract.name} ({','.join(cols)}) VALUES ({placeholders})", rows)
        con.execute("INSERT INTO _batches VALUES (?,?,?,?,?,?,?)",
                    (contract.name, ds, "published", len(out), contract.version, "[]", loaded_at))
    return {"status": "published", "rows": len(out), "reasons": []}


def partition_fingerprint(con, table: str, ds: str) -> list[tuple]:
    """Sorted rows of a partition without load metadata, to prove reruns are idempotent."""
    cols = [r[1] for r in con.execute(f"PRAGMA table_info({table})") if r[1] != "_batch_loaded_at"]
    return sorted(con.execute(f"SELECT {','.join(cols)} FROM {table} WHERE ds = ?", (ds,)).fetchall())
