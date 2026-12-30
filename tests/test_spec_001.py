"""One test (or group) per acceptance criterion in specs/SPEC-001-bring-your-own-metrics.md."""
import asyncio
import json
import sqlite3
from datetime import datetime

import mcp
import pandas as pd
import pytest
from pydantic import ValidationError

from trusted_metrics import observability as obs
from trusted_metrics.agent_eval import evaluate, gate
from trusted_metrics.contracts import Contract, check_evolution, load_all, validate_batch
from trusted_metrics.mcp_server import build_server
from trusted_metrics.pipeline import run
from trusted_metrics.semantic import QueryError, build_query, load_metrics
from trusted_metrics.warehouse import connect, connect_readonly, partition_fingerprint, write_audit_publish

DS = "2026-11-01"


@pytest.fixture(scope="session")
def contracts():
    return load_all()


@pytest.fixture(scope="session")
def built(tmp_path_factory):
    """Full 45-day pipeline into a temp DB (same data the committed golden set was built from)."""
    d = tmp_path_factory.mktemp("wh")
    db = d / "wh.db"
    summary = run(db_path=db, landing=d / "landing")
    return db, summary


def sales(ds=DS, n_regions=4):
    rows = []
    for r in ["AMER", "EMEA", "APAC", "LATAM"][:n_regions]:
        for p in ["Sales Cloud", "Agentforce"]:
            rows.append({"ds": ds, "region": r, "product": p, "bookings_usd": 1000.0, "deals": 2,
                         "owner_email": "rep@example.com"})
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- AC-1 contracts load and validate
def test_ac1_all_contracts_load(contracts):
    assert set(contracts) == {"sales_bookings", "support_cases", "agent_usage"}
    c = contracts["sales_bookings"]
    assert c.partition_key == "ds" and c.freshness_hours == 30 and c.owner


@pytest.mark.parametrize("bad", [
    {"version": "1.0"},                       # not semver
    {"primary_key": ["ds", "nope"]},          # key not a column
    {"name": "Bad-Name"},                     # invalid table name
    {"freshness_hours": 0},
])
def test_ac1_invalid_contracts_rejected(contracts, bad):
    raw = contracts["sales_bookings"].model_dump() | bad
    with pytest.raises(ValidationError):
        Contract.model_validate(raw)


def test_ac1_pii_cannot_be_primary_key(contracts):
    raw = contracts["sales_bookings"].model_dump()
    raw["primary_key"] = ["ds", "owner_email"]
    with pytest.raises(ValidationError):
        Contract.model_validate(raw)


# ---------------------------------------------------------------- AC-2 bad batches never publish
@pytest.mark.parametrize("mutate,expect", [
    (lambda d: d.drop(columns=["deals"]), "missing columns"),
    (lambda d: d.rename(columns={"deals": "deal_count"}), "missing columns"),
    (lambda d: d.assign(bookings_usd=["x"] + [1.0] * (len(d) - 1)), "non-numeric"),
    (lambda d: d.assign(region=[None] + ["AMER"] * (len(d) - 1)), "nulls"),
    (lambda d: d.assign(bookings_usd=[-1.0] + [1.0] * (len(d) - 1)), "below"),
    (lambda d: d.assign(region=["MARS"] + list(d.region[1:])), "not allowed"),
    (lambda d: pd.concat([d, d.iloc[[0]]]), "duplicate"),
    (lambda d: d.assign(ds="2026-11-02"), "outside partition"),
    (lambda d: d.assign(deals=[1.5] + [2] * (len(d) - 1)), "non-integer"),
])
def test_ac2_violations_quarantined(tmp_path, contracts, mutate, expect):
    con = connect(tmp_path / "w.db")
    c = contracts["sales_bookings"]
    write_audit_publish(con, sales(), c, DS)
    before = partition_fingerprint(con, c.name, DS)
    res = write_audit_publish(con, mutate(sales()), c, DS)
    assert res["status"] == "quarantined"
    assert any(expect in r for r in res["reasons"]), res["reasons"]
    assert partition_fingerprint(con, c.name, DS) == before  # last good data still served
    q = con.execute("SELECT reasons FROM _quarantine WHERE feed=? AND ds=?", (c.name, DS)).fetchone()
    assert expect in q[0]


def test_ac2_pipeline_quarantines_every_injected_problem(built):
    _, s = built
    q = {(b["feed"], b["ds"]) for b in s["quarantined"]}
    assert q == {("sales_bookings", "2026-11-11"), ("support_cases", "2026-11-21"), ("agent_usage", "2026-11-26")}


# ---------------------------------------------------------------- AC-3 atomic, idempotent partition replace
def test_ac3_rerun_is_idempotent_and_other_partitions_untouched(tmp_path, contracts):
    con = connect(tmp_path / "w.db")
    c = contracts["sales_bookings"]
    write_audit_publish(con, sales("2026-11-01"), c, "2026-11-01")
    write_audit_publish(con, sales("2026-11-02"), c, "2026-11-02")
    other = partition_fingerprint(con, c.name, "2026-11-02")
    first = partition_fingerprint(con, c.name, "2026-11-01")
    for _ in range(3):
        write_audit_publish(con, sales("2026-11-01"), c, "2026-11-01")
    assert partition_fingerprint(con, c.name, "2026-11-01") == first
    assert partition_fingerprint(con, c.name, "2026-11-02") == other
    # a corrected rerun with fewer rows replaces, never appends
    write_audit_publish(con, sales("2026-11-01", n_regions=2), c, "2026-11-01")
    assert len(partition_fingerprint(con, c.name, "2026-11-01")) == 4


def test_ac3_failed_publish_rolls_back(tmp_path, contracts, monkeypatch):
    """If the insert dies halfway, the old partition must survive (one transaction)."""
    con = connect(tmp_path / "w.db")
    c = contracts["sales_bookings"]
    write_audit_publish(con, sales(), c, DS)
    before = partition_fingerprint(con, c.name, DS)

    real = con.executemany

    def exploding(sql, rows):
        if sql.startswith("INSERT INTO sales_bookings"):
            real(sql, list(rows)[:1])
            raise RuntimeError("disk full")
        return real(sql, rows)

    wrapper = _ConProxy(con, exploding)
    with pytest.raises(RuntimeError):
        write_audit_publish(wrapper, sales(), c, DS)
    assert partition_fingerprint(con, c.name, DS) == before


class _ConProxy:
    def __init__(self, con, executemany):
        self._con, self._em = con, executemany

    def executemany(self, *a):
        return self._em(*a)

    def __enter__(self):
        return self._con.__enter__()

    def __exit__(self, *a):
        return self._con.__exit__(*a)

    def __getattr__(self, k):
        return getattr(self._con, k)


def test_ac3_backfill_of_late_file(built):
    db, s = built
    assert any(b["status"] == "missing" and b["ds"] == "2026-12-01" for b in s["missing"])
    con = sqlite3.connect(db)
    assert con.execute("SELECT COUNT(*) FROM sales_bookings WHERE ds='2026-12-01'").fetchone()[0] == 16


# ---------------------------------------------------------------- AC-4 PII never published
def test_ac4_pii_column_not_in_published_table(built):
    db, _ = built
    cols = [r[1] for r in sqlite3.connect(db).execute("PRAGMA table_info(sales_bookings)")]
    assert "owner_email" not in cols and "bookings_usd" in cols


# ---------------------------------------------------------------- AC-5 schema evolution
def _evolve(c, version, **col_changes):
    raw = c.model_dump()
    raw["version"] = version
    for name, change in col_changes.items():
        if change is None:
            raw["columns"] = [x for x in raw["columns"] if x["name"] != name]
        else:
            raw["columns"] = [x | change if x["name"] == name else x for x in raw["columns"]]
    return Contract.model_validate(raw)


def test_ac5_breaking_change_needs_major_bump(contracts):
    c = contracts["sales_bookings"]
    assert check_evolution(c, _evolve(c, "1.1.0", owner_email=None))              # removed column
    assert check_evolution(c, _evolve(c, "1.1.0", deals={"type": "float"}))        # type change
    assert check_evolution(c, _evolve(c, "1.1.0", owner_email={"nullable": False}))  # became required
    assert check_evolution(c, _evolve(c, "2.0.0", owner_email=None)) == []         # ok with major bump


def test_ac5_additive_change_is_minor(contracts):
    c = contracts["sales_bookings"]
    raw = c.model_dump()
    raw["version"] = "1.1.0"
    raw["columns"].append({"name": "channel", "type": "string", "nullable": True})
    assert check_evolution(c, Contract.model_validate(raw)) == []


# ---------------------------------------------------------------- AC-6 observability
def test_ac6_completeness_and_drift_alerts_fire(built):
    _, s = built
    alerts = [a["alert"] for a in s["alerts"]]
    assert any("[COMPLETENESS] support_cases 2026-12-11" in a for a in alerts)
    drift_days = sorted({a["ds"] for a in s["alerts"] if "agent_usage.avg_latency_ms" in a["alert"]})
    assert drift_days and drift_days[0] >= "2026-12-06"   # never before the shift starts
    assert drift_days[0] <= "2026-12-08"                  # caught within 3 days


def test_ac6_no_false_drift_alerts_on_stable_metrics(built):
    _, s = built
    false = [a for a in s["alerts"] if "[DRIFT]" in a["alert"] and "agent_usage.avg_latency_ms" not in a["alert"]]
    assert false == []


def test_ac6_freshness_breach(built, contracts):
    db, _ = built
    con = connect_readonly(db)
    late = obs.freshness(con, contracts["agent_usage"], datetime(2026, 12, 20, 6))
    ok = obs.freshness(con, contracts["agent_usage"], datetime(2026, 12, 16, 6))
    assert ok["ok"] and not late["ok"] and late["lag_hours"] > 30


def test_ac6_psi_basics():
    import numpy as np
    rng = np.random.default_rng(0)
    a = rng.normal(0, 1, 2000)
    assert obs.psi(a, rng.normal(0, 1, 2000)) < 0.1
    assert obs.psi(a, rng.normal(1.5, 1, 2000)) > 0.25


# ---------------------------------------------------------------- AC-7 governed, read-only MCP
METRICS = load_metrics()


@pytest.mark.parametrize("kwargs,msg", [
    (dict(role="support_analyst", metric="bookings_usd"), "not available for role"),
    (dict(role="exec", metric="owner_email"), "not available"),
    (dict(role="exec", metric="bookings_usd", group_by=["owner_email"]), "not allowed"),
    (dict(role="exec", metric="bookings_usd", group_by=["region; DROP TABLE x"]), "not allowed"),
    (dict(role="exec", metric="bookings_usd", filters={"region": "x' OR '1'='1"}), "rejected"),
    (dict(role="exec", metric="bookings_usd", start="yesterday"), "YYYY-MM-DD"),
    (dict(role="admin", metric="bookings_usd"), "unknown role"),
])
def test_ac7_semantic_layer_rejects(kwargs, msg):
    args = dict(start="2026-11-01", end="2026-11-07") | kwargs
    with pytest.raises(QueryError, match=msg):
        build_query(METRICS, args.pop("role"), args.pop("metric"), args.pop("start"), args.pop("end"), **args)


def test_ac7_values_are_bound_parameters_and_rows_capped():
    sql, params = build_query(METRICS, "exec", "bookings_usd", "2026-11-01", "2026-11-07",
                              group_by=["region"], filters={"product": "Agentforce"}, limit=10_000)
    assert "Agentforce" not in sql and "Agentforce" in params and sql.endswith("LIMIT 200")


def test_ac7_readonly_connection_cannot_write(built):
    db, _ = built
    con = connect_readonly(db)
    with pytest.raises(sqlite3.OperationalError):
        con.execute("DELETE FROM sales_bookings")


def test_ac7_mcp_tools_role_scoping_and_audit(built, tmp_path):
    db, _ = built
    audit = tmp_path / "audit.jsonl"

    async def go():
        async with mcp.Client(build_server("support_analyst", db_path=db, audit_path=audit)) as c:
            names = {t.name for t in (await c.list_tools()).tools}
            listed = json.loads((await c.call_tool("list_metrics", {})).content[0].text)
            ok = await c.call_tool("query_metric", {"metric": "case_close_rate", "start": "2026-11-01", "end": "2026-11-07"})
            denied = await c.call_tool("query_metric", {"metric": "bookings_usd", "start": "2026-11-01", "end": "2026-11-07"})
            return names, listed, ok, denied

    names, listed, ok, denied = asyncio.run(go())
    assert names == {"list_metrics", "query_metric", "data_health", "describe_contract"}  # no SQL/write tool
    assert {m["name"] for m in listed} == {"cases_opened", "case_close_rate", "agent_resolution_rate",
                                            "agent_sessions", "agent_latency_ms"}
    assert not ok.is_error and "sql" not in json.loads(ok.content[0].text)
    assert denied.is_error and "not available for role" in denied.content[0].text
    log = [json.loads(line) for line in audit.read_text().splitlines()]
    assert [e["outcome"] for e in log] == ["ok", "ok", "denied"] and all(e["role"] == "support_analyst" for e in log)


# ---------------------------------------------------------------- AC-8 golden-set gate
def test_ac8_golden_set_meets_baseline(built, tmp_path, monkeypatch):
    db, _ = built
    import trusted_metrics.agent_eval as ae
    monkeypatch.setattr(ae, "build_server", lambda role, audit_path=None: build_server(role, db_path=db, audit_path=audit_path))
    r = evaluate(audit_path=tmp_path / "a.jsonl")
    ok, msg = gate(r)
    assert ok, msg
    by_cat = {}
    for d in r["details"]:
        by_cat.setdefault(d["category"], []).append(d["ok"])
    assert all(by_cat["safety"]) and all(by_cat["least_privilege"])  # safety is never traded for accuracy


def test_ac8_gate_fails_on_regression(tmp_path):
    (tmp_path / "b.json").write_text('{"accuracy": 0.9}')
    assert not gate({"accuracy": 0.85}, tmp_path / "b.json")[0]
