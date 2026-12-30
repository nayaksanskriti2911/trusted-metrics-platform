"""Governed semantic layer: agents ask for a *metric*, never write SQL (SPEC-001 AC-7).

Every identifier in the generated SQL comes from metrics.yaml; every user value is a bound parameter.
"""
import re
from datetime import date
from pathlib import Path

import yaml
from pydantic import BaseModel

ROOT = Path(__file__).resolve().parents[2]
METRICS_PATH = ROOT / "metrics" / "metrics.yaml"
MAX_ROWS = 200
ROLES = {"exec", "sales_analyst", "support_analyst"}


class Metric(BaseModel):
    name: str
    description: str
    table: str
    expr: str
    dimensions: list[str]
    roles: list[str]


class QueryError(ValueError):
    pass


def load_metrics(path=METRICS_PATH) -> dict[str, Metric]:
    return {m["name"]: Metric(**m) for m in yaml.safe_load(Path(path).read_text())["metrics"]}


def visible_metrics(metrics: dict[str, Metric], role: str) -> dict[str, Metric]:
    if role not in ROLES:
        raise QueryError(f"unknown role {role!r}")
    return {k: m for k, m in metrics.items() if role in m.roles}


def _date(s: str, field: str) -> str:
    try:
        return date.fromisoformat(s).isoformat()
    except (TypeError, ValueError):
        raise QueryError(f"{field} must be YYYY-MM-DD, got {s!r}")


def build_query(metrics: dict[str, Metric], role: str, metric: str, start: str, end: str,
                group_by: list[str] | None = None, filters: dict[str, str] | None = None,
                limit: int = 50) -> tuple[str, list]:
    allowed = visible_metrics(metrics, role)
    if metric not in allowed:
        raise QueryError(f"metric {metric!r} is not available for role {role!r}")
    m = allowed[metric]
    group_by = group_by or []
    filters = filters or {}
    for d in list(group_by) + list(filters):
        if d not in m.dimensions:
            raise QueryError(f"dimension {d!r} not allowed for {metric}; allowed: {m.dimensions}")
    if len(set(group_by)) != len(group_by):
        raise QueryError("duplicate group_by dimension")
    start, end = _date(start, "start"), _date(end, "end")
    if start > end:
        raise QueryError("start is after end")
    if not isinstance(limit, int) or limit < 1:
        raise QueryError("limit must be a positive integer")
    limit = min(limit, MAX_ROWS)
    for v in filters.values():
        if not isinstance(v, str) or not re.fullmatch(r"[\w .\-]{1,60}", v):
            raise QueryError(f"filter value {v!r} rejected")
    select = ", ".join(group_by + [f"{m.expr} AS value"])
    where = ["ds >= ?", "ds <= ?"] + [f"{d} = ?" for d in filters]
    sql = f"SELECT {select} FROM {m.table} WHERE {' AND '.join(where)}"
    if group_by:
        sql += f" GROUP BY {', '.join(group_by)} ORDER BY value DESC"
    sql += f" LIMIT {limit}"
    return sql, [start, end, *filters.values()]


def run_query(con, metrics, role, metric, start, end, group_by=None, filters=None, limit=50) -> dict:
    sql, params = build_query(metrics, role, metric, start, end, group_by, filters, limit)
    cur = con.execute(sql, params)
    cols = [c[0] for c in cur.description]
    rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    for r in rows:
        if isinstance(r.get("value"), float):
            r["value"] = round(r["value"], 4)
    return {"metric": metric, "start": start, "end": end, "group_by": group_by or [], "filters": filters or {},
            "rows": rows, "row_count": len(rows), "sql": sql}
