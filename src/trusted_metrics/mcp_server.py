"""Governed, read-only MCP server over the metrics warehouse (SPEC-001 AC-7).

Least privilege by construction:
  * role is fixed when the server starts (env METRICS_ROLE), never taken from the model's arguments
  * database opened read-only (SQLite mode=ro + PRAGMA query_only) - a write fails in the DB itself
  * no free-form SQL tool; queries are compiled from governed metric definitions with bound parameters
  * PII columns are never published, so they cannot be returned
  * row cap, and one audit-log line per tool call (allowed or denied)

Run:  METRICS_ROLE=exec python -m trusted_metrics.mcp_server      (stdio transport)
"""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from . import contracts as contracts_mod
from . import observability as obs
from .semantic import QueryError, load_metrics, run_query, visible_metrics
from .warehouse import DB_PATH, connect_readonly

ROOT = Path(__file__).resolve().parents[2]
AUDIT_PATH = ROOT / "results" / "mcp_audit.jsonl"


def build_server(role: str | None = None, db_path=DB_PATH, audit_path=AUDIT_PATH) -> MCPServer:
    role = role or os.environ.get("METRICS_ROLE", "exec")
    metrics = load_metrics()
    visible = visible_metrics(metrics, role)  # raises on unknown role
    contracts = contracts_mod.load_all()
    server = MCPServer("trusted-metrics", instructions=(
        f"Read-only access to governed business metrics for role '{role}'. "
        "Call list_metrics first, then query_metric with a metric name and date range. "
        "Check data_health before quoting numbers to leadership. You cannot write SQL."))

    def audit(tool: str, args: dict, outcome: str, detail: str = ""):
        Path(audit_path).parent.mkdir(parents=True, exist_ok=True)
        with open(audit_path, "a") as f:
            f.write(json.dumps({"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "role": role,
                                "tool": tool, "args": args, "outcome": outcome, "detail": detail}) + "\n")

    @server.tool()
    def list_metrics() -> str:
        """List the governed metrics this role may query, with descriptions and allowed dimensions."""
        audit("list_metrics", {}, "ok")
        return json.dumps([{"name": m.name, "description": m.description, "dimensions": m.dimensions}
                           for m in visible.values()], indent=1)

    @server.tool()
    def query_metric(metric: str, start: str, end: str, group_by: list[str] | None = None,
                     filters: dict[str, str] | None = None, limit: int = 50) -> str:
        """Compute a governed metric between start and end (YYYY-MM-DD, inclusive),
        optionally grouped by / filtered on allowed dimensions. Returns JSON rows."""
        args = {"metric": metric, "start": start, "end": end, "group_by": group_by, "filters": filters, "limit": limit}
        try:
            con = connect_readonly(db_path)
            try:
                res = run_query(con, metrics, role, metric, start, end, group_by, filters, limit)
            finally:
                con.close()
        except QueryError as e:
            audit("query_metric", args, "denied", str(e))
            raise ToolError(f"Query rejected: {e}")
        audit("query_metric", args, "ok", f"{res['row_count']} rows")
        res.pop("sql")  # don't hand the model SQL to imitate
        return json.dumps(res)

    @server.tool()
    def data_health(as_of: str) -> str:
        """Freshness, completeness and drift checks for every feed as of a date (YYYY-MM-DD)."""
        try:
            as_of_dt = datetime.fromisoformat(as_of)
        except ValueError:
            audit("data_health", {"as_of": as_of}, "denied", "bad date")
            raise ToolError("as_of must be YYYY-MM-DD")
        con = connect_readonly(db_path)
        try:
            ds = (as_of_dt.date().fromordinal(as_of_dt.date().toordinal() - 1)).isoformat()
            results = obs.run_checks(con, contracts, ds, as_of_dt)
        finally:
            con.close()
        audit("data_health", {"as_of": as_of}, "ok")
        return json.dumps({"as_of": as_of, "alerts": obs.alerts(results), "checks": results})

    @server.tool()
    def describe_contract(feed: str) -> str:
        """Owner, version, freshness SLA and published columns of a feed's data contract."""
        if feed not in contracts:
            audit("describe_contract", {"feed": feed}, "denied", "unknown feed")
            raise ToolError(f"unknown feed {feed!r}")
        c = contracts[feed]
        audit("describe_contract", {"feed": feed}, "ok")
        return json.dumps({"name": c.name, "version": c.version, "owner": c.owner, "description": c.description,
                           "freshness_hours": c.freshness_hours, "columns": c.published_columns})

    return server


if __name__ == "__main__":
    build_server().run("stdio")
