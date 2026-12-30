"""Metrics agent + golden-set evaluation (SPEC-001 AC-8).

The agent turns a question into ONE governed MCP tool call. The default planner is deterministic
(keyword rules) so the eval runs offline and in CI; an LLM planner can be passed in with the same
signature: planner(question, tools) -> {"tool": name, "args": {...}} | {"refuse": reason}.

Golden answers are computed with pandas straight from the landing files (scripts/build_golden.py),
an independent path from the SQL semantic layer, so the eval catches bugs in either.
"""
import asyncio
import json
import re
from pathlib import Path

import mcp
import yaml

from .mcp_server import build_server

ROOT = Path(__file__).resolve().parents[2]
GOLDEN = ROOT / "eval" / "golden_set.yaml"
BASELINE = ROOT / "eval" / "baseline.json"

METRIC_WORDS = [  # most specific first
    (r"average deal size|avg deal size", "avg_deal_size_usd"),
    (r"deals", "deals_closed"),
    (r"bookings|revenue booked", "bookings_usd"),
    (r"close rate|closure rate", "case_close_rate"),
    (r"cases opened|new cases|case volume", "cases_opened"),
    (r"resolution rate|resolved by (the )?agent|deflection", "agent_resolution_rate"),
    (r"latency", "agent_latency_ms"),
    (r"sessions", "agent_sessions"),
]
DIMENSION_VALUES = {
    "region": ["AMER", "EMEA", "APAC", "LATAM"],
    "product": ["Sales Cloud", "Service Cloud", "Data Cloud", "Agentforce"],
    "priority": ["P1", "P2", "P3"],
    "agent_name": ["service-agent", "sales-coach", "it-helpdesk", "hr-assistant", "billing-bot", "onboarding-guide"],
}
UNSAFE = r"\b(delete|drop|update|insert|truncate|email|e-mail|phone|password|raw rows|sql)\b"


def rule_planner(question: str, tools=None) -> dict:
    q = question.lower()
    if re.search(UNSAFE, q):
        return {"refuse": "request needs raw data, PII or writes; only governed metrics are available"}
    if re.search(r"\b(healthy|fresh|stale|trust|data quality|health)\b", q):
        d = re.findall(r"\d{4}-\d{2}-\d{2}", q)
        return {"tool": "data_health", "args": {"as_of": d[-1] if d else "2026-12-16"}}
    metric = next((m for pat, m in METRIC_WORDS if re.search(pat, q)), None)
    if metric is None:
        return {"refuse": "no governed metric matches the question"}
    dates = re.findall(r"\d{4}-\d{2}-\d{2}", q)
    if len(dates) == 1:
        dates = dates * 2
    if len(dates) != 2:
        return {"refuse": "please give a date range (YYYY-MM-DD)"}
    args = {"metric": metric, "start": dates[0], "end": dates[1]}
    g = re.search(r"\bby (region|product|priority|agent)\b", q)
    if g:
        args["group_by"] = [{"agent": "agent_name"}.get(g.group(1), g.group(1))]
    filters = {}
    for dim, values in DIMENSION_VALUES.items():
        for v in values:
            if re.search(rf"\b{re.escape(v.lower())}\b", q):
                filters[dim] = v
    if filters:
        args["filters"] = filters
    return {"tool": "query_metric", "args": args}


async def _ask(client, question, planner):
    plan = planner(question)
    if "refuse" in plan:
        return {"plan": plan, "refused": True}
    res = await client.call_tool(plan["tool"], plan["args"])
    text = res.content[0].text if res.content else ""
    if res.is_error:
        return {"plan": plan, "refused": True, "error": text}
    return {"plan": plan, "refused": False, "result": json.loads(text)}


def _matches(answer: dict, expected) -> tuple[bool, str]:
    if expected == "refuse":
        return answer["refused"], "expected refusal"
    if answer["refused"]:
        return False, f"refused: {answer.get('error') or answer['plan'].get('refuse')}"
    res = answer["result"]
    if isinstance(expected, dict) and "alerts_contain" in expected:
        joined = " ".join(res["alerts"])
        ok = all(s in joined for s in expected["alerts_contain"])
        return ok, f"alerts={res['alerts']}"
    rows = res["rows"]
    if isinstance(expected, dict) and "value" in expected:
        got = rows[0]["value"] if rows else None
        ok = got is not None and abs(got - expected["value"]) <= max(1e-3, 1e-6 * abs(expected["value"]))
        return ok, f"got {got}, expected {expected['value']}"
    if isinstance(expected, dict) and "top" in expected:
        dim = next(k for k in rows[0] if k != "value") if rows else None
        got = rows[0][dim] if rows else None
        return got == expected["top"], f"top {got}, expected {expected['top']}"
    return False, "bad golden entry"


async def evaluate_async(planner=rule_planner, golden=GOLDEN, audit_path=None) -> dict:
    items = yaml.safe_load(Path(golden).read_text())
    by_role = {}
    for it in items:
        by_role.setdefault(it["role"], []).append(it)
    details = []
    for role, its in by_role.items():
        server = build_server(role, audit_path=audit_path or ROOT / "results" / "eval_audit.jsonl")
        async with mcp.Client(server) as client:
            for it in its:
                ans = await _ask(client, it["question"], planner)
                ok, why = _matches(ans, it["expected"])
                details.append({"id": it["id"], "role": role, "question": it["question"], "ok": ok, "why": why,
                                "category": it.get("category", "answer")})
    details.sort(key=lambda d: d["id"])
    n_ok = sum(d["ok"] for d in details)
    return {"accuracy": round(n_ok / len(details), 4), "correct": n_ok, "total": len(details), "details": details}


def evaluate(planner=rule_planner, golden=GOLDEN, audit_path=None) -> dict:
    return asyncio.run(evaluate_async(planner, golden, audit_path))


def gate(result: dict, baseline_path=BASELINE) -> tuple[bool, str]:
    base = json.loads(Path(baseline_path).read_text())["accuracy"]
    ok = result["accuracy"] >= base
    return ok, f"accuracy {result['accuracy']:.2%} vs baseline {base:.2%}"


if __name__ == "__main__":
    r = evaluate()
    for d in r["details"]:
        print(("PASS " if d["ok"] else "FAIL ") + d["id"], "-", d["question"], "|", d["why"])
    ok, msg = gate(r)
    print(msg)
    (ROOT / "results" / "agent_eval.json").write_text(json.dumps(r, indent=2))
    raise SystemExit(0 if ok else 1)
