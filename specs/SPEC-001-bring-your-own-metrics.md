# SPEC-001: Bring-your-own-metrics ingestion with governed agent access

Status: implemented · Owner: Sanskriti Nayak · Tests: `tests/test_spec_001.py` (one test per acceptance criterion)

## Problem
Teams want to publish their own metrics (sales bookings, support cases, AI-agent usage) to a shared
platform that feeds leadership dashboards and AI agents. Today each team pushes files in its own shape,
bad batches reach dashboards, reruns create duplicates, and agents query raw tables with no guardrails.

## Goals
1. Any team can onboard a metric feed by writing a **data contract**, without platform code changes.
2. Only batches that satisfy their contract are **published**; reruns are safe.
3. The platform **detects** stale, incomplete or drifting data before leadership does.
4. AI agents can query metrics **safely**: read-only, governed definitions, least privilege.
5. Agent answers are **evaluated against a golden set** on every change.

## Non-goals
Streaming ingestion, row-level security, a UI for authoring contracts.

## Design
- `contracts/*.yaml`: schema, types, nullability, ranges, allowed values, primary key, partition key,
  freshness SLA, owner, PII flags, semantic version.
- Daily batch per feed and date (`ds`). **Write-audit-publish**: write to staging -> audit against the
  contract -> publish by **replacing exactly that `ds` partition** in one transaction. Failed audits go
  to quarantine with reasons; the published partition is left untouched.
- `metrics/*.yaml`: governed metric definitions (expression, allowed dimensions, allowed roles).
- MCP server: tools generated from the semantic layer; role fixed at server start; read-only DB
  connection; parameterised SQL only; row limits; every call audit-logged.
- Health checks: freshness vs SLA, completeness vs trailing median, distribution drift (PSI) vs baseline.

## Acceptance criteria
| ID | Criterion |
|---|---|
| AC-1 | A contract declares columns (type, nullable, min/max, allowed values, PII), primary key, partition key, freshness SLA, owner and version; invalid contracts are rejected at load time. |
| AC-2 | A batch that violates its contract (missing/renamed column, wrong type, nulls, out-of-range or disallowed values, duplicate primary keys, wrong partition) is **not published**; each reason is recorded in quarantine. |
| AC-3 | Publishing replaces exactly one `ds` partition atomically; rerunning the same batch leaves the table identical; other partitions are untouched. |
| AC-4 | Columns marked PII are never written to published tables. |
| AC-5 | A new contract version that removes a column, changes a type, or makes a nullable column required must bump the **major** version; otherwise the change is rejected. |
| AC-6 | Health checks report freshness breaches, completeness drops (< 60% of trailing 7-day median rows) and drift (PSI > 0.25 vs a 14-day baseline). |
| AC-7 | MCP tools are read-only, expose only governed metrics allowed for the server's role, reject unknown dimensions or injection attempts, cap rows, and write an audit log entry per call. |
| AC-8 | The agent golden set reports accuracy; CI fails if accuracy drops below the committed baseline. |

## Test plan
Unit tests per AC in `tests/test_spec_001.py`; end-to-end run in `scripts/run_all.py` (45 days, 3 feeds,
injected failures); golden-set evaluation in `src/trusted_metrics/agent_eval.py`.
