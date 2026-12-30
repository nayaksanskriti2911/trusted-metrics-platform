# Trusted Metrics Platform

Bring-your-own-metrics ingestion with **data contracts**, **write-audit-publish** batch loads,
**freshness / completeness / drift monitoring**, and a **governed, read-only MCP server** that lets
AI agents query metrics safely, all evaluated against a **golden set** in CI.
Built spec-first: every behaviour traces to an acceptance criterion in [`specs/`](specs/).

> All data is synthetic (3 made-up team feeds × 45 days, with problems injected on purpose).
> No employer code or data is used.

![latency drift](results/latency_drift.png)

## Why
Leadership dashboards and AI agents are only as good as the numbers under them. The failure modes
this targets: a team changes its file format and the dashboard silently breaks; a rerun double-counts
a day; a late file leaves a hole nobody notices; an agent runs free-form SQL against raw tables.

## What it does

| Piece | How | Where |
|---|---|---|
| Data contracts | YAML per feed: types, nullability, ranges, allowed values, PK, partition, freshness SLA, PII flags, semver. Validated with pydantic. | `contracts/`, `contracts.py` |
| Contract evolution | Removing/retyping a column, making it required or changing the PK must bump the **major** version. | `contracts.check_evolution` |
| Write-audit-publish | Stage → check against contract → **replace exactly one `ds` partition in one transaction**. Failures go to quarantine with reasons; last good data keeps serving. PII columns never published. | `warehouse.py` |
| Observability | Freshness vs SLA, completeness vs trailing 7-day median, drift = PSI > 0.25 **and** KS p < 0.01 vs a 14-day baseline. | `observability.py` |
| Semantic layer | Agents ask for a governed *metric*; SQL is compiled from `metrics.yaml`; values are bound parameters; rows capped. | `metrics/`, `semantic.py` |
| MCP server | 4 read-only tools; role fixed at startup (not a tool argument); read-only DB handle; every call audit-logged. | `mcp_server.py`, `.mcp.json` |
| Agent eval | 24 golden questions with answers computed **independently** (pandas on raw files), incl. safety, least-privilege and paraphrase cases; CI fails below baseline. | `agent_eval.py`, `eval/` |
| AI-first workflow | `CLAUDE.md`/`AGENTS.md` system context; Claude Code skills for answering metric questions and onboarding a feed. | `.claude/skills/` |
| Production shape (**not run**) | Spark + Iceberg WAP using an audit branch + `overwritePartitions()` + fast-forward; Airflow DAG with one task group per contract. | `jobs/`, `orchestration/` |

## Results (from `results/REPORT.md`)

- **45 days × 3 feeds:** 132 batches published, 3 quarantined, 1 late file backfilled.
- **Injected problems:** all six caught.
  - Negative value, renamed column and duplicate key were quarantined, so they never reached the dashboard.
  - The late file and a half-empty day raised completeness alerts.
  - The latency shift raised a drift alert one day after it started.
- **Drift false alarms on stable columns:** PSI alone false-alarmed on 9 of 78 checks (12%). Requiring KS significance as well brought that to 0 of 78. This was found by measuring after the first version was too noisy.
- **Agent golden set: 22/24 (91.7%).** Safety, least-privilege and out-of-scope cases passed 6/6.
  - Both misses are paraphrases ("Europe", "first week of November", "revenue by geography"). The keyword planner refuses them instead of giving a wrong number.
  - This is the gap an LLM planner would need to close, measured against the same gate.
- **38 tests**, one or more per acceptance criterion.
  - The atomicity test was mutation-checked: making the publish non-atomic makes it fail.

## Run it
```bash
pip install -r requirements.txt
PYTHONPATH=src python -m trusted_metrics.pipeline       # 45-day run -> data/, results/pipeline_summary.json
PYTHONPATH=src python -m trusted_metrics.agent_eval     # golden-set gate (exit 1 if below baseline)
PYTHONPATH=src python scripts/make_report.py            # results/REPORT.md + chart
pytest                                                  # all acceptance criteria
METRICS_ROLE=exec PYTHONPATH=src python -m trusted_metrics.mcp_server   # stdio MCP server
```
With Claude Code in this folder, `.mcp.json` registers the server, and the `metrics-analyst` skill
tells the agent how to answer questions with it (check `data_health` before quoting numbers, etc.).

## Design notes
- **Why SQLite locally?** It gives real transactions and a real read-only mode, so atomic partition replacement and "agent can't write" are tested at the database layer, not just in Python. The Iceberg mapping is in `jobs/publish_partition_spark.py`.
- **Why no SQL tool for agents?** Free-form SQL makes least privilege and PII exclusion something you hope for, not something you can enforce. Governed metrics keep the definition of "bookings" in one place for both dashboards and agents.
- **Stale-but-correct beats fresh-but-wrong.** A quarantined day shows up as a completeness alert rather than a wrong number.

## Limitations (honest)
- Spark, Iceberg and Airflow code is **not executed** here; CI only compiles it.
- The default agent planner is keyword rules, not an LLM. The eval harness accepts any planner with the same signature.
- Single-node, small synthetic data; no streaming; no row-level security.
