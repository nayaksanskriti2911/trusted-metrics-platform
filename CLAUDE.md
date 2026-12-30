# CLAUDE.md: system context for coding agents working in this repo

## What this repo is
A bring-your-own-metrics platform: teams publish daily feeds under a data contract; only batches that
pass the contract are published (write-audit-publish, atomic partition replace); health checks watch
freshness / completeness / drift; AI agents read metrics only through a governed, read-only MCP server.
All data is synthetic.

## How we work (spec-driven)
1. Every change starts from a spec in `specs/`. New behaviour = new or updated acceptance criterion (AC-n).
2. Write or update the test for the AC first in `tests/test_spec_001.py` (name it `test_acN_...`).
3. Implement until `pytest` is green. Do not weaken an existing assertion to make a test pass;
   if an AC is wrong, change the spec first and say so in the PR.
4. Run `python -m trusted_metrics.agent_eval`; it must not drop below `eval/baseline.json`.

## Commands
- `pip install -r requirements.txt`
- `PYTHONPATH=src python -m trusted_metrics.pipeline`   (45-day run, writes data/ and results/)
- `python scripts/build_golden.py`                      (rebuild golden answers from raw files)
- `pytest`                                              (all ACs)
- `PYTHONPATH=src python -m trusted_metrics.agent_eval` (golden-set gate)
- `PYTHONPATH=src python scripts/make_report.py`        (leadership health report)

## Hard rules (governance)
- Never add a tool to `mcp_server.py` that accepts SQL, writes data, or takes the role as an argument.
- Every identifier in generated SQL must come from `metrics/metrics.yaml` or a contract; values are bound params.
- Columns with `pii: true` must never reach a published table or a tool response.
- Breaking contract changes (remove column, change type, make required, change PK) need a major version bump.
- `jobs/` and `orchestration/` are production-shaped and not run in CI; keep them in sync with the
  tested local implementation in `src/` and say "not run" anywhere you describe them.

## Map
- `contracts/*.yaml`: feed contracts · `metrics/metrics.yaml`: governed metric definitions
- `src/trusted_metrics/`: contracts, warehouse (WAP), observability, semantic, mcp_server, agent_eval, pipeline
- `specs/`: specs with acceptance criteria · `eval/`: golden set + baseline
