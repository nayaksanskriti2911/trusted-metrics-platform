---
name: onboard-metric-feed
description: Onboard a new team's metric feed (new data contract + governed metrics + tests). Use when asked to add a feed, table or metric to the platform.
---

# Onboarding a new feed

1. Read `specs/SPEC-001-bring-your-own-metrics.md` and `CLAUDE.md`.
2. Write `contracts/<feed>.yaml`: every column with type, nullability, ranges/allowed values, `pii: true`
   where relevant; primary key; `partition_key: ds`; `freshness_hours`; owner; version `1.0.0`.
3. Add governed metrics to `metrics/metrics.yaml` with explicit `roles` (least privilege; default to `exec`
   plus the owning team's analyst role).
4. Add a generator branch in `generator.py` with at least one injected failure for the new feed.
5. Add tests: contract loads; one bad batch is quarantined; a PII column (if any) is absent from the
   published table; the new metric is hidden from roles that shouldn't see it.
6. Add 2-3 golden questions in `scripts/build_golden.py`, rebuild the golden set, run `pytest` and the
   agent eval. Do not lower `eval/baseline.json`.
