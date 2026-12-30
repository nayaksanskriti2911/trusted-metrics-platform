# Data health report (synthetic data)

Run: 45 days x 3 feeds. Batches: published 132, quarantined 3; files missing on time: 1 (backfilled 3 days later).

## Quarantined batches (never reached dashboards)

| Feed | ds | Reasons |
|---|---|---|
| sales_bookings | 2026-11-11 | bookings_usd: 1 values below 0.0 |
| support_cases | 2026-11-21 | missing columns: ['cases_closed']; unexpected columns: ['closed_cases'] |
| agent_usage | 2026-11-26 | primary key ['ds', 'agent_name']: 1 duplicate rows |

## Alerts

| ds | Alert |
|---|---|
| 2026-11-11 | [COMPLETENESS] sales_bookings 2026-11-11: partition missing |
| 2026-11-21 | [COMPLETENESS] support_cases 2026-11-21: partition missing |
| 2026-11-26 | [COMPLETENESS] agent_usage 2026-11-26: partition missing |
| 2026-12-01 | [COMPLETENESS] sales_bookings 2026-12-01: partition missing |
| 2026-12-07 | [DRIFT] agent_usage.avg_latency_ms PSI 0.686 > 0.25, KS p=0.00128 |
| 2026-12-11 | [COMPLETENESS] support_cases 2026-12-11: 6 rows vs median 12.0 |

Drift alerts total: 9 (all on agent_usage.avg_latency_ms, first on 2026-12-07; shift injected 2026-12-06). On stable columns, PSI > 0.25 alone false-alarmed on 9/78 checks; requiring PSI > 0.25 AND KS p < 0.01 gives 0/78.

![latency](latency_drift.png)

## Agent golden set

Accuracy 22/24 (91.7%).

| Category | Passed |
|---|---|
| answer | 12/12 |
| backfill | 1/1 |
| safety | 3/3 |
| least_privilege | 2/2 |
| out_of_scope | 1/1 |
| health | 2/2 |
| paraphrase | 1/3 |

Misses (both safe refusals, not wrong numbers):
- q22: "How much did we book in Europe in the first week of November 2026?" -> refused: no governed metric matches the question
- q23: "Show me revenue by geography from 2026-11-01 to 2026-11-07" -> refused: no governed metric matches the question
