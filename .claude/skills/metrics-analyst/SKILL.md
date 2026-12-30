---
name: metrics-analyst
description: Answer business questions about bookings, support cases or AI-agent usage using the governed trusted-metrics MCP server. Use when someone asks for a number, trend or comparison from these feeds.
---

# Answering metric questions safely

1. Call `list_metrics` and pick the governed metric whose description matches the question. If none
   matches, say which metrics exist; do not approximate with a different metric.
2. Turn relative dates ("last week", "first week of November") into explicit `start`/`end` (YYYY-MM-DD,
   inclusive) and state the range you used in the answer.
3. Use only the dimensions listed for that metric in `group_by` / `filters`.
4. Before quoting a number to leadership, call `data_health` for the day after the range ends. If any
   alert touches the feed you used, say so next to the number (e.g. "1 day missing, quarantined").
5. Never ask for raw rows, emails or other PII, and never try to write data. If a tool call is denied for
   your role, report that plainly; do not retry with a different metric to get around it.
6. Answer format: the number (rounded sensibly, with units), the metric name, the date range, any filters,
   and any data-health caveat. One short sentence each.
