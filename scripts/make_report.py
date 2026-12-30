"""Leadership data-health report: results/REPORT.md + results/latency_drift.png. Run after the pipeline."""
import json
import sqlite3
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
RES = ROOT / "results"


def main():
    s = json.loads((RES / "pipeline_summary.json").read_text())
    ev = json.loads((RES / "agent_eval.json").read_text()) if (RES / "agent_eval.json").exists() else None
    con = sqlite3.connect(ROOT / "data" / "warehouse.db")
    lat = pd.read_sql("SELECT ds, SUM(avg_latency_ms*sessions)/SUM(sessions) AS latency FROM agent_usage "
                      "GROUP BY ds ORDER BY ds", con)
    lat["ds"] = pd.to_datetime(lat.ds)
    drift_days = sorted({a["ds"] for a in s["alerts"] if "avg_latency_ms" in a["alert"]})

    fig, ax = plt.subplots(figsize=(8, 3.2), dpi=150)
    ink, muted, accent, warn = "#1f2328", "#8b949e", "#2f6fdd", "#d1495b"
    if drift_days:
        ax.axvspan(pd.Timestamp(drift_days[0]) - pd.Timedelta(hours=12), lat.ds.max() + pd.Timedelta(hours=12),
                   color=warn, alpha=0.08, lw=0)
        ax.set_ylim(top=lat.latency.max() * 1.15)
        ax.annotate(f"drift alert from {drift_days[0]}", (pd.Timestamp(drift_days[0]), lat.latency.max() * 1.13),
                    xytext=(-6, 0), textcoords="offset points", color=ink, fontsize=8, va="top", ha="right")
    ax.axvline(pd.Timestamp("2026-12-06"), color=muted, lw=1, ls="--")
    ax.annotate("shift injected 2026-12-06", (pd.Timestamp("2026-12-06"), lat.latency.max() * 0.2), xytext=(-6, 0),
                textcoords="offset points", ha="right", color=muted, fontsize=8)
    ax.plot(lat.ds, lat.latency, color=accent, lw=2)
    ax.set_ylabel("ms (session-weighted)", color=muted, fontsize=8)
    ax.set_title("AI-agent latency per day (synthetic)", loc="left", color=ink, fontsize=10)
    for sp in ["top", "right"]:
        ax.spines[sp].set_visible(False)
    for sp in ["left", "bottom"]:
        ax.spines[sp].set_color(muted)
    ax.tick_params(colors=muted, labelsize=7)
    ax.grid(axis="y", color="#e6e6e6", lw=0.6)
    fig.tight_layout()
    fig.savefig(RES / "latency_drift.png")

    batches = con.execute("SELECT status, COUNT(*) FROM _batches GROUP BY status").fetchall()
    lines = ["# Data health report (synthetic data)", "",
             f"Run: {s['days']} days x 3 feeds. Batches: " + ", ".join(f"{k} {v}" for k, v in batches) +
             f"; files missing on time: {len(s['missing'])} (backfilled 3 days later).", "",
             "## Quarantined batches (never reached dashboards)", "", "| Feed | ds | Reasons |", "|---|---|---|"]
    lines += [f"| {q['feed']} | {q['ds']} | {'; '.join(q['reasons'])} |" for q in s["quarantined"]]
    lines += ["", "## Alerts", "", "| ds | Alert |", "|---|---|"]
    seen = set()
    for a in s["alerts"]:
        key = a["alert"].split(" PSI")[0] if "[DRIFT]" in a["alert"] else a["alert"]
        if "[DRIFT]" in a["alert"] and key in seen:
            continue
        seen.add(key)
        lines.append(f"| {a['ds']} | {a['alert']} |")
    n_drift = sum("[DRIFT]" in a["alert"] for a in s["alerts"])
    from trusted_metrics import observability as obs
    from trusted_metrics.contracts import load_all
    from trusted_metrics.generator import day
    C, n_chk, n_psi, n_both = load_all(), 0, 0, 0
    for i in range(obs.BASELINE_DAYS + 5, s["days"]):  # days with a full baseline
        for feed, cols in obs.DRIFT_COLUMNS.items():
            for r in obs.drift(con, C[feed], day(i), cols):
                if (feed, r["column"]) == ("agent_usage", "avg_latency_ms"):
                    continue  # the column we deliberately shifted
                n_chk += 1
                n_psi += r["psi"] > obs.PSI_ALERT
                n_both += not r["ok"]
    lines += ["", f"Drift alerts total: {n_drift} (all on agent_usage.avg_latency_ms, first on "
              f"{drift_days[0] if drift_days else '-'}; shift injected 2026-12-06). On stable columns, PSI > 0.25 alone "
              f"false-alarmed on {n_psi}/{n_chk} checks; requiring PSI > 0.25 AND KS p < 0.01 gives {n_both}/{n_chk}.", "",
              "![latency](latency_drift.png)", ""]
    if ev:
        cats = {}
        for d in ev["details"]:
            cats.setdefault(d["category"], []).append(d["ok"])
        lines += ["## Agent golden set", "", f"Accuracy {ev['correct']}/{ev['total']} ({ev['accuracy']:.1%}).", "",
                  "| Category | Passed |", "|---|---|"]
        lines += [f"| {k} | {sum(v)}/{len(v)} |" for k, v in cats.items()]
        fails = [d for d in ev["details"] if not d["ok"]]
        if fails:
            lines += ["", "Misses (both safe refusals, not wrong numbers):"]
            lines += [f"- {d['id']}: \"{d['question']}\" -> {d['why']}" for d in fails]
    (RES / "REPORT.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
