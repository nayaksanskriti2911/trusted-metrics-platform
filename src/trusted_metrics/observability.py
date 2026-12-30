"""Health checks for published feeds (SPEC-001 AC-6): freshness, completeness, distribution drift."""
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
from scipy.stats import ks_2samp

COMPLETENESS_RATIO = 0.6   # alert if rows < 60% of trailing 7-day median
PSI_ALERT = 0.25           # common rule of thumb: >0.25 = significant shift
KS_P_ALERT = 0.01          # ...and the shift must be statistically significant (small samples make PSI noisy)
PSI_BINS = 5
BASELINE_DAYS = 14


def psi(baseline, current, bins: int = PSI_BINS) -> float:
    """Population Stability Index using baseline quantile bins."""
    baseline, current = np.asarray(baseline, float), np.asarray(current, float)
    if len(baseline) < bins or len(current) == 0:
        return 0.0
    edges = np.unique(np.quantile(baseline, np.linspace(0, 1, bins + 1)))
    edges[0], edges[-1] = -np.inf, np.inf
    b = np.histogram(baseline, edges)[0] / len(baseline)
    c = np.histogram(current, edges)[0] / len(current)
    b, c = np.clip(b, 1e-4, None), np.clip(c, 1e-4, None)
    return float(np.sum((c - b) * np.log(c / b)))


def freshness(con, contract, as_of: datetime) -> dict:
    row = con.execute(f"SELECT MAX(ds) FROM {contract.name}").fetchone()
    latest = row[0] if row else None
    if latest is None:
        return {"check": "freshness", "feed": contract.name, "ok": False, "detail": "no data"}
    # a ds partition is complete at the end of that day
    lag_h = (as_of - (datetime.fromisoformat(latest) + timedelta(days=1))).total_seconds() / 3600
    ok = lag_h <= contract.freshness_hours
    return {"check": "freshness", "feed": contract.name, "ok": ok, "latest_ds": latest,
            "lag_hours": round(lag_h, 1), "sla_hours": contract.freshness_hours}


def completeness(con, contract, ds: str) -> dict:
    counts = pd.read_sql(f"SELECT ds, COUNT(*) n FROM {contract.name} WHERE ds <= ? GROUP BY ds ORDER BY ds",
                         con, params=(ds,))
    today = counts.loc[counts.ds == ds, "n"]
    prior = counts.loc[counts.ds < ds, "n"].tail(7)
    if today.empty:
        return {"check": "completeness", "feed": contract.name, "ds": ds, "ok": False, "detail": "partition missing"}
    if prior.empty:
        return {"check": "completeness", "feed": contract.name, "ds": ds, "ok": True, "rows": int(today.iloc[0])}
    med = float(prior.median())
    ok = today.iloc[0] >= COMPLETENESS_RATIO * med
    return {"check": "completeness", "feed": contract.name, "ds": ds, "ok": bool(ok),
            "rows": int(today.iloc[0]), "trailing_median": med}


def drift(con, contract, ds: str, columns: list[str], window: int = 5) -> list[dict]:
    """Compare the last `window` days ending at ds against the BASELINE_DAYS before them."""
    end = datetime.fromisoformat(ds)
    cur_start = (end - timedelta(days=window - 1)).date().isoformat()
    base_start = (end - timedelta(days=window - 1 + BASELINE_DAYS)).date().isoformat()
    out = []
    for col in columns:
        base = [r[0] for r in con.execute(
            f"SELECT {col} FROM {contract.name} WHERE ds >= ? AND ds < ? AND {col} IS NOT NULL", (base_start, cur_start))]
        cur = [r[0] for r in con.execute(
            f"SELECT {col} FROM {contract.name} WHERE ds >= ? AND ds <= ? AND {col} IS NOT NULL", (cur_start, ds))]
        score = psi(base, cur)
        p = float(ks_2samp(base, cur).pvalue) if len(base) >= 10 and len(cur) >= 10 else 1.0
        out.append({"check": "drift", "feed": contract.name, "column": col, "ds": ds,
                    "psi": round(score, 3), "ks_p": round(p, 5), "ok": not (score > PSI_ALERT and p < KS_P_ALERT)})
    return out


DRIFT_COLUMNS = {
    "sales_bookings": ["bookings_usd"],
    "support_cases": ["median_resolution_hours"],
    "agent_usage": ["avg_latency_ms", "thumbs_up_rate"],
}


def run_checks(con, contracts: dict, ds: str, as_of: datetime) -> list[dict]:
    results = []
    for name, c in contracts.items():
        results.append(freshness(con, c, as_of))
        results.append(completeness(con, c, ds))
        results += drift(con, c, ds, DRIFT_COLUMNS.get(name, []))
    return results


def alerts(results: list[dict]) -> list[str]:
    msgs = []
    for r in results:
        if r["ok"]:
            continue
        if r["check"] == "freshness":
            msgs.append(f"[FRESHNESS] {r['feed']}: latest {r.get('latest_ds')} is {r.get('lag_hours')}h old "
                        f"(SLA {r.get('sla_hours')}h)")
        elif r["check"] == "completeness":
            msgs.append(f"[COMPLETENESS] {r['feed']} {r['ds']}: {r.get('rows', 0)} rows vs median "
                        f"{r.get('trailing_median', '?')}" if "rows" in r else f"[COMPLETENESS] {r['feed']} {r['ds']}: {r['detail']}")
        else:
            msgs.append(f"[DRIFT] {r['feed']}.{r['column']} PSI {r['psi']} > {PSI_ALERT}, KS p={r['ks_p']}")
    return msgs
