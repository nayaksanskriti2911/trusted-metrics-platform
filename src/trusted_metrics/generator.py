"""Synthetic daily feeds from three teams, with known, injected problems.

Writes data/landing/<feed>/ds=<date>.csv. Problems injected (and recorded in data/landing/_injected.json):
  sales_bookings  day 10: negative bookings value          -> must be quarantined
  support_cases   day 20: renamed column (schema break)    -> must be quarantined
  agent_usage     day 25: duplicate primary-key rows        -> must be quarantined
  sales_bookings  day 30: file arrives late (missing)       -> freshness alert until backfilled
  support_cases   day 40: half the rows missing            -> completeness alert (contract still passes)
  agent_usage     days 36-45: latency roughly doubles       -> drift alert
All data is synthetic.
"""
import json
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
LANDING = ROOT / "data" / "landing"
START = date(2026, 11, 1)
DAYS = 45
REGIONS = ["AMER", "EMEA", "APAC", "LATAM"]
PRODUCTS = ["Sales Cloud", "Service Cloud", "Data Cloud", "Agentforce"]
PRIORITIES = ["P1", "P2", "P3"]
AGENTS = ["service-agent", "sales-coach", "it-helpdesk", "hr-assistant", "billing-bot", "onboarding-guide"]


def day(i: int) -> str:
    return (START + timedelta(days=i)).isoformat()


def _sales(rng, ds):
    rows = []
    for r in REGIONS:
        for p in PRODUCTS:
            deals = int(rng.poisson(12 if r == "AMER" else 7))
            rows.append({"ds": ds, "region": r, "product": p, "bookings_usd": round(deals * rng.uniform(8e3, 25e3), 2),
                         "deals": deals, "owner_email": f"rep{rng.integers(1, 90)}@example.com"})
    return pd.DataFrame(rows)


def _support(rng, ds):
    rows = []
    for r in REGIONS:
        for p in PRIORITIES:
            opened = int(rng.poisson({"P1": 15, "P2": 60, "P3": 140}[p]))
            rows.append({"ds": ds, "region": r, "priority": p, "cases_opened": opened,
                         "cases_closed": int(opened * rng.uniform(0.75, 1.0)),
                         "median_resolution_hours": round(float(rng.uniform(2, 10) * (1 + PRIORITIES.index(p))), 2)})
    return pd.DataFrame(rows)


def _agents(rng, ds, drift: bool):
    rows = []
    for a in AGENTS:
        sessions = int(rng.poisson(900))
        lat = rng.normal(1200, 150) * (2.1 if drift else 1.0)
        rows.append({"ds": ds, "agent_name": a, "sessions": sessions,
                     "resolved_by_agent": int(sessions * rng.uniform(0.55, 0.75)),
                     "avg_latency_ms": round(float(max(lat, 100)), 1),
                     "thumbs_up_rate": round(float(rng.uniform(0.7, 0.92)), 3)})
    return pd.DataFrame(rows)


def generate(out=LANDING, seed: int = 11, days: int = DAYS):
    rng = np.random.default_rng(seed)
    injected = {}
    for i in range(days):
        ds = day(i)
        frames = {"sales_bookings": _sales(rng, ds), "support_cases": _support(rng, ds),
                  "agent_usage": _agents(rng, ds, drift=i >= 35)}
        if i == 10:
            frames["sales_bookings"].loc[0, "bookings_usd"] = -500.0
            injected["sales_bookings/" + ds] = "negative bookings_usd"
        if i == 20:
            frames["support_cases"] = frames["support_cases"].rename(columns={"cases_closed": "closed_cases"})
            injected["support_cases/" + ds] = "renamed column cases_closed"
        if i == 25:
            df = frames["agent_usage"]
            frames["agent_usage"] = pd.concat([df, df.iloc[[0]]], ignore_index=True)
            injected["agent_usage/" + ds] = "duplicate primary key"
        if i == 40:
            frames["support_cases"] = frames["support_cases"].iloc[::2].reset_index(drop=True)
            injected["support_cases/" + ds] = "half the rows missing"
        for feed, df in frames.items():
            if feed == "sales_bookings" and i == 30:
                injected["sales_bookings/" + ds] = "late file"
                late = out / "_late" / feed
                late.mkdir(parents=True, exist_ok=True)
                df.to_csv(late / f"ds={ds}.csv", index=False)
                continue
            d = out / feed
            d.mkdir(parents=True, exist_ok=True)
            df.to_csv(d / f"ds={ds}.csv", index=False)
    injected["agent_usage/drift"] = f"latency x2.1 from {day(35)}"
    (out / "_injected.json").write_text(json.dumps(injected, indent=2))
    return injected
