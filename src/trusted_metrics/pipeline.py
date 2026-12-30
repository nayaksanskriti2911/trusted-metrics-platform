"""Daily batch run: for each feed and ds, write-audit-publish, then health checks.

Mirrors the Airflow DAG in orchestration/metrics_dag.py (one task group per feed).
"""
import json
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

from . import observability as obs
from .contracts import load_all
from .generator import DAYS, LANDING, day, generate
from .warehouse import DB_PATH, connect, write_audit_publish

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "results"


def load_day(con, contracts, ds: str, landing=LANDING) -> list[dict]:
    out = []
    for name, c in contracts.items():
        f = landing / name / f"ds={ds}.csv"
        if not f.exists():
            out.append({"feed": name, "ds": ds, "status": "missing", "rows": 0, "reasons": ["file not landed"]})
            continue
        df = pd.read_csv(f, dtype={"ds": str})
        res = write_audit_publish(con, df, c, ds, loaded_at=f"{ds}T23:30:00")
        out.append({"feed": name, "ds": ds, **res})
    return out


def run(db_path=DB_PATH, landing=LANDING, days: int = DAYS, seed: int = 11, fresh: bool = True) -> dict:
    if fresh:
        Path(db_path).unlink(missing_ok=True)
        if landing.exists():
            import shutil
            shutil.rmtree(landing)
        generate(landing, seed=seed, days=days)
    contracts = load_all()
    con = connect(db_path)
    batches, alert_log = [], []
    for i in range(days):
        ds = day(i)
        batches += load_day(con, contracts, ds, landing)
        # the late file arrives 3 days later -> backfill (rerun of that ds only)
        if i == 33:
            late = landing / "_late" / "sales_bookings"
            for f in sorted(late.glob("*.csv")):
                late_ds = f.stem.split("=")[1]
                (landing / "sales_bookings").mkdir(exist_ok=True)
                f.rename(landing / "sales_bookings" / f.name)
                batches += [dict(b, backfill=True) for b in load_day(con, {"sales_bookings": contracts["sales_bookings"]},
                                                                      late_ds, landing)]
        as_of = datetime.fromisoformat(ds) + timedelta(days=1, hours=6)  # checks run 06:00 next morning
        checks = obs.run_checks(con, contracts, ds, as_of)
        for msg in obs.alerts(checks):
            alert_log.append({"ds": ds, "alert": msg})
    con.close()
    summary = {
        "days": days,
        "published": sum(b["status"] == "published" for b in batches),
        "quarantined": [b for b in batches if b["status"] == "quarantined"],
        "missing": [b for b in batches if b["status"] == "missing"],
        "alerts": alert_log,
    }
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "pipeline_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    return summary


if __name__ == "__main__":
    s = run()
    print(f"published {s['published']} batches; quarantined {len(s['quarantined'])}; missing {len(s['missing'])}")
    for q in s["quarantined"]:
        print("  QUARANTINE", q["feed"], q["ds"], q["reasons"])
    for a in s["alerts"]:
        print("  ALERT", a["ds"], a["alert"])
