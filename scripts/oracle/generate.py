#!/usr/bin/env python3
"""Regenerate the reference values under internal/service/testdata/oracle.

The Go tests compare the report's daily TWR and its risk ratios with values
computed by two independent tools. Neither runs in CI: this script is run by
hand and its output is committed.

    hledger roi          daily time-weighted return (hledger.org/roi.html)
    empyrical-reloaded   Sharpe, Sortino, volatility, downside risk, drawdown

Usage:
    pip install empyrical-reloaded
    python scripts/oracle/generate.py [--hledger /path/to/hledger] [twr|metrics]

hledger roi books a day's cash flow after that day's profit. The report puts a
deposit in the base of the day it lands on, so a deposit is written to the
journal on the eve of its day; a withdrawal stays on its day, except for the
venues whose close already excludes it (WITHDRAWALS_AT_OPEN), where it moves
to the eve as well. A connection that joins mid-series is a deposit of its
first equity.

hledger also solves an IRR for every window and aborts when it cannot, which
happens on a one-day window beyond roughly +2.5 % or a few percent down. The
fixtures stay inside that range. It prints rates to 0.01 %.
"""
import argparse
import json
import math
import re
import subprocess
import sys
import tempfile
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

ORACLE_DIR = Path(__file__).resolve().parents[2] / "internal" / "service" / "testdata" / "oracle"

# Mirrors withdrawalsAtOpen in internal/service/report.go.
WITHDRAWALS_AT_OPEN = {"ibkr"}

ANNUALIZATION_DAYS = 365
RISK_FREE_RATES_PCT = [0.0, 3.65]


def journal_for(rows):
    by_conn = {}
    for row in rows:
        by_conn.setdefault((row["exchange"], row["label"]), []).append(row)
    first_day = min(row["date"] for row in rows)

    entries = []

    def post(day, order, account, amount, counter, assertion=None):
        line = f"    {account}  {amount} USD"
        if assertion is not None:
            line += f" = {assertion} USD"
        entries.append((day, order, f"{day} *\n{line}\n    {counter}\n"))

    for (exchange, label), series in by_conn.items():
        account = f"assets:acct:{exchange}:{label}"
        series.sort(key=lambda r: r["date"])
        previous = None
        for row in series:
            day = date.fromisoformat(row["date"])
            eve = day - timedelta(days=1)
            equity, deposits, withdrawals = row["equity"], row["deposits"], row["withdrawals"]
            if previous is None:
                opening_day = day if row["date"] == first_day else eve
                post(opening_day, 2, account, equity, "equity:flows")
                previous = equity
                continue
            if deposits:
                post(eve, 2, account, deposits, "equity:flows")
            if withdrawals:
                when = eve if exchange in WITHDRAWALS_AT_OPEN else day
                post(when, 2 if when == eve else 0, account, -withdrawals, "equity:flows")
            pnl = equity - previous - deposits + withdrawals
            post(day, 1, account, pnl, "income:pnl", assertion=equity)
            previous = equity

    entries.sort(key=lambda e: (e[0], e[1]))
    return "\n".join(text for _, _, text in entries)


def roi_period_pct(hledger, journal_path, begin, end):
    out = subprocess.run(
        [hledger, "roi", "-f", str(journal_path), "--inv", "assets:acct", "--pnl", "income:pnl",
         "-b", begin.isoformat(), "-e", end.isoformat()],
        capture_output=True, text=True)
    if out.returncode != 0:
        sys.exit(f"hledger roi {begin}..{end} on {journal_path.name}: {out.stderr.strip()}")
    summary = [line for line in out.stdout.splitlines() if re.match(r"\|\s*1\s*\|\|", line)]
    if len(summary) != 1:
        sys.exit(f"hledger roi {begin}..{end}: unexpected output\n{out.stdout}")
    cells = [c.strip() for c in summary[0].split("|") if c.strip()]
    return float(cells[-2].rstrip("%"))


def generate_twr(hledger):
    version = subprocess.run([hledger, "--version"], capture_output=True, text=True, check=True).stdout
    version = version.split(",")[0].split("-")[0].strip()
    for fixture in sorted((ORACLE_DIR / "twr").glob("*.json")):
        if fixture.name.endswith(".golden.json"):
            continue
        rows = json.loads(fixture.read_text(encoding="utf-8"), parse_float=Decimal, parse_int=Decimal)["rows"]
        days = sorted({date.fromisoformat(row["date"]) for row in rows})
        with tempfile.TemporaryDirectory() as tmp:
            journal_path = Path(tmp) / (fixture.stem + ".journal")
            journal_path.write_text(journal_for(rows), encoding="utf-8", newline="\n")
            one = timedelta(days=1)
            daily = [{"date": d.isoformat(), "twr_pct": roi_period_pct(hledger, journal_path, d, d + one)}
                     for d in days[1:]]
            total = roi_period_pct(hledger, journal_path, days[1], days[-1] + one)
        golden = {"tool": version, "daily": daily, "total_twr_pct": total}
        out = fixture.with_name(fixture.stem + ".golden.json")
        out.write_text(json.dumps(golden, indent=2) + "\n", encoding="utf-8", newline="\n")
        print(f"wrote {out.relative_to(ORACLE_DIR)}")


def synthetic_equity(days=120, start=10000.0):
    equity = [start]
    for t in range(1, days):
        r = 0.0004 + 0.006 * math.sin(1.3 * t) + 0.004 * math.cos(0.37 * t * t) - 0.003 * math.sin(0.05 * t)
        equity.append(round(equity[-1] * (1 + r), 2))
    return equity


def generate_metrics():
    import empyrical
    import numpy as np

    equity = synthetic_equity()
    values = np.array(equity)
    returns = values[1:] / values[:-1] - 1
    by_rate = []
    for annual_pct in RISK_FREE_RATES_PCT:
        daily_rf = annual_pct / 100 / ANNUALIZATION_DAYS
        by_rate.append({
            "annual_pct": annual_pct,
            "sharpe": float(empyrical.sharpe_ratio(returns, risk_free=daily_rf, annualization=ANNUALIZATION_DAYS)),
            "sortino": float(empyrical.sortino_ratio(returns, required_return=daily_rf, annualization=ANNUALIZATION_DAYS)),
            "downside_deviation": float(empyrical.downside_risk(returns, required_return=daily_rf, annualization=ANNUALIZATION_DAYS)),
        })
    golden = {
        "tool": f"empyrical-reloaded {empyrical.__version__}",
        "annualization_days": ANNUALIZATION_DAYS,
        "equity": equity,
        "volatility": float(empyrical.annual_volatility(returns, annualization=ANNUALIZATION_DAYS)),
        "max_drawdown": float(-empyrical.max_drawdown(returns)),
        "by_risk_free_rate": by_rate,
    }
    out = ORACLE_DIR / "metrics.golden.json"
    out.write_text(json.dumps(golden, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote {out.relative_to(ORACLE_DIR)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("what", nargs="?", choices=["twr", "metrics", "all"], default="all")
    parser.add_argument("--hledger", default="hledger")
    args = parser.parse_args()
    if args.what in ("twr", "all"):
        generate_twr(args.hledger)
    if args.what in ("metrics", "all"):
        generate_metrics()


if __name__ == "__main__":
    main()
