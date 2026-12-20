"""Check whether today's IST data is already complete so retry cron runs can skip."""
from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
DATA_DIR = Path(__file__).resolve().parent.parent / "docs" / "data"


def is_gainers_done(today_str: str) -> bool:
    month_file = DATA_DIR / f"{today_str[:7]}.json"
    if not month_file.exists():
        return False
    try:
        data = json.loads(month_file.read_text(encoding="utf-8"))
        return str(data.get("end_date") or "") >= today_str
    except (OSError, ValueError):
        return False


def is_oi_done(today_str: str) -> bool:
    year_file = DATA_DIR / "fii_dii" / f"{today_str[:4]}.json"
    if not year_file.exists():
        return False
    try:
        data = json.loads(year_file.read_text(encoding="utf-8"))
        days = data.get("days") or []
        if not days:
            return False
        latest = days[-1]
        if str(latest.get("d") or "") < today_str:
            return False
        return all(k in latest for k in ("oi", "vol", "fs", "c"))
    except (OSError, ValueError):
        return False


def is_monitor_done(target_str: str) -> bool:
    mon_file = DATA_DIR / "monitor" / "daily.json"
    if not mon_file.exists():
        return False
    try:
        data = json.loads(mon_file.read_text(encoding="utf-8"))
        return str(data.get("end_date") or "") >= target_str
    except (OSError, ValueError):
        return False


def is_stockbee_done(target_str: str) -> bool:
    sb_file = DATA_DIR / "stockbee" / "latest.json"
    if not sb_file.exists():
        return False
    try:
        data = json.loads(sb_file.read_text(encoding="utf-8"))
        return str(data.get("date") or "") >= target_str
    except (OSError, ValueError):
        return False


def is_live_done(target_str: str) -> bool:
    live_file = DATA_DIR / "live" / "universe.json"
    if not live_file.exists():
        return False
    try:
        data = json.loads(live_file.read_text(encoding="utf-8"))
        return str(data.get("base_date") or "") >= target_str
    except (OSError, ValueError):
        return False


def is_sectors_done(target_str: str) -> bool:
    sec_file = DATA_DIR / "sectors" / "watchlist.json"
    if not sec_file.exists():
        return False
    try:
        data = json.loads(sec_file.read_text(encoding="utf-8"))
        return str(data.get("base_date") or "") >= target_str
    except (OSError, ValueError):
        return False


def latest_expected_trading_day(now_ist: dt.datetime) -> dt.date:
    """Return the most recent expected trading weekday (prior weekday if before 15:30 IST close)."""
    day = now_ist.date()
    if day.weekday() < 5 and now_ist.time() < dt.time(15, 30):
        day -= dt.timedelta(days=1)
    while day.weekday() >= 5:
        day -= dt.timedelta(days=1)
    return day


def main() -> None:
    now_ist = dt.datetime.now(IST)
    target_str = latest_expected_trading_day(now_ist).isoformat()
    force_run = os.environ.get("FORCE_RUN", "").strip().lower() == "true"

    run_gainers = True if force_run else not is_gainers_done(target_str)
    run_oi = True if force_run else not is_oi_done(target_str)
    run_monitor = True if force_run else not is_monitor_done(target_str)
    run_stockbee = True if force_run else (run_monitor or not is_stockbee_done(target_str))
    run_live = True if force_run else (run_monitor or not is_live_done(target_str))
    run_sectors = True if force_run else (run_monitor or not is_sectors_done(target_str))
    need_any = run_gainers or run_oi or run_monitor or run_stockbee or run_live or run_sectors

    print(
        f"IST now={now_ist.strftime('%Y-%m-%d %H:%M')}, target={target_str}, force={force_run} -> "
        f"run_gainers={run_gainers}, run_oi={run_oi}, run_monitor={run_monitor}, "
        f"run_stockbee={run_stockbee}, run_live={run_live}, run_sectors={run_sectors}, need_any={need_any}"
    )

    gh_out = os.environ.get("GITHUB_OUTPUT")
    if gh_out:
        with open(gh_out, "a", encoding="utf-8") as fh:
            fh.write(f"run_gainers={'true' if run_gainers else 'false'}\n")
            fh.write(f"run_oi={'true' if run_oi else 'false'}\n")
            fh.write(f"run_monitor={'true' if run_monitor else 'false'}\n")
            fh.write(f"run_stockbee={'true' if run_stockbee else 'false'}\n")
            fh.write(f"run_live={'true' if run_live else 'false'}\n")
            fh.write(f"run_sectors={'true' if run_sectors else 'false'}\n")
            fh.write(f"need_any={'true' if need_any else 'false'}\n")


if __name__ == "__main__":
    main()
