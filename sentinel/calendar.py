"""Deterministic US economic release schedule. All source times are Eastern."""
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")

# Federal Reserve revised calendar, November 12, 2026. October 2027 is a
# strategy meeting without a rate decision.
FOMC = ("2026-12-09", "2027-01-27", "2027-03-17", "2027-04-28", "2027-06-09",
        "2027-07-28", "2027-09-15", "2027-11-17")
# Bureau of Labor Statistics release schedules.
CPI = ("2026-12-10", "2027-01-13", "2027-02-11", "2027-03-10", "2027-04-13",
       "2027-05-12", "2027-06-10", "2027-07-14", "2027-08-11", "2027-09-14",
       "2027-10-14", "2027-11-10", "2027-12-10")
JOBS = ("2026-12-04", "2027-01-08", "2027-02-05", "2027-03-05", "2027-04-02",
        "2027-05-07", "2027-06-04", "2027-07-02", "2027-08-06", "2027-09-03",
        "2027-10-08", "2027-11-05", "2027-12-03")
# EIA Weekly Petroleum Status Report schedule. The keys are the original
# Wednesdays and the return times are noon Eastern on the next day.
EIA_NOON_THURSDAY = frozenset((
    "2026-01-21", "2026-02-18", "2026-05-27", "2026-09-09", "2026-10-14", "2026-11-11",
    "2027-01-20", "2027-02-17", "2027-06-02", "2027-07-07", "2027-09-08", "2027-10-13",
    "2028-01-19",
))
WEEK = timedelta(days=7)


def event(day, at, name, category, impact):
    timestamp = datetime.combine(day, at, NY)
    return {"name": name, "category": category, "ts_ms": int(timestamp.timestamp() * 1000), "impact": impact}


FIXED = tuple(
    event(date.fromisoformat(day), at, name, category, "HIGH")
    for dates, at, name, category in (
        (FOMC, time(14), "FOMC Rate Decision", "FOMC"),
        (CPI, time(8, 30), "US CPI Inflation", "CPI"),
        (JOBS, time(8, 30), "US Jobs Report", "NFP"),
    ) for day in dates
)


def calendar_status(now_ms, window_minutes=30, *, holidays=()):
    today = datetime.fromtimestamp(now_ms / 1000, NY).date()
    wednesday = today + timedelta(days=(2 - today.weekday()) % 7) - WEEK
    configured = {str(day) for day in holidays}
    events = list(FIXED)
    for offset in range(7):
        day = wednesday + WEEK * offset
        if day.isoformat() in EIA_NOON_THURSDAY:
            day, at = day + timedelta(days=1), time(12)
        elif day.isoformat() in configured:
            day, at = day + timedelta(days=1), time(11)
        else:
            at = time(10, 30)
        events.append(event(day, at, "Weekly Crude Oil Inventories", "EIA", "MEDIUM"))
    events.sort(key=lambda row: row["ts_ms"])
    active = [row for row in events if abs(row["ts_ms"] - now_ms) <= window_minutes * 60_000]
    upcoming = [row for row in events if row["ts_ms"] > now_ms]
    next_major = next((row for row in upcoming if row["impact"] == "HIGH"), None)
    return {"active_event": min(active, key=lambda row: abs(row["ts_ms"] - now_ms), default=None),
            "upcoming": upcoming[:5], "next_major": next_major}


def guarded_event(now_ms, rule, holidays=()):
    if rule["enabled"]:
        return calendar_status(now_ms, rule["params"]["window_minutes"], holidays=holidays)["active_event"]
    return None
