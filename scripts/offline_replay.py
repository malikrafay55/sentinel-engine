"""Standalone offline event replay. Reads JSON only and emits JSON on stdout."""
import argparse
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path

HOUR = 3600000
DAY = 24 * HOUR
POLICIES = {
    "control": (), "cooldown_2h": ("cd2",), "cooldown_4h": ("cd4",),
    "cooldown_12h": ("cd12",), "two_stops": ("two",),
    "one_per_direction": ("one",), "half_second": ("half",),
    "short_only": ("short",), "skip_high_longs": ("score",),
    "min_80": ("min80",), "reduce_on_loss": ("reduce",),
    "cooldown_and_cap": ("cd4", "one"),
    "combined": ("cd4", "one", "two", "score", "reduce"),
    "combined_half": ("cd4", "half", "two", "score", "reduce"),
    "two_hour_cap": ("cd2", "one"),
}


def check_entry(x, flags, active, stops, daily_draw, cfg, count, paper):
    crypto = x["market_type"] in ("spot", "perp")
    same = sum(t["direction"] == x["direction"] and t["market_type"] in ("spot", "perp")
               for t in active) if crypto else 0
    if paper:
        if x["score"] < cfg["auto_min_score"]:
            return "score", 0
        if (x["event_risk_warning"] or (x["gap_warning"] and not cfg["auto_allow_gap_chase"])
                or (x.get("guard") or {}).get("action") == "SUPPRESSED"):
            return "guard", 0
        if count >= cfg["auto_max_daily_trades"]:
            return "daily_cap", 0
        if len(active) >= 3 or any(t["symbol"] == x["symbol"] for t in active):
            return "occupied", 0
        if same >= cfg["max_same_direction_crypto"]:
            return "direction", 0
    for hours in (2, 4, 12):
        if f"cd{hours}" in flags and stops and x["start"] - stops[-1] < hours * HOUR:
            return "cooldown", 0
    if "two" in flags and len(stops) >= 2 and x["start"] - stops[-2] < DAY:
        return "two_stops", 0
    if "one" in flags and same:
        return "direction", 0
    if "short" in flags and x["direction"] == "LONG":
        return "long", 0
    if "score" in flags and x["direction"] == "LONG" and x["score"] >= 80:
        return "high_long", 0
    if "min80" in flags and x["score"] < 80:
        return "score", 0
    if "drift" in flags:
        sign = 1 if x["direction"] == "LONG" else -1
        if sign * (x["entry"] / x["ref"] - 1) * 10000 > 15:
            return "drift", 0
    scale = 0.5 if same and "half" in flags else 1
    if "reduce" in flags:
        if daily_draw >= 2.5 and x["score"] < 85:
            return "drawdown", 0
        scale *= 0.5 if daily_draw >= 2 else 0.75 if daily_draw >= 1 else 1
    return None, scale


def modeled(x, balance, free, scale, bps):
    # Perpetuals, 1x, bps per side includes fees and modeled slippage.
    ref = x["ref"]
    cost = bps / 10000
    risk_unit = abs(ref - x["stop"]) + cost * (ref + x["stop"])
    qty = min(balance * min(x["risk"], 1) * scale / (100 * risk_unit),
              max(free, 0) / (ref * (1 + 2 * cost)))
    y = dict(x, margin=qty * ref * (1 + 2 * cost), pnl=None)
    sign = 1 if x["direction"] == "LONG" else -1
    if x["outcome"] == "OPEN":
        return y
    if x["outcome"] == "EXPIRED_FLAT":
        if x["expiry_pct"] is None or x["expiry_ts"] is None:
            return dict(y, finish=None)
        y["finish"] = max(x["finish"], x["expiry_ts"])
        price = ref * (1 + sign * x["expiry_pct"] / 100)
    else:
        price = {"TARGET_HIT": x["target"], "STOP_HIT": x["stop"]}[x["outcome"]]
    y["pnl"] = qty * (sign * (price - ref) - cost * (price + ref))
    return y


def replay(data, flags=(), paper=False, bps=7, carry=True):
    # Historical mode filters the recorded fills only. Never invent replacement fills.
    trades = data["trades"]
    cfg = data["settings"]
    stream = sorted(data["proposals"] if paper else trades, key=lambda t: (t["start"], t["id"]))
    active = []
    if paper and carry:
        active = [dict(x, id=-x["id"], finish=None) for x in trades
                  if x["start"] < stream[0]["start"] and not x["finish"]]
    starting = 10000 + (sum(t["pnl"] for t in trades if t["finish"]
                            and t["finish"] <= stream[0]["start"]) if paper else 0)
    balance = peak = day_base = week_base = starting
    draw = count = 0
    day = week = None
    stopped = False
    stops = defaultdict(list)
    if paper:
        for t in sorted(trades, key=lambda t: t["finish"] or 0):
            if t["finish"] and t["finish"] <= stream[0]["start"] and t["outcome"] == "STOP_LOSS":
                stops[t["symbol"]].append(t["finish"])
    skips = {}
    closed = []

    def advance(ts):
        nonlocal day, week, day_base, week_base, count
        if ts // DAY != day:
            day, day_base, count = ts // DAY, balance, 0
        if (day + 3) // 7 != week:
            week, week_base = (day + 3) // 7, balance

    def settle(now):
        nonlocal balance, peak, draw, stopped
        due = sorted((x for x in active if x["finish"] and x["finish"] <= now),
                     key=lambda x: (x["finish"], x["id"]))
        for t in due:
            active.remove(t)
            advance(t["finish"])
            balance += t["pnl"]
            peak = max(peak, balance)
            draw = max(draw, 100 * (1 - balance / peak))
            if t["outcome"] in ("STOP_HIT", "STOP_LOSS"):
                stops[t["symbol"]].append(t["finish"])
            closed.append([t["id"], t["pnl"]])
            if paper and (100 * (1 - balance / day_base) >= cfg["daily_loss_limit_pct"]
                          or 100 * (1 - balance / week_base) >= cfg["weekly_loss_limit_pct"]):
                stopped = True

    for x in stream:
        settle(x["start"])
        advance(x["start"])
        if not paper and (x["origin"] != "AUTO" or not x["finish"]):
            active.append(x)
            continue
        if stopped:
            skips[x["id"]] = "breaker"
            continue
        why, scale = check_entry(x, flags, active, stops[x["symbol"]],
                                 100 * (1 - balance / day_base), cfg, count, paper)
        if why:
            skips[x["id"]] = why
            continue
        if paper:
            if x["market_type"] != "perp":
                raise ValueError("No model for qualified non-perpetual entry")
            y = modeled(x, balance, balance - sum(t["margin"] for t in active), scale, bps)
            if y["margin"] <= 0:
                skips[x["id"]] = "margin"
                continue
        else:
            y = dict(x, pnl=x["pnl"] * scale, margin=x["margin"] * scale)
        count += 1
        active.append(y)
    settle(data["asof"])
    profit = sum(v for _, v in closed if v > 0)
    loss = -sum(v for _, v in closed if v < 0)
    return dict(n=len(closed), wins=sum(v > 0 for _, v in closed), net=round(balance-starting, 2),
                draw_pct=round(draw, 3), pf=round(profit/loss, 3) if loss else None,
                paused=stopped, open_ids=[x["id"] for x in active], skips=skips,
                reasons=dict(Counter(skips.values())), closes=closed)


def covered(t):
    times = [t["start"], *(ts for ts, _ in t.get("path", [])), t["finish"]]
    return bool(t.get("path")) and all(0 <= b-a <= 60000 for a, b in zip(times, times[1:]))


def exit_test(t, rule):
    # Use only prior quotes for decisions. Retain recorded fills for untouched size.
    sign = 1 if t["direction"] == "LONG" else -1
    unit = abs(t["entry"] - t["stop"])
    high = 0
    left, realized = 1, 0
    for ts, price in t["path"]:
        if ts >= t["finish"]:
            break
        r = sign * (price - t["entry"]) / unit
        high = max(high, r)
        portion = 0
        if rule in ("partial", "partial_be") and r >= 1 and left == 1:
            portion = 0.5
        elif rule in ("be", "partial_be") and high >= 1 and r <= 0:
            portion = left
        elif rule == "trail" and high >= 1.5 and r <= high - 0.75:
            portion = left
        elif rule == "decay" and ts-t["start"] >= HOUR and r < 0:
            portion = left
        elif rule.startswith("time_") and ts-t["start"] >= int(rule[5:])*HOUR:
            portion = left
        if portion:
            # Entry fee, 2bp exit slip and 5bp exit fee. No invented funding.
            realized += portion*t["qty"]*(sign*(price-t["entry"]) -
                                          0.0005*t["entry"] - 0.0007*price)
            left -= portion
            if not left:
                break
    return realized + left * t["pnl"]


def run(data):
    complete = [t for t in data["trades"] if t["finish"]]
    if any(t["finish"] > data["asof"] for t in complete):
        raise ValueError("Snapshot precedes a recorded close")
    paths = [t for t in complete if t["origin"] == "AUTO" and covered(t)]
    results = {}
    for name, kwargs in (("ledger", {}), ("paused", dict(paper=True)),
                         ("empty", dict(paper=True, carry=False)),
                         ("stress", dict(paper=True, bps=20))):
        results[name] = {k: replay(data, flags, **kwargs) for k, flags in POLICIES.items()}
    results["ledger"]["drift_15"] = replay(data, ("drift",))
    results["ledger"]["combined_drift"] = replay(data, POLICIES["combined"] + ("drift",))
    rules = ("control", "partial", "be", "partial_be", "trail", "decay",
             "time_4", "time_8", "time_12", "time_24")
    results["exits"] = {k: {t["id"]: exit_test(t, k) for t in paths} for k in rules}
    results["counts"] = dict(completed=len(complete), paths=len(paths),
                             proposals=len(data["proposals"]))
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    raw = parser.parse_args().snapshot.read_bytes()
    result = run(json.loads(raw))
    result["sha256"] = hashlib.sha256(raw).hexdigest()
    print(json.dumps(result, allow_nan=False, indent=2))
