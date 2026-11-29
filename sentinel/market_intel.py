"""Sector strength, cross-asset correlation and the regime risk playbook. Read only.

Correlations use only stored prices. When fewer than MIN_PAIRS aligned hourly returns exist, the value is
None with a reason, never an estimate.
"""
import math

from .paper import desk_setting, records

HOUR = 3_600_000
WINDOW_MS = 7 * 24 * HOUR
MIN_PAIRS = 8
SECTORS = (
    ("Mega-Cap Tech", ("AAPL", "MSFT", "AMZN", "META", "GOOGL", "NFLX")),
    ("Semis & AI", ("NVDA", "AMD", "AVGO")),
    ("Broad Indices", ("SPY", "QQQ", "IWM")),
    ("Energy & Metals", ("XOM", "CVX", "USO", "GLD")),
    ("Rates & Banks", ("JPM", "TLT")),
)
INSTRUMENTS = (("BTCUSDT", "BTC"), ("ETHUSDT", "ETH"), ("SOLUSDT", "SOL"), ("SPY", "SPY"), ("CL=F", "Oil"),
               ("GC=F", "Gold"))
CACHE_MS = 30_000
_cache = {}


def sector_pulse(db):
    latest = {row["symbol"]: dict(row) for row in records(db, """
        SELECT q.symbol,q.day_change_pct,q.received_ts_ms FROM equity_quotes q
        WHERE q.id=(SELECT id FROM equity_quotes WHERE symbol=q.symbol ORDER BY received_ts_ms DESC,id DESC LIMIT 1)
    """)}
    out = []
    for name, symbols in SECTORS:
        rows = [latest[symbol] for symbol in symbols
                if symbol in latest and latest[symbol]["day_change_pct"] is not None
                and math.isfinite(latest[symbol]["day_change_pct"])]
        if not rows:
            continue
        ranked = sorted(rows, key=lambda row: (row["day_change_pct"], row["symbol"]))
        out.append({"sector": name, "avg_day_change_pct": math.fsum(r["day_change_pct"] for r in rows) / len(rows),
                    "leader_symbol": ranked[-1]["symbol"], "leader_change_pct": ranked[-1]["day_change_pct"],
                    "laggard_symbol": ranked[0]["symbol"], "laggard_change_pct": ranked[0]["day_change_pct"],
                    "symbol_count": len(rows), "as_of_ts_ms": min(r["received_ts_ms"] for r in rows)})
    return out


def hourly_closes(db, symbol, since, now):
    """Last stored price in each UTC hour: 1h perp bars for crypto, SPY quotes, Yahoo futures quotes."""
    if symbol.endswith("USDT"):
        rows = db.execute("""
            SELECT close_ts_ms - 1, close FROM ohlcv_bars
            WHERE symbol=? AND interval='1h' AND is_closed=1 AND close_ts_ms BETWEEN ? AND ?
              AND market_type=(SELECT market_type FROM ohlcv_bars WHERE symbol=? AND interval='1h'
                               ORDER BY market_type='perp' DESC LIMIT 1)
            ORDER BY close_ts_ms
        """, (symbol, since, now, symbol)).fetchall()
    elif symbol == "SPY":
        rows = db.execute("""
            SELECT source_ts_ms, price FROM equity_quotes WHERE symbol=? AND market_state<>'CLOSED'
              AND source_ts_ms BETWEEN ? AND ? ORDER BY source_ts_ms, id
        """, (symbol, since, now)).fetchall()
    else:
        rows = db.execute("""
            SELECT source_ts_ms, price FROM macro_quotes WHERE symbol=? AND source_ts_ms BETWEEN ? AND ?
            ORDER BY source_ts_ms, id
        """, (symbol, since, now)).fetchall()
    closes = {}
    for ts, value in rows:
        if value is not None and value > 0:
            closes[ts // HOUR] = value
    return closes


def hourly_returns(closes):
    return {hour: closes[hour] / closes[hour - 1] - 1 for hour in closes if hour - 1 in closes}


def pearson(xs, ys):
    n = len(xs)
    if n < 2:
        return None
    mx, my = math.fsum(xs) / n, math.fsum(ys) / n
    sxy = math.fsum((x - mx) * (y - my) for x, y in zip(xs, ys))
    sxx = math.fsum((x - mx) ** 2 for x in xs)
    syy = math.fsum((y - my) ** 2 for y in ys)
    if sxx <= 0 or syy <= 0:
        return None
    return max(-1.0, min(1.0, sxy / math.sqrt(sxx * syy)))


def describe(r):
    if r >= .6:
        return "Moving together"
    if r >= .3:
        return "Loosely moving together"
    if r > -.3:
        return "Little relationship"
    if r > -.6:
        return "Loosely moving opposite"
    return "Moving opposite"


def correlations(db, now):
    since = now - WINDOW_MS - HOUR
    returns = {symbol: hourly_returns(hourly_closes(db, symbol, since, now)) for symbol, _ in INSTRUMENTS}
    out = []
    for i, (a, label_a) in enumerate(INSTRUMENTS):
        for b, label_b in INSTRUMENTS[i + 1:]:
            hours = sorted(set(returns[a]) & set(returns[b]))
            r = pearson([returns[a][h] for h in hours], [returns[b][h] for h in hours]) if len(hours) >= MIN_PAIRS else None
            if len(hours) < MIN_PAIRS:
                note = f"Insufficient samples ({len(hours)} of {MIN_PAIRS} aligned hours)"
            elif r is None:
                note = "No price movement in the aligned hours"
            else:
                note = describe(r)
            out.append({"a": a, "b": b, "label": f"{label_a}–{label_b}", "r": r, "samples": len(hours),
                        "summary": f"{label_a}–{label_b}: {r:+.2f} ({note})" if r is not None
                        else f"{label_a}–{label_b}: {note}", "note": note})
    return out


def active_playbook(db):
    enabled = desk_setting(db, "regime_risk_scaling_enabled")
    if enabled is None:
        return None
    factor = desk_setting(db, "risk_off_scale_factor")
    regime = next(iter(records(db, "SELECT macro_state,vol_state,ts_ms FROM regime_snapshots ORDER BY ts_ms DESC,id DESC LIMIT 1")), None)
    reasons = []
    if regime and regime["macro_state"] == "RISK_OFF":
        reasons.append("Risk-Off")
    if regime and regime["vol_state"] == "HIGH":
        reasons.append("High Volatility")
    return {"enabled": bool(enabled), "factor": factor, "active": bool(enabled) and bool(reasons),
            "reasons": reasons, "macro_state": regime["macro_state"] if regime else None,
            "vol_state": regime["vol_state"] if regime else None}


def regime_risk(db, base=1.0):
    """Suggested risk % for a new idea under the playbook, and the rationale note when it applies."""
    playbook = active_playbook(db)
    if not playbook or not playbook["active"]:
        return base, None
    factor = playbook["factor"]
    return (round(max(0.1, base * factor), 2),
            f"Regime sizing active ({factor:g}x in {' / '.join(playbook['reasons'])})")


def compute_market_intel(db, now):
    return {"sectors": sector_pulse(db), "correlations": correlations(db, now), "active_playbook": active_playbook(db),
            "window_days": WINDOW_MS // (24 * HOUR), "min_pairs": MIN_PAIRS, "computed_ts_ms": now}


def cached_market_intel(db, now):
    """The correlation scan reads a week of quotes, so the snapshot reuses it for 30 seconds per database."""
    path = next((row[2] for row in db.execute("PRAGMA database_list") if row[1] == "main"), "")
    hit = _cache.get(path) if path else None
    if hit and 0 <= now - hit[0] < CACHE_MS:
        intel = dict(hit[1])
        intel["active_playbook"] = active_playbook(db)  # Settings changes show at once.
        return intel
    intel = compute_market_intel(db, now)
    if path:
        _cache[path] = (now, intel)
    return intel
