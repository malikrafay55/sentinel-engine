import json
from dataclasses import dataclass
from datetime import datetime, time, timezone
from zoneinfo import ZoneInfo

from .bars import load_bars
from .indicators import atr

NEW_YORK = ZoneInfo("America/New_York")
SYMBOLS = ("^GSPC", "CL=F", "^VIX", "DX-Y.NYB")


@dataclass(frozen=True)
class Regime:
    id: int
    ts_ms: int
    macro_state: str
    vol_state: str
    vix_level: float | None


def market_open(now, holidays, early_closes):
    local = datetime.fromtimestamp(now / 1000, timezone.utc).astimezone(NEW_YORK)
    date = local.date().isoformat()
    return (local.weekday() < 5 and date not in holidays
            and time(9, 30) <= local.time() < (time(13) if date in early_closes else time(16)))


def classify(store, now, config, symbols, previous=None):
    db = store.db
    values = {}
    age = {}
    for symbol in SYMBOLS:
        row = db.execute("""
            SELECT price, change_pct, source_ts_ms FROM macro_quotes
            WHERE symbol=? AND received_ts_ms<=? AND source_ts_ms<=?
            ORDER BY received_ts_ms DESC, id DESC LIMIT 1
        """, (symbol, now, now)).fetchone()
        values[symbol] = (row[0] if symbol == "^VIX" else row[1]) if row else None
        age[symbol] = (now - row[2]) / 1000 if row else None
    spx, oil, vix, dxy = (values[s] for s in SYMBOLS)
    active = market_open(now, config["holidays"], config["early_closes"])
    equity_stale = any(age[s] is None or age[s] > config["macro_stale_sec"] for s in ("^GSPC", "^VIX"))
    macro = "NEUTRAL"
    if equity_stale and not active:
        macro = "MARKET_CLOSED"
    elif not equity_stale:
        fresh_oil_dxy = all(age[s] is not None and age[s] <= config["macro_stale_sec"] for s in ("CL=F", "DX-Y.NYB"))
        if (spx <= -config["spx_move_pct"] or vix >= config["vix_risk_off"]
                or (fresh_oil_dxy and oil >= config["oil_risk_off_pct"] and dxy >= config["dxy_risk_off_pct"])):
            macro = "RISK_OFF"
        elif spx >= config["spx_move_pct"] and vix < config["vix_risk_on_max"]:
            macro = "RISK_ON"
    news = db.execute("""
        SELECT count(*) FROM news_items AS news
        WHERE news.published_ts_ms BETWEEN ? AND ? AND news.received_ts_ms<=?
            AND EXISTS (SELECT 1 FROM json_each(news.tags_json)
                        WHERE value IN ('fed','macro','oil','geopolitics'))
    """, (now - 6 * 3_600_000, now, now)).fetchone()[0]
    sizes = {}
    for symbol in symbols:
        bars = load_bars(db, symbol, "perp", "1h", now, 200)
        result = atr(bars, config["atr_period"])
        if result is not None and now - bars[-1].close_ts_ms <= 3_720_000:
            sizes[symbol] = 100 * result / bars[-1].close
    average = sum(sizes.values()) / len(sizes) if sizes else None
    volatility = "NORMAL"
    if average is not None:
        if average < config["atr_low_pct"]:
            volatility = "LOW"
        elif average >= config["atr_high_pct"]:
            volatility = "HIGH"
    if (previous and (macro, volatility) == (previous.macro_state, previous.vol_state)
            and 0 <= now - previous.ts_ms < config["poll_sec"] * 1000):
        return previous
    store.check_disk(now)
    details = {"us_core_session_open": active, "equity_context_stale": equity_stale,
               "source_age_sec": age, "atr_pct_by_symbol": sizes, "mean_atr_pct": average}
    with db:
        row = db.execute("""
            INSERT INTO regime_snapshots
                (ts_ms, macro_state, vol_state, spx_change_pct, oil_change_pct, vix_level,
                 dxy_change_pct, recent_macro_news_count, details_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (now, macro, volatility, spx, oil, vix, dxy, news, json.dumps(details, allow_nan=False)))
    return Regime(row.lastrowid, now, macro, volatility, vix)
