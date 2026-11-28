"""Read-only candles, trend context and perp crowd positioning for the order ticket.

Every upstream failure degrades to {"available": false}; nothing here writes to the database.
"""
import asyncio
import json
import math
import re
import time
from collections import OrderedDict

import aiohttp

from .indicators import ema
from .polling import bounded_body

CANDLE_SYMBOL = re.compile(r"[A-Z0-9^.=_-]{1,20}")
PERP_SYMBOL = re.compile(r"[A-Z0-9]{2,20}USDT")
MARKETS = {"perp", "spot", "equity_sim"}
INTERVAL_MS = {"15m": 900_000, "1h": 3_600_000}
YAHOO = {"15m": {"interval": "15m", "range": "5d"}, "1h": {"interval": "60m", "range": "1mo"}}
KLINES = {"perp": "https://fapi.binance.com/fapi/v1/klines", "spot": "https://api.binance.com/api/v3/klines"}
FUTURES = "https://fapi.binance.com"
LIMIT = 60
LOCAL_MINIMUM = 30
CROWDED_PCT = 68.0
ERRORS = (aiohttp.ClientError, OSError, ValueError, KeyError, IndexError, TypeError, TimeoutError)


class TTLCache:
    def __init__(self, ttl_sec, max_entries=100, clock=None):
        self.ttl, self.max = ttl_sec, max_entries
        self.clock = clock or time.monotonic
        self.items = OrderedDict()

    def get(self, key):
        hit = self.items.get(key)
        if hit is None:
            return None
        expires, value = hit
        if self.clock() >= expires:
            del self.items[key]
            return None
        return value

    def set(self, key, value, ttl_sec=None):
        self.items.pop(key, None)
        self.items[key] = (self.clock() + (self.ttl if ttl_sec is None else ttl_sec), value)
        while len(self.items) > self.max:
            self.items.popitem(last=False)


def candle_args(symbol, market, interval):
    if not isinstance(symbol, str) or not CANDLE_SYMBOL.fullmatch(symbol):
        raise ValueError("symbol must be 1-20 characters of A-Z, 0-9 or ^.=_-")
    if market not in MARKETS:
        raise ValueError("market_type must be perp, spot or equity_sim")
    if interval not in INTERVAL_MS:
        raise ValueError("interval must be 15m or 1h")
    if market != "equity_sim" and not PERP_SYMBOL.fullmatch(symbol):
        raise ValueError("crypto symbols must be Binance USDT pairs")
    return symbol, market, interval


def positioning_symbol(symbol):
    if not isinstance(symbol, str) or not PERP_SYMBOL.fullmatch(symbol):
        raise ValueError("symbol must be a Binance USDT perpetual such as BTCUSDT")
    return symbol


def finite(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("non-finite number")
    return number


def candle(t, o, h, l, c, v):
    o, h, l, c, v = (finite(x) for x in (o, h, l, c, v))
    if min(o, h, l, c) <= 0 or h < max(o, c, l) or l > min(o, c):
        raise ValueError("inconsistent candle")
    return {"t": int(t), "o": o, "h": h, "l": l, "c": c, "v": v}


def local_candles(db, symbol, market, interval, now):
    if market == "equity_sim":
        return None
    rows = db.execute("""
        SELECT open_ts_ms,open,high,low,close,volume,close_ts_ms FROM ohlcv_bars
        WHERE symbol=? AND venue='binance' AND market_type=? AND interval=? AND is_closed=1 AND close_ts_ms<=?
        ORDER BY open_ts_ms DESC LIMIT ?
    """, (symbol, market, interval, now, LIMIT)).fetchall()
    if len(rows) < LOCAL_MINIMUM or now - rows[0][6] > 2 * INTERVAL_MS[interval]:
        return None
    return [candle(*row[:6]) for row in reversed(rows)]


def parse_klines(payload):
    candles = [candle(row[0], *row[1:6]) for row in payload]
    if any(b["t"] <= a["t"] for a, b in zip(candles, candles[1:])):
        raise ValueError("unordered klines")
    return candles


def parse_yahoo(payload):
    result = payload["chart"]["result"][0]
    quote = result["indicators"]["quote"][0]
    candles = []
    for index, stamp in enumerate(result["timestamp"]):
        values = [quote[key][index] for key in ("open", "high", "low", "close")]
        if any(value is None for value in values):
            continue
        candles.append(candle(stamp * 1000, *values, quote.get("volume", [0] * (index + 1))[index] or 0))
    return candles[-LIMIT:]


def trend(candles):
    closes = [row["c"] for row in candles]
    fast, slow = ema(closes, 9), ema(closes, 21)
    window = candles[-50:]
    label = "Sideways / Mixed"
    if fast is not None and slow is not None:
        if closes[-1] > fast > slow:
            label = "Uptrend"
        elif closes[-1] < fast < slow:
            label = "Downtrend"
    return {"trend_label": label, "ema9": fast, "ema21": slow,
            "high_50": max(row["h"] for row in window) if window else None,
            "low_50": min(row["l"] for row in window) if window else None,
            "ema21_series": ema_series(closes, 21)}


def ema_series(values, period):
    if len(values) < period:
        return []
    value = sum(values[:period]) / period
    out = [None] * (period - 1) + [value]
    alpha = 2 / (period + 1)
    for following in values[period:]:
        value += alpha * (following - value)
        out.append(value)
    return out


async def fetch_json(session, url, params, timeout):
    async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=timeout)) as response:
        response.raise_for_status()
        return json.loads(await bounded_body(response))


async def remote_candles(session, symbol, market, interval, yahoo_urls):
    if market == "equity_sim":
        failure = "no equity chart source configured"
        for template in yahoo_urls:
            try:
                payload = await fetch_json(session, template.format(symbol=symbol),
                                           {**YAHOO[interval], "includePrePost": "true"}, 5)
                return parse_yahoo(payload), "yahoo_finance", True
            except ERRORS as error:
                failure = f"{type(error).__name__}"
        raise ValueError(failure)
    payload = await fetch_json(session, KLINES[market], {"symbol": symbol, "interval": interval, "limit": LIMIT}, 5)
    return parse_klines(payload), "binance", False


def candle_view(symbol, market, interval, candles, source, delayed):
    if len(candles) < 2:
        raise ValueError("not enough candles")
    return {"available": True, "symbol": symbol, "market_type": market, "interval": interval, "source": source,
            "is_delayed": delayed, **trend(candles), "candles": candles}


async def positioning(session, symbol):
    async def get(path, params):
        return await fetch_json(session, FUTURES + path, {"symbol": symbol, **params}, 4)

    current, history, ratio = await asyncio.gather(
        get("/fapi/v1/openInterest", {}),
        get("/futures/data/openInterestHist", {"period": "1h", "limit": 25}),
        get("/futures/data/globalLongShortAccountRatio", {"period": "1h", "limit": 1}),
        return_exceptions=True)
    out = {"available": False, "symbol": symbol, "open_interest_usd": None, "open_interest_contracts": None,
           "oi_change_24h_pct": None, "long_account_pct": None, "short_account_pct": None, "crowding_label": None}
    try:
        out["open_interest_contracts"] = finite(current["openInterest"])
    except ERRORS:
        pass
    try:
        values = [finite(row["sumOpenInterestValue"]) for row in history]
        if values:
            out["open_interest_usd"] = values[-1]
            if len(values) > 1 and values[0] > 0:
                out["oi_change_24h_pct"] = (values[-1] / values[0] - 1) * 100
    except ERRORS:
        pass
    try:
        latest = ratio[-1]
        long_pct, short_pct = finite(latest["longAccount"]) * 100, finite(latest["shortAccount"]) * 100
        out.update(long_account_pct=long_pct, short_account_pct=short_pct,
                   crowding_label="Crowded Longs" if long_pct >= CROWDED_PCT else
                   "Crowded Shorts" if short_pct >= CROWDED_PCT else "Balanced Positioning")
    except ERRORS:
        pass
    out["available"] = any(out[key] is not None for key in ("open_interest_usd", "long_account_pct",
                                                            "open_interest_contracts"))
    return out if out["available"] else {"available": False, "symbol": symbol}
