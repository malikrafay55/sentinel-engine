import asyncio
import hashlib
import json
import logging
import math
import re
import sqlite3
from contextlib import closing
from dataclasses import astuple, dataclass

import aiohttp

from .bars import Bar, INTERVALS as LIVE_INTERVALS, VENUE, normalize_bars
from .models import epoch_ms, finite
from .paper import FUNDING_INTERVAL
from .storage import require_disk

DAY_MS = 86_400_000
FLOOR = 5 * 1024**3
LOG = logging.getLogger(__name__)
BAR_URLS = {
    "spot": "https://api.binance.com/api/v3/klines",
    "perp": "https://fapi.binance.com/fapi/v1/klines",
}
FUNDING_URL = "https://fapi.binance.com/fapi/v1/fundingRate"
PAGE = 1000
INTERVALS = {**LIVE_INTERVALS, "4h": 14_400_000, "1d": DAY_MS}
FUNDING_LEAD_DAYS = 35
SCHEMA = """
CREATE TABLE IF NOT EXISTS bars (
    symbol TEXT, venue TEXT, market_type TEXT, interval TEXT, open_ts_ms INTEGER,
    close_ts_ms INTEGER, open REAL, high REAL, low REAL, close REAL, volume REAL, is_closed INTEGER,
    PRIMARY KEY(symbol,market_type,interval,open_ts_ms)
) WITHOUT ROWID, STRICT;
CREATE TABLE IF NOT EXISTS funding (
    symbol TEXT, ts_ms INTEGER, rate REAL, PRIMARY KEY(symbol,ts_ms)
) WITHOUT ROWID, STRICT;
CREATE TABLE IF NOT EXISTS coverage (
    series TEXT, start_ms INTEGER, end_ms INTEGER, PRIMARY KEY(series,start_ms,end_ms)
) WITHOUT ROWID, STRICT;
"""


@dataclass(frozen=True)
class Funding:
    symbol: str
    ts_ms: int
    rate: float


def normalize_symbols(value):
    result = tuple(dict.fromkeys(item.strip().upper() for item in value.split(",")))
    if not result or any(not re.fullmatch(r"[A-Z0-9]{2,20}USDT", symbol) for symbol in result):
        raise ValueError("use comma-separated Binance USDT symbols")
    return result


def missing_ranges(start, end, covered):
    for left, right in covered:
        if right <= start:
            continue
        if left >= end:
            break
        if left > start:
            yield start, left
        start = max(start, right)
    if start < end:
        yield start, end


def bar_gaps(bars, start, end, period):
    cursor = start
    gaps = []
    for bar in bars:
        if bar.open_ts_ms > cursor:
            gaps.append((cursor, bar.open_ts_ms))
        cursor = bar.open_ts_ms + period
    if cursor < end:
        gaps.append((cursor, end))
    return gaps


def funding_gaps(events, start, end):
    times = [start, *(event.ts_ms for event in events), end]
    # Small settlement timestamp drift and shorter exchange schedules are valid.
    return [(left, right) for left, right in zip(times, times[1:])
            if right - left > FUNDING_INTERVAL + 60_000]


def parse_bars(payload, symbol, market, interval, cutoff):
    if interval in LIVE_INTERVALS:
        return normalize_bars(payload, symbol, market, interval, cutoff)
    result = []
    period = INTERVALS[interval]
    for item in payload:
        start, end = epoch_ms(item[0]), epoch_ms(item[6])
        if start % period or end != start + period - 1:
            raise ValueError(f"invalid {interval} kline bounds")
        if end >= cutoff:
            continue
        op, high, low, close, volume = map(finite, item[1:6])
        if not (0 < low <= min(op, close) <= max(op, close) <= high and volume >= 0):
            raise ValueError("invalid 4h kline OHLCV")
        result.append(Bar(symbol, VENUE, market, interval, start, end, op, high, low, close, volume))
    if any(a.open_ts_ms >= b.open_ts_ms for a,b in zip(result,result[1:])):
        raise ValueError(f"unordered or duplicate {interval} candles")
    return result


async def get_page(session, url, params):
    for attempt in range(5):
        await asyncio.sleep(0.22)
        delay = 2**attempt
        try:
            async with session.get(url, params=params) as response:
                if response.status == 418:
                    raise RuntimeError("Binance returned HTTP 418; stopping requests")
                if response.status == 429 or response.status >= 500:
                    try:
                        header = float(response.headers.get("Retry-After", 0))
                        if math.isfinite(header) and header >= 0:
                            delay = max(delay, header)
                    except ValueError:
                        pass
                    if delay > 60:
                        raise RuntimeError("Binance requested a retry delay over 60 seconds; stopping")
                else:
                    response.raise_for_status()
                    payload = await response.json()
                    if not isinstance(payload, list):
                        raise ValueError("unexpected Binance history response")
                    return payload
        except aiohttp.ClientResponseError:
            raise
        except (aiohttp.ClientError, TimeoutError, OSError) as error:
            if attempt == 4:
                raise RuntimeError(f"history request failed: {type(error).__name__}") from error
        if attempt != 4:
            await asyncio.sleep(delay)
    raise RuntimeError("Binance history requests did not recover")


class History:
    def __init__(self, db, directory, session):
        self.db, self.directory, self.session = db, directory, session
        self.requests = 0

    def missing(self, series, start, end):
        covered = self.db.execute("""
            SELECT start_ms,end_ms FROM coverage WHERE series=? ORDER BY start_ms,end_ms
        """, (series,))
        return missing_ranges(start, end, covered)

    async def page(self, url, **params):
        if self.session is None:
            raise RuntimeError("read-only replay requires qualified cached history")
        self.requests += 1
        return await get_page(self.session, url, params)

    async def bars(self, symbol, market, interval, start, end):
        period = INTERVALS[interval]
        name = "/".join((symbol, market, interval))
        for left, right in list(self.missing(name, start, end)):
            for cursor in range(left, right, PAGE * period):
                until = min(right, cursor + PAGE * period)
                body = await self.page(BAR_URLS[market], symbol=symbol, interval=interval,
                                       startTime=cursor, endTime=until-1, limit=PAGE)
                parsed = parse_bars(body, symbol, market, interval, until)
                if any(not cursor <= item.open_ts_ms < until for item in parsed):
                    raise ValueError(f"out-of-window candle for {name}")
                require_disk(self.directory, FLOOR)
                with self.db:
                    self.db.executemany("INSERT OR IGNORE INTO bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                                        map(astuple, parsed))
                    self.db.execute("INSERT OR IGNORE INTO coverage VALUES (?,?,?)", (name, cursor, until))
        bars = [Bar(*item) for item in self.db.execute("""
            SELECT * FROM bars WHERE symbol=? AND market_type=? AND interval=?
                AND open_ts_ms>=? AND open_ts_ms<? ORDER BY open_ts_ms
        """, (symbol, market, interval, start, end))]
        return bars, bar_gaps(bars, start, end, period)

    async def funding(self, symbol, start, end):
        name = symbol + "/funding"
        for left, right in list(self.missing(name, start, end)):
            cursor = left
            while cursor < right:
                page_end = min(right, cursor + 90 * DAY_MS)
                body = await self.page(FUNDING_URL, symbol=symbol,
                                       startTime=cursor, endTime=page_end-1, limit=PAGE)
                parsed = [Funding(item["symbol"], epoch_ms(item["fundingTime"]),
                                  finite(item["fundingRate"])) for item in body]
                if (any(item.symbol != symbol or not cursor <= item.ts_ms < page_end for item in parsed)
                        or any(a.ts_ms >= b.ts_ms for a,b in zip(parsed,parsed[1:]))):
                    raise ValueError(f"invalid funding page for {symbol}")
                until = parsed[-1].ts_ms + 1 if len(parsed) == PAGE else page_end
                require_disk(self.directory, FLOOR)
                with self.db:
                    self.db.executemany("INSERT OR IGNORE INTO funding VALUES (?,?,?)", map(astuple, parsed))
                    self.db.execute("INSERT OR IGNORE INTO coverage VALUES (?,?,?)", (name, cursor, until))
                cursor = until
        events = [Funding(*item) for item in self.db.execute("""
            SELECT * FROM funding WHERE symbol=? AND ts_ms>=? AND ts_ms<? ORDER BY ts_ms
        """, (symbol, start, end))]
        return events, funding_gaps(events, start, end)


async def download(directory, symbols, start, end, *, four_hour=False, perp_only=False, daily=False):
    require_disk(directory, FLOOR)
    bars, funding, quality = {}, {}, {"bars": {}, "funding": {}}
    path = directory / "history_cache.db"
    if path.is_symlink() or (path.exists() and path.stat().st_nlink != 1):
        raise ValueError("history cache must be an independent regular database")
    with closing(sqlite3.connect(path, timeout=10)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            history = History(db, directory, session)
            async def load_bars(symbol, market, interval, left, right):
                key = (symbol, market, interval)
                bars[key], gaps = await history.bars(*key, left, right)
                quality["bars"]["/".join(key)] = {"count": len(bars[key]), "gaps": gaps}

            intervals = ("4h", "1d") if daily else (*LIVE_INTERVALS, "4h") if four_hour else tuple(LIVE_INTERVALS)
            for symbol in symbols:
                for market in ("perp",) if perp_only else ("spot", "perp"):
                    for interval in intervals:
                        if interval in {"4h", "1d"} and market != "perp":
                            continue
                        period = INTERVALS[interval]
                        left = start - start % period - 200 * period
                        right = end - end % period
                        await load_bars(symbol, market, interval, left, right)
                lead = FUNDING_LEAD_DAYS if four_hour else 1
                funding[symbol], gaps = await history.funding(symbol, start - lead * DAY_MS, end + 1)
                quality["funding"][symbol] = {"count": len(funding[symbol]), "gaps": gaps}
                LOG.info("history cached for %s", symbol)
            if daily:
                await load_bars("BTCUSDT", "spot", "1d", start - start % DAY_MS - DAY_MS, end - end % DAY_MS)
            elif perp_only or "BTCUSDT" not in symbols:
                await load_bars("BTCUSDT", "spot", "15m", start - INTERVALS["15m"], end)
            quality["provider_pages"] = history.requests
    return bars, funding, quality


async def load_xsec(directory, symbols, start, end, *, fetch=False):
    return await load_daily_portfolio(directory, symbols, start, end,
                                      spot_symbols=("BTCUSDT",), spot_lead_days=1, fetch=fetch)


async def load_daily_portfolio(directory, symbols, start, end, *, spot_symbols, spot_lead_days, fetch=False):
    """Use only daily bars and settlements. The replay uses the cache read-only."""
    from .backup import readonly

    require_disk(directory, FLOOR)
    path = directory / "history_cache.db"
    if path.is_symlink() or (path.exists() and path.stat().st_nlink != 1):
        raise ValueError("history cache must be an independent regular database")

    async def collect(db, session):
        history = History(db, directory, session)
        quality = {"bars": {}, "funding": {}, "provider_pages": 0}
        bars, settlements = {}, {}
        digest = hashlib.sha256()
        left = start - 60 * DAY_MS
        for symbol, market, since in [
            *((symbol, "perp", left) for symbol in symbols),
            *((symbol, "spot", start - spot_lead_days * DAY_MS) for symbol in spot_symbols),
        ]:
            series, gaps = await history.bars(symbol, market, "1d", since, end)
            bars[symbol, market] = series
            quality["bars"][f"{symbol}/{market}/1d"] = {
                "count": len(series), "gaps": gaps,
                "first_open_ms": series[0].open_ts_ms if series else None,
                "last_close_ms": series[-1].close_ts_ms if series else None,
            }
            digest.update(json.dumps([astuple(bar) for bar in series], separators=(",", ":")).encode())
        for symbol in symbols:
            events, gaps = await history.funding(symbol, left, end + 1)
            settlements[symbol] = events
            quality["funding"][symbol] = {
                "count": len(events), "gaps": gaps,
                "first_ts_ms": events[0].ts_ms if events else None,
                "last_ts_ms": events[-1].ts_ms if events else None,
            }
            digest.update(json.dumps([astuple(event) for event in events], separators=(",", ":")).encode())
        quality.update(provider_pages=history.requests, data_sha256=digest.hexdigest())
        return bars, settlements, quality

    if not fetch:
        with readonly(path) as db:
            return await collect(db, None)
    with closing(sqlite3.connect(path, timeout=10)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            return await collect(db, session)
