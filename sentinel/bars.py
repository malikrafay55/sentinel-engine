import asyncio
import json
import logging
from dataclasses import astuple, dataclass

import aiohttp

from .models import epoch_ms, finite, utc_ms
from .polling import read_body

LOG = logging.getLogger(__name__)
INTERVALS = {"15m": 900_000, "1h": 3_600_000}
VENUE = "binance"


@dataclass(frozen=True)
class Bar:
    symbol: str
    venue: str
    market_type: str
    interval: str
    open_ts_ms: int
    close_ts_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_closed: int = 1


def normalize_bars(payload, symbol, market, interval, cutoff):
    bars = []
    period = INTERVALS[interval]
    for item in payload:
        start, end = epoch_ms(item[0]), epoch_ms(item[6])
        if start % period or end != start + period - 1:
            raise ValueError("invalid kline time bounds")
        if end >= cutoff:
            continue
        op, high, low, close, volume = map(finite, item[1:6])
        if not (0 < low <= min(op, close) <= max(op, close) <= high and volume >= 0):
            raise ValueError("invalid kline OHLCV")
        bars.append(Bar(symbol, VENUE, market, interval, start, end, op, high, low, close, volume))
    if any(right.open_ts_ms <= left.open_ts_ms for left, right in zip(bars, bars[1:])):
        raise ValueError("unordered or duplicate kline response")
    return bars


def load_bars(db, symbol, market, interval, cutoff, limit):
    result = db.execute("""
        SELECT * FROM ohlcv_bars
        WHERE symbol=? AND venue=? AND market_type=? AND interval=?
            AND is_closed=1 AND close_ts_ms < ?
        ORDER BY open_ts_ms DESC LIMIT ?
    """, (symbol, VENUE, market, interval, cutoff, limit))
    bars = [Bar(*row) for row in reversed(result.fetchall())]
    # Return the contiguous tail only; gaps may not silently become indicator inputs.
    for idx in range(len(bars) - 1, 0, -1):
        if bars[idx - 1].close_ts_ms + 1 != bars[idx].open_ts_ms:
            return bars[idx:]
    return bars


class Bars:
    def __init__(self, session, store, symbols, config, startup):
        self.session = session
        self.store = store
        self.config = config
        self.startup = startup
        self.series = [(symbol, market, interval) for symbol in symbols
                       for market in ("spot", "perp") for interval in INTERVALS]
        self.warmed = set()

    async def fetch(self, key, cutoff, limit):
        symbol, market, interval = key
        try:
            body, received = await read_body(self.session, self.config[f"{market}_url"],
                params={"symbol": symbol, "interval": interval, "limit": limit})
            return normalize_bars(json.loads(body), symbol, market, interval, min(received, cutoff)), None
        except (aiohttp.ClientError, OSError, TypeError, ValueError, KeyError, IndexError) as exc:
            return [], f"{key}: {exc}"

    async def batch(self, warmup):
        count = self.config["warmup_bars"]
        keys = [key for key in self.series if key not in self.warmed] if warmup else [
            key for key in self.series if key in self.warmed]
        if not keys:
            return
        current = utc_ms()
        cutoff = self.startup if warmup else current
        # UTC cutoff is frozen before the request; a concurrently closing candle
        # is taken on the next poll.
        results = await asyncio.gather(*(self.fetch(key, cutoff, count + 2 if warmup else 8)
                                         for key in keys))
        self.store.check_disk(current)
        errors = []
        touched = set()
        written = 0
        db = self.store.db
        with db:
            for key, (bars, error) in zip(keys, results, strict=True):
                if warmup:
                    bars = bars[-count:]
                if error or not bars or (warmup and len(bars) != count):
                    errors.append(error or f"{key}: only {len(bars)} closed bars")
                    continue
                saved = db.executemany("""
                    INSERT INTO ohlcv_bars VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(symbol, venue, market_type, interval, open_ts_ms) DO NOTHING
                """, map(astuple, bars))
                written += saved.rowcount
                touched.add(key)
                db.execute("""
                    DELETE FROM ohlcv_bars
                    WHERE symbol=? AND venue=? AND market_type=? AND interval=? AND open_ts_ms < (
                        SELECT open_ts_ms FROM ohlcv_bars
                        WHERE symbol=? AND venue=? AND market_type=? AND interval=?
                        ORDER BY open_ts_ms DESC LIMIT 1 OFFSET ?
                    )
                """, (key[0], VENUE, key[1], key[2], key[0], VENUE, key[1], key[2],
                      self.config["retain_per_series"] - 1))
        if warmup:
            self.warmed.update(touched)
            LOG.info("bar warm-up series=%d/%d newly_written=%d",
                     len(self.warmed), len(self.series), written)
        self.store.health("bars_warmup" if warmup else "bars_live", utc_ms(),
                          "ok" if not errors else "degraded" if touched else "error",
                          error="; ".join(errors) or None, rows=written, successful=bool(touched))
        for error in errors:
            LOG.warning("bars %s", error)

    async def run(self):
        while True:
            await self.batch(warmup=True)
            await self.batch(warmup=False)
            await asyncio.sleep(self.config["poll_sec"])
