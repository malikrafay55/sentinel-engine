"""Cross-check a crypto entry price against a second public venue (OKX, then Bybit). No keys needed.

Fail-open when no second venue lists the coin or both are down; fail-closed only on a confirmed divergence.
"""
import asyncio
import time
from collections import OrderedDict
from dataclasses import asdict, dataclass

import aiohttp

OKX = "https://www.okx.com/api/v5/market/ticker"
BYBIT = "https://api.bybit.com/v5/market/tickers"
TIMEOUT = aiohttp.ClientTimeout(total=3)
CACHE_SEC = 10
CACHE_MAX = 100


@dataclass(frozen=True)
class SanityResult:
    status: str  # OK | DIVERGED | UNAVAILABLE
    secondary_venue: str | None
    secondary_price: float | None
    divergence_pct: float | None

    def as_dict(self):
        return asdict(self)


class SecondaryQuotes:
    def __init__(self, okx=OKX, bybit=BYBIT, clock=time.monotonic):
        self.okx, self.bybit, self.clock = okx, bybit, clock
        self.cache = OrderedDict()

    async def okx_price(self, session, symbol):
        base = symbol[:-4]
        async with session.get(self.okx, params={"instId": f"{base}-USDT-SWAP"}, timeout=TIMEOUT) as response:
            response.raise_for_status()
            payload = await response.json(content_type=None)
        item = (payload.get("data") or [None])[0]
        if payload.get("code") not in ("0", 0) or not item:
            raise ValueError("not listed on OKX")
        bid, ask = float(item.get("bidPx") or 0), float(item.get("askPx") or 0)
        return (bid + ask) / 2 if bid > 0 and ask > 0 else float(item["last"])

    async def bybit_price(self, session, symbol):
        async with session.get(self.bybit, params={"category": "linear", "symbol": symbol}, timeout=TIMEOUT) as response:
            response.raise_for_status()
            payload = await response.json(content_type=None)
        rows = (payload.get("result") or {}).get("list") or []
        if payload.get("retCode") != 0 or not rows:
            raise ValueError("not listed on Bybit")
        bid, ask = float(rows[0].get("bid1Price") or 0), float(rows[0].get("ask1Price") or 0)
        return (bid + ask) / 2 if bid > 0 and ask > 0 else float(rows[0]["lastPrice"])

    async def price(self, session, symbol):
        hit = self.cache.get(symbol)
        if hit and self.clock() - hit[0] < CACHE_SEC:
            return hit[1]
        result = None
        for venue, fetch in (("OKX", self.okx_price), ("Bybit", self.bybit_price)):
            try:
                value = await fetch(session, symbol)
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError, KeyError, TypeError, IndexError):
                continue
            if value and value > 0:
                result = (venue, value)
                break
        self.cache[symbol] = (self.clock(), result)
        self.cache.move_to_end(symbol)
        while len(self.cache) > CACHE_MAX:
            self.cache.popitem(last=False)
        return result


DEFAULT_QUOTES = SecondaryQuotes()


async def check_price_sanity(session, symbol, primary_price, max_divergence_pct, quotes=DEFAULT_QUOTES):
    if not symbol.endswith("USDT") or not primary_price or primary_price <= 0:
        return SanityResult("UNAVAILABLE", None, None, None)
    found = await quotes.price(session, symbol)
    if found is None:
        return SanityResult("UNAVAILABLE", None, None, None)
    venue, price = found
    divergence = abs(primary_price - price) / price * 100
    return SanityResult("DIVERGED" if divergence > max_divergence_pct else "OK", venue, price, divergence)
