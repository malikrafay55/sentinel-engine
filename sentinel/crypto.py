import asyncio
import json
import logging
import random
from dataclasses import dataclass

import aiohttp

from .models import MAX_FUTURE_SKEW_MS, Quote, epoch_ms, finite, utc_ms

LOG = logging.getLogger(__name__)
STREAMS = {
    "spot": ("spot_url", "bookTicker"),
    "perp": ("perp_url", "bookTicker"),
    "mark": ("mark_url", "markPrice@1s"),
}


@dataclass(frozen=True)
class Mark:
    funding_rate: float
    price: float
    source_ts_ms: int
    next_funding_ts_ms: int | None = None
    received_ts_ms: int | None = None


def normalize_mark(data):
    mark = Mark(finite(data["r"]), finite(data["p"]), epoch_ms(data["E"]),
                epoch_ms(data["T"]) if data.get("T") else None)
    if mark.price <= 0:
        raise ValueError("invalid mark price")
    return mark


def normalize_quote(data, market, received, mark=None):
    bid, ask = finite(data["b"]), finite(data["a"])
    bid_size, ask_size = finite(data["B"]), finite(data["A"])
    if not (0 < bid <= ask and bid_size > 0 and ask_size > 0):
        raise ValueError("invalid BBO")
    source = epoch_ms(data["E"]) if market == "perp" else None
    return Quote(
        data["s"], "binance", market, bid, ask, bid_size, ask_size,
        (ask - bid) / (bid / 2 + ask / 2) * 10_000,
        mark.funding_rate if mark else None, mark.price if mark else None,
        source, received, 0,
    )


class Binance:
    """Translate Binance public combined streams into the collector interface."""

    def __init__(self, config):
        self.symbols = set(config["symbols"])
        self.config = config

    def channels(self):
        for role, (key, channel) in STREAMS.items():
            streams = "/".join(f"{symbol.lower()}@{channel}" for symbol in sorted(self.symbols))
            yield role, f"{self.config[key]}?streams={streams}"

    def decode(self, role, text, received, mark):
        message = json.loads(text)
        data = message.get("data")
        if not isinstance(data, dict):
            raise ValueError("expected a Binance combined data message")
        symbol = data["s"]
        if symbol not in self.symbols:
            raise ValueError("unexpected instrument")
        if role == "mark":
            if data.get("e") != "markPriceUpdate":
                raise ValueError("unexpected mark event")
            return symbol, normalize_mark(data)
        return symbol, normalize_quote(data, role, received, mark(symbol))


class CryptoCollector:
    def __init__(self, session, store, config, provider, observer=None):
        self.session = session
        self.store = store
        self.config = config
        self.provider = provider
        self.observer = observer
        self.marks = {}
        self.last_write = {}

    def mark(self, symbol, now):
        current = self.marks.get(symbol)
        if current and now - current[0] <= self.config["mark_ttl_sec"]:
            return current[1]
        return None

    async def channel(self, role, url):
        name = f"crypto_{role}"
        loop = asyncio.get_running_loop()
        idle = self.config["idle_timeout_sec"]
        delay = 1.0
        retry = False
        last_skew_health = float("-inf")
        while True:
            if retry:
                self.store.health(name, utc_ms(), "degraded", reconnect=True)
            connected = loop.time()
            ready = False
            try:
                async with self.session.ws_connect(
                    url, timeout=aiohttp.ClientWSTimeout(ws_receive=idle, ws_close=3),
                    autoping=True, heartbeat=15, max_msg_size=64 * 1024,
                ) as ws:
                    connected = loop.time()
                    last_seen = dict.fromkeys(self.provider.symbols, connected)
                    seen = set()
                    last_mark_health = connected - 1
                    async for message in ws:
                        received = utc_ms()
                        now = loop.time()
                        if message.type != aiohttp.WSMsgType.TEXT:
                            raise ConnectionError(f"unexpected WebSocket frame {message.type.name}")
                        try:
                            symbol, value = self.provider.decode(
                                role, message.data, received,
                                lambda instrument: self.mark(instrument, now) if role == "perp" else None,
                            )
                        except (KeyError, TypeError, ValueError, AttributeError) as error:
                            raise ConnectionError(f"could not normalize {name} message: {error}") from error
                        if role == "mark" and value.source_ts_ms > received + MAX_FUTURE_SKEW_MS:
                            if now - last_skew_health >= 5:
                                self.store.health(name, received, "degraded",
                                                  error=f"dropped future-skew mark ({value.source_ts_ms - received:+d} ms)")
                                last_skew_health = now
                            if any(now - timestamp > idle for timestamp in last_seen.values()):
                                raise TimeoutError(f"missing updates for one or more {name} instruments")
                            continue
                        last_seen[symbol] = now
                        seen.add(symbol)
                        ready = seen == self.provider.symbols
                        if role == "mark":
                            previous_mark = self.marks.get(symbol)
                            if previous_mark and value.source_ts_ms < previous_mark[1].source_ts_ms:
                                continue
                            self.marks[symbol] = (now, value)
                            if self.observer is not None:
                                self.observer.on_mark(symbol, value, received)
                            if ready and now - last_mark_health >= 1:
                                self.store.health(name, received, "ok")
                                last_mark_health = now
                        else:
                            if self.observer is not None:
                                self.observer.on_quote(value)
                            key = (role, symbol)
                            previous = self.last_write.get(key, float("-inf"))
                            if ready and now - previous >= self.config["write_interval_sec"]:
                                self.store.quote(name, received, value)
                                self.last_write[key] = now
                        if any(now - timestamp > idle for timestamp in last_seen.values()):
                            raise TimeoutError(f"missing updates for one or more {name} instruments")
                    raise ConnectionError(f"WebSocket closed (code {ws.close_code})")
            except (aiohttp.ClientError, OSError) as error:
                if self.observer is not None:
                    self.observer.on_disconnect(role)
                if role == "mark":
                    self.marks.clear()
                detail = f"{type(error).__name__}: {error}"
                self.store.health(name, utc_ms(), "degraded", error=detail)
                LOG.warning("%s %s", name, detail[:500])
                if ready and loop.time() - connected >= idle:
                    delay = 1.0
                await asyncio.sleep(random.uniform(delay / 2, delay))
                delay = min(delay * 2, self.config["reconnect_max_sec"])
                retry = True

    async def run(self):
        async with asyncio.TaskGroup() as tasks:
            for role, url in self.provider.channels():
                tasks.create_task(self.channel(role, url), name=f"crypto_{role}")
