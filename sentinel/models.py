import math
import time
from dataclasses import dataclass

MAX_FUTURE_SKEW_MS = 500


def utc_ms():
    return time.time_ns() // 1_000_000


def finite(value):
    if isinstance(value, bool):
        raise ValueError("boolean is not a price")
    value = float(value)
    if not math.isfinite(value):
        raise ValueError("nonfinite number")
    return value


def epoch_ms(value, *, seconds=False):
    if isinstance(value, bool) or isinstance(value, float):
        raise ValueError("expected an integer Unix timestamp")
    result = int(value) * (1000 if seconds else 1)
    if not 0 < result < 253_402_300_800_000:
        raise ValueError("timestamp out of range")
    return result


@dataclass(frozen=True)
class Quote:
    symbol: str
    venue: str
    market_type: str
    bid: float
    ask: float
    bid_size: float
    ask_size: float
    spread_bps: float
    funding_rate: float | None
    mark_price: float | None
    source_ts_ms: int | None
    received_ts_ms: int
    is_delayed: int


def synthetic_quote(symbol, venue, market, price, half_bps, now, delayed):
    width = half_bps / 10_000
    return Quote(symbol, venue, market, price * (1 - width), price * (1 + width),
                 1e12, 1e12, 2 * half_bps, None, None, now, now, delayed)


@dataclass(frozen=True)
class MacroQuote:
    symbol: str
    asset_class: str
    source: str
    price: float
    change_pct: float
    source_ts_ms: int
    received_ts_ms: int
    is_delayed: int
    staleness_sec: float


@dataclass(frozen=True)
class NewsItem:
    content_sha256: str
    source: str
    title: str
    url: str
    published_ts_ms: int
    received_ts_ms: int
    tags_json: str
    raw_summary: str
