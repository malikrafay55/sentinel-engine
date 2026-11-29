"""Exchange precision rules and order-book depth fills, with exact Decimal arithmetic."""
import asyncio
import json
from dataclasses import dataclass
from decimal import ROUND_DOWN, ROUND_UP, Decimal, InvalidOperation

import aiohttp

from .paper import records

PERP_DEPTH = "https://fapi.binance.com/fapi/v1/depth"
SPOT_DEPTH = "https://api.binance.com/api/v3/depth"
SPOT_EXCHANGE_INFO = "https://api.binance.com/api/v3/exchangeInfo"
DEPTH_TIMEOUT = aiohttp.ClientTimeout(total=3)
FILTER_VENUE = "binance"


def _dec(value):
    try:
        number = Decimal(str(value))
    except InvalidOperation as error:
        raise ValueError(f"not a decimal: {value!r}") from error
    if not number.is_finite():
        raise ValueError(f"not a finite decimal: {value!r}")
    return number


def quantize_qty_down(qty, step_size):
    """Floor a quantity to the exchange step so risk and margin caps are never exceeded."""
    step = _dec(step_size)
    if step <= 0 or qty <= 0:
        return 0.0
    return float((_dec(qty) / step).to_integral_value(rounding=ROUND_DOWN) * step)


def quantize_price(price, tick_size, mode):
    """Round a price to the tick. DOWN/UP pick the conservative side for the caller's use."""
    tick = _dec(tick_size)
    rounding = {"DOWN": ROUND_DOWN, "UP": ROUND_UP}[mode.upper().replace("ROUND_", "")]
    return float((_dec(price) / tick).to_integral_value(rounding=rounding) * tick)


def validate_order_filters(qty, price, flt):
    """Return (quantized_qty, None) or (0.0, reason) for an order at `price`."""
    quantized = quantize_qty_down(qty, flt["step_size"])
    if quantized < flt["min_qty"] or quantized <= 0:
        return 0.0, "BELOW_MIN_QTY"
    if quantized * price < flt["min_notional"]:
        return 0.0, "BELOW_MIN_NOTIONAL"
    return quantized, None


def parse_exchange_info(payload, market_type):
    """Rules for every trading symbol in a Binance exchangeInfo payload."""
    rows = []
    for item in payload.get("symbols", ()):
        if item.get("status") not in (None, "TRADING"):
            continue
        filters = {f.get("filterType"): f for f in item.get("filters", ())}
        price, lot = filters.get("PRICE_FILTER"), filters.get("LOT_SIZE")
        if not price or not lot:
            continue
        notional = filters.get("MIN_NOTIONAL") or filters.get("NOTIONAL") or {}
        minimum = notional.get("notional", notional.get("minNotional", 0))
        try:
            tick, step = _dec(price["tickSize"]).normalize(), _dec(lot["stepSize"]).normalize()
            min_qty, min_notional = float(_dec(lot["minQty"])), float(_dec(minimum))
        except (KeyError, ValueError):
            continue
        if tick <= 0 or step <= 0 or min_qty <= 0 or min_notional < 0:
            continue
        rows.append({"symbol": item["symbol"], "market_type": market_type, "tick_size": format(tick, "f"),
                     "step_size": format(step, "f"), "min_qty": min_qty, "min_notional": min_notional})
    return rows


def save_exchange_filters(db, rows, now, venue=FILTER_VENUE):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='exchange_filters'").fetchone():
        return 0
    db.executemany("""
        INSERT INTO exchange_filters(symbol,venue,market_type,tick_size,step_size,min_qty,min_notional,fetched_ts_ms)
        VALUES (?,?,?,?,?,?,?,?)
        ON CONFLICT(symbol,venue,market_type) DO UPDATE SET tick_size=excluded.tick_size,
            step_size=excluded.step_size,min_qty=excluded.min_qty,min_notional=excluded.min_notional,
            fetched_ts_ms=excluded.fetched_ts_ms
    """, [(r["symbol"], venue, r["market_type"], r["tick_size"], r["step_size"], r["min_qty"], r["min_notional"], now)
          for r in rows])
    return len(rows)


def exchange_filter(db, symbol, venue, market_type):
    if market_type not in ("spot", "perp") or not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='exchange_filters'").fetchone():
        return None
    row = next(iter(records(db, "SELECT * FROM exchange_filters WHERE symbol=? AND venue=? AND market_type=?",
                            (symbol, venue, market_type))), None)
    return dict(row) if row else None


async def refresh_spot_filters(session, db, symbols, now):
    """Spot rules for the configured spot symbols only; the full spot payload is several megabytes."""
    if not symbols:
        return 0
    params = {"symbols": json.dumps(sorted(symbols), separators=(",", ":"))}
    async with session.get(SPOT_EXCHANGE_INFO, params=params, timeout=aiohttp.ClientTimeout(total=10)) as response:
        response.raise_for_status()
        payload = await response.json(content_type=None)
    with db:
        return save_exchange_filters(db, parse_exchange_info(payload, "spot"), now)


# Order-book depth -------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class DepthFill:
    fillable: bool
    vwap_price: float
    top_price: float
    slippage_bps: float
    available_qty: float
    levels_consumed: int


def walk_orderbook(levels, target_qty, side):
    """Walk asks ascending for BUY or bids descending for SELL until target_qty is filled."""
    if side not in ("BUY", "SELL"):
        raise ValueError("side must be BUY or SELL")
    book = sorted(((float(p), float(q)) for p, q in levels if float(q) > 0 and float(p) > 0),
                  key=lambda level: level[0], reverse=side == "SELL")
    if not book or target_qty <= 0:
        return DepthFill(False, 0.0, book[0][0] if book else 0.0, 0.0, sum(q for _, q in book), 0)
    remaining, cost, used = _dec(target_qty), Decimal(0), 0
    available = sum((_dec(q) for _, q in book), Decimal(0))
    for price, qty in book:
        if remaining <= 0:
            break
        take = min(remaining, _dec(qty))
        cost += take * _dec(price)
        remaining -= take
        used += 1
    top = book[0][0]
    if remaining > 0:
        return DepthFill(False, 0.0, top, 0.0, float(available), used)
    vwap = float(cost / _dec(target_qty))
    sign = 1 if side == "BUY" else -1
    return DepthFill(True, vwap, top, sign * (vwap - top) / top * 10_000, float(available), used)


def book_side(depth, side):
    """The levels a BUY (asks) or SELL (bids) walks."""
    return depth["asks"] if side == "BUY" else depth["bids"]


async def fetch_orderbook_depth(session, symbol, market_type, limit=20):
    url = PERP_DEPTH if market_type == "perp" else SPOT_DEPTH
    async with session.get(url, params={"symbol": symbol, "limit": str(limit)}, timeout=DEPTH_TIMEOUT) as response:
        response.raise_for_status()
        payload = await response.json(content_type=None)
    bids = [(float(p), float(q)) for p, q in payload["bids"][:limit]]
    asks = [(float(p), float(q)) for p, q in payload["asks"][:limit]]
    if not bids or not asks:
        raise ValueError("empty order book")
    return {"bids": bids, "asks": asks}


def depth_preview(depth, flt=None):
    bids, asks = depth["bids"], depth["asks"]
    return {"top_bid": bids[0][0], "top_ask": asks[0][0],
            "book_depth_usd_20": sum(p * q for p, q in bids[:20]) + sum(p * q for p, q in asks[:20]),
            "step_size": flt["step_size"] if flt else None, "min_notional": flt["min_notional"] if flt else None}


async def gather_depths(session, wanted):
    """Fetch several books concurrently; a failed book is simply absent (callers fall back to modeled slippage)."""
    limit = asyncio.Semaphore(4)

    async def one(key):
        async with limit:
            return await fetch_orderbook_depth(session, *key)
    results = await asyncio.gather(*(one(key) for key in wanted), return_exceptions=True)
    return {key: result for key, result in zip(wanted, results) if isinstance(result, dict)}
