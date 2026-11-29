import asyncio
import json
import logging
import re
from dataclasses import replace
from datetime import datetime, timezone
from statistics import mean, median
from urllib.parse import quote
from zoneinfo import ZoneInfo

import aiohttp

from .crypto import normalize_mark, normalize_quote
from .models import MAX_FUTURE_SKEW_MS, epoch_ms, finite, utc_ms
from .polling import read_body

LOG = logging.getLogger(__name__)
NY = ZoneInfo("America/New_York")
CORE = "NVDA AAPL MSFT AMZN META GOOGL TSLA AMD AVGO NFLX JPM XOM CVX SPY QQQ IWM GLD USO TLT".split()
CORE_PERPS = frozenset({"BTCUSDT", "ETHUSDT", "SOLUSDT"})
PRICE_URL = "https://fapi.binance.com/fapi/v1/ticker/price"
BOOK_URL = "https://fapi.binance.com/fapi/v1/ticker/bookTicker"
PREMIUM_URL = "https://fapi.binance.com/fapi/v1/premiumIndex"
FUNDING_INFO_URL = "https://fapi.binance.com/fapi/v1/fundingInfo"
CROWDED_8H_RATE = 0.0005  # +/-5 bps per 8 hours, about 55% a year.
FUNDING_FRESH_MS = 180_000
MOVER_URL = "https://fapi.binance.com/fapi/v1/ticker/24hr"
EXCHANGE_INFO = "https://fapi.binance.com/fapi/v1/exchangeInfo"
DEFAULT_MOVER_EXCLUSIONS = frozenset({
    "SOXLUSDT", "KORUUSDT", "SPCXUSDT", "SKHYNIXUSDT", "TQQQUSDT", "SQQQUSDT",
})
LEVERAGED_SUFFIXES = ("UPUSDT", "DOWNUSDT", "BULLUSDT", "BEARUSDT")
STABLES = {"USDC", "USDT", "BUSD", "FDUSD", "TUSD", "USDP", "USDS", "DAI", "USDE",
           "PYUSD", "USD1", "UST", "USTC", "USDD", "RLUSD", "GUSD", "USDX", "USDG"}
FEED_ERRORS = (aiohttp.ClientError, OSError, ValueError, KeyError, IndexError, TypeError)


def bounded_range(price, low, high):
    return max(0, min(1, (price - low) / (high - low))) if high > low else .5


def symbol_market(meta, received):
    current = meta.get("currentTradingPeriod") or {}
    for segment, label in (("regular", "REGULAR"), ("pre", "PRE"), ("post", "POST")):
        span = current.get(segment) or {}
        if span.get("start", 0) <= received // 1000 < span.get("end", 0):
            return label
    return "CLOSED"


def local_date(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).astimezone(NY).date()


def equity_quote(payload, symbol, received):
    result = payload["chart"]["result"][0]
    meta = result["meta"]
    if meta["symbol"] != symbol:
        raise ValueError("quote symbol mismatch")
    state = symbol_market(meta, received)
    regular = meta["currentTradingPeriod"]["regular"]
    indicator = result["indicators"]["quote"][0]
    points = [(t, finite(p), v) for t, p, v in
              zip(result["timestamp"], indicator["close"], indicator["volume"], strict=True)
              if p is not None and t * 1000 <= received]
    if not points:
        raise ValueError("no observed equity price")
    src, price, _ = points[-1]
    regular_src = int(meta["regularMarketTime"])
    if src <= regular_src <= received // 1000:
        src, price = regular_src, finite(meta["regularMarketPrice"])
    # For a closed market, the most recent trading date is the session being described.
    target_date = local_date(regular["start"] if state != "CLOSED" else src)
    history = {}
    for t, value, volume in points:
        local = datetime.fromtimestamp(t, timezone.utc).astimezone(NY)
        minute = local.hour * 60 + local.minute
        if local.date() == local_date(regular["start"]):
            in_regular = regular["start"] <= t < regular["end"]
        else:
            in_regular = 570 <= minute < 960
        if in_regular:
            history.setdefault(local.date(), []).append((t, value, volume))
    prior = [history[day] for day in sorted(history) if day < target_date]
    if not prior:
        raise ValueError("previous regular close unavailable")
    previous = prior[-1][-1][1]
    session = history.get(target_date, [])
    opens = dict(zip(result["timestamp"], indicator["open"], strict=True))
    first = opens.get(session[0][0]) if session else None
    opening = finite(first) if first is not None else price
    volume = sum(finite(v) for _, _, v in session if v is not None)
    if state in ("PRE", "POST"):
        span = meta["currentTradingPeriod"].get(state.lower()) or {}
        extended = [finite(v) for t, _, v in points if v is not None
                    and span.get("start", 0) <= t < span.get("end", 0)]
        volume = volume + sum(extended) if extended else None
    average = mean(sum(finite(v) for _, _, v in day if v is not None) for day in prior)
    values = [v for _, v, _ in session] + [price]
    source = epoch_ms(src, seconds=True)
    if min(price, previous, opening) <= 0:
        raise ValueError("invalid equity price")
    return {"symbol": symbol, "source": "yahoo_finance", "market_state": state, "price": price,
            "prev_close": previous, "gap_pct": 100 * (opening / previous - 1),
            "day_change_pct": 100 * (price / previous - 1), "volume": volume, "avg_volume": average,
            "source_ts_ms": source, "received_ts_ms": received, "is_delayed": 1,
            "staleness_sec": (received - source) / 1000, "position_in_range": bounded_range(price, min(values), max(values))}


async def fetch_equity(session, urls, symbol):
    for template in urls:
        try:
            body, received = await read_body(session, template.format(symbol=quote(symbol, safe="")),
                params={"interval": "5m", "range": "5d", "includePrePost": "true"})
            return equity_quote(json.loads(body), symbol, received)
        except FEED_ERRORS as error:
            failure = f"{type(error).__name__}: {error}"[:180]
    raise ValueError(f"{symbol}: {failure}")


def save_equity(db, item):
    db.execute("""
        INSERT INTO equity_quotes(symbol,source,market_state,price,prev_close,gap_pct,day_change_pct,
          volume,avg_volume,source_ts_ms,received_ts_ms,is_delayed,staleness_sec,position_in_range)
        VALUES (:symbol,:source,:market_state,:price,:prev_close,:gap_pct,:day_change_pct,
          :volume,:avg_volume,:source_ts_ms,:received_ts_ms,:is_delayed,:staleness_sec,:position_in_range)
    """, item)


async def fetch_open_perp(session, symbol, max_age_ms):
    async def fetch(url):
        body, received = await read_body(session, url, params={"symbol": symbol},
                                         timeout=aiohttp.ClientTimeout(total=4))
        item = json.loads(body)
        if item["symbol"] != symbol:
            raise ValueError("perp quote symbol mismatch")
        if not -MAX_FUTURE_SKEW_MS <= received - epoch_ms(item["time"]) <= max_age_ms:
            raise ValueError("perp quote timestamp outside freshness bounds")
        return item, received

    (book, received), (premium, mark_received) = await asyncio.gather(fetch(BOOK_URL), fetch(PREMIUM_URL))
    mark = normalize_mark({"r": premium["lastFundingRate"], "p": premium["markPrice"], "E": premium["time"]})
    if premium.get("nextFundingTime"):
        mark = replace(mark, next_funding_ts_ms=epoch_ms(premium["nextFundingTime"]))
    quote = normalize_quote({"s": symbol, "b": book["bidPrice"], "a": book["askPrice"],
                             "B": book["bidQty"], "A": book["askQty"], "E": book["time"]},
                            "perp", received, mark)
    return quote, mark, mark_received


async def fetch_live_perp_quote(session, symbol):
    quote, mark, received = await fetch_open_perp(session, symbol, max_age_ms=2999)
    return quote, replace(mark, received_ts_ms=received)


def coin_perpetuals(payload):
    return {item["symbol"] for item in payload["symbols"]
            if item.get("contractType") == "PERPETUAL" and item.get("underlyingType") == "COIN"
            and item.get("quoteAsset") == "USDT" and item.get("status") == "TRADING"}


def parse_movers(payload, received, exclusions=DEFAULT_MOVER_EXCLUSIONS, universe=None):
    rows = []
    for item in payload:
        symbol = item["symbol"]
        if (not re.fullmatch(r"[A-Z0-9]{2,20}USDT", symbol) or symbol[:-4] in STABLES
                or symbol in exclusions or symbol.endswith(LEVERAGED_SUFFIXES)
                or (universe is not None and symbol not in universe)):
            continue
        price, change, volume = map(finite, (item["lastPrice"], item["priceChangePercent"], item["quoteVolume"]))
        count = int(item["count"])
        if price <= 0 or volume <= 0 or count <= 0:
            continue
        low, high = map(finite, (item["lowPrice"], item["highPrice"]))
        rows.append((symbol, price, change, volume, count, bounded_range(price, low, high), received))
    return sorted(rows, key=lambda item: (-item[3], item[0]))[:30]


def funding_intervals(payload):
    """Symbols Binance funds on a non-default schedule, from /fapi/v1/fundingInfo."""
    out = {}
    for item in payload if isinstance(payload, list) else []:
        if isinstance(item, dict) and isinstance(item.get("symbol"), str):
            hours = item.get("fundingIntervalHours")
            if type(hours) is int and 1 <= hours <= 24:
                out[item["symbol"]] = hours
    return out


def parse_funding(payload, symbols, received, intervals=None):
    """Rows for perp_funding_snapshots from the all-symbols /fapi/v1/premiumIndex response."""
    if not isinstance(payload, list):
        raise ValueError("premiumIndex response is not a list")
    intervals = intervals or {}
    rows = []
    for item in payload:
        if not isinstance(item, dict) or item.get("symbol") not in symbols:
            continue
        symbol = item["symbol"]
        mark, index, rate = finite(item["markPrice"]), finite(item["indexPrice"]), finite(item["lastFundingRate"])
        next_funding = int(item["nextFundingTime"])
        if mark <= 0 or index <= 0 or abs(rate) >= 1 or next_funding < 0:
            continue
        hours = intervals.get(symbol, 8)
        rows.append((symbol, mark, index, (mark / index - 1) * 10_000, rate, hours, rate * (24 / hours) * 365 * 100,
                     next_funding, received))
    return rows


def crowding_tag(funding_rate, interval_hours=8):
    """Extreme crowding, judged on the 8-hour equivalent rate so 4h and 1h schedules compare fairly."""
    eight_hour = funding_rate * 8 / interval_hours
    return "CROWDED_LONG" if eight_hour >= CROWDED_8H_RATE else "CROWDED_SHORT" if eight_hour <= -CROWDED_8H_RATE else None


def save_funding(db, rows):
    db.execute("DELETE FROM perp_funding_snapshots")
    db.executemany("INSERT INTO perp_funding_snapshots VALUES (?,?,?,?,?,?,?,?,?)", rows)


def funding_scanner(db, now, limit=15):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='perp_funding_snapshots'").fetchone():
        return None
    cursor = db.execute("""
        SELECT * FROM perp_funding_snapshots WHERE received_ts_ms BETWEEN ? AND ?
        ORDER BY abs(funding_rate * 8.0 / funding_interval_hours) DESC, symbol LIMIT ?
    """, (now - FUNDING_FRESH_MS, now + MAX_FUTURE_SKEW_MS, limit))
    names = [column[0] for column in cursor.description]
    out = []
    for row in cursor:
        item = dict(zip(names, row))
        item["funding_8h_bps"] = item["funding_rate"] * 10_000 * 8 / item["funding_interval_hours"]
        item["extreme_tag"] = crowding_tag(item["funding_rate"], item["funding_interval_hours"])
        out.append(item)
    return out


async def scan_funding(session, store, symbols, intervals):
    """One batch premiumIndex call for every scanned perpetual. Its failure never stops the mover scan."""
    try:
        data, received = await read_body(session, PREMIUM_URL)
        rows = parse_funding(json.loads(data), symbols, received, intervals)
        if not rows:
            raise ValueError("premiumIndex returned none of the scanned symbols")
        with store.db:
            save_funding(store.db, rows)
        store.health("funding_scanner", received, "ok", rows=len(rows))
    except FEED_ERRORS as error:
        store.health("funding_scanner", utc_ms(), "error", error=str(error)[:300])


def mover_threshold(rows):
    return median([item["quote_volume"] for item in rows]) if rows else float("inf")


def save_core_perp_deltas(db, payload, received):
    for item in payload:
        if not isinstance(item, dict):
            continue
        symbol = item.get("symbol")
        if symbol not in CORE_PERPS:
            continue
        try:
            change = finite(item["priceChangePercent"])
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        db.execute("""
            INSERT INTO core_perp_deltas VALUES (?,?,?)
            ON CONFLICT(symbol) DO UPDATE SET day_change_pct=excluded.day_change_pct,
                received_ts_ms=excluded.received_ts_ms
            WHERE excluded.received_ts_ms>=core_perp_deltas.received_ts_ms
        """, (symbol, change, received))


async def fetch_perp_prices(session, symbols):
    payload, received = await read_body(session, PRICE_URL)
    prices = {}
    for item in json.loads(payload):
        if not isinstance(item, dict) or item.get("symbol") not in symbols:
            continue
        try:
            price, observed = finite(item["price"]), epoch_ms(item["time"])
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        if price > 0 and 0 <= received - observed <= 120_000:
            prices[item["symbol"], "perp"] = price, observed
    return received, prices


async def mover_loop(session, store, exclusions=DEFAULT_MOVER_EXCLUSIONS, *, ranges=None, exclusions_loader=None):
    exclusions = DEFAULT_MOVER_EXCLUSIONS | frozenset(exclusions)
    universe, refresh_due, intervals = None, 0, {}
    loop = asyncio.get_running_loop()
    while True:
        start = loop.time()
        try:
            data, received = await read_body(session, MOVER_URL)
            payload = json.loads(data)
            store.check_disk(received)
            with store.db:
                save_core_perp_deltas(store.db, payload, received)
            if start >= refresh_due:
                exchange_info, _ = await read_body(session, EXCHANGE_INFO)
                info_payload = json.loads(exchange_info)
                eligible = coin_perpetuals(info_payload)
                from .exchange_rules import parse_exchange_info, save_exchange_filters

                with store.db:  # Precision and minimum-size rules ride along with the hourly universe refresh.
                    save_exchange_filters(store.db, parse_exchange_info(info_payload, "perp"), received)
                if len(eligible) < 30:
                    raise ValueError("fewer than 30 confirmed Binance coin perpetuals")
                universe, refresh_due = eligible, start + 3600
                try:
                    info, _ = await read_body(session, FUNDING_INFO_URL)
                    intervals = funding_intervals(json.loads(info))
                except FEED_ERRORS:
                    intervals = {}  # Default 8h; the scanner still works.
            active_exclusions = exclusions_loader() if exclusions_loader else exclusions
            rows = parse_movers(payload, received, active_exclusions, universe)
            if len(rows) < 30:
                raise ValueError("fewer than 30 eligible Binance USDT contracts")
            with store.db:
                store.db.execute("DELETE FROM radar_crypto_movers")
                store.db.executemany("INSERT INTO radar_crypto_movers VALUES (?,?,?,?,?,?,?)", rows)
            if ranges is not None:
                instruments = {item["symbol"]: item for item in payload}
                ranges.clear()
                for symbol, price, *_ in rows:
                    item = instruments[symbol]
                    ranges[symbol] = ((finite(item["highPrice"]) - finite(item["lowPrice"])) / price, received)
            store.health("crypto_movers", received, "ok", rows=len(rows))
            LOG.info("radar crypto mover scanner stored %d USDT perpetuals", len(rows))
            if store.db.execute("SELECT 1 FROM sqlite_schema WHERE name='perp_funding_snapshots'").fetchone():
                await scan_funding(session, store, {row[0] for row in rows} | CORE_PERPS, intervals)
        except FEED_ERRORS as error:
            store.health("crypto_movers", utc_ms(), "error", error=str(error))
        await asyncio.sleep(max(0, 60 - (loop.time() - start)))
