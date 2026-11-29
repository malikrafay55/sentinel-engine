import asyncio
import json

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel import charts
from sentinel.charts import TTLCache, ema_series, trend
from sentinel.indicators import ema
from sentinel.models import utc_ms
from sentinel.web import create_app
from test_paper import CONFIG, store  # noqa: F401

M15 = 900_000
YAHOO = {"macro": {"urls": ["https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"]}}


def bars(store, symbol, closes, *, interval="15m", end=None, market="perp"):
    step = charts.INTERVAL_MS[interval]
    end = end if end is not None else utc_ms() - utc_ms() % step
    start = end - len(closes) * step
    with store.db:
        store.db.executemany("INSERT INTO ohlcv_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", [
            (symbol, "binance", market, interval, start + i * step, start + (i + 1) * step - 1,
             close, close * 1.01, close * .99, close, 10.0, 1) for i, close in enumerate(closes)])


def klines(count=60, base=100.0, step=1.0):
    start = utc_ms() - count * M15
    return [[start + i * M15, str(base + i * step), str(base + i * step + 1), str(base + i * step - 1),
             str(base + i * step + .5), "12", start + (i + 1) * M15 - 1] for i in range(count)]


class Calls:
    def __init__(self, handler):
        self.handler, self.urls = handler, []

    async def __call__(self, session, url, params, timeout):
        self.urls.append((url, dict(params)))
        return await self.handler(url, params)


async def no_network(url, params):
    raise AssertionError("unexpected upstream call " + url)


def run(store, monkeypatch, handler, requests, config=None):
    calls = Calls(handler)
    monkeypatch.setattr("sentinel.charts.fetch_json", calls)
    out = []

    async def scenario():
        async with TestServer(create_app(store.db_path, paper_config=CONFIG["paper"], integration_config=config)) as server, \
                aiohttp.ClientSession() as client:
            for path, query in requests:
                async with client.get(server.make_url(path), params=query) as response:
                    out.append((response.status, await response.json()))

    asyncio.run(scenario())
    return out, calls


@pytest.mark.parametrize("query", [
    {"symbol": "../etc", "market_type": "perp"}, {"symbol": "http://evil", "market_type": "perp"},
    {"symbol": "btcusdt", "market_type": "perp"}, {"symbol": "BTC USDT", "market_type": "perp"},
    {"symbol": "", "market_type": "perp"}, {"symbol": "A" * 21, "market_type": "equity_sim"},
    {"symbol": "BTCUSDT", "market_type": "futures"}, {"symbol": "BTCUSDT", "market_type": "perp", "interval": "5m"},
    {"symbol": "NVDA", "market_type": "perp"}, {"market_type": "perp"},
])
def test_candles_reject_malformed_or_ssrf_input(store, monkeypatch, query):
    (result,), calls = run(store, monkeypatch, no_network, [("/api/candles", query)])
    assert result[0] == 400 and "error" in result[1] and not calls.urls


@pytest.mark.parametrize("symbol", ["../etc", "http://evil", "btcusdt", "NVDA", "BTC USDT", "X" * 30 + "USDT"])
def test_positioning_rejects_bad_symbols(store, monkeypatch, symbol):
    (result,), calls = run(store, monkeypatch, no_network, [("/api/positioning", {"symbol": symbol})])
    assert result[0] == 400 and not calls.urls


def test_local_bars_serve_without_network_with_trend_and_cache(store, monkeypatch):
    bars(store, "BTCUSDT", [100 + i for i in range(60)])
    bars(store, "ETHUSDT", [200 - i for i in range(60)])
    bars(store, "SOLUSDT", [100 + i for i in range(57)] + [150, 148, 146])
    query = {"market_type": "perp", "interval": "15m"}
    results, calls = run(store, monkeypatch, no_network, [
        ("/api/candles", {"symbol": "BTCUSDT", **query}), ("/api/candles", {"symbol": "ETHUSDT", **query}),
        ("/api/candles", {"symbol": "SOLUSDT", **query}), ("/api/candles", {"symbol": "BTCUSDT", **query})])
    assert not calls.urls and all(status == 200 for status, _ in results)
    up, down, mixed, again = (body for _, body in results)
    assert (up["available"], up["source"], up["is_delayed"], up["trend_label"]) == (True, "local_db", False, "Uptrend")
    assert down["trend_label"] == "Downtrend" and mixed["trend_label"] == "Sideways / Mixed"
    closes = [c["c"] for c in up["candles"]]
    assert len(up["candles"]) == 60 and up["ema9"] == pytest.approx(ema(closes, 9))
    assert up["ema21"] == pytest.approx(ema(closes, 21)) and up["ema21_series"][-1] == pytest.approx(up["ema21"])
    assert up["high_50"] == pytest.approx(max(c["h"] for c in up["candles"][-50:]))
    assert again == up


def test_stale_or_short_local_bars_fall_back_to_binance_and_cache(store, monkeypatch):
    bars(store, "BTCUSDT", [100 + i for i in range(60)], end=utc_ms() - 3 * M15)  # stale
    bars(store, "ETHUSDT", [100 + i for i in range(20)])  # too few

    async def binance(url, params):
        assert url == charts.KLINES[params["symbol"] == "BTCUSDT" and "perp" or "spot"]
        assert params["limit"] == 60 and params["interval"] == "15m"
        return klines()

    results, calls = run(store, monkeypatch, binance, [
        ("/api/candles", {"symbol": "BTCUSDT", "market_type": "perp"}),
        ("/api/candles", {"symbol": "ETHUSDT", "market_type": "spot"}),
        ("/api/candles", {"symbol": "BTCUSDT", "market_type": "perp"})])
    assert [body["source"] for _, body in results] == ["binance", "binance", "binance"]
    assert results[0][1]["trend_label"] == "Uptrend" and len(results[0][1]["candles"]) == 60
    assert len(calls.urls) == 2  # The third request came from the 30-second cache.


def test_upstream_timeout_degrades_to_unavailable(store, monkeypatch):
    async def slow(url, params):
        raise TimeoutError

    (result,), _ = run(store, monkeypatch, slow, [("/api/candles", {"symbol": "XRPUSDT", "market_type": "perp"})])
    assert result == (200, {"available": False, "reason": "Chart data unavailable (TimeoutError)."})


def test_equity_candles_use_yahoo_and_are_delayed(store, monkeypatch):
    start = utc_ms() // 1000 - 40 * 3600

    async def yahoo(url, params):
        assert url.endswith("/NVDA") and params == {"interval": "60m", "range": "1mo", "includePrePost": "true"}
        closes = [100 + i for i in range(40)]
        return {"chart": {"result": [{"timestamp": [start + i * 3600 for i in range(41)], "indicators": {"quote": [{
            "open": closes + [None], "high": [c + 1 for c in closes] + [None], "low": [c - 1 for c in closes] + [None],
            "close": closes + [None], "volume": [5] * 41}]}}]}}

    (result,), _ = run(store, monkeypatch, yahoo, [
        ("/api/candles", {"symbol": "NVDA", "market_type": "equity_sim", "interval": "1h"})], YAHOO)
    body = result[1]
    assert (body["source"], body["is_delayed"], body["trend_label"], len(body["candles"])) == (
        "yahoo_finance", True, "Uptrend", 40)
    assert body["candles"][0]["t"] == start * 1000


def oi_payloads(long_pct, *, first=1_000_000.0, last=1_042_000.0):
    async def handler(url, params):
        if url.endswith("/fapi/v1/openInterest"):
            return {"symbol": params["symbol"], "openInterest": "12345.6", "time": 1}
        if url.endswith("/openInterestHist"):
            assert params["limit"] == 25 and params["period"] == "1h"
            values = [first] + [first] * 23 + [last]
            return [{"sumOpenInterest": "1", "sumOpenInterestValue": str(v), "timestamp": i} for i, v in enumerate(values)]
        if url.endswith("/globalLongShortAccountRatio"):
            return [{"longAccount": str(long_pct / 100), "shortAccount": str(1 - long_pct / 100), "longShortRatio": "1"}]
        raise AssertionError(url)
    return handler


@pytest.mark.parametrize("long_pct,label", [(71, "Crowded Longs"), (30, "Crowded Shorts"), (55, "Balanced Positioning"),
                                            (68, "Crowded Longs"), (32, "Crowded Shorts")])
def test_positioning_labels_and_open_interest(store, monkeypatch, long_pct, label):
    results, calls = run(store, monkeypatch, oi_payloads(long_pct), [
        ("/api/positioning", {"symbol": "BTCUSDT"}), ("/api/positioning", {"symbol": "BTCUSDT"})])
    (status, body), (_, again) = results
    assert status == 200 and body["available"] and body["crowding_label"] == label
    assert body["open_interest_usd"] == 1_042_000.0 and body["oi_change_24h_pct"] == pytest.approx(4.2)
    assert body["long_account_pct"] == pytest.approx(long_pct)
    assert again == body and len(calls.urls) == 3  # Cached for 60 seconds.


def test_positioning_degrades_on_errors(store, monkeypatch):
    async def broken(url, params):
        raise aiohttp.ClientResponseError(None, (), status=500)

    async def partial(url, params):
        if url.endswith("/globalLongShortAccountRatio"):
            raise TimeoutError
        return await oi_payloads(50)(url, params)

    (failed,), _ = run(store, monkeypatch, broken, [("/api/positioning", {"symbol": "ETHUSDT"})])
    assert failed == (200, {"available": False, "symbol": "ETHUSDT"})
    (half,), _ = run(store, monkeypatch, partial, [("/api/positioning", {"symbol": "ETHUSDT"})])
    assert half[0] == 200 and half[1]["available"] and half[1]["crowding_label"] is None
    assert half[1]["open_interest_usd"] == 1_042_000.0


def test_ttl_cache_expires_and_evicts_oldest():
    now = [0.0]
    cache = TTLCache(30, 3, clock=lambda: now[0])
    for key in "abcd":
        cache.set(key, key)
    assert cache.get("a") is None and cache.get("d") == "d"
    now[0] = 29.9
    assert cache.get("b") == "b"
    now[0] = 30.0
    assert cache.get("b") is None
    cache.set("e", 1, ttl_sec=5)
    now[0] = 35.1
    assert cache.get("e") is None


def test_trend_and_ema_series_need_enough_data():
    assert trend([{"t": i, "o": 1, "h": 1, "l": 1, "c": 1} for i in range(5)])["trend_label"] == "Sideways / Mixed"
    assert ema_series([1.0] * 20, 21) == []
    series = ema_series([float(i) for i in range(30)], 21)
    assert series[:20] == [None] * 20 and series[-1] == pytest.approx(ema([float(i) for i in range(30)], 21))
