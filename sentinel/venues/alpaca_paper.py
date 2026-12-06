"""Alpaca Paper Trading (virtual funds) and Alpaca IEX quotes. Brackets need whole shares."""
import asyncio
import json
import math
import time
from urllib.parse import quote as urlquote

import aiohttp

from .base import VENUE_TIMEOUT, VenueError, VenueOrderResult, assert_demo_url, normalize_status, safe_text

TRADING = "https://paper-api.alpaca.markets"
DATA = "https://data.alpaca.markets"


class AlpacaPaper:
    venue = "alpaca_paper"

    def __init__(self, session, api_key, api_secret, *, trading=TRADING, data=DATA, _allow_test_loopback=False):
        if not api_key or not api_secret:
            raise ValueError("Alpaca Paper needs an API key ID and secret")
        self.session, self._key, self._secret = session, api_key, api_secret
        self.trading, self.data, self._loopback = trading.rstrip("/"), data.rstrip("/"), _allow_test_loopback

    def __repr__(self):
        return "AlpacaPaper(<credentials hidden>)"

    async def _request(self, method, base, path, *, params=None, body=None):
        url = assert_demo_url(base + path, _allow_test_loopback=self._loopback)
        headers = {"APCA-API-KEY-ID": self._key, "APCA-API-SECRET-KEY": self._secret}
        started = time.monotonic()
        try:
            async with self.session.request(method, url, params=params, json=body, headers=headers,
                                            timeout=VENUE_TIMEOUT, allow_redirects=False) as response:
                text = await response.text()
                latency = int((time.monotonic() - started) * 1000)
                try:
                    payload = json.loads(text) if text else {}
                except ValueError:
                    payload = {}
                if response.status >= 400:
                    message = payload.get("message") if isinstance(payload, dict) else None
                    raise VenueError(safe_text(f"Alpaca Paper {response.status}: {message or 'request refused'}"),
                                     status=response.status, code=payload.get("code") if isinstance(payload, dict) else None)
                return payload, latency
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as error:
            raise VenueError(safe_text(f"Alpaca Paper unreachable: {type(error).__name__}"), ambiguous=True) from None

    async def test_connection(self):
        account, _ = await self._request("GET", self.trading, "/v2/account")
        if account.get("account_blocked") or account.get("trading_blocked"):
            raise VenueError("Alpaca Paper account is blocked")
        return {"status": "ok", "equity": float(account.get("equity", 0) or 0),
                "buying_power": float(account.get("buying_power", 0) or 0)}

    async def fetch_latest_quote(self, symbol):
        payload, _ = await self._request("GET", self.data, f"/v2/stocks/{urlquote(symbol, safe='')}/quotes/latest",
                                         params={"feed": "iex"})
        quote = payload.get("quote") or {}
        bid, ask = float(quote.get("bp", 0) or 0), float(quote.get("ap", 0) or 0)
        if bid <= 0 or ask <= 0 or ask < bid:
            raise VenueError("Alpaca returned no usable IEX quote")
        return {"bid": bid, "ask": ask, "bid_size": float(quote.get("bs", 0) or 0),
                "ask_size": float(quote.get("as", 0) or 0), "time": quote.get("t")}

    @staticmethod
    def _result(order, latency):
        legs = {}
        for leg in order.get("legs") or ():
            kind = "STOP" if leg.get("type") in ("stop", "stop_limit") else "TAKE_PROFIT" if leg.get("type") == "limit" else None
            if kind:
                legs[kind] = str(leg.get("id"))
        filled = float(order.get("filled_qty", 0) or 0)
        price = order.get("filled_avg_price")
        return VenueOrderResult(str(order.get("id")) if order.get("id") else None, normalize_status(order.get("status")),
                                filled, float(price) if price else None, latency, raw_status=order.get("status"), legs=legs)

    async def place_bracket_order(self, symbol, side, qty, stop_loss, take_profit, client_order_id):
        shares = math.floor(qty + 1e-9)
        if shares < 1:
            raise VenueError("BELOW_MIN_QTY: Alpaca brackets need at least one whole share")
        order, latency = await self._request("POST", self.trading, "/v2/orders", body={
            "symbol": symbol, "qty": str(shares), "side": side.lower(), "type": "market", "time_in_force": "day",
            "order_class": "bracket", "client_order_id": client_order_id,
            "take_profit": {"limit_price": f"{take_profit:.2f}"}, "stop_loss": {"stop_price": f"{stop_loss:.2f}"}})
        return self._result(order, latency)

    async def find_order(self, symbol, client_order_id, *, conditional=False):
        """Look an order up by our client id. None when the venue never received it."""
        try:
            order, latency = await self._request("GET", self.trading, "/v2/orders:by_client_order_id",
                                                 params={"client_order_id": client_order_id, "nested": "true"})
        except VenueError as error:
            if error.status == 404:
                return None
            raise
        return self._result(order, latency)

    async def get_order(self, order_id):
        order, latency = await self._request("GET", self.trading, f"/v2/orders/{urlquote(order_id, safe='')}",
                                             params={"nested": "true"})
        return self._result(order, latency)

    async def replace_stop_or_target(self, order_id, stop_price=None, limit_price=None, qty=None):
        body = {}
        if stop_price is not None:
            body["stop_price"] = f"{stop_price:.2f}"
        if limit_price is not None:
            body["limit_price"] = f"{limit_price:.2f}"
        if qty is not None:
            body["qty"] = str(int(qty))
        order, latency = await self._request("PATCH", self.trading, f"/v2/orders/{urlquote(order_id, safe='')}", body=body)
        return self._result(order, latency)

    async def close_position(self, symbol, qty=None):
        params = {"qty": str(int(qty))} if qty is not None else None
        order, latency = await self._request("DELETE", self.trading, f"/v2/positions/{urlquote(symbol, safe='')}",
                                             params=params)
        return self._result(order, latency)

    async def place_stop(self, symbol, close_side, qty, stop_price, client_id):
        order, latency = await self._request("POST", self.trading, "/v2/orders", body={
            "symbol": symbol, "qty": str(int(qty)), "side": close_side.lower(), "type": "stop",
            "stop_price": f"{stop_price:.2f}", "time_in_force": "gtc", "client_order_id": client_id})
        return self._result(order, latency)

    async def cancel_open_orders(self, symbol, order_ids=None):
        for ident in order_ids or ():
            try:
                await self._request("DELETE", self.trading, f"/v2/orders/{urlquote(ident, safe='')}")
            except VenueError as error:
                if error.status not in (404, 422):
                    raise
        return len(order_ids or ())

    async def fetch_open_state(self):
        positions, _ = await self._request("GET", self.trading, "/v2/positions")
        orders, _ = await self._request("GET", self.trading, "/v2/orders", params={"status": "open", "nested": "true"})
        open_positions = []
        for row in positions:
            qty = float(row.get("qty", 0) or 0)
            if row.get("side") == "short" and qty > 0:
                qty = -qty
            if qty:
                open_positions.append({"symbol": row["symbol"], "qty": qty,
                                       "entry_price": float(row.get("avg_entry_price", 0) or 0)})
        flat = []
        for order in orders:
            flat.append((order, False))
            flat.extend((leg, True) for leg in order.get("legs") or ())
        normalized = []
        for row, is_leg in flat:
            if row.get("status") in ("filled", "canceled", "expired", "rejected"):
                continue
            stop = row.get("type") in ("stop", "stop_limit", "trailing_stop")
            normalized.append({"id": str(row["id"]), "symbol": row["symbol"],
                               "kind": "STOP" if stop else "TAKE_PROFIT" if row.get("type") == "limit" and is_leg else "OTHER",
                               "protective": stop or is_leg,
                               "trigger": float(row.get("stop_price") or row.get("limit_price") or 0) or None})
        return open_positions, normalized
