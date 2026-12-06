"""Binance Demo Trading (virtual funds). USD-M perpetuals on demo-fapi, spot on demo-api.

Since 2025-12-09 USD-M conditional orders (STOP_MARKET / TAKE_PROFIT_MARKET) are placed through the Algo
Service (POST /fapi/v1/algoOrder, algoType=CONDITIONAL, triggerPrice); /fapi/v1/order refuses them with -4120.
Untriggered algo orders cannot be modified, so a moved stop is cancel-and-replace.
"""
import asyncio
import hashlib
import hmac
import json
import time
from urllib.parse import urlencode

import aiohttp

from .base import VENUE_TIMEOUT, VenueError, VenueOrderResult, assert_demo_url, normalize_status, safe_text

FAPI = "https://demo-fapi.binance.com"
SPOT = "https://demo-api.binance.com"
RECV_WINDOW = 5000
DUPLICATE_CODES = {-4116, -2010, -2022}
UNKNOWN_CODES = {-1006, -1007}  # Unexpected response / timeout waiting for the backend: execution status unknown.
NOT_FOUND_CODES = {-2013}


def fmt(value):
    """Plain decimal text for a quantity or price (no exponent)."""
    text = f"{value:.12f}".rstrip("0").rstrip(".")
    return text or "0"


class BinanceDemo:
    venue = "binance_demo"

    def __init__(self, session, api_key, api_secret, *, fapi=FAPI, spot=SPOT, _allow_test_loopback=False):
        if not api_key or not api_secret:
            raise ValueError("Binance Demo needs an API key and secret")
        self.session, self._key, self._secret = session, api_key, api_secret.encode()
        self.fapi, self.spot, self._loopback = fapi.rstrip("/"), spot.rstrip("/"), _allow_test_loopback

    def __repr__(self):
        return "BinanceDemo(<credentials hidden>)"

    def sign(self, query):
        return hmac.new(self._secret, query.encode(), hashlib.sha256).hexdigest()

    async def _signed(self, method, base, path, params=None):
        url = assert_demo_url(base + path, _allow_test_loopback=self._loopback)
        payload = {k: v for k, v in (params or {}).items() if v is not None}
        payload.update(timestamp=str(int(time.time() * 1000)), recvWindow=str(RECV_WINDOW))
        query = urlencode(payload)
        query += "&signature=" + self.sign(query)
        started = time.monotonic()
        try:
            async with self.session.request(method, url + "?" + query, headers={"X-MBX-APIKEY": self._key},
                                            timeout=VENUE_TIMEOUT, allow_redirects=False) as response:
                text = await response.text()
                latency = int((time.monotonic() - started) * 1000)
                try:
                    body = json.loads(text) if text else {}
                except ValueError:
                    body = {}
                if response.status >= 400 or (isinstance(body, dict) and isinstance(body.get("code"), int)
                                               and body["code"] < 0):
                    code = body.get("code") if isinstance(body, dict) else None
                    message = body.get("msg") if isinstance(body, dict) else None
                    raise VenueError(safe_text(f"Binance Demo {response.status} {code}: {message or 'request refused'}"),
                                     code=code, status=response.status,
                                     ambiguous=response.status >= 500 or code in UNKNOWN_CODES)
                return body, latency
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as error:
            raise VenueError(safe_text(f"Binance Demo unreachable: {type(error).__name__}"), ambiguous=True) from None

    async def test_connection(self):
        body, _ = await self._signed("GET", self.fapi, "/fapi/v2/balance")
        usdt = next((row for row in body if row.get("asset") == "USDT"), {}) if isinstance(body, list) else {}
        return {"status": "ok", "balance_usdt": float(usdt.get("balance", 0) or 0),
                "available_usdt": float(usdt.get("availableBalance", 0) or 0)}

    async def configure_perp(self, symbol, margin_mode, leverage):
        try:
            await self._signed("POST", self.fapi, "/fapi/v1/marginType",
                               {"symbol": symbol, "marginType": "ISOLATED" if margin_mode == "ISOLATED" else "CROSSED"})
        except VenueError as error:
            if error.code != -4046:  # "No need to change margin type."
                raise
        await self._signed("POST", self.fapi, "/fapi/v1/leverage", {"symbol": symbol, "leverage": str(int(leverage))})

    def _result(self, body, latency):
        filled = float(body.get("executedQty", 0) or 0)
        price = float(body.get("avgPrice", 0) or 0)
        if not price and body.get("fills"):
            spent = sum(float(f["price"]) * float(f["qty"]) for f in body["fills"])
            quantity = sum(float(f["qty"]) for f in body["fills"])
            price = spent / quantity if quantity else 0
        elif not price and filled and body.get("cummulativeQuoteQty"):
            price = float(body["cummulativeQuoteQty"]) / filled
        return VenueOrderResult(str(body.get("orderId")) if body.get("orderId") is not None else None,
                                normalize_status(body.get("status")), filled, price or None, latency,
                                raw_status=body.get("status"))

    async def place_market_order(self, symbol, market_type, side, qty, client_order_id, reduce_only=False):
        if market_type == "perp":
            base, path = self.fapi, "/fapi/v1/order"
            params = {"symbol": symbol, "side": side, "type": "MARKET", "quantity": fmt(qty),
                      "newClientOrderId": client_order_id, "newOrderRespType": "RESULT",
                      "reduceOnly": "true" if reduce_only else None}
            query_path = "/fapi/v1/order"
        else:
            base, path = self.spot, "/api/v3/order"
            params = {"symbol": symbol, "side": side, "type": "MARKET", "quantity": fmt(qty),
                      "newClientOrderId": client_order_id, "newOrderRespType": "FULL"}
            query_path = "/api/v3/order"
        try:
            body, latency = await self._signed("POST", base, path, params)
        except VenueError as error:
            if error.code not in DUPLICATE_CODES:
                raise
            # Idempotent retry: the order already exists under this client id.
            body, latency = await self._signed("GET", base, query_path,
                                               {"symbol": symbol, "origClientOrderId": client_order_id})
        return self._result(body, latency)

    async def find_order(self, symbol, client_order_id, *, conditional=False):
        """Look an order up by our client id. None when the venue never received it."""
        try:
            if conditional:
                body, latency = await self._signed("GET", self.fapi, "/fapi/v1/algoOrder", {"clientAlgoId": client_order_id})
            else:
                body, latency = await self._signed("GET", self.fapi, "/fapi/v1/order",
                                                   {"symbol": symbol, "origClientOrderId": client_order_id})
        except VenueError as error:
            if error.code in NOT_FOUND_CODES:
                return None
            raise
        if conditional:
            ident = body.get("algoId")
            status = {"NEW": "WORKING", "TRIGGERING": "WORKING", "TRIGGERED": "FILLED", "FINISHED": "FILLED",
                      "CANCELED": "CANCELLED", "EXPIRED": "CANCELLED", "REJECTED": "REJECTED"}.get(
                str(body.get("algoStatus", "")).upper(), "SUBMITTED")
            return VenueOrderResult(None if ident is None else str(ident), status, latency_ms=latency,
                                    raw_status=body.get("algoStatus"))
        return self._result(body, latency)

    async def place_conditional(self, symbol, close_side, order_type, trigger, client_id):
        body, latency = await self._signed("POST", self.fapi, "/fapi/v1/algoOrder", {
            "algoType": "CONDITIONAL", "symbol": symbol, "side": close_side, "type": order_type,
            "triggerPrice": fmt(trigger), "closePosition": "true", "workingType": "MARK_PRICE",
            "priceProtect": "true", "clientAlgoId": client_id})
        ident = body.get("algoId")
        return VenueOrderResult(None if ident is None else str(ident), "WORKING", latency_ms=latency,
                                raw_status=body.get("algoStatus"))

    async def place_protective_orders(self, symbol, close_side, stop_loss, take_profit, client_prefix):
        """Native server-side stop and target that close the whole position at the mark price."""
        out = {}
        if stop_loss is not None:
            out["STOP"] = await self.place_conditional(symbol, close_side, "STOP_MARKET", stop_loss, client_prefix + "-sl")
        if take_profit is not None:
            out["TAKE_PROFIT"] = await self.place_conditional(symbol, close_side, "TAKE_PROFIT_MARKET", take_profit,
                                                              client_prefix + "-tp")
        return out

    async def cancel_open_orders(self, symbol, order_ids=None):
        if order_ids:
            for ident in order_ids:
                try:
                    await self._signed("DELETE", self.fapi, "/fapi/v1/algoOrder", {"symbol": symbol, "algoId": ident})
                except VenueError as error:
                    if error.code not in (-2011, -2013):  # Already gone.
                        raise
            return len(order_ids)
        await self._signed("DELETE", self.fapi, "/fapi/v1/algoOpenOrders", {"symbol": symbol})
        await self._signed("DELETE", self.fapi, "/fapi/v1/allOpenOrders", {"symbol": symbol})
        return None

    async def fetch_open_state(self):
        positions, _ = await self._signed("GET", self.fapi, "/fapi/v2/positionRisk")
        algos, _ = await self._signed("GET", self.fapi, "/fapi/v1/openAlgoOrders")
        open_positions = [{"symbol": row["symbol"], "qty": float(row["positionAmt"]),
                           "entry_price": float(row.get("entryPrice", 0) or 0)}
                          for row in positions if float(row.get("positionAmt", 0) or 0) != 0]
        if isinstance(algos, dict):
            algos = algos.get("orders", algos.get("rows", []))
        orders = [{"id": str(row.get("algoId")), "symbol": row["symbol"],
                   "kind": "STOP" if row.get("orderType", row.get("type")) in ("STOP_MARKET", "STOP")
                   else "TAKE_PROFIT" if row.get("orderType", row.get("type")) in ("TAKE_PROFIT_MARKET", "TAKE_PROFIT")
                   else "OTHER",
                   "protective": str(row.get("closePosition")).lower() == "true" or str(row.get("reduceOnly")).lower() == "true",
                   "trigger": float(row.get("triggerPrice", 0) or 0) or None} for row in algos]
        return open_positions, orders

    async def place_stop(self, symbol, close_side, qty, stop_price, client_id):
        return await self.place_conditional(symbol, close_side, "STOP_MARKET", stop_price, client_id)
