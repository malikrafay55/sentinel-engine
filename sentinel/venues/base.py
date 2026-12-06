"""Shared venue plumbing: the demo-host allowlist, normalized results and safe error text."""
import re
import time
from dataclasses import dataclass, field
from urllib.parse import urlsplit

import aiohttp

ALLOWED_DEMO_HOSTS = frozenset({
    "demo-fapi.binance.com",
    "demo-api.binance.com",
    "paper-api.alpaca.markets",
    "data.alpaca.markets",
})
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
FORBIDDEN = "Live production order hosts are strictly forbidden in Sentinel"
VENUE_TIMEOUT = aiohttp.ClientTimeout(total=6)


def assert_demo_url(url, *, _allow_test_loopback=False):
    """Refuse anything but HTTPS to an allowlisted demo/paper host. Called before every venue request."""
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    if _allow_test_loopback and parts.scheme == "http" and host in LOOPBACK_HOSTS:
        return url
    if parts.scheme != "https" or host not in ALLOWED_DEMO_HOSTS or parts.username or parts.password:
        raise ValueError(FORBIDDEN)
    return url


class VenueError(Exception):
    """A venue refusal or transport failure. Its text never carries keys, signatures or full URLs.

    `ambiguous` marks failures where the venue may still have accepted the request: a timeout or dropped
    connection, a 5xx, or a venue "status unknown" code. The mirror resolves those by client order id
    before it sends anything else for the position, so a retry can never duplicate an order.
    """

    def __init__(self, message, *, code=None, status=None, ambiguous=None):
        super().__init__(message)
        self.code, self.status = code, status
        self.ambiguous = (status is not None and status >= 500) if ambiguous is None else ambiguous


def safe_text(value, limit=300):
    text = re.sub(r"(signature|apikey|api[-_]key|secret)=?[^\s&,;]*", r"\1=•••", str(value), flags=re.I)
    return text[:limit]


@dataclass
class VenueOrderResult:
    exchange_order_id: str | None
    status: str
    filled_qty: float = 0.0
    avg_fill_price: float | None = None
    latency_ms: int | None = None
    error: str | None = None
    raw_status: str | None = None
    legs: dict = field(default_factory=dict)


def clock_ms():
    return int(time.time() * 1000)


def normalize_status(value):
    value = (value or "").upper()
    return {"NEW": "WORKING", "ACCEPTED": "WORKING", "PENDING_NEW": "SUBMITTED", "HELD": "WORKING",
            "FILLED": "FILLED", "PARTIALLY_FILLED": "PARTIALLY_FILLED", "CANCELED": "CANCELLED",
            "CANCELLED": "CANCELLED", "EXPIRED": "CANCELLED", "REJECTED": "REJECTED"}.get(value, "SUBMITTED")
