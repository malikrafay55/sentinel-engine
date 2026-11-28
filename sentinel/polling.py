import asyncio
import calendar
import hashlib
import json
import logging
import re
import unicodedata
from html.parser import HTMLParser
from urllib.parse import quote, urlsplit

import aiohttp
import feedparser

from .models import MacroQuote, NewsItem, epoch_ms, finite, utc_ms

LOG = logging.getLogger(__name__)
MAX_BODY = 2 * 1024 * 1024
SUMMARY_LIMIT = 4096
TAG_RULES = {
    "macro": r"inflation|interest rates?|gdp|recession|cpi|pce|jobs|payrolls|treasur(?:y|ies)|central banks?",
    "fed": r"fed|fomc|federal reserve|jerome powell",
    "oil": r"oil|crude|wti|brent|opec|eia|petroleum|natural gas|gasoline",
    "equities": r"stocks?|equities|shares|nasdaq|s&p 500|dow jones|earnings|wall street",
    "crypto": r"crypto(?:currenc(?:y|ies))?|bitcoin|btc|ethereum|eth|solana|stablecoins?|blockchain",
    "geopolitics": r"sanctions?|tariffs?|trade war|geopolitics|war|ceasefire|military|invasion|embargo",
}
TAGS = {tag: re.compile(r"\b(?:" + words + r")\b", re.IGNORECASE) for tag, words in TAG_RULES.items()}


class PlainText(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)


def normalize_text(text):
    parser = PlainText()
    parser.feed(text or "")
    parser.close()
    return " ".join(unicodedata.normalize("NFKC", " ".join(parser.parts)).split())


def keyword_tags(title):
    return [tag for tag, pattern in TAGS.items() if pattern.search(title)]


def normalize_news(entry, source, received):
    title = normalize_text(entry.get("title"))
    link = entry.get("link", "").strip()
    if (not title or len(title) > 1024 or len(link) > 4096
            or urlsplit(link).scheme not in {"https", "http"} or not urlsplit(link).netloc
            or not (entry.get("published_parsed") or entry.get("updated_parsed"))):
        raise ValueError("missing or invalid news title, URL or publication time")
    published = epoch_ms(calendar.timegm(entry.get("published_parsed") or entry["updated_parsed"]), seconds=True)
    if published > received + 300_000:
        raise ValueError("publication timestamp is in the future")
    summary = entry.get("summary", "")
    canonical = json.dumps([title.casefold(), normalize_text(summary).casefold()], ensure_ascii=False)
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    return NewsItem(digest, source, title, link, published, received,
                    json.dumps(keyword_tags(title), separators=(",", ":")), summary[:SUMMARY_LIMIT])


def normalize_macro(payload, symbol, asset_class, received):
    result = payload["chart"]["result"][0]["meta"]
    if result.get("symbol") != symbol:
        raise ValueError("provider returned a different instrument")
    price = finite(result["regularMarketPrice"])
    previous = finite(result["chartPreviousClose"] if "previousClose" not in result else result["previousClose"])
    if previous == 0:
        raise ValueError("previous close is zero")
    source = epoch_ms(result["regularMarketTime"], seconds=True)
    return MacroQuote(symbol, asset_class, "yahoo_finance", price,
                      (price - previous) / abs(previous) * 100,
                      source, received, 1, (received - source) / 1000.0)


async def read_body(session, url, **kwargs):
    async with session.get(url, **kwargs) as response:
        response.raise_for_status()
        return await bounded_body(response), utc_ms()


async def bounded_body(response):
    body = bytearray()
    async for chunk in response.content.iter_chunked(64 * 1024):
        if len(body) + len(chunk) > MAX_BODY:
            raise ValueError("provider response exceeds 2 MiB")
        body.extend(chunk)
    return bytes(body)


async def conditional_feed(session, url, validators, headers=None):
    async with session.get(url, headers={**(headers or {}), **validators}) as response:
        if response.status == 304:
            return None, validators
        response.raise_for_status()
        parsed = await asyncio.to_thread(feedparser.parse, await bounded_body(response))
        if not parsed.version:
            raise ValueError("response was not an RSS or Atom feed")
        next_headers = {
            request: response.headers[name] for name, request in
            (("ETag", "If-None-Match"), ("Last-Modified", "If-Modified-Since"))
            if name in response.headers
        }
        return parsed.entries, next_headers


async def macro_symbol(session, urls, symbol, asset_class):
    errors = []
    for template in urls:
        url = template.format(symbol=quote(symbol, safe=""))
        try:
            body, received = await read_body(session, url, params={"interval": "1d", "range": "5d"})
            parsed = json.loads(body)
            chart = parsed["chart"]["result"][0]
            # Compare with the immediately prior daily session, not the start of the range.
            meta = chart["meta"]
            session_day = meta["regularMarketTime"]
            current_session = (meta.get("currentTradingPeriod") or {}).get("regular", {})
            start, end = current_session.get("start", 0), current_session.get("end", 0)
            # A daily bar is stamped at session open. During a closure the latest
            # regularMarketTime can precede metadata's next scheduled session.
            close = chart["indicators"]["quote"][0]["close"]
            bars = list(zip(chart["timestamp"], close, strict=True))
            if start <= session_day <= end:
                prior = [value for timestamp, value in bars if timestamp < start and value is not None]
            else:
                available = [value for timestamp, value in bars if timestamp <= session_day and value is not None]
                prior = available[:-1]
            if not prior:
                raise ValueError("previous daily session close unavailable")
            meta["previousClose"] = prior[-1]
            row = normalize_macro(parsed, symbol, asset_class, received)
            return [row], errors
        except (aiohttp.ClientError, OSError, KeyError, IndexError, TypeError, ValueError) as error:
            errors.append(f"{urlsplit(url).hostname} {symbol}: {type(error).__name__}: {error}"[:240])
    return [], errors


async def news_feed(session, source, url, max_entries):
    try:
        body, received = await read_body(session, url)
        parsed = feedparser.parse(body)
        if not parsed.version or not parsed.entries:
            raise ValueError("response contained no RSS or Atom entries")
        rows = []
        skipped = 0
        for entry in parsed.entries[:max_entries]:
            try:
                rows.append(normalize_news(entry, source, received))
            except (TypeError, ValueError, OverflowError):
                skipped += 1
        if skipped:
            LOG.warning("news %s: skipped %d entries without a usable title, URL or date", source, skipped)
        if not rows:
            raise ValueError("feed returned no usable entries")
        return rows, []
    except (aiohttp.ClientError, OSError, ValueError) as error:
        return [], [f"{source}: {type(error).__name__}: {error}"[:240]]


async def poll_loop(name, store, interval, make_requests):
    loop = asyncio.get_running_loop()
    while True:
        started = loop.time()
        results = await asyncio.gather(*make_requests())
        rows = [row for batch, _ in results for row in batch]
        errors = [error for _, failures in results for error in failures]
        actual = store.poll(name, utc_ms(), rows, errors, complete=bool(rows))
        for error in errors:
            LOG.warning("%s %s", name, error)
        LOG.info("%s poll completed sources=%d rows_written=%d errors=%d",
                 name, sum(bool(batch) for batch, _ in results), actual, len(errors))
        await asyncio.sleep(max(0, interval - (loop.time() - started)))
