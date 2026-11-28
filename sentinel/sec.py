import asyncio
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path

from yarl import URL

from .polling import normalize_text, read_body

FILINGS = "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=8-K&company=&dateb=&owner=include&count=40&output=atom"
TICKERS = "https://www.sec.gov/files/company_tickers.json"
WEEK = 7 * 86_400
TICKER = re.compile(r"[A-Z][A-Z0-9.-]{0,11}")
ALIASES = {"nvidia": "NVDA", "apple": "AAPL", "microsoft": "MSFT", "alphabet": "GOOGL",
           "google": "GOOGL", "amazon": "AMZN", "tesla": "TSLA", "netflix": "NFLX",
           "broadcom": "AVGO", "advanced micro devices": "AMD", "meta platforms": "META"}
SUFFIX = re.compile(r"(?:\s+(?:inc|corp|co|company|corporation|limited|ltd|plc|llc|holdings|group|the))+$")


ITEM_PATTERN = re.compile(r"\bItem\s+([1-9]\.\d{2})\b", re.IGNORECASE)
SCORED_ITEMS = {
    "1.03": ("SHORT", 96, "Bankruptcy Filing"),
    "4.02": ("SHORT", 95, "Accounting Restatement"),
    "3.01": ("SHORT", 92, "Delisting Notice"),
    "1.05": ("SHORT", 86, "Cybersecurity Incident"),
    "1.02": ("SHORT", 84, "Material Contract Terminated"),
    "2.05": ("SHORT", 82, "Restructuring / Impairment"),
    "2.06": ("SHORT", 82, "Restructuring / Impairment"),
    "2.02": (None, 88, "Earnings Release"),
    "5.02": (None, 86, "Executive Change"),
    "1.01": (None, 84, "M&A / Material Agreement"),
    "2.01": (None, 84, "M&A / Material Agreement"),
    "5.01": (None, 84, "M&A / Material Agreement"),
    "7.01": (None, 72, "Corporate Disclosure"),
    "8.01": (None, 72, "Corporate Disclosure"),
}
OTHER_ITEMS = frozenset("1.04 2.03 2.04 3.02 3.03 4.01 5.03 5.04 5.05 5.06 5.07 5.08 "
                        "6.01 6.02 6.03 6.04 6.05 6.06 6.10 9.01".split())
INDEX_PATH = re.compile(r"/Archives/edgar/data/(\d{1,10})/\d{18}/\d{10}-\d{2}-\d{6}-index\.html?")


@dataclass(frozen=True)
class Filing:
    cik: int
    text: str
    items: list


def parse_8k_items(text):
    items = []
    for code in dict.fromkeys(ITEM_PATTERN.findall(text)):
        if code in SCORED_ITEMS:
            bias, score, label = SCORED_ITEMS[code]
        elif code in OTHER_ITEMS:
            bias, score, label = None, 0, "Financial Statements & Exhibits" if code == "9.01" else None
        else:
            continue
        items.append({"code": code, "bias": bias, "score": score, "label": label})
    return items


async def filing_index_items(session, link, cik, headers):
    url = URL(link)
    match = INDEX_PATH.fullmatch(url.raw_path)
    if (url.scheme != "https" or url.raw_host != "www.sec.gov" or url.user is not None
            or url.port != 443 or url.query or url.fragment or not match or int(match[1]) != cik):
        return []
    body, _ = await read_body(session, url, headers=headers, allow_redirects=False)
    return parse_8k_items(normalize_text(body[:100_000].decode("utf-8", errors="replace")))


def sec_headers(config, *, environ=None):
    environ = os.environ if environ is None else environ
    user_agent = (environ.get("SEC_USER_AGENT") or config.get("sec_user_agent") or "").strip()
    if not re.fullmatch(r".+\s+[^\s@]+@[^\s@]+\.[^\s@]+", user_agent) or any(c in user_agent for c in "\r\n"):
        return None
    return {"User-Agent": user_agent}


def name_key(text):
    return " ".join(re.findall(r"[a-z0-9]+", text.casefold()))


class Directory:
    def __init__(self, payload=None):
        self.by_cik = {}
        self.symbols = set(ALIASES.values())
        self.by_head = {}
        names = dict(ALIASES)
        for company in (payload or {}).values():
            symbol = company["ticker"].upper().replace(".", "-")
            if not TICKER.fullmatch(symbol):
                continue
            self.by_cik.setdefault(int(company["cik_str"]), symbol)
            self.symbols.add(symbol)
            name = SUFFIX.sub("", name_key(company["title"]))
            if len(name) >= 6:
                names.setdefault(name, symbol)
        for name, ticker in names.items():
            self.by_head.setdefault(name.split()[0], []).append((name, ticker))

    def resolve(self, title, cik=None):
        ticker = self.by_cik.get(cik)
        if ticker:
            return ticker
        explicit = re.findall(r"\$([A-Z][A-Z0-9.-]{0,11})\b|\b(?:NASDAQ|NYSE):\s*([A-Z][A-Z0-9.-]{0,11})", title)
        for left, right in explicit:
            ticker = (left or right).replace(".", "-")
            if ticker in self.symbols:
                return ticker
        words = name_key(title)
        padded = f" {words} "
        matches = [(name, symbol) for head in dict.fromkeys(words.split())
                   for name, symbol in self.by_head.get(head, ()) if f" {name} " in padded]
        if matches:
            return min(matches, key=lambda pair: (padded.index(f" {pair[0]} "), -len(pair[0])))[1]
        return next((w for w in re.findall(r"\b[A-Z]{2,5}\b", title) if w in ALIASES.values()), None)


def filing_entry(entry):
    title = normalize_text(entry.get("title"))
    if not title.startswith("8-K ") and not title.startswith("8-K/A "):
        return None
    text = " ".join((title, normalize_text(entry.get("summary"))))
    candidates = re.search(r"/data/(\d+)/", entry.get("link", "")) or re.search(
        r"\bCIK\s*:?\s*(\d{1,10})\b|\((\d{10})\)", text, re.IGNORECASE)
    if not candidates:
        return None
    return Filing(int(next(g for g in candidates.groups() if g)), text, parse_8k_items(text))


async def ticker_directory(session, cache, headers, now):
    path = Path(cache)
    if path.is_file() and (not headers or now - path.stat().st_mtime < WEEK):
        return Directory(json.loads(path.read_text(encoding="utf-8")))
    if not headers:
        return Directory()
    body, _ = await read_body(session, TICKERS, headers=headers, allow_redirects=False)
    directory = await asyncio.to_thread(lambda: Directory(json.loads(body)))
    if not directory.by_cik:
        raise ValueError("SEC directory was empty")
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(body)
    os.replace(tmp, path)
    return directory
