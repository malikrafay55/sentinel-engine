import asyncio
import json
import logging
import math
import os
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html import escape

import aiohttp

from .models import utc_ms
from .paper import records
from .status import read_db, scorecard, snapshot

LOG = logging.getLogger(__name__)
API = "https://api.telegram.org"
QUEUE_LIMIT = 200
ATTEMPTS = 4
ATTEMPT_TIMEOUT = 5
HEALTH_COOLDOWN = 900
DAY_MS = 86_400_000
SLOT_MS = 300_000
SLOT_GRACE_MS = 900_000


@dataclass(frozen=True)
class Credentials:
    token: str = field(repr=False)
    chat: str = field(repr=False)

    @classmethod
    def from_env(cls):
        return cls.from_values(os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID"))

    @classmethod
    def from_values(cls, token=None, chat=None):
        if not isinstance(token, str) or not isinstance(chat, str):
            return None
        token = token.strip()
        chat = chat.strip()
        if (not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token)
                or not re.fullmatch(r"(?:-?[0-9]+|@[A-Za-z0-9_]+)", chat)):
            return None
        return cls(token, chat)


class Telegram:
    def __init__(self, credentials, *, api=API, spacing=1.0, backoff=1.0, queue_limit=QUEUE_LIMIT,
                 credential_loader=None):
        self.credentials = credentials
        self.credential_loader = credential_loader
        self.credential_checked = 0
        self.api = api.rstrip("/")
        self.spacing = spacing
        self.backoff = backoff
        self.queue = asyncio.Queue(maxsize=queue_limit)
        self.next_send = 0.0
        self.dropped = 0

    def refresh_credentials(self, *, force=False):
        now = time.monotonic()
        if self.credential_loader is None or (not force and now - self.credential_checked < 2):
            return False
        self.credential_checked = now
        selected = self.credential_loader()
        if selected == self.credentials:
            return False
        self.credentials = selected
        while not self.queue.empty():
            self.queue.get_nowait()
            self.queue.task_done()
        return True

    def offer(self, text):
        self.refresh_credentials()
        if self.credentials is None:
            return False
        try:
            self.queue.put_nowait(text)
            return True
        except asyncio.QueueFull:
            self.dropped += 1
            if self.dropped == 1 or self.dropped % 100 == 0:
                LOG.warning("Telegram queue full; dropped notifications=%d", self.dropped)
            return False

    async def send(self, session, text):
        loop = asyncio.get_running_loop()
        credentials = self.credentials
        for attempt in range(ATTEMPTS):
            await asyncio.sleep(max(0, self.next_send - loop.time()))
            self.refresh_credentials(force=True)
            if credentials is None or credentials != self.credentials:
                return False
            self.next_send = loop.time() + self.spacing
            delay = self.backoff * 2**attempt
            try:
                async with session.post(
                    f"{self.api}/bot{credentials.token}/sendMessage",
                    json={"chat_id": credentials.chat, "text": text, "parse_mode": "HTML",
                          "link_preview_options": {"is_disabled": True}},
                    allow_redirects=False, timeout=aiohttp.ClientTimeout(total=ATTEMPT_TIMEOUT),
                ) as response:
                    code = response.status
                    payload = {}
                    if code == 200 or code == 429:
                        body = bytearray()
                        async for chunk in response.content.iter_chunked(4096):
                            body.extend(chunk)
                            if len(body) > 16_384:
                                break
                        try:
                            if len(body) <= 16_384:
                                payload = json.loads(body)
                        except (UnicodeError, ValueError):
                            pass
                        if not isinstance(payload, dict):
                            payload = {}
                    if code == 200 and payload.get("ok") is True:
                        return True
                    if code == 429:
                        params = payload.get("parameters")
                        retry_after = params.get("retry_after") if isinstance(params, dict) else None
                        if retry_after is None:
                            retry_after = response.headers.get("Retry-After")
                        try:
                            wait = float(retry_after)
                            if math.isfinite(wait) and wait > 0:
                                delay = max(delay, wait)
                        except (TypeError, ValueError, OverflowError):
                            pass
                    elif code < 500 and code != 200:
                        LOG.warning("Telegram rejected notification (HTTP %d)", code)
                        return False
                    reason = f"HTTP {code}"
            except (aiohttp.ClientError, OSError, TimeoutError):
                reason = "transport failure"
            # Preserve the service-wide cooldown even when the last attempt fails.
            self.next_send = max(self.next_send, loop.time() + delay)
            LOG.warning("Telegram notification %s (attempt %d/%d)", reason, attempt + 1, ATTEMPTS)
        return False

    async def run(self):
        async with aiohttp.ClientSession() as session:
            while True:
                text = await self.queue.get()
                try:
                    if not self.refresh_credentials(force=True) and self.credentials is not None:
                        await self.send(session, text)
                except Exception:
                    LOG.warning("Telegram sender skipped a notification after an internal error")
                finally:
                    self.queue.task_done()


def safe(value, size=400):
    return escape(str(value)[:size], quote=False)


def money(value, signed=False):
    sign = "-" if value < 0 else "+" if signed else ""
    return f"{sign}${abs(value):,.2f}"


def price(value):
    return format(value, ".10g")


def format_signal(row):
    status = "EMITTED" if row["status"] == "EXECUTED" else row["status"]
    message = (
        f"<b>Signal {safe(status)}</b> · {safe(row['strategy_name'])} {safe(row['strategy_version'])}\n"
        f"{safe(row['symbol'])} {safe(row['market_type'])} · {safe(row['direction'])}\n"
        f"Ref {price(row['entry_ref_price'])} | Stop {price(row['stop_loss'])} | Target {price(row['take_profit'])}\n"
        f"{safe(row['macro_state'])} / {safe(row['vol_state'])} · {safe(row['rationale'])}"
    )
    return message + (f"\nReason: {safe(row['rejection_reason'])}" if row["rejection_reason"] else "")


def format_open(row):
    return (
        f"<b>Paper open #{row['id']}</b> · {safe(row['strategy_name'])} {safe(row['strategy_version'])}\n"
        f"{safe(row['symbol'])} {safe(row['market_type'])} · {safe(row['direction'])} · Qty {price(row['qty'])}\n"
        f"Entry {price(row['entry_price'])} | Fee {money(float(row['event_note'].split(maxsplit=1)[0]))}\n"
        f"Stop {price(row['stop_loss'])} | Target {price(row['take_profit'])}"
    )


def format_close(row):
    percentage = 100 * row["net_pnl_usd"] / (row["entry_price"] * row["qty"])
    return (
        f"<b>Paper close #{row['id']}</b> · {safe(row['exit_reason'])}\n"
        f"{safe(row['symbol'])} {safe(row['direction'])} · {price(row['entry_price'])} → {price(row['exit_price'])}\n"
        f"Gross {money(row['gross_pnl_usd'], True)} | Fees {money(row['fees_usd'])} | Funding {money(row['funding_usd'], True)}\n"
        f"<b>Net {money(row['net_pnl_usd'], True)} ({percentage:+.2f}%)</b>\n"
        f"Equity {money(row['equity_usd'])} | Drawdown {row['drawdown_pct']:.2f}%"
    )


def open_text(positions):
    if not positions:
        return "none"
    items = [
        f"#{row['id']} {safe(row['symbol'])} {safe(row['direction'])} qty {price(row['qty'])}"
        f" ({money(row['unrealized_pnl_usd'], True)})" for row in positions[:8]
    ]
    if len(positions) > 8:
        items.append(f"+{len(positions) - 8} more")
    return "; ".join(items)


def format_lifecycle(event, state):
    account = state["account"]
    balance = money(account["equity_usd"]) if account else "uninitialized"
    halted = " · drawdown circuit latched" if account and account["halted_ts_ms"] is not None else ""
    return (f"<b>Sentinel {safe(event)}</b> · equity {balance}{halted}\n"
            f"Open positions: {open_text(state['open_positions'])}")


def format_scorecard(state):
    def stats(label, row):
        factor = f"{row['profit_factor']:.2f}" if row["profit_factor"] is not None else (
            "∞" if row["has_winners"] else "—")
        return (f"{label}: {row['trades']} closed | Win {row['win_rate_pct']:.1f}% | "
                f"PF {factor} | Net {money(row['net_pnl_usd'], True)}")

    account = state["account"]
    health = ", ".join(f"{safe(row['adapter_name'], 64)} {safe(row['status'], 16)}"
                       for row in state["feed_health"][:20]) or "unavailable"
    return "\n".join((
        "<b>Sentinel daily scorecard · 00:05 UTC</b>",
        stats("24h", state["last_24h"]), stats("Cumulative", state["cumulative"]),
        (f"Equity {money(account['equity_usd'])} | Peak drawdown {account['max_drawdown_pct']:.2f}%"
         if account else "Paper account uninitialized"),
        f"Open: {open_text(state['open_positions'])}", f"Feeds: {health}",
    ))


@dataclass
class Transition:
    current: str
    reported: str
    until: float = 0
    detail: str | None = None


class HealthAlerts:
    def __init__(self, offer, baseline, cooldown=HEALTH_COOLDOWN):
        self.offer = offer
        self.states = {name: Transition(status, status) for name, status in baseline.items()}
        self.cooldown = cooldown

    def observe(self, name, status, detail, now):
        change = self.states.setdefault(name, Transition("ok", "ok"))
        if status != change.current:
            change.current, change.detail = status, detail
            self.flush_one(name, change, now)

    def flush_one(self, name, change, now):
        if change.current == change.reported or now < change.until:
            return
        text = f"<b>Health · {safe(name)}</b> {safe(change.reported)} → {safe(change.current)}"
        if change.detail and change.current != "ok":
            text += f"\n{safe(change.detail, 260)}"
        if self.offer(text):
            change.reported = change.current
            change.until = now + self.cooldown
        else:
            change.until = now + min(5, self.cooldown)

    def flush(self, now):
        for name, change in self.states.items():
            self.flush_one(name, change, now)


def initial_state(db):
    state = snapshot(db, signal_limit=0)
    signals = db.execute("SELECT COALESCE(MAX(id),0) FROM signals").fetchone()[0]
    events = db.execute("""
        SELECT COALESCE(MAX(id),0) FROM paper_equity_ledger WHERE event_type IN ('OPEN','CLOSE')
    """).fetchone()[0]
    return state, signals, events


def read_alerts(db, signal_id, event_id):
    signals = records(db, """
        SELECT s.*,r.macro_state,r.vol_state FROM signals s
        JOIN regime_snapshots r ON r.id=s.regime_snapshot_id
        WHERE s.id>? ORDER BY s.id LIMIT 100
    """, (signal_id,))
    events = records(db, """
        SELECT e.id AS event_id,e.event_type,e.note AS event_note,e.equity_usd,e.drawdown_pct,p.*
        FROM paper_equity_ledger e JOIN paper_positions p ON p.id=e.position_id
        WHERE e.id>? AND e.event_type IN ('OPEN','CLOSE') ORDER BY e.id LIMIT 100
    """, (event_id,))
    risk = db.execute("SELECT halted_ts_ms,max_drawdown_pct FROM paper_risk_state WHERE singleton=1").fetchone()
    return signals, events, risk


def scorecard_slot(now):
    slot = now - now % DAY_MS + SLOT_MS
    return slot if slot <= now < slot + SLOT_GRACE_MS else None


def claim_day(path, day):
    try:
        current = path.read_text(encoding="ascii").strip()
        if current >= day:
            return False
    except FileNotFoundError:
        pass
    draft = path.with_suffix(".tmp")
    with draft.open("w", encoding="ascii") as output:
        output.write(day + "\n")
        output.flush()
        os.fsync(output.fileno())
    draft.replace(path)
    return True


class AlertObserver:
    def __init__(self, telegram, store, state, signal_id, event_id):
        self.telegram = telegram
        self.path = store.db_path
        self.signal_id, self.event_id = signal_id, event_id
        self.scorecard_marker = self.path.parent / ".telegram-scorecard-day"
        self.last_slot = None
        baseline = {row["adapter_name"]: row["status"] for row in state["feed_health"]}
        account = state["account"]
        baseline["risk_drawdown"] = "error" if account and account["halted_ts_ms"] is not None else "ok"
        self.health = HealthAlerts(telegram.offer, baseline)

    def observe_health(self, name, status, detail=None):
        self.health.observe(name, status, detail, asyncio.get_running_loop().time())

    async def daily(self):
        slot = scorecard_slot(utc_ms())
        self.telegram.refresh_credentials()
        if self.telegram.credentials is None or slot is None or slot == self.last_slot or self.telegram.queue.full():
            return
        day = datetime.fromtimestamp(slot / 1000, timezone.utc).date().isoformat()

        def prepare():
            data = read_db(self.path, lambda db: scorecard(db, slot))
            body = format_scorecard(data)
            return body if claim_day(self.scorecard_marker, day) else None

        body = await asyncio.to_thread(prepare)
        self.last_slot = slot
        if body:
            self.telegram.offer(body)

    async def collect(self):
        loop = asyncio.get_running_loop()
        next_failure_log = 0.0
        while True:
            try:
                signals, events, risk = await asyncio.to_thread(
                    read_db, self.path, lambda db: read_alerts(db, self.signal_id, self.event_id))
                for row in signals:
                    self.signal_id = row["id"]
                    self.telegram.offer(format_signal(row))
                for row in events:
                    self.event_id = row["event_id"]
                    formatter = format_open if row["event_type"] == "OPEN" else format_close
                    self.telegram.offer(formatter(row))
                if risk and risk[0] is not None:
                    self.observe_health("risk_drawdown", "error", f"Circuit latched · peak drawdown {risk[1]:.2f}%")
                self.health.flush(loop.time())
                await self.daily()
            except Exception:
                if loop.time() >= next_failure_log:
                    LOG.warning("Telegram event collection temporarily unavailable")
                    next_failure_log = loop.time() + 60
            await asyncio.sleep(1)


async def send_test():
    credentials = Credentials.from_env()
    if credentials is None:
        LOG.warning("Telegram disabled: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID is unset or invalid")
        return 1
    sender = Telegram(credentials)
    async with aiohttp.ClientSession() as session:
        try:
            if await sender.send(session, "<b>Sentinel test</b> · Telegram is configured."):
                print("Sentinel test message delivered.")
                return 0
        except Exception:
            LOG.warning("Telegram test notification failed")
    return 1
