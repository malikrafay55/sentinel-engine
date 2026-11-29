"""Opt-in Telegram commands: read-only desk summaries plus an emergency pause.

Nothing here can approve a trade, place an order, change limits or enable AUTO. Only messages from
the configured numeric chat id are read; everything else is dropped without a reply.
"""
import asyncio
import json
import logging
import re
from html import escape

import aiohttp

from .desk import alert_rows, audit, control, desk_setting, settings
from .models import utc_ms
from .paper import records
from .telegram import API, money, price as raw_price

LOG = logging.getLogger(__name__)
HEALTH = "telegram_commands"
IDLE_SEC = 15
CONFLICT_SEC = 60
ERROR_SEC = 15
LONG_POLL_SEC = 25
HTTP_TIMEOUT_SEC = 35
STALE_SEC = 120
HEALTH_REFRESH_MS = 300_000
COMMANDS = ("/help", "/status", "/open", "/pending", "/scorecard", "/alerts", "/pause")
HELP = ("<b>Sentinel commands</b>\n"
        "/status: mode, equity, drawdown and loss limits\n"
        "/open: open paper trades\n"
        "/pending: top waiting trade ideas\n"
        "/scorecard: results and auto-trade readiness\n"
        "/alerts: active price alerts\n"
        "/pause: pause new entries (exits keep running)\n"
        "Approvals, orders and AUTO stay on the desk only.")


class PollConflict(Exception):
    pass


def pct(value, signed=False):
    if value is None:
        return "n/a"
    return f"{value:+.2f}%" if signed else f"{value:.2f}%"


def usd(value, signed=False):
    return "n/a" if value is None else money(value, signed)


def price(value):
    return "n/a" if value is None else raw_price(value)


def text(value, size=80):
    return escape(str(value)[:size], quote=False)


class CommandPoller:
    def __init__(self, store, sender, *, api=API, clock=utc_ms, paper_config=None):
        self.store = store
        self.db = store.db
        self.sender = sender
        self.api = api.rstrip("/")
        self.clock = clock
        self.paper_config = paper_config
        self.offset = None
        self.state = "idle"
        self.health_written = (None, 0)

    def enabled(self):
        return desk_setting(self.db, "telegram_commands_enabled") == 1  # json true reads back as 1

    def credentials(self):
        self.sender.refresh_credentials()
        found = self.sender.credentials
        # Commands are authenticated by the numeric chat id; a @channel name cannot be checked.
        return found if found is not None and re.fullmatch(r"-?[0-9]+", found.chat) else None

    def health(self, status, error=None):
        now = self.clock()
        last_status, last_ts = self.health_written
        if status == last_status and error is None and now - last_ts < HEALTH_REFRESH_MS:
            return
        self.health_written = (status, now)
        self.store.health(HEALTH, now, status, error=error)

    async def fetch(self, session, credentials):
        params = {"timeout": str(LONG_POLL_SEC), "allowed_updates": json.dumps(["message"])}
        if self.offset is not None:
            params["offset"] = str(self.offset)
        url = f"{self.api}/bot{credentials.token}/getUpdates"
        async with session.get(url, params=params, allow_redirects=False,
                               timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT_SEC)) as response:
            if response.status == 409:
                raise PollConflict("another getUpdates poller or webhook is active")
            if response.status != 200:
                raise ValueError(f"HTTP {response.status}")
            body = await response.content.read(1_048_576)
        payload = json.loads(body)
        if not isinstance(payload, dict) or payload.get("ok") is not True or not isinstance(payload.get("result"), list):
            raise ValueError("unexpected getUpdates response")
        return payload["result"]

    async def poll_once(self, session):
        """One cycle. Returns the seconds to wait before the next cycle."""
        if not self.enabled():
            self.state = "disabled"
            return IDLE_SEC
        credentials = self.credentials()
        if credentials is None:
            self.state = "unconfigured"
            return IDLE_SEC
        try:
            updates = await self.fetch(session, credentials)
        except PollConflict as error:
            self.state = "degraded"
            self.health("degraded", f"conflict: {error}")
            return CONFLICT_SEC
        except (aiohttp.ClientError, OSError, TimeoutError, ValueError) as error:
            # Never log the URL: it carries the bot token.
            self.state = "degraded"
            self.health("degraded", f"{type(error).__name__}")
            return ERROR_SEC
        self.state = "ok"
        self.health("ok")
        for update in updates:
            if not isinstance(update, dict) or type(update.get("update_id")) is not int:
                continue
            self.offset = max(self.offset or 0, update["update_id"] + 1)
            reply = self.handle(update, credentials)
            if reply:
                self.sender.offer(reply)
        return 0

    async def run(self):
        async with aiohttp.ClientSession() as session:
            while True:
                try:
                    delay = await self.poll_once(session)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    LOG.warning("telegram commands skipped a cycle after an internal error")
                    delay = ERROR_SEC
                if delay:
                    await asyncio.sleep(delay)

    def handle(self, update, credentials):
        message = update.get("message")
        if not isinstance(message, dict):
            return None
        chat = message.get("chat")
        if not isinstance(chat, dict) or str(chat.get("id")) != credentials.chat:
            return None  # Unauthorized chats get no reply and change nothing.
        sent = message.get("date")
        if type(sent) is int and self.clock() / 1000 - sent > STALE_SEC:
            return None  # Commands queued while the engine was down are not replayed.
        words = message.get("text")
        if not isinstance(words, str) or not words.startswith("/"):
            return None
        command = words.split()[0].split("@", 1)[0].lower()
        handler = {"/help": lambda: HELP, "/start": lambda: HELP, "/status": self.status, "/open": self.open,
                   "/pending": self.pending, "/scorecard": self.scorecard, "/alerts": self.alerts,
                   "/pause": self.pause}.get(command)
        if handler is None:
            return "Unknown command.\n\n" + HELP
        try:
            return handler()
        except Exception:
            LOG.warning("telegram command %s failed", command)
            return "That command failed on the desk. Check the dashboard."

    def snapshot(self):
        from .web import dashboard_snapshot

        return dashboard_snapshot(self.db, self.clock(), self.paper_config)

    def status(self):
        state = self.snapshot()
        account, current = state["account"], state.get("settings", {})
        season = state.get("active_season")
        lines = [f"<b>Sentinel status</b> ({text(season['name']) if season else 'paper'})",
                 f"Mode: {text(current.get('execution_mode', 'n/a'))}",
                 f"Equity: {usd(account.get('equity_usd'))}, drawdown {pct(account.get('drawdown_pct'))}"]
        if "daily_loss_limit_pct" in current:
            lines.append(f"Loss today {pct(account.get('daily_loss_pct'))} of {current['daily_loss_limit_pct']:g}%, "
                         f"this week {pct(account.get('weekly_loss_pct'))} of {current['weekly_loss_limit_pct']:g}%")
        pending = sum(row["status"] == "PENDING" for row in state.get("proposals", []))
        lines.append(f"Open trades: {len(state['open_positions'])}, waiting ideas: {pending}")
        if account.get("soft_pause_reason") and current.get("execution_mode") == "PAUSED":
            lines.append(f"Paused by: {text(account['soft_pause_reason'])}")
        unhealthy = [row for row in state.get("feed_health", []) if row["status"] != "ok"]
        if unhealthy:
            lines.append("Feeds: " + ", ".join(f"{text(row['adapter_name'])} {row['status']}" for row in unhealthy))
        return "\n".join(lines)

    def open(self):
        rows = records(self.db, """
            SELECT symbol,direction,market_type,leverage,margin_mode,entry_price,stop_loss,take_profit,
                   liquidation_price,unrealized_pnl_usd FROM paper_positions WHERE status='OPEN' ORDER BY id
        """)
        if not rows:
            return "No open paper trades."
        lines = ["<b>Open paper trades</b>"]
        for row in rows:
            margin = f"{row['margin_mode'].title()} {row['leverage']}x" if row["market_type"] == "perp" else "1x"
            liq = f", liq {price(row['liquidation_price'])}" if row["liquidation_price"] is not None else ""
            lines.append(f"{text(row['symbol'])} {row['direction']} {margin}: entry {price(row['entry_price'])}, "
                         f"stop {price(row['stop_loss'])}, target {price(row['take_profit'])}{liq}, "
                         f"P&amp;L {usd(row['unrealized_pnl_usd'], True)}")
        return "\n".join(lines)

    def pending(self):
        now = self.clock()
        rows = records(self.db, """
            SELECT symbol,direction,composite_score,trigger_type,expires_ts_ms FROM trade_proposals
            WHERE status='PENDING' AND expires_ts_ms>? ORDER BY composite_score DESC,id LIMIT 5
        """, (now,))
        if not rows:
            return "No trade ideas are waiting."
        lines = ["<b>Top waiting ideas</b> (approve on the desk)"]
        for row in rows:
            minutes = max(0, (row["expires_ts_ms"] - now) // 60_000)
            lines.append(f"{text(row['symbol'])} {row['direction']}, score {row['composite_score']:.0f}, "
                         f"{text(row['trigger_type'].title())}, expires in {minutes} min")
        return "\n".join(lines)

    def scorecard(self):
        state = self.snapshot()
        score = state["account"]["scorecard"]
        pf = score.get("profit_factor")
        lines = ["<b>Scorecard</b>",
                 f"Last 24h: {score['trades_24h']} closed, net {usd(score['net_pnl_24h_usd'], True)}",
                 f"Season: {score['trades_total']} closed, win rate {pct(score['win_rate_pct'])}, "
                 f"profit factor {'n/a' if pf is None else f'{pf:.2f}'}, net {usd(score['net_pnl_total_usd'], True)}"]
        readiness = state.get("auto_readiness")
        if readiness:
            passed = sum(check["passed"] for check in readiness["checks"])
            lines.append(f"Auto-trade readiness: {passed} of {len(readiness['checks'])} checks passed (advisory)")
            lines += [f"{'Pass' if check['passed'] else 'Not yet'}: {text(check['label'])}" for check in readiness["checks"]]
        return "\n".join(lines)

    def alerts(self):
        rows = [row for row in (alert_rows(self.db) or []) if row["status"] == "ACTIVE"]
        if not rows:
            return "No active price alerts."
        return "\n".join(["<b>Active price alerts</b>"] + [
            f"{text(row['symbol'])} {row['condition'].lower()} {price(row['target_price'])}"
            + (f" ({text(row['note'], 60)})" if row["note"] else "") for row in rows[:20]])

    def pause(self):
        now = self.clock()
        if settings(self.db, now)["execution_mode"] == "PAUSED":
            return "The desk is already paused. Open stops and liquidation monitoring remain active."
        control(self.db, now, "mode", 0, {"execution_mode": "PAUSED"})
        with self.db:
            audit(self.db, now, "USER", "TELEGRAM_COMMAND", "settings", None, "Desk paused from Telegram",
                  command="/pause", source="telegram", execution_mode="PAUSED")
        return "Desk switched to PAUSED. Open stops and liquidation monitoring remain active."
