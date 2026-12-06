import asyncio
import html
import json
import logging
import re
from collections import deque
from pathlib import Path
from types import SimpleNamespace

from .bars import load_bars
from .auto_explain import auto_gates, requeue_code
from .calendar import guarded_event
from .desk import (apply_soft_breakers, approval_sizing, audit, auto_count, equity_sample, persisted_crypto_quote,
                   settings)
from .indicators import atr
from .integrations import (venue_adapters, active_symbols, credentials_for, integration_rows, legacy_env, public_feed, public_session,
                           read_secrets, row_config, sec_identity, secrets_path, webhook_ping)
from .llm_triage import CatalystTriage
from .models import synthetic_quote, utc_ms
from .outcomes import evaluate_outcomes, missing_perp_horizons, observed_prices
from .paper import has_orders, quote_is_fresh, records, transaction
from .polling import normalize_news
from .radar_feeds import (CORE, DEFAULT_MOVER_EXCLUSIONS, FEED_ERRORS, fetch_equity, fetch_live_perp_quote,
                          fetch_open_perp, fetch_perp_prices, local_date, mover_threshold, save_equity)
from .sec import Directory, FILINGS, filing_entry, filing_index_items, ticker_directory
from .journal import fill_telemetry, has_journal, record_fill_telemetry
from .market_intel import regime_risk
from .learner import bucket_key, bucket_rule, check_policy_rollback, run_learning_cycle
from .telemetry import evaluate_post_exit, missing_post_exit_perps
from .exchange_rules import gather_depths, refresh_spot_filters
from .reconcile import open_incident, reconcile_all
from .sanity import SecondaryQuotes, check_price_sanity
from .venues.mirror import VenueMirror, mirror_mode
from .orders import approval_tp1, resolve_proposal
from .signal_rules import TECHNICAL_KEYS, default_rules, indicators, score_breakdown
from .strategies.base import Idea

LOG = logging.getLogger(__name__)
DEPTH_FRESH_MS = 5_000
HOUR = 3_600_000
TTL = 4 * HOUR
MAX_MANUAL_APPROVAL_AGE_MS = 60_000
RADAR_STRATEGY = SimpleNamespace(name="opportunity_radar", version="v11.0.0", config={"cooldown_sec": 0})
RULES = [
    (r"\b(?:reinstated|reappoint(?:ed|s)?|returns? as ceo|earnings beat|beats? estimates|guidance raised|raises? guidance|buyback|fda approv(?:al|es|ed))\b", "LONG", 98),
    (r"\b(?:resign(?:s|ed|ation)?|fired|earnings miss|misses? estimates|guidance cut|cuts? guidance|antitrust|export controls?|tariffs?)\b", "SHORT", 92),
    (r"\b(?:acqui(?:sition|res?)|merger)\b", "LONG", 82),
    (r"\b(?:rate cut|cuts? rates)\b", "LONG", 84),
    (r"\b(?:rate hike|raises? rates)\b", "SHORT", 84),
    (r"\b(?:opec|chokepoint|supply shock)\b", "LONG", 80),
    (r"\bceo\b", None, 60),
]
CATALYSTS = [(re.compile(pattern, re.I), side, score) for pattern, side, score in RULES]


def catalyst(text):
    return next(((side, score) for pattern, side, score in CATALYSTS if pattern.search(text)), (None, 0))


def macro_symbol(text):
    if re.search(r"\b(?:opec|chokepoint|supply shock)\b", text, re.I):
        return "USO"
    if re.search(r"\b(?:rate cut|rate hike|cuts? rates|raises? rates|tariffs?)\b", text, re.I):
        return "SPY"
    return next((symbol for pattern, symbol in ((r"\b(?:bitcoin|BTC)\b", "BTCUSDT"),
                (r"\b(?:ethereum|ETH)\b", "ETHUSDT"), (r"\b(?:solana|SOL)\b", "SOLUSDT"))
                if re.search(pattern, text, re.I)), None)


def technical_points(item, direction, volume_ratio=None, rules=None):
    rules = rules or default_rules()
    sign = 1 if direction == "LONG" else -1
    change = item["day_change_pct"]
    aligned = sign * change > 0
    momentum = min(26, max(0, (abs(change) - 2) * 3)) if aligned else 0
    location = item["position_in_range"]
    location = .5 if location is None else location if sign > 0 else 1 - location
    cutoff = rules["range_anti_exhaustion"]["params"]["exhaustion_cutoff"]
    shoulder = max(.55, cutoff - .09)
    if location < .55:
        quality = 24 * max(0, location) / .55
    elif location <= shoulder:
        quality = 24
    else:
        quality = max(8, 24 - 16 * (location - shoulder) / (cutoff - shoulder))
    if "quote_volume" in item.keys():
        ratio = 1 if volume_ratio is None else volume_ratio
        volume = min(24, 12 * ratio) if ratio >= 1 else 6
    else:
        average = item["avg_volume"]
        volume = min(24, 14 * item["volume"] / average) if average and average > 0 and item["volume"] is not None else 12
    return {"momentum": momentum, "alignment": 18 if aligned else 0, "volume": volume, "range_quality": quality}


def technical_fractions(components):
    return {key: points / cap for key, points, cap in
            zip(TECHNICAL_KEYS, components.values(), (26, 18, 24, 24), strict=True)}


def technical(item, direction, volume_ratio=None, rules=None):
    rules = rules or default_rules()
    fractions = technical_fractions(technical_points(item, direction, volume_ratio, rules))
    active = {key: rules[key]["weight"] for key in TECHNICAL_KEYS if rules[key]["enabled"]}
    total = sum(active.values())
    return 92 * sum(fractions[key] * weight for key, weight in active.items()) / total if total else 0


def stop_width(db, item, now, range_pct=None, *, atr_mult=1.5):
    price = item["price"]
    if "quote_volume" in item.keys():
        candles = load_bars(db, item["symbol"], "perp", "1h", now, 60)
        volatility = atr(candles, 14)
        if volatility is not None:
            return min(.06, max(.012, atr_mult * volatility / price)), "atr_1h"
        if range_pct is not None:
            return min(.06, max(.015, .35 * range_pct * atr_mult / 1.5)), "mover_24h_range"
        return .02, "fallback"
    quotes = db.execute("""
        SELECT source_ts_ms,price,prev_close FROM equity_quotes
        WHERE symbol=? AND source_ts_ms BETWEEN ? AND ? AND received_ts_ms<=?
        GROUP BY source_ts_ms HAVING id=MAX(id) ORDER BY source_ts_ms DESC LIMIT 120
    """, (item["symbol"], now - 4 * 24 * HOUR, now, now)).fetchall()
    sessions = {}
    for timestamp, observed, previous_close in quotes:
        sessions.setdefault(local_date(timestamp // 1000), []).append((observed, previous_close))
    ranges = []
    for observations in sessions.values():
        if len(observations) < 2:
            continue
        observed, previous = zip(*observations)
        high, low, close = max(observed), min(observed), previous[0]
        # Session highs and lows are sampled observations, not historical OHLC candles.
        ranges.append(max(high - low, abs(high - close), abs(low - close)))
    if ranges:
        return min(.05, max(.015, atr_mult * sum(ranges) / len(ranges) / price)), "equity_quote_range"
    return .02, "fallback"


def macro_score(regime, direction, rule=None):
    rule = rule or default_rules()["macro_regime"]
    if not rule["enabled"]:
        return 0
    if not regime:
        return 50
    aligned = {"LONG": "RISK_ON", "SHORT": "RISK_OFF"}[direction]
    opposite = {"LONG": "RISK_OFF", "SHORT": "RISK_ON"}[direction]
    state = regime["macro_state"]
    sign = 1 if direction == "LONG" else -1
    score = 85 if state == aligned else 25 if state == opposite else 50
    if (regime["vix_level"] or 0) >= rule["params"]["vix_caution"]:
        score -= sign * 8
    score -= sign * min(8, max(-8, (regime["oil_change_pct"] or 0) * 2))
    score -= sign * min(8, max(-8, (regime["dxy_change_pct"] or 0) * 5))
    return max(0, min(100, score))


def current_regime(db):
    return next(iter(records(db, "SELECT * FROM regime_snapshots ORDER BY ts_ms DESC,id DESC LIMIT 1")), None)


latest_equity = equity_sample


def emit(db, now, item, direction, trigger, catalyst_score=0, headline=None, high_volume=None, range_pct=None,
         *, rules=None, catalyst_key="news_catalysts", holidays=(), sec_items=(), ai_verdict=None):
    symbol = item["symbol"]
    moves = "quote_volume" in item.keys()
    rules = rules or indicators(db)
    components = technical_points(item, direction, high_volume, rules)
    tech = technical(item, direction, high_volume, rules)
    regime = current_regime(db)
    macro = macro_score(regime, direction, rules["macro_regime"])
    score, breakdown = score_breakdown(rules, technical_fractions(components), macro, catalyst_score, catalyst_key)
    price = item["price"]
    gap = 0.0 if moves else item["gap_pct"]
    gap_rule = rules["gap_chase_guard"]
    gap_warning = gap_rule["enabled"] and abs(gap) >= gap_rule["params"]["gap_warn_pct"]
    sign = 1 if direction == "LONG" else -1
    volatility = rules["atr_volatility_stops"]
    if volatility["enabled"]:
        val = volatility["params"]
        width, width_source = stop_width(db, item, now, range_pct, atr_mult=val["atr_mult"])
        reward = val["reward_risk"]
    else:
        width, width_source, reward = .02, "fallback", 2
    stop, target = price * (1 - sign * width), price * (1 + sign * width * reward)
    cooldown = rules["rejection_cooldown"]
    cutoff = now - int(cooldown["params"]["cooldown_hours"] * HOUR) if cooldown["enabled"] else now
    reason = f"{trigger}: catalyst {catalyst_score:.0f}, technical {tech:.1f}, macro {macro:.1f}"
    if sec_items:
        primary = max(sec_items, key=lambda item: item["score"])
        reason = f"SEC 8-K Item {primary['code']} ({primary['label']}) · {reason}"
    event_rule = rules["macro_event_guard"]
    event = guarded_event(now, event_rule, holidays)
    if event:
        reason += f". Major economic event window active: {event['name']}. Review before approving"
    if gap_warning:
        reason += f". Gap extension {gap:+.2f}%; review liquidity and chase risk"
    risk_pct, playbook_note = regime_risk(db, 1.0)
    if playbook_note:
        reason += f". {playbook_note}"
    with transaction(db):
        if db.execute("""
            SELECT 1 FROM trade_proposals WHERE symbol=? AND direction=? AND created_ts_ms>?
            UNION ALL SELECT 1 FROM trade_proposals WHERE symbol=? AND direction=? AND status='REJECTED'
                AND decided_ts_ms>?
            LIMIT 1
        """, (symbol, direction, now - TTL, symbol, direction, cutoff)).fetchone():
            return None
        message = "Superseded by newer opposite-direction setup"
        superseded = db.execute("""
            UPDATE trade_proposals SET status='EXPIRED',decided_ts_ms=?,decision_note=?
            WHERE symbol=? AND direction<>? AND status='PENDING' AND created_ts_ms<=?
            RETURNING id
        """, (now, message, symbol, direction, now)).fetchall()
        for previous, in superseded:
            audit(db, now, "SYSTEM", "PROPOSAL_EXPIRED", "proposal", previous, message,
                  reason="OPPOSITE_SETUP", replacement_direction=direction)
        config = settings(db, now)
        asset = "crypto" if moves else "commodity" if symbol in {"GLD", "USO"} else "equity"
        guard = None
        if config["execution_mode"] == "AUTO":
            # Learned setup memory: suppressed setups stay pending (shadow tracked); weak ones probe at half size.
            guard = bucket_rule(db, bucket_key(trigger, asset, direction, regime["macro_state"] if regime else None), now)
            if guard and guard["action"] == "PROBE_HALF":
                risk_pct = round(max(.1, risk_pct * guard["size_multiplier"]), 2)
                reason += f". Learned setup guard: half size while {guard['bucket_key']} proves itself"
            elif guard and guard["action"] == "SUPPRESSED" and (guard["suppress_until_ts_ms"] or 0) > now:
                reason += f". Auto-skipped by learned bucket guard ({guard['bucket_key']})"
            else:
                guard = None
        gates = None
        if config["execution_mode"] == "AUTO":
            gates = auto_gates(score=score, minimum=config["auto_min_score"], guard=guard, event=event,
                               block_auto=event_rule["params"]["block_auto"], gap_warning=gap_warning, gap_pct=gap,
                               allow_gap=config["auto_allow_gap_chase"], used=auto_count(db, now),
                               cap=config["auto_max_daily_trades"])
        approval = gates is not None and gates["blocked_by"] is None
        status = "APPROVED" if approval else "PENDING"
        ident = db.execute("""
            INSERT INTO trade_proposals(created_ts_ms,expires_ts_ms,status,execution_origin,
            asset_class,symbol,venue,market_type,direction,trigger_type,
            catalyst_score,technical_score,macro_score,composite_score,ref_price,gap_pct,gap_warning,
            stop_loss,take_profit,suggested_risk_pct,headline,headline_url,rationale,regime_snapshot_id,
            decided_ts_ms,decision_note,event_risk_warning,sec_item_codes,ai_verdict_json)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (now, now + TTL, status, "AUTO" if approval else None, asset, symbol,
              "binance" if moves else "yahoo_finance", "perp" if moves else "equity_sim",
              direction, trigger, catalyst_score, tech, macro, score, price, gap, int(gap_warning),
              stop, target, risk_pct, headline.title if headline else None, headline.url if headline else None,
              reason, regime["id"] if regime else None, now if approval else None,
              "Passed automatic routing guards" if approval else None, int(event is not None),
              ",".join(item["code"] for item in sec_items) or None,
              json.dumps(ai_verdict, allow_nan=False) if ai_verdict else None)).lastrowid
        db.execute("""
            INSERT INTO proposal_outcomes(proposal_id,symbol,market_type,direction,trigger_type,
                composite_score,ref_price,stop_loss,take_profit,created_ts_ms)
            SELECT id,symbol,market_type,direction,trigger_type,composite_score,ref_price,stop_loss,take_profit,created_ts_ms
            FROM trade_proposals WHERE id=?
        """, (ident,))
        audit(db, now, "SYSTEM", "PROPOSAL_CREATED", "proposal", ident, f"{symbol} {direction} {status}",
              trigger=trigger, score=score, gap_warning=gap_warning, mode=config["execution_mode"],
              event_risk_warning=bool(event), sec_item_codes=[item["code"] for item in sec_items],
              components={**components, "macro": macro, "catalyst": catalyst_score},
              stop_width=width, stop_width_source=width_source, indicator_breakdown=breakdown,
              suggested_risk_pct=risk_pct, regime_sizing=playbook_note,
              learned_guard=guard and {"bucket_key": guard["bucket_key"], "action": guard["action"]},
              **({"auto_gates": gates} if gates is not None else {}))
        if approval:
            audit(db, now, "SYSTEM", "PROPOSAL_APPROVED", "proposal", ident, "Automatic paper approval")
    return ident, status, score, gap_warning



class Radar:
    def __init__(self, session, store, runtime, config, sender=None):
        self.session = session
        self.store = store
        self.db = store.db
        self.runtime = runtime
        self.paper = runtime.paper
        self.config = config
        self.sender = sender
        self.directory = Directory()
        self.sec_identity = None
        self.secret_file = secrets_path(store.db_path)
        self.triage = CatalystTriage(self.db, self.secret_file)
        self.holidays = config.get("regime", {}).get("holidays", ())
        self.sec_index_limit = asyncio.Lock()
        self.sec_index_next = 0
        self.webhook_queue = asyncio.Queue(maxsize=128)
        self.sec_cache = Path(store.db_path).with_name("sec_company_tickers.json")
        self.validators = {}
        self.dynamic = deque()
        self.inflight = {}
        self.last_directory = 0
        self.equity_limit = asyncio.Semaphore(5)
        self.mover_ranges = {}
        self.has_orders = has_orders(self.db)
        if sender is not None:
            self.paper.notify = sender.offer
        # Phase 17: execution realism. Depth and cross-venue checks are fetched just before execution.
        self.depths, self.sanity_checks = {}, {}
        self.adapters, self.adapters_loaded = {}, 0
        self.adapter_override = None  # Tests inject mocked venues here.
        self.mirror = VenueMirror(self.db, self.adapters, sender.offer if sender is not None else None)
        self.secondary = SecondaryQuotes()

    async def alpaca_upgrade(self, item):
        """With Alpaca Paper enabled, replace the delayed Yahoo price with Alpaca's live IEX mid. Yahoo keeps the
        session, gap and volume fields. Any Alpaca failure keeps the Yahoo quote."""
        adapter = self.load_adapters(utc_ms()).get("alpaca_paper") if hasattr(self, "adapters") else None
        if adapter is None or item.get("market_state") == "CLOSED":
            return item
        try:
            live = await adapter.fetch_latest_quote(item["symbol"])
        except Exception:
            return item
        received = utc_ms()
        return {**item, "source": "alpaca_iex", "price": (live["bid"] + live["ask"]) / 2, "is_delayed": 0,
                "source_ts_ms": received, "received_ts_ms": received, "staleness_sec": 0}

    def watchlist(self):
        return active_symbols(self.db, "equity_watchlist", CORE)

    def muted_movers(self):
        fallback = DEFAULT_MOVER_EXCLUSIONS | set(self.config.get("mover_exclude_symbols", ()))
        return active_symbols(self.db, "mover_exclude", fallback)

    def offer_webhook(self, event, **payload):
        if not self.db.execute("SELECT 1 FROM integrations WHERE kind='webhook' AND enabled=1 LIMIT 1").fetchone():
            return
        if not self.webhook_queue.full():
            self.webhook_queue.put_nowait({"event": event, "paper": True, **payload})

    async def webhook_loop(self):
        async with public_session() as safe:
            while True:
                payload = await self.webhook_queue.get()
                try:
                    active = integration_rows(self.db, "webhook", enabled=True)
                    values = read_secrets(self.secret_file)
                    for row in active:
                        endpoint = values.get(row["secret_key"], {}).get("url")
                        if endpoint:
                            try:
                                await webhook_ping(safe, endpoint, payload)
                            except FEED_ERRORS:
                                LOG.warning("Paper webhook delivery failed (integration %d)", row["id"])
                finally:
                    self.webhook_queue.task_done()

    async def equity(self, symbol, dynamic=False):
        now = utc_ms()
        if dynamic:
            latest = latest_equity(self.db, symbol)
            if latest and now - latest["received_ts_ms"] < 60_000:
                return latest
        if symbol in self.inflight:
            return await asyncio.shield(self.inflight[symbol])
        if dynamic:
            while self.dynamic and self.dynamic[0] <= now - 60_000:
                self.dynamic.popleft()
            if len(self.dynamic) >= 10:
                return None
            self.dynamic.append(now)

        async def fetch():
            async with self.equity_limit:
                item = await fetch_equity(self.session, self.config["macro"]["urls"], symbol)
            item = await self.alpaca_upgrade(item)
            self.store.check_disk(item["received_ts_ms"])
            with self.db:
                save_equity(self.db, item)
            return item

        task = asyncio.create_task(fetch())
        self.inflight[symbol] = task
        try:
            return await task
        finally:
            self.inflight.pop(symbol, None)

    async def equity_loop(self):
        while True:
            started = asyncio.get_running_loop().time()
            now = utc_ms()
            watchlist = self.watchlist()
            extra = [row[0] for row in self.db.execute("""
                SELECT symbol FROM paper_positions WHERE market_type='equity_sim' AND status='OPEN'
                UNION SELECT symbol FROM trade_proposals WHERE market_type='equity_sim'
                    AND status IN ('APPROVED','PENDING') AND expires_ts_ms>?
                UNION SELECT symbol FROM proposal_outcomes WHERE market_type='equity_sim'
                    AND eval_24h_ts_ms IS NULL AND created_ts_ms>=?
                UNION SELECT symbol FROM price_alerts WHERE market_type='equity_sim' AND status='ACTIVE'
                UNION SELECT symbol FROM pending_orders WHERE market_type='equity_sim' AND status='WORKING'
            """, (now, now - 25 * HOUR)) if row[0] not in watchlist]
            results = await asyncio.gather(*(self.equity(s, s not in watchlist) for s in [*sorted(watchlist), *extra]),
                                           return_exceptions=True)
            errors = []
            for item in results:
                if isinstance(item, Exception):
                    if not isinstance(item, FEED_ERRORS):
                        raise item
                    errors.append(str(item))
            items = [row for row in results if isinstance(row, dict)]
            status = ("degraded" if items else "error") if errors else "ok"
            self.store.health("equity_watchlist", utc_ms(), status, rows=len(items),
                              error="; ".join(errors)[:500] or None)
            LOG.info("radar equity poll observed=%d errors=%d", len(items), len(errors))
            interval = 60 if any(item["market_state"] != "CLOSED" for item in items) else 300
            await asyncio.sleep(max(0, interval - (asyncio.get_running_loop().time() - started)))

    async def poll_open_perps(self):
        core = set(self.config.get("crypto", {}).get("symbols", ()))
        symbols = [symbol for symbol, in self.db.execute("""
            SELECT symbol FROM paper_positions
            WHERE status='OPEN' AND market_type='perp' AND venue='binance'
            UNION SELECT symbol FROM pending_orders WHERE status='WORKING' AND market_type='perp' AND venue='binance'
            ORDER BY symbol
        """) if symbol not in core]
        if not symbols:
            return
        results = await asyncio.gather(*(fetch_open_perp(self.session, symbol, self.paper.config["max_quote_age_ms"])
                                         for symbol in symbols), return_exceptions=True)
        failures = []
        written = 0
        for symbol, result in zip(symbols, results):
            if isinstance(result, FEED_ERRORS):
                failures.append(f"{symbol}: {result}")
                continue
            if isinstance(result, BaseException):
                raise result
            quote, mark, mark_received = result
            self.paper.on_mark(symbol, mark, mark_received)
            self.runtime.quotes[symbol, "perp"] = quote
            self.paper.on_quote(quote)
            self.store.quote("open_perp_tracker", quote.received_ts_ms, quote)
            written += 1
        if failures:
            self.store.health("open_perp_tracker", utc_ms(), "degraded" if written else "error",
                              error="; ".join(failures)[:500])

    async def open_perp_loop(self):
        loop = asyncio.get_running_loop()
        while True:
            started = loop.time()
            await self.poll_open_perps()
            await asyncio.sleep(max(0, 10 - (loop.time() - started)))

    def route(self, item, direction, trigger, *, now=None, **kwargs):
        now = utc_ms() if now is None else now
        sample = self.mover_ranges.get(item["symbol"])
        width = sample[0] if sample and 0 <= now - sample[1] <= 120_000 else None
        candidate = emit(self.db, now, item, direction, trigger, range_pct=width, holidays=self.holidays, **kwargs)
        if candidate:
            self.offer_webhook("sentinel.proposal", id=candidate[0], status=candidate[1],
                               symbol=item["symbol"], direction=direction, score=candidate[2])
        if candidate and candidate[1] == "PENDING" and self.sender:
            ident, _, score, gap = candidate
            symbol = html.escape(item["symbol"])
            self.sender.offer(f"<b>Paper proposal #{ident}</b> {symbol} {direction} · {score:.0f}/100"
                              + (" · gap warning" if gap else ""))
        return candidate

    async def filing_items(self, filing, link):
        if filing.items or not self.sec_identity:
            return filing.items
        loop = asyncio.get_running_loop()
        try:
            async with asyncio.timeout(5):
                async with self.sec_index_limit:
                    if self.sec_index_next > loop.time():
                        await asyncio.sleep(self.sec_index_next - loop.time())
                    self.sec_index_next = loop.time() + .2
                return await filing_index_items(self.session, link, filing.cik, self.sec_identity)
        except (*FEED_ERRORS, TimeoutError):
            LOG.info("SEC filing index unavailable; using feed text")
            return []

    async def headline(self, item, entry, sec):
        now = utc_ms()
        if not 0 <= now - item.published_ts_ms <= TTL:
            return
        rules = indicators(self.db)
        catalyst_key = "sec_8k_filings" if sec else "news_catalysts"
        if not rules[catalyst_key]["enabled"]:
            return
        filing = filing_entry(entry) if sec else None
        if sec and filing is None:
            return
        text = filing.text if filing else item.title
        symbol = self.directory.resolve(text, filing.cik if filing else None) or macro_symbol(text)
        if not symbol:
            return
        row = self.db.execute("SELECT id FROM news_items WHERE content_sha256=?", (item.content_sha256,)).fetchone()
        if not row or self.db.execute("""
            SELECT 1 FROM audit_log WHERE entity_type='news' AND entity_id=? AND event_type='CATALYST_CLASSIFIED'
        """, row).fetchone():
            return
        direction, score = catalyst(text)
        items = await self.filing_items(filing, item.url) if filing else []
        primary = max(items, key=lambda item: item["score"], default=None)
        if primary and primary["score"]:
            direction = primary["bias"] or direction
            score = primary["score"]
            labels = " · ".join(f"Item {item['code']} ({item['label']})" for item in items if item["label"])
            text = f"{labels} · {text}"
        elif items or not score or (not filing and score < rules["news_catalysts"]["params"]["min_catalyst_score"]):
            return
        with transaction(self.db):
            if self.db.execute("""
                SELECT 1 FROM audit_log WHERE entity_type='news' AND entity_id=? AND event_type='CATALYST_CLASSIFIED'
            """, row).fetchone():
                return
            audit(self.db, now, "SYSTEM", "CATALYST_CLASSIFIED", "news", row[0], item.title,
                  symbol=symbol, direction=direction, score=score, cik=filing.cik if filing else None)
        if symbol.endswith("USDT"):
            quote = next(iter(records(self.db, "SELECT * FROM radar_crypto_movers WHERE symbol=?", (symbol,))), None)
        else:
            try:
                quote = await self.equity(symbol, dynamic=symbol not in self.watchlist())
            except FEED_ERRORS as error:
                quote = None
                LOG.warning("radar catalyst quote %s: %s", symbol, error)
        if quote is None:
            with self.db:
                audit(self.db, now, "SYSTEM", "CATALYST_QUOTE_UNAVAILABLE", "news", row[0], symbol)
            return
        verdict = await self.triage.classify(item.content_sha256, symbol, text)
        if verdict:
            if (not verdict["is_primary_breaking"] or verdict["is_negated_or_rumor"]
                    or verdict["materiality_score"] < 45):
                with transaction(self.db):
                    audit(self.db, utc_ms(), "SYSTEM", "CATALYST_FILTERED_BY_AI", "news", row[0],
                          "AI headline check filtered this catalyst", thesis=verdict["thesis"], symbol=symbol)
                return
            score = round(.5 * score + .5 * verdict["materiality_score"], 1)
            if verdict["directional_bias"] != "NEUTRAL":
                direction = verdict["directional_bias"]
        if not direction:
            direction = "LONG" if quote["day_change_pct"] > 0 else "SHORT"
            if technical(quote, direction, self.mover_volume_ratio(quote), rules) < 65:
                return
        ratio = self.mover_volume_ratio(quote)
        trigger = "CONFLUENCE" if score and technical(quote, direction, ratio, rules) >= 65 else (
            "CATALYST" if score else "TECHNICAL")
        self.route(quote, direction, trigger, catalyst_score=score, headline=item, high_volume=ratio,
                   rules=rules, catalyst_key=catalyst_key, sec_items=items, ai_verdict=verdict)

    async def news_source(self, session, name, url, *, sec=False, sensitive=False, key=None):
        try:
            entries, validators = await public_feed(session, url, self.validators.get(key, {}),
                                                     self.sec_identity if sec else None)
            now = utc_ms()
            items = []
            for entry in (entries or [])[:self.config["news"]["max_entries_per_feed"]]:
                try:
                    item = normalize_news(entry, name, now)
                    if not sensitive or not any(url in value for value in (item.title, item.summary, item.url)):
                        items.append((item, entry))
                except (ValueError, TypeError, OverflowError):
                    continue
            if entries is not None and not items:
                raise ValueError("no valid entries")
            self.validators[key] = validators
            self.store.poll("news", now, [item for item, _ in items], [], complete=True)
            self.store.health("sec_8k" if sec else "news/" + name, now, "ok", rows=len(items))
            LOG.info("radar %s feed %s entries=%d", name, "304" if entries is None else "200", len(items))
            # Refresh the providers on schedule even when headlines need quote lookups.
            await asyncio.gather(*(self.headline(item, entry, sec) for item, entry in items))
        except FEED_ERRORS:
            self.store.health("sec_8k" if sec else "news/" + name, utc_ms(), "error",
                              error="Feed unavailable or blocked by endpoint policy.")
            LOG.warning("Radar feed unavailable (%s)", name)

    async def news_loop(self):
        async with public_session() as safe:
            while True:
                started = asyncio.get_running_loop().time()
                now = utc_ms()
                values, env = read_secrets(self.secret_file), legacy_env(self.secret_file)
                env.setdefault("SEC_USER_AGENT", self.config["radar"].get("sec_user_agent"))
                active_sec = integration_rows(self.db, "sec_edgar", enabled=True)
                selected = sec_identity(active_sec[0], credentials_for(active_sec[0], values, env)) if active_sec else None
                if selected != self.sec_identity:
                    self.sec_identity = selected
                    self.last_directory = 0
                if now - self.last_directory >= 300_000:
                    self.last_directory = now
                    try:
                        self.directory = await ticker_directory(safe, self.sec_cache, self.sec_identity, now / 1000)
                    except FEED_ERRORS:
                        self.store.health("sec_tickers", now, "error", error="SEC ticker directory unavailable.")
                    else:
                        if self.directory.by_cik:
                            self.store.health("sec_tickers", now, "ok", rows=len(self.directory.by_cik))
                jobs = []
                seen = set()
                for row in integration_rows(self.db, "rss_feed", enabled=True):
                    credentials = credentials_for(row, values, env)
                    endpoint = credentials.get("url") or row_config(row).get("url")
                    key = row["id"], row["updated_ts_ms"]
                    if endpoint:
                        jobs.append(self.news_source(safe, row["name"], endpoint, sensitive=bool(credentials.get("url")), key=key))
                        seen.add(key)
                if self.sec_identity:
                    key = active_sec[0]["id"], active_sec[0]["updated_ts_ms"]
                    jobs.append(self.news_source(safe, active_sec[0]["name"], FILINGS, sec=True, key=key))
                    seen.add(key)
                self.validators = {key: tag for key, tag in self.validators.items() if key in seen}
                await asyncio.gather(*jobs)
                await asyncio.sleep(max(0, self.config["news"]["poll_sec"] - (asyncio.get_running_loop().time() - started)))

    def mover_volume_ratio(self, item):
        if "quote_volume" not in item.keys():
            return None
        current = records(self.db, "SELECT quote_volume FROM radar_crypto_movers")
        baseline = mover_threshold(current)
        return item["quote_volume"] / baseline if baseline > 0 else 1

    def scans(self, now):
        rules = indicators(self.db)
        muted = self.muted_movers()
        movers = [row for row in records(self.db, """
            SELECT * FROM radar_crypto_movers WHERE received_ts_ms>=?
        """, (now-120_000,)) if row["symbol"] not in muted]
        volume = mover_threshold(movers)
        equities = records(self.db, """
            SELECT * FROM equity_quotes q WHERE q.received_ts_ms>=? AND q.id=(
                SELECT id FROM equity_quotes WHERE symbol=q.symbol ORDER BY received_ts_ms DESC,id DESC LIMIT 1)
        """, (now-360_000,))
        watchlist = self.watchlist()
        equities = [row for row in equities if row["symbol"] in watchlist]
        velocity, volume_rule = rules["price_velocity"], rules["volume_surge"]
        checked = []
        mover_candidates = []
        emitted = 0
        for row in [*movers, *equities]:
            crypto = "quote_volume" in row.keys()
            ratio = row["quote_volume"] / volume if crypto and volume > 0 else None
            movement = row["day_change_pct"]
            direction = "LONG" if movement > 0 else "SHORT"
            score = technical(row, direction, ratio, rules)
            trigger = "MOVER" if crypto else "TECHNICAL"
            minimum = velocity["params"]["min_move_pct" if crypto else "equity_min_move_pct"]
            move_ok = not velocity["enabled"] or abs(movement) >= minimum
            if crypto:
                volume_ok = not volume_rule["enabled"] or (ratio is not None and ratio >= volume_rule["params"]["min_volume_ratio"])
                candidate = volume_ok and move_ok
            else:
                candidate = row["market_state"] != "CLOSED" and move_ok and score >= 64
            checked.append([row["symbol"], direction, round(score, 1), bool(candidate)])
            if candidate and crypto:
                mover_candidates.append((score, row, direction, ratio))
            elif candidate:
                emitted += bool(self.route(row, direction, trigger, now=now, rules=rules))
        new_movers = 0
        for _, row, direction, ratio in sorted(mover_candidates, key=lambda item: (-item[0], item[1]["symbol"])):
            new_movers += bool(self.route(row, direction, "MOVER", now=now, high_volume=ratio, rules=rules))
            if new_movers == 5:
                break
        regime = current_regime(self.db)
        with self.db:
            self.db.execute("""
                INSERT INTO radar_scans(ts_ms,regime_state,checked_count,candidates_count,details_json)
                VALUES (?,?,?,?,?)
            """, (now, regime["macro_state"] if regime else None, len(checked), sum(row[3] for row in checked),
                  json.dumps({"checks": checked, "emitted": emitted + new_movers})))

    def execution_quote(self, symbol, market, venue, now):
        return self._resolve_quote(symbol, market, venue, now)[0]

    def runtime_quote(self, symbol, market, now):
        quote = self.runtime.quotes.get((symbol, market))
        max_age = min(2999, self.paper.config["max_quote_age_ms"])
        return quote if quote and not quote.is_delayed and quote_is_fresh(quote, now, max_age) else None

    def fresh_depth(self, symbol, market, now):
        hit = self.depths.get((symbol, market))
        return hit[1] if hit and 0 <= now - hit[0] <= DEPTH_FRESH_MS else None

    def load_adapters(self, now):
        if self.adapter_override is not None:
            adapters = self.adapter_override
        elif now - self.adapters_loaded < 60_000:
            return self.adapters
        else:
            try:
                adapters = venue_adapters(self.db, self.secret_file, self.session)
            except (OSError, ValueError, KeyError):
                LOG.warning("demo venue credentials could not be read")
                adapters = {}
            self.adapters_loaded = now
        self.adapters.clear()
        self.adapters.update(adapters)
        return self.adapters

    async def prepare_execution_checks(self, now):
        """Fetch 20-level books and second-venue prices for crypto entries and requested closes about to run."""
        if not self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='exchange_filters'").fetchone():
            return
        mode = settings(self.db, now)
        if mode["execution_mode"] == "PAUSED":
            return
        entries = [(row[0], row[1]) for row in self.db.execute("""
            SELECT DISTINCT symbol,market_type FROM trade_proposals
            WHERE status='APPROVED' AND market_type IN ('perp','spot') AND venue='binance' AND expires_ts_ms>?
        """, (now,))]
        closes = [(row[0], row[1]) for row in self.db.execute("""
            SELECT DISTINCT p.symbol,p.market_type FROM position_close_requests r JOIN paper_positions p ON p.id=r.position_id
            WHERE r.status='CLOSE_REQUESTED' AND p.status='OPEN' AND p.market_type IN ('perp','spot')
        """)]
        wanted = sorted(set(entries) | set(closes))
        if not wanted:
            return
        books = await gather_depths(self.session, wanted)
        for key, depth in books.items():
            self.depths[key] = (now, depth)
        limit = mode.get("max_venue_divergence_pct", 0.75)
        for symbol, market in entries:
            quote = self.runtime_quote(symbol, market, now)
            book = books.get((symbol, market))
            primary = ((quote.bid + quote.ask) / 2 if quote else
                       (book["bids"][0][0] + book["asks"][0][0]) / 2 if book else None)
            if primary:
                self.sanity_checks[symbol] = (now, await check_price_sanity(self.session, symbol, primary, limit,
                                                                            self.secondary))

    def sanity_for(self, symbol, now):
        hit = self.sanity_checks.get(symbol)
        return hit[1] if hit and 0 <= now - hit[0] <= DEPTH_FRESH_MS else None

    def block_divergence(self, row, now, result):
        """Fail-closed on a confirmed price disagreement between venues. Runs inside the execution transaction."""
        self.db.execute("UPDATE trade_proposals SET status='FAILED',decided_ts_ms=?,decision_note=? WHERE id=?",
                        (now, "PRICE_VENUE_DIVERGENCE", row["id"]))
        quote = self.runtime_quote(row["symbol"], row["market_type"], now)
        primary = (quote.bid + quote.ask) / 2 if quote else None
        audit(self.db, now, "SYSTEM", "PROPOSAL_FAILED", "proposal", row["id"], "PRICE_VENUE_DIVERGENCE",
              origin=row["execution_origin"], primary_price=primary, secondary_venue=result.secondary_venue,
              secondary_price=result.secondary_price, divergence_pct=result.divergence_pct)
        open_incident(self.db, now, "PRICE_DIVERGENCE", "WARN",
                      f"{row['symbol']} Binance and {result.secondary_venue} disagree by {result.divergence_pct:.2f}%",
                      {"symbol": row["symbol"], "primary_price": primary, "secondary_venue": result.secondary_venue,
                       "secondary_price": result.secondary_price, "divergence_pct": result.divergence_pct})

    async def venue_tick(self, now, next_reconcile):
        """Mirror local changes to demo venues, and reconcile every 60 seconds. Never raises into the engine."""
        mode, _ = mirror_mode(self.db)
        if mode != "SHADOW_MIRROR":
            return next_reconcile
        adapters = self.load_adapters(now)
        if not adapters:
            return next_reconcile
        try:
            await self.mirror.sync(now)
            if now >= next_reconcile:
                await reconcile_all(self.db, adapters, now, self.sender.offer if self.sender is not None else None)
                next_reconcile = now + 60_000
        except Exception:
            LOG.warning("venue mirror or reconciliation skipped after an internal error", exc_info=True)
        return next_reconcile

    async def prepare_entry_quotes(self, now):
        mode = settings(self.db, now)["execution_mode"]
        if mode == "PAUSED":
            return set()
        core = set(self.config.get("crypto", {}).get("symbols", ()))
        symbols = [
            symbol for symbol, origin in self.db.execute("""
                SELECT DISTINCT symbol,execution_origin FROM trade_proposals
                WHERE status='APPROVED' AND market_type='perp' AND venue='binance' AND expires_ts_ms>?
                  AND ((execution_origin IN ('MANUAL','DISCRETIONARY') AND decided_ts_ms>=?)
                       OR (?='AUTO' AND execution_origin='AUTO'))
            """, (now, now-MAX_MANUAL_APPROVAL_AGE_MS, mode))
            if symbol not in core and self.runtime_quote(symbol, "perp", now) is None
            and (origin != "DISCRETIONARY" or not persisted_crypto_quote(
                self.db, symbol, "perp", "binance", now, self.paper.config["max_quote_age_ms"]))
        ]
        if not symbols:
            return set()
        limit = asyncio.Semaphore(5)

        async def fetch(symbol):
            async with limit:
                return await fetch_live_perp_quote(self.session, symbol)

        results = await asyncio.gather(*(fetch(symbol) for symbol in symbols), return_exceptions=True)
        errors = {}
        written = 0
        for symbol, result in zip(symbols, results):
            if isinstance(result, FEED_ERRORS):
                errors[symbol] = str(result)
                continue
            if isinstance(result, BaseException):
                raise result
            quote, mark = result
            self.runtime.quotes[symbol, "perp"] = quote
            self.paper.on_mark(symbol, mark, mark.received_ts_ms or quote.received_ts_ms)
            self.store.quote("perp_entry_quote", quote.received_ts_ms, quote)
            written += 1
        if errors:
            self.store.health("perp_entry_quote", utc_ms(), "degraded" if written else "error",
                              error="; ".join(f"{symbol}: {detail}" for symbol, detail in errors.items())[:500])
        return set(errors)

    def _resolve_quote(self, symbol, market, venue, now, *, allow_mover=True):
        if market == "equity_sim":
            row = latest_equity(self.db, symbol)
            if (row and row["market_state"] != "CLOSED" and 0 <= now-row["received_ts_ms"] <= 360_000
                    and 0 <= now-row["source_ts_ms"] <= 1_200_000):
                live = not row["is_delayed"]
                return synthetic_quote(symbol, venue, market, row["price"], 3, now, 0 if live else 1), {
                    "quote_source": "live_bbo" if live else "equity_delayed", "quote_age_ms": now-row["received_ts_ms"],
                    "source_age_ms": now-row["source_ts_ms"],
                }
            return None, None
        quote = self.runtime_quote(symbol, market, now)
        if quote:
            source_age = None if quote.source_ts_ms is None else now-quote.source_ts_ms
            return quote, {"quote_source": "live_bbo", "quote_age_ms": now-quote.received_ts_ms,
                           "source_age_ms": source_age}
        if market == "perp" and allow_mover:
            row = self.db.execute("""
                SELECT price,received_ts_ms FROM radar_crypto_movers
                WHERE symbol=? AND received_ts_ms BETWEEN ? AND ?
            """, (symbol, now-120_000, now)).fetchone()
            if row:
                age = now-row[1]
                return synthetic_quote(symbol, venue, market, row[0], 2, now, 1), {
                    "quote_source": "mover_rest_24hr", "quote_age_ms": age, "source_age_ms": age,
                }
        return None, None

    def execution_tick(self, now, *, failed_entry_quotes=()):
        self.paper.fund(now)
        self.store.check_disk(now)
        with transaction(self.db):
            # Proposals behind a working Limit / Stop-Entry order resolve with that order instead.
            resting = ("AND id NOT IN (SELECT proposal_id FROM pending_orders WHERE status='WORKING' "
                       "AND proposal_id IS NOT NULL)" if self.has_orders else "")
            expired = self.db.execute(f"""
                UPDATE trade_proposals SET status='EXPIRED',decided_ts_ms=?,decision_note='Review window expired'
                WHERE status IN ('PENDING','APPROVED') AND expires_ts_ms<=? {resting} RETURNING id
            """, (now, now)).fetchall()
            for ident, in expired:
                audit(self.db, now, "SYSTEM", "PROPOSAL_EXPIRED", "proposal", ident, "Review window expired")
            apply_soft_breakers(self.db, now, self.paper.account().equity)
            mode = settings(self.db, now)
            if self.has_orders:
                self.check_working_orders(now, mode)
            approvals = records(self.db, f"SELECT * FROM trade_proposals WHERE status='APPROVED' {resting} "
                                         "ORDER BY decided_ts_ms,id")
            blocked_event = None
            if any(row["execution_origin"] == "AUTO" for row in approvals):
                event_rule = indicators(self.db)["macro_event_guard"]
                if event_rule["params"]["block_auto"]:
                    blocked_event = guarded_event(now, event_rule, self.holidays)
            for row in approvals:
                automatic = row["execution_origin"] == "AUTO"
                code = requeue_code(
                    blocked_event=blocked_event, mode=mode["execution_mode"], score=row["composite_score"],
                    minimum=mode["auto_min_score"], gap_warning=row["gap_warning"],
                    allow_gap=mode["auto_allow_gap_chase"], used=auto_count(self.db, now, excluding=row["id"]),
                    cap=mode["auto_max_daily_trades"]) if automatic else None
                if code:
                    self.db.execute("""
                        UPDATE trade_proposals SET status='PENDING',execution_origin=NULL,
                          decided_ts_ms=NULL,decision_note=?,event_risk_warning=MAX(event_risk_warning,?)
                        WHERE id=?
                    """, ("Major economic event window active" if blocked_event else "Automatic guards changed",
                          int(bool(blocked_event)), row["id"]))
                    audit(self.db, now, "SYSTEM", "PROPOSAL_REQUEUED", "proposal", row["id"],
                          "Major economic event window active" if blocked_event else "Automatic guards changed",
                          reason=code)
                elif (not automatic and row["decided_ts_ms"] is not None and
                      now - row["decided_ts_ms"] > MAX_MANUAL_APPROVAL_AGE_MS):
                    reason = "APPROVAL_EXPIRED_STALE"
                    self.db.execute("""
                        UPDATE trade_proposals SET status='FAILED',decided_ts_ms=?,decision_note=? WHERE id=?
                    """, (now, reason, row["id"]))
                    audit(self.db, now, "SYSTEM", "PROPOSAL_FAILED", "proposal", row["id"], reason,
                          origin="MANUAL", approval_age_ms=now-row["decided_ts_ms"])
                elif mode["execution_mode"] != "PAUSED":
                    symbol, market = row["symbol"], row["market_type"]
                    fallback = symbol in failed_entry_quotes
                    discretionary = row["execution_origin"] == "DISCRETIONARY"
                    if market == "perp" and not discretionary and not fallback and self.runtime_quote(symbol, market, now) is None:
                        continue  # Wait for the WebSocket or the next non-core REST fetch.
                    self.execute(row, now, allow_mover=fallback and not discretionary)
            self.monitor(now)

    def execute(self, row, now, *, allow_mover=False):
        ident = row["id"]
        quote, meta = self._resolve_quote(row["symbol"], row["market_type"], row["venue"], now, allow_mover=allow_mover)
        discretionary = row["execution_origin"] == "DISCRETIONARY"
        if discretionary and not quote and row["market_type"] != "equity_sim":
            quote = persisted_crypto_quote(self.db, row["symbol"], row["market_type"], row["venue"], now,
                                           max_age=self.paper.config["max_quote_age_ms"])
            if quote:
                meta = {"quote_source": "live_bbo", "quote_age_ms": now - quote.received_ts_ms,
                        "source_age_ms": None if quote.source_ts_ms is None else now - quote.source_ts_ms}
        if discretionary and not quote:
            return  # Keep the order queued until the next live quote or expiry.
        reason = "NO_FRESH_EXECUTABLE_QUOTE"
        position = None
        target_margin = approval_sizing(self.db, ident) if row["execution_origin"] in {"MANUAL", "DISCRETIONARY"} else None
        tp1 = approval_tp1(self.db, ident) if self.has_orders and row["execution_origin"] in {"MANUAL", "DISCRETIONARY"} else None
        margin_details = ({"sizing_mode": "MARGIN_USD", "requested_margin_usd": target_margin}
                          if target_margin is not None else {})
        regime = current_regime(self.db)
        existing = self.db.execute("SELECT 1 FROM paper_positions WHERE symbol=? AND status='OPEN'",
                                   (row["symbol"],)).fetchone()
        if quote and existing:
            reason = "SYMBOL_ALREADY_OPEN"
        elif quote and (row["regime_snapshot_id"] or regime):
            regime_id = row["regime_snapshot_id"] or regime["id"]
            source = quote.source_ts_ms or quote.received_ts_ms
            trigger = min(now, quote.received_ts_ms, source) - 1
            if not quote.is_delayed and self.db.execute("""
                    SELECT 1 FROM signals WHERE strategy_name=? AND symbol=? AND trigger_close_ts_ms>=?
                """, (RADAR_STRATEGY.name, row["symbol"], trigger)).fetchone():
                return  # A distinct execution quote is needed after a previous trade on this symbol.
            idea = Idea(row["direction"], row["ref_price"], row["stop_loss"], row["take_profit"],
                        row["composite_score"]/100, row["rationale"])
            sanity = self.sanity_for(row["symbol"], now) if row["market_type"] in ("perp", "spot") else None
            if sanity is not None and sanity.status == "DIVERGED":
                self.block_divergence(row, now, sanity)
                return
            result = self.paper.submit(now, RADAR_STRATEGY,
                SimpleNamespace(quote=quote, regime=SimpleNamespace(id=regime_id), trigger_close=trigger), idea,
                risk_pct=row["suggested_risk_pct"], delayed=bool(quote.is_delayed), atomic=False,
                leverage=row["leverage"], margin_mode=row["margin_mode"], target_margin_usd=target_margin,
                trailing_stop_pct=row["trailing_stop_pct"], tp1=tp1,
                depth=self.fresh_depth(row["symbol"], row["market_type"], now),
                telemetry={"proposal": row, "meta": meta, "reference": row["ref_price"],
                           "divergence_pct": sanity.divergence_pct if sanity is not None else None})
            if result:
                signal = self.db.execute("""
                    SELECT id,rejection_reason FROM signals WHERE strategy_name=? AND symbol=?
                    AND trigger_close_ts_ms=? ORDER BY id DESC LIMIT 1
                """, (RADAR_STRATEGY.name, row["symbol"], trigger)).fetchone()
                reason = signal[1] or result
                if result == "EXECUTED":
                    filled, = records(self.db, """
                        SELECT id,margin_mode,leverage,margin_used_usd,liquidation_price,entry_price
                        FROM paper_positions WHERE signal_id=?
                    """, (signal[0],))
                    position = filled["id"]
                    margin_details.update({key: filled[key] for key in filled.keys() if key not in {"id", "entry_price"}})
                    if has_journal(self.db):
                        record_fill_telemetry(self.db, position, fill_telemetry(row, filled["entry_price"], meta, now))
            else:
                reason = "SIGNAL_ALREADY_PROCESSED"
        elif quote:
            reason = "REGIME_UNAVAILABLE"
        status = "EXECUTED" if position else "FAILED"
        self.db.execute("""
            UPDATE trade_proposals SET status=?,decided_ts_ms=?,decision_note=?,position_id=? WHERE id=?
        """, (status, now, reason, position, ident))
        audit(self.db, now, "SYSTEM", "PROPOSAL_" + status, "proposal", ident, reason,
              origin=row["execution_origin"], position_id=position, is_delayed=quote.is_delayed if quote else None,
              quote_source=meta["quote_source"] if meta else None, quote_age_ms=meta["quote_age_ms"] if meta else None,
              source_age_ms=meta["source_age_ms"] if meta else None, **margin_details)
        self.offer_webhook("sentinel.execution", id=ident, status=status, symbol=row["symbol"],
                           direction=row["direction"], position_id=position, reason=reason)

    def check_working_orders(self, now, mode):
        """Expire, trigger and fill resting Limit / Stop-Entry orders. Runs inside execution_tick's transaction."""
        for ident, proposal_id in self.db.execute("""
            UPDATE pending_orders SET status='EXPIRED',resolved_ts_ms=MAX(?,created_ts_ms),result_note='Order expired'
            WHERE status='WORKING' AND expires_ts_ms<=? RETURNING id,proposal_id
        """, (now, now)).fetchall():
            resolve_proposal(self.db, now, {"proposal_id": proposal_id}, "EXPIRED", f"Working order #{ident} expired")
            audit(self.db, now, "SYSTEM", "ORDER_EXPIRED", "order", ident, "Working order expired", proposal_id=proposal_id)
        if mode["execution_mode"] == "PAUSED" or self.db.execute(
                "SELECT 1 FROM paper_risk_state WHERE singleton=1 AND halted_ts_ms IS NOT NULL").fetchone():
            return  # New entries wait; timed-out orders still expire.
        for order in records(self.db, "SELECT * FROM pending_orders WHERE status='WORKING' ORDER BY created_ts_ms,id"):
            order = dict(order)
            quote, meta = self._resolve_quote(order["symbol"], order["market_type"], order["venue"], now, allow_mover=False)
            if not quote and order["market_type"] != "equity_sim":
                quote = persisted_crypto_quote(self.db, order["symbol"], order["market_type"], order["venue"], now,
                                               max_age=self.paper.config["max_quote_age_ms"])
                meta = quote and {"quote_source": "live_bbo", "quote_age_ms": now - quote.received_ts_ms,
                                  "source_age_ms": None if quote.source_ts_ms is None else now - quote.source_ts_ms}
            if not quote:
                continue
            sign = 1 if order["direction"] == "LONG" else -1
            touch = quote.ask if sign == 1 else quote.bid
            reached = (sign * (touch - order["trigger_price"]) <= 0 if order["order_type"] == "LIMIT"
                       else sign * (touch - order["trigger_price"]) >= 0)
            if reached:
                self.fill_order(order, quote, meta, now)

    def fill_order(self, order, quote, meta, now):
        ident = order["id"]
        row = dict(records(self.db, "SELECT * FROM trade_proposals WHERE id=?", (order["proposal_id"],))[0])
        regime = current_regime(self.db)
        position, reason = None, "NO_FRESH_EXECUTABLE_QUOTE"
        if self.db.execute("SELECT 1 FROM paper_positions WHERE symbol=? AND status='OPEN'", (order["symbol"],)).fetchone():
            reason = "SYMBOL_ALREADY_OPEN"
        elif not (row["regime_snapshot_id"] or regime):
            reason = "REGIME_UNAVAILABLE"
        else:
            source = quote.source_ts_ms or quote.received_ts_ms
            trigger = min(now, quote.received_ts_ms, source) - 1
            if not quote.is_delayed and self.db.execute("""
                    SELECT 1 FROM signals WHERE strategy_name=? AND symbol=? AND trigger_close_ts_ms>=?
                """, (RADAR_STRATEGY.name, order["symbol"], trigger)).fetchone():
                return  # Wait for a distinct quote after a previous trade on this symbol.
            idea = Idea(order["direction"], order["trigger_price"], order["stop_loss"], order["take_profit"],
                        row["composite_score"] / 100, row["rationale"])
            tp1 = None if order["tp1_price"] is None else {key: order[key] for key in
                                                             ("tp1_price", "tp1_close_pct", "auto_breakeven_on_tp1")}
            result = self.paper.submit(now, RADAR_STRATEGY,
                SimpleNamespace(quote=quote, regime=SimpleNamespace(id=row["regime_snapshot_id"] or regime["id"]),
                                trigger_close=trigger), idea,
                risk_pct=order["risk_pct"] if order["risk_pct"] is not None else row["suggested_risk_pct"], delayed=bool(quote.is_delayed), atomic=False, leverage=order["leverage"],
                margin_mode=order["margin_mode"], target_margin_usd=order["requested_margin_usd"],
                trailing_stop_pct=order["trailing_stop_pct"],
                fill_price=order["trigger_price"] if order["order_type"] == "LIMIT" else None,
                exclude_order=ident, tp1=tp1,
                telemetry={"proposal": row, "meta": meta, "reference": order["trigger_price"]})
            reason = result or "SIGNAL_ALREADY_PROCESSED"
            if result:
                signal = self.db.execute("""
                    SELECT id,rejection_reason FROM signals WHERE strategy_name=? AND symbol=?
                    AND trigger_close_ts_ms=? ORDER BY id DESC LIMIT 1
                """, (RADAR_STRATEGY.name, order["symbol"], trigger)).fetchone()
                reason = signal[1] or result
                if result == "EXECUTED":
                    filled, = records(self.db, "SELECT id,entry_price FROM paper_positions WHERE signal_id=?", (signal[0],))
                    position = filled["id"]
                    if has_journal(self.db):
                        # Fill speed is measured from the trigger, and drift from the trigger price.
                        record_fill_telemetry(self.db, position, fill_telemetry(
                            {**row, "ref_price": order["trigger_price"], "decided_ts_ms": now}, filled["entry_price"], meta, now))
        status = "FILLED" if position else "FAILED"
        self.db.execute("""
            UPDATE pending_orders SET status=?,resolved_ts_ms=MAX(?,created_ts_ms),position_id=?,result_note=? WHERE id=?
        """, (status, now, position, "Filled" if position else reason, ident))
        self.db.execute("""
            UPDATE trade_proposals SET status=?,decided_ts_ms=?,decision_note=?,position_id=? WHERE id=?
        """, ("EXECUTED" if position else "FAILED", now, f"{order['order_type']} order #{ident}: {reason}", position,
              row["id"]))
        audit(self.db, now, "SYSTEM", "ORDER_" + status, "order", ident, reason, proposal_id=row["id"],
              position_id=position, order_type=order["order_type"], trigger_price=order["trigger_price"],
              touch_price=quote.ask if order["direction"] == "LONG" else quote.bid,
              quote_source=meta["quote_source"] if meta else None)
        audit(self.db, now, "SYSTEM", "PROPOSAL_" + ("EXECUTED" if position else "FAILED"), "proposal", row["id"], reason,
              origin=row["execution_origin"], position_id=position, order_id=ident)
        self.offer_webhook("sentinel.execution", id=row["id"], status="EXECUTED" if position else "FAILED",
                           symbol=order["symbol"], direction=order["direction"], position_id=position, reason=reason,
                           order_id=ident)

    def monitor(self, now):
        for row in records(self.db, """
            SELECT p.id,p.symbol,p.market_type,p.venue,p.status,r.id AS request_id,r.requested_ts_ms,r.close_pct
            FROM paper_positions p LEFT JOIN position_close_requests r
                ON r.position_id=p.id AND r.status='CLOSE_REQUESTED'
            WHERE p.status='OPEN' OR r.id IS NOT NULL
        """):
            # Exits need a live book: the 24h mover last price is up to two minutes old and would be stamped as fresh.
            quote = (self._resolve_quote(row["symbol"], row["market_type"], row["venue"], now, allow_mover=False)[0]
                     if row["status"] == "OPEN" else None)
            if row["request_id"] is None:
                if quote and (row["market_type"] == "equity_sim"
                              or quote is not self.runtime.quotes.get((row["symbol"], row["market_type"]))):
                    self.paper.on_quote(quote, delayed=bool(quote.is_delayed), atomic=False)
                continue
            if quote and (row["market_type"] == "equity_sim" or quote.received_ts_ms >= row["requested_ts_ms"]):
                reason = self.paper.on_quote(quote, delayed=bool(quote.is_delayed), atomic=False, manual=True,
                                             close_pct=row["close_pct"],
                                             depth=self.fresh_depth(row["symbol"], row["market_type"], now))
                if reason:
                    self.close_result(row, now, "CLOSED", reason)
                    continue
            if row["status"] != "OPEN" or now - row["requested_ts_ms"] >= 900_000:
                self.close_result(row, now, "FAILED", "ALREADY_CLOSED" if row["status"] != "OPEN" else "NO_FRESH_EXECUTABLE_QUOTE")

    def close_result(self, row, now, status, reason):
        self.db.execute("UPDATE position_close_requests SET status=?,result=? WHERE id=?",
                        (status, reason, row["request_id"]))
        audit(self.db, now, "SYSTEM", "CLOSE_" + status, "position", row["id"], reason,
              request_id=row["request_id"], close_pct=row["close_pct"])

    async def outcome_loop(self):
        loop = asyncio.get_running_loop()
        while True:
            start = loop.time()
            now = utc_ms()
            sample_at, fallback = now, {}
            symbols = missing_perp_horizons(self.db, self.runtime.quotes, now)
            symbols |= missing_post_exit_perps(self.db, self.runtime.quotes, now)
            if symbols:
                try:
                    sample_at, fallback = await fetch_perp_prices(self.session, symbols)
                except (*FEED_ERRORS, TimeoutError) as error:
                    LOG.warning("shadow outcome price batch unavailable: %s", error)
            evaluate_outcomes(self.db, self.runtime.quotes, sample_at, fallback)
            evaluate_post_exit(self.db, self.runtime.quotes, sample_at, fallback)
            await asyncio.sleep(max(0, 60 - (loop.time() - start)))

    def check_price_alerts(self, now):
        """Trigger custom price alerts. With no active alerts this is a single indexed lookup."""
        active = records(self.db, "SELECT * FROM price_alerts WHERE status='ACTIVE'")
        if not active:
            return []
        prices = observed_prices(self.db, self.runtime.quotes, now)
        for row in records(self.db, """
            SELECT q.symbol,q.market_type,q.bid,q.ask,q.received_ts_ms FROM crypto_quotes q
            JOIN (SELECT DISTINCT symbol,market_type FROM price_alerts WHERE status='ACTIVE'
                  AND market_type IN ('spot','perp')) a ON a.symbol=q.symbol AND a.market_type=q.market_type
            WHERE q.is_delayed=0 AND q.received_ts_ms BETWEEN ? AND ?
              AND q.id=(SELECT id FROM crypto_quotes WHERE symbol=q.symbol AND market_type=q.market_type
                        ORDER BY received_ts_ms DESC,id DESC LIMIT 1)
        """, (now - 15_000, now)):
            prices.setdefault((row["symbol"], row["market_type"]),
                              ((row["bid"] + row["ask"]) / 2, row["received_ts_ms"]))
        fired = []
        for alert in active:
            sample = prices.get((alert["symbol"], alert["market_type"]))
            if sample is None:
                continue
            price = sample[0]
            if not (price >= alert["target_price"] if alert["condition"] == "ABOVE" else price <= alert["target_price"]):
                continue
            with transaction(self.db):
                changed = self.db.execute("""
                    UPDATE price_alerts SET status='TRIGGERED',triggered_ts_ms=?,triggered_price=?
                    WHERE id=? AND status='ACTIVE'
                """, (max(now, alert["created_ts_ms"]), price, alert["id"])).rowcount
                if not changed:
                    continue
                audit(self.db, now, "SYSTEM", "PRICE_ALERT_TRIGGERED", "price_alert", alert["id"],
                      f"{alert['symbol']} crossed {alert['condition'].lower()} {alert['target_price']:g}",
                      symbol=alert["symbol"], market_type=alert["market_type"], condition=alert["condition"],
                      target_price=alert["target_price"], price=price)
            fired.append(alert["id"])
            if self.sender is not None:
                note = f"\n{html.escape(alert['note'][:200], quote=False)}" if alert["note"] else ""
                self.sender.offer(f"<b>Price Alert Triggered</b>\n{html.escape(alert['symbol'], quote=False)} crossed "
                                  f"{alert['condition'].lower()} ${alert['target_price']:,.2f} (now ${price:,.2f}){note}")
        return fired

    def learning_tick(self, now):
        """At most hourly: a bounded learning cycle when self-improvement is on and enough trades have closed."""
        try:
            result = run_learning_cycle(self.db, now)
        except Exception:
            LOG.warning("learning cycle skipped after an internal error", exc_info=True)
            return None
        if result and result["status"] in ("PROPOSED", "ACTIVATED") and self.sender is not None:
            verb = "activated" if result["status"] == "ACTIVATED" else "proposed for your review"
            self.sender.offer(f"<b>Sentinel learning</b>\nNew policy {verb}.\n{html.escape(result['summary'][:600], quote=False)}")
        return result

    async def run(self):
        next_scan = 0
        next_alerts = 0
        next_learning = 0
        next_reconcile = 0
        next_spot_filters = 0
        while True:
            now = utc_ms()
            if now >= next_learning:
                self.learning_tick(now)
                next_learning = now + 3_600_000
            if now >= next_spot_filters and self.db.execute(
                    "SELECT 1 FROM sqlite_schema WHERE name='exchange_filters'").fetchone():
                next_spot_filters = now + 6 * 3_600_000
                try:
                    await refresh_spot_filters(self.session, self.db, set(self.config.get("crypto", {}).get("symbols", ())), now)
                except FEED_ERRORS + (asyncio.TimeoutError,):
                    next_spot_filters = now + 600_000
            if now >= next_scan:
                self.scans(now)
                next_scan = now + 30_000
            if now >= next_alerts:
                self.check_price_alerts(now)
                next_alerts = now + 10_000
            failures = await self.prepare_entry_quotes(now)
            try:
                await self.prepare_execution_checks(now)
            except Exception:  # Depth and cross-checks are best effort; execution falls back to modeled fills.
                LOG.warning("execution realism checks skipped", exc_info=True)
            self.execution_tick(utc_ms(), failed_entry_quotes=failures)
            next_reconcile = await self.venue_tick(utc_ms(), next_reconcile)
            await asyncio.sleep(1)
