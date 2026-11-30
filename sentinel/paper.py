import logging
import math
import sqlite3
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass

from .models import MAX_FUTURE_SKEW_MS

LOG = logging.getLogger(__name__)
FUNDING_HOUR = 3_600_000
FUNDING_INTERVAL = 8 * FUNDING_HOUR
MAINTENANCE_MARGIN_RATE = 0.005
MARGIN_MODES = {"CROSS", "ISOLATED"}
STOP_LIQUIDATION_ERROR = "Stop Loss must sit safely before the Estimated Liquidation Price — lower leverage or tighten Stop Loss"
PAPER_LIMIT_DEFAULTS = {
    "max_risk_pct": 1.0, "max_position_notional_x": 1.0, "max_portfolio_notional_x": 1.0,
    "max_open_positions": 3, "slippage_bps": 2, "max_quote_age_ms": 3000,
    "taker_fee_bps": {"spot": 10, "perp": 5},
}


def estimate_liquidation(direction, entry_price, qty, leverage, margin_mode, margin_used_usd,
                         available_cross_equity, *, market_type="perp"):
    if market_type != "perp" or leverage <= 1:
        return None
    sign = 1 if direction == "LONG" else -1
    collateral = (margin_used_usd if margin_mode == "ISOLATED"
                  else max(margin_used_usd, available_cross_equity))
    return max(1e-9, entry_price - sign * (collateral / qty - entry_price * MAINTENANCE_MARGIN_RATE))


@contextmanager
def transaction(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise


def records(db, sql, params=()):
    cursor = db.execute(sql, params)
    cursor.row_factory = sqlite3.Row
    return cursor.fetchall()


@dataclass(frozen=True)
class Account:
    balance: float
    equity: float
    count: int


def has_active_desk(db):
    return bool(db.execute("SELECT 1 FROM sqlite_schema WHERE name='position_partials'").fetchone())


def has_seasons(db):
    return bool(db.execute("SELECT 1 FROM sqlite_schema WHERE name='paper_seasons'").fetchone())


def active_season(db):
    """The active season as a dict, or None on databases from before seasons existed."""
    if not has_seasons(db):
        return None
    cursor = db.execute("SELECT * FROM paper_seasons WHERE ended_ts_ms IS NULL")
    row = cursor.fetchone()
    return dict(zip([column[0] for column in cursor.description], row)) if row else None


def opening(db):
    """(starting balance, season id) for the account the desk is trading now, or (None, None)."""
    season = active_season(db)
    if season is not None:
        return season["starting_balance_usd"], season["id"]
    row = db.execute("SELECT balance_usd FROM paper_equity_ledger WHERE event_type='INIT'").fetchone()
    return (row[0], None) if row else (None, None)


def desk_account(db):
    starting, season = opening(db)
    return account_state(db, starting, season_id=season) if starting is not None else None


def account_state(db, starting, *, partials=None, season_id=None):
    if partials is None:
        partials = has_active_desk(db)
    open_realized = "COALESCE(SUM(realized_partial_pnl_usd) FILTER (WHERE status='OPEN'), 0.0)" if partials else "0.0"
    scope = "" if season_id is None else " WHERE season_id=?"
    realized, partial_net, unrealized, opened = db.execute(f"""
        SELECT COALESCE(SUM(net_pnl_usd) FILTER (WHERE status='CLOSED'), 0.0), {open_realized},
               COALESCE(SUM(unrealized_pnl_usd) FILTER (WHERE status='OPEN'), 0.0),
               COUNT(*) FILTER (WHERE status='OPEN') FROM paper_positions{scope}
    """, () if season_id is None else (season_id,)).fetchone()
    balance = math.fsum((starting, realized, partial_net))
    return Account(balance, math.fsum((balance, unrealized)), opened)


def execution_paused(db):
    # Replay databases have no desk settings; only an explicit PAUSED blocks entries.
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='runtime_settings'").fetchone():
        return False
    row = db.execute("SELECT json_extract(value_json,'$') FROM runtime_settings WHERE key='execution_mode'").fetchone()
    return bool(row) and row[0] == "PAUSED"


DAY_MS = 86_400_000
SOFT_LIMITS = (("DAILY_LOSS_LIMIT", "daily_loss_limit_pct", "daily_loss_pct", "day_start_ms"),
               ("WEEKLY_LOSS_LIMIT", "weekly_loss_limit_pct", "weekly_loss_pct", "week_start_ms"))


def desk_setting(db, key):
    # Replay databases have no desk settings, so desk-only guards stay off there.
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='runtime_settings'").fetchone():
        return None
    row = db.execute("SELECT json_extract(value_json,'$') FROM runtime_settings WHERE key=?", (key,)).fetchone()
    return row[0] if row else None


def period_starts(now):
    day = now - now % DAY_MS
    # 1970-01-01 was a Thursday; shift so weeks start Monday 00:00 UTC.
    return day, day - ((day // DAY_MS + 3) % 7) * DAY_MS


def baseline_equity(db, boundary):
    # A new season's loss limits measure from its own ledger, never the previous account.
    season = opening(db)[1]
    scope = "" if season is None else " AND season_id=?"
    params = () if season is None else (season,)
    row = db.execute(f"""
        SELECT equity_usd FROM paper_equity_ledger WHERE ts_ms<=?{scope} ORDER BY ts_ms DESC,id DESC LIMIT 1
    """, (boundary, *params)).fetchone() or db.execute(f"""
        SELECT equity_usd FROM paper_equity_ledger WHERE ts_ms>?{scope} ORDER BY ts_ms,id LIMIT 1
    """, (boundary, *params)).fetchone()
    return row[0] if row and row[0] > 0 else None


def period_loss_pct(db, now, current_equity):
    day, week = period_starts(now)
    out = {"day_start_ms": day, "week_start_ms": week}
    for key, boundary in (("daily", day), ("weekly", week)):
        base = baseline_equity(db, boundary)
        out[f"{key}_base_equity_usd"] = base
        out[f"{key}_loss_pct"] = None if base is None else max(0.0, (base - current_equity) / base * 100)
    return out


def same_direction_crypto(db, direction):
    return db.execute("""
        SELECT count(*) FROM paper_positions WHERE status='OPEN' AND market_type IN ('spot','perp') AND direction=?
    """, (direction,)).fetchone()[0]


def direction_cap_message(count, direction, limit):
    noun = "trade" if count == 1 else "trades"
    return (f"You already have {count} open {direction} crypto {noun} (limit: {limit}). "
            "Close one or raise the limit in Settings.")


def reserved_margin(db, excluding=None):
    return db.execute("""
        SELECT COALESCE(SUM(margin_used_usd + fees_usd),0)
        FROM paper_positions WHERE status='OPEN' AND id IS NOT ?
    """, (excluding,)).fetchone()[0]


def has_orders(db):
    return bool(db.execute("SELECT 1 FROM sqlite_schema WHERE name='pending_orders'").fetchone())


def order_reserved(db, excluding_order=None):
    """Margin held back for working Limit / Stop-Entry orders so they cannot over-commit the account."""
    if not has_orders(db):
        return 0.0
    return db.execute("""
        SELECT TOTAL(reserved_margin_usd) FROM pending_orders WHERE status='WORKING' AND id IS NOT ?
    """, (excluding_order,)).fetchone()[0]


def has_tp1(db):
    return any(row[1] == "tp1_price" for row in db.execute("PRAGMA table_info(paper_positions)"))


def position_liquidation(db, position, equity):
    liq = position["liquidation_price"]
    if liq is not None and position["margin_mode"] == "CROSS":
        collateral = equity - position["unrealized_pnl_usd"] + position["funding_usd"]
        collateral -= reserved_margin(db, excluding=position["id"])
        liq = estimate_liquidation(position["direction"], position["entry_price"], position["qty"],
                                   position["leverage"], "CROSS", position["margin_used_usd"], collateral)
    return liq


def quote_is_fresh(quote, now, max_age):
    return (0 <= now - quote.received_ts_ms <= max_age and
            (quote.source_ts_ms is None or -MAX_FUTURE_SKEW_MS <= now - quote.source_ts_ms <= max_age))


def margin_metrics(positions, prices, equity):
    leveraged = [position for position in positions if position.get("market_type") == "perp"
                 and position.get("leverage", 1) > 1]
    maintenance = math.fsum(position["qty"] * prices.get((position["symbol"], position["venue"]), position["entry_price"])
                            * MAINTENANCE_MARGIN_RATE for position in leveraged)
    ratio = min(100, max(0, 100 * maintenance / equity)) if equity and equity > 0 else (100.0 if maintenance else 0.0)
    return {"maintenance_margin_usd": maintenance, "margin_ratio_pct": ratio}


def size_trade(quote, idea, equity, config, reserved, *, risk_pct=None, leverage=1,
               margin_mode="CROSS", target_margin_usd=None, fill_price=None, depth=None, filters=None,
               max_depth_bps=None, fill_info=None):
    """Size an entry. With a live order book the fill is the book's VWAP for the final quantity; with exchange
    filters the quantity is floored to the step and checked against the minimums. `fill_info`, when given, is
    filled with how the price was modeled."""
    if depth is not None and fill_price is None:
        from dataclasses import replace

        from .exchange_rules import book_side, walk_orderbook

        side = "BUY" if idea.direction == "LONG" else "SELL"
        # The walked 20-level book decides fillability, not the top level's size: a risk-sized order larger than
        # the whole book is refused rather than silently shrunk.
        quote = replace(quote, **({"ask_size": math.inf} if side == "BUY" else {"bid_size": math.inf}))
        modeled, reason = size_trade(quote, idea, equity, config, reserved, risk_pct=risk_pct, leverage=leverage,
                                     margin_mode=margin_mode, target_margin_usd=target_margin_usd, filters=filters)
        if reason:
            return None, reason
        first = walk_orderbook(book_side(depth, side), modeled[0], side)
        if not first.fillable:
            return None, "INSUFFICIENT_BOOK_DEPTH"
        if max_depth_bps is not None and first.slippage_bps > max_depth_bps:
            return None, "EXCESSIVE_BOOK_SLIPPAGE"
        # Size again at the walked price (never better than the final fill), then fill at the final quantity's VWAP.
        sized, reason = size_trade(quote, idea, equity, config, reserved, risk_pct=risk_pct, leverage=leverage,
                                   margin_mode=margin_mode, target_margin_usd=target_margin_usd,
                                   fill_price=first.vwap_price, filters=filters)
        if reason:
            return None, reason
        final = walk_orderbook(book_side(depth, side), sized[0], side)
        if fill_info is not None:
            fill_info.update(fill_model="orderbook_walk", simulated_depth_slippage_bps=final.slippage_bps,
                             top_price=final.top_price, levels_consumed=final.levels_consumed)
        return finish_trade(quote, idea, sized[0], final.vwap_price, equity, config, reserved, leverage, margin_mode)
    if fill_info is not None:
        fill_info.update(fill_model="modeled_bps", simulated_depth_slippage_bps=None)
    return _size_modeled(quote, idea, equity, config, reserved, risk_pct=risk_pct, leverage=leverage,
                         margin_mode=margin_mode, target_margin_usd=target_margin_usd, fill_price=fill_price,
                         filters=filters)


def _size_modeled(quote, idea, equity, config, reserved, *, risk_pct=None, leverage=1,
                  margin_mode="CROSS", target_margin_usd=None, fill_price=None, filters=None):
    if equity <= 0:
        return None, "NONPOSITIVE_EQUITY"
    slip = config["slippage_bps"] / 10_000
    fee = 0.0 if quote.market_type == "equity_sim" else config["taker_fee_bps"][quote.market_type] / 10_000
    sign = 1 if idea.direction == "LONG" else -1
    if sign < 0 and quote.market_type == "spot":
        return None, "SPOT_SHORT_DISABLED"
    touch = quote.ask if sign == 1 else quote.bid
    opposite = quote.bid if sign == 1 else quote.ask
    # A resting limit order fills at its own price; everything else pays the spread and slippage.
    entry = touch * (1 + sign * slip) if fill_price is None else fill_price
    stop_fill = idea.stop * (1 - sign * slip)
    if sign * (opposite - idea.stop) <= 0 or sign * (idea.target - entry) <= 0:
        return None, "BRACKET_NOT_EXECUTABLE"
    risk_unit = sign * (entry - stop_fill) + fee * (entry + stop_fill)
    limit = config["max_risk_pct"]
    risk_budget = equity * (limit if risk_pct is None else min(limit, risk_pct)) / 100
    headroom = equity * config["max_portfolio_notional_x"] - reserved
    if headroom <= 0:
        return None, "PORTFOLIO_MARGIN_CAP"
    max_position = equity * config["max_position_notional_x"] * leverage
    # Include the immediate spread and fees in post-fill equity headroom.
    liquidate = opposite * (1 - sign * slip)
    entry_loss = sign * (entry - liquidate) + fee * (entry + liquidate)
    unit_reserve = entry / leverage + fee * entry + config["max_portfolio_notional_x"] * entry_loss
    # The risk limit always binds; a requested margin can only make the order smaller.
    desired = risk_budget / risk_unit
    if target_margin_usd is not None:
        desired = min(desired, target_margin_usd * leverage / entry)
    qty = min(desired, max_position / entry, headroom / unit_reserve,
              quote.ask_size if sign == 1 else quote.bid_size)
    if not math.isfinite(qty) or qty <= 0:
        return None, "NO_EXECUTABLE_QUANTITY"
    if filters is not None:
        from .exchange_rules import validate_order_filters

        qty, reason = validate_order_filters(qty, entry, filters)
        if reason:
            return None, reason
    return finish_trade(quote, idea, qty, entry, equity, config, reserved, leverage, margin_mode)


def finish_trade(quote, idea, qty, entry, equity, config, reserved, leverage, margin_mode):
    """Fees, opening mark-to-market, margin and liquidation for a sized order at a known fill price."""
    slip = config["slippage_bps"] / 10_000
    fee = 0.0 if quote.market_type == "equity_sim" else config["taker_fee_bps"][quote.market_type] / 10_000
    sign = 1 if idea.direction == "LONG" else -1
    opposite = quote.bid if sign == 1 else quote.ask
    liquidate = opposite * (1 - sign * slip)
    entry_loss = sign * (entry - liquidate) + fee * (entry + liquidate)
    unrealized = -entry_loss * qty
    margin = qty * entry / leverage
    liq = estimate_liquidation(idea.direction, entry, qty, leverage, margin_mode, margin,
                               equity - reserved, market_type=quote.market_type)
    if liq is not None:
        mark = quote.mark_price if quote.mark_price is not None else opposite
        if sign * (mark - liq) <= 0:
            return None, "LIQUIDATION_BEFORE_ENTRY"
        if sign * (idea.stop - liq) <= 0:
            return None, STOP_LIQUIDATION_ERROR
    return (qty, entry, fee * entry * qty, unrealized, margin, liq), None


class Paper:
    # Desk-only guards (the same-direction crypto cap) stay out of historical replays, whose
    # databases carry the same migrated runtime_settings table but must reproduce frozen results.
    DESK_GUARDS = True

    def __init__(self, store, config, now):
        self.store = store
        self.db = store.db
        self.config = config
        self.configured_starting = float(config["starting_balance_usd"])
        self.has_seasons = has_seasons(self.db)
        from .telemetry import has_telemetry

        # Replays keep their frozen schema of results; telemetry belongs to the live desk.
        self.has_telemetry = self.DESK_GUARDS and has_telemetry(self.db)
        self.notify = None  # Set by the radar to its Telegram sender for policy rollback alerts.
        self.has_partials = has_active_desk(self.db)
        self.marks = {}
        self.live_perp_quotes = {}
        self.pending_liquidations = {ident for ident, in self.db.execute("""
            SELECT a.entity_id FROM audit_log a JOIN paper_positions p ON p.id=a.entity_id
            WHERE a.event_type='LIQUIDATION_TRIGGERED' AND a.entity_type='position' AND p.status='OPEN'
        """)}
        self.settled_boundary = None
        self.schedules = dict(self.db.execute("SELECT symbol,next_funding_ts_ms FROM funding_schedule")) if self.db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='funding_schedule'").fetchone() else {}
        store.check_disk(now)
        with transaction(self.db):
            season = active_season(self.db)
            if season is None and self.has_seasons:
                raise ValueError("no active paper season")
            init = self.db.execute(f"""
                SELECT balance_usd FROM paper_equity_ledger WHERE event_type='INIT'
                {"AND season_id=?" if season else ""}
            """, (season["id"],) if season else ()).fetchone()
            if init is None:
                if season is not None and season["season_number"] == 1:
                    # A brand-new account: Season 1 takes the configured balance and start time.
                    self.db.execute("UPDATE paper_seasons SET starting_balance_usd=?,started_ts_ms=? WHERE id=?",
                                    (self.configured_starting, now, season["id"]))
                self.db.execute("""
                    INSERT OR IGNORE INTO paper_risk_state (singleton,peak_equity_usd) VALUES (1,?)
                """, (self.starting,))
                self.ledger(now, "INIT")
            elif init[0] != self.configured_starting and (season is None or season["season_number"] == 1):
                # Later seasons set their own balance from the desk; Season 1 still matches the config.
                raise ValueError("configured starting balance differs from the existing paper account")

    @property
    def season_id(self):
        return opening(self.db)[1] if self.has_seasons else None

    @property
    def starting(self):
        if self.has_seasons:
            return opening(self.db)[0]
        return self.configured_starting

    def account(self):
        if self.has_seasons:
            starting, season = opening(self.db)
            return account_state(self.db, starting, partials=self.has_partials, season_id=season)
        return account_state(self.db, self.configured_starting, partials=self.has_partials)

    def risk_state(self, now, equity):
        previous, halted, max_drawdown = self.db.execute("""
            SELECT peak_equity_usd, halted_ts_ms, max_drawdown_pct
            FROM paper_risk_state WHERE singleton=1
        """).fetchone()
        peak = max(previous, equity)
        drawdown = 100 * (peak - equity) / peak
        previously_halted = halted
        if halted is None and drawdown >= self.config["max_drawdown_pct"]:
            halted = now
            LOG.warning("paper drawdown circuit latched: %.6f%%", drawdown)
        if peak != previous or halted != previously_halted or drawdown > max_drawdown:
            self.db.execute("""
                UPDATE paper_risk_state SET peak_equity_usd=?, halted_ts_ms=?, max_drawdown_pct=?
                WHERE singleton=1
            """, (peak, halted, max(drawdown, max_drawdown)))
        return drawdown, halted is not None

    def ledger(self, now, event, position=None, note=None, boundary=None):
        account = self.account()
        drawdown, _ = self.risk_state(now, account.equity)
        values = (now, event, account.balance, account.equity, account.count, drawdown, position, note, boundary)
        if self.has_seasons:
            self.db.execute("""
                INSERT INTO paper_equity_ledger (
                    ts_ms, event_type, balance_usd, equity_usd, open_positions_count,
                    drawdown_pct, position_id, note, funding_boundary_ms, season_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (*values, self.season_id))
        else:
            self.db.execute("""
                INSERT INTO paper_equity_ledger (
                    ts_ms, event_type, balance_usd, equity_usd, open_positions_count,
                    drawdown_pct, position_id, note, funding_boundary_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, values)
        return account

    def mark_account(self, now):
        self.store.check_disk(now)
        with transaction(self.db):
            return self.ledger(now, "MARK")

    @property
    def slip(self):
        return self.config["slippage_bps"] / 10_000

    def fee(self, market):
        return 0.0 if market == "equity_sim" else self.config["taker_fee_bps"][market] / 10_000

    def reserved_margin(self, excluding=None):
        return reserved_margin(self.db, excluding)

    def allocation(self, quote, idea, now, risk_pct=None, *, leverage=1, margin_mode="CROSS",
                   target_margin_usd=None, fill_price=None, exclude_order=None, depth=None, fill_info=None):
        if quote.market_type != "perp":
            leverage, margin_mode = 1, "CROSS"
        elif type(leverage) is not int or not 1 <= leverage <= 100 or margin_mode not in MARGIN_MODES:
            raise ValueError("invalid paper leverage or margin mode")
        if execution_paused(self.db):
            return None, "EXECUTION_PAUSED"
        account = self.account()
        _, halted = self.risk_state(now, account.equity)
        if halted:
            return None, "DRAWDOWN_CIRCUIT_BREAKER"
        if account.equity <= 0:
            return None, "NONPOSITIVE_EQUITY"
        if account.count >= self.config["max_open_positions"]:
            return None, "MAX_OPEN_POSITIONS"
        existing = self.db.execute("""
            SELECT 1 FROM paper_positions WHERE status='OPEN' AND symbol=?
        """, (quote.symbol,)).fetchone()
        if existing:
            return None, "SYMBOL_ALREADY_OPEN"
        cap = (desk_setting(self.db, "max_same_direction_crypto")
               if self.DESK_GUARDS and quote.market_type in {"spot", "perp"} else None)
        if cap is not None and same_direction_crypto(self.db, idea.direction) >= cap:
            return None, "MAX_SAME_DIRECTION_CRYPTO"
        reserved = self.reserved_margin() + order_reserved(self.db, exclude_order)
        filters = max_depth = None
        if self.DESK_GUARDS:
            from .exchange_rules import exchange_filter

            # Synthetic symbols without a cached rule pass through unchanged.
            filters = exchange_filter(self.db, quote.symbol, quote.venue, quote.market_type)
            max_depth = desk_setting(self.db, "max_depth_slippage_bps")
        return size_trade(quote, idea, account.equity, self.config, reserved,
                          risk_pct=risk_pct, leverage=leverage, margin_mode=margin_mode,
                          target_margin_usd=target_margin_usd, fill_price=fill_price, filters=filters,
                          depth=depth if self.DESK_GUARDS else None,
                          max_depth_bps=max_depth if max_depth is not None else 35.0, fill_info=fill_info)

    def submit(self, now, strategy, context, idea, *, risk_pct=None, delayed=False, atomic=True,
               leverage=1, margin_mode="CROSS", target_margin_usd=None, trailing_stop_pct=None,
               fill_price=None, exclude_order=None, tp1=None, telemetry=None, depth=None):
        quote = context.quote
        if idea.direction not in {"LONG", "SHORT"} or (idea.direction == "SHORT" and quote.market_type == "spot"):
            raise ValueError("invalid strategy direction for market")
        if quote.market_type != "perp":
            leverage, margin_mode = 1, "CROSS"
        if atomic:
            self.store.check_disk(now)
        db = self.db
        with (transaction(db) if atomic else nullcontext()):
            prior = db.execute("""
                SELECT 1 FROM signals WHERE strategy_name=? AND symbol=? AND
                (ts_ms>? OR trigger_close_ts_ms>=?) LIMIT 1
            """, (strategy.name, quote.symbol, now - strategy.config["cooldown_sec"] * 1000,
                  context.trigger_close)).fetchone()
            if prior:
                return None
            cursor = db.execute("""
                INSERT INTO signals (ts_ms,strategy_name,strategy_version,symbol,venue,market_type,
                    direction,status,entry_ref_price,stop_loss,take_profit,confidence,rationale,
                    regime_snapshot_id,trigger_close_ts_ms)
                VALUES (?,?,?,?,?,?,?,'EMITTED',?,?,?,?,?,?,?)
            """, (now, strategy.name, strategy.version, quote.symbol, quote.venue, quote.market_type,
                  idea.direction, idea.entry, idea.stop, idea.target, idea.confidence, idea.rationale,
                  context.regime.id, context.trigger_close))
            signal_id = cursor.lastrowid
            if ((quote.is_delayed and not delayed) or not 0 <= now - quote.received_ts_ms <= self.config["max_quote_age_ms"]
                    or (quote.source_ts_ms is not None and
                        (quote.source_ts_ms <= context.trigger_close or
                         not -MAX_FUTURE_SKEW_MS <= now - quote.source_ts_ms <= self.config["max_quote_age_ms"]))
                    or quote.received_ts_ms <= context.trigger_close):
                db.execute("UPDATE signals SET status='EXPIRED',rejection_reason=? WHERE id=?",
                           ("STALE_OR_PRE_CLOSE_QUOTE", signal_id))
                return "EXPIRED"
            fill_info = {}
            if (leverage == 1 and margin_mode == "CROSS" and risk_pct is None and target_margin_usd is None
                    and fill_price is None and exclude_order is None and depth is None):
                # The frozen replay overrides allocation with the original three-argument signature.
                order, reason = self.allocation(quote, idea, now)
            else:
                order, reason = self.allocation(quote, idea, now, risk_pct, leverage=leverage,
                                                margin_mode=margin_mode, target_margin_usd=target_margin_usd,
                                                fill_price=fill_price, exclude_order=exclude_order, depth=depth,
                                                fill_info=fill_info)
            if reason:
                db.execute("UPDATE signals SET status='REJECTED_RISK',rejection_reason=? WHERE id=?",
                           (reason, signal_id))
                LOG.info("paper signal %s REJECTED_RISK %s", signal_id, reason)
                return "REJECTED_RISK"
            qty, price, fee, unrealized, margin, liq = order
            self.remember_quote(quote, now)
            position = db.execute("""
                INSERT INTO paper_positions (signal_id,strategy_name,strategy_version,symbol,venue,market_type,
                    direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd,
                    margin_mode,leverage,margin_used_usd,liquidation_price)
                VALUES (?,?,?,?,?,?,?,'OPEN',?,?,?,?,?,?,?,?,?,?,?)
            """, (signal_id, strategy.name, strategy.version, quote.symbol, quote.venue,
                  quote.market_type, idea.direction, qty, price, idea.stop, idea.target, now, fee, unrealized,
                  margin_mode, leverage, margin, liq))
            if self.has_seasons:
                db.execute("UPDATE paper_positions SET season_id=? WHERE id=?", (self.season_id, position.lastrowid))
            if trailing_stop_pct is not None:
                touch = quote.bid if idea.direction == "LONG" else quote.ask
                db.execute("UPDATE paper_positions SET trailing_stop_pct=?,peak_favorable_price=? WHERE id=?",
                           (trailing_stop_pct, touch, position.lastrowid))
            if self.has_telemetry:
                from .telemetry import capture_entry_telemetry

                sign = 1 if idea.direction == "LONG" else -1
                stop_fill = idea.stop * (1 - sign * self.slip)
                fee_rate = self.fee(quote.market_type)
                info = telemetry or {}
                capture_entry_telemetry(
                    db, position.lastrowid, info.get("proposal"), quote, info.get("meta"), now,
                    risk_unit=sign * (price - stop_fill) + fee_rate * (price + stop_fill),
                    sizing_mode="MARGIN_USD" if target_margin_usd is not None else "RISK_PCT",
                    reference=info.get("reference", idea.entry), season_id=self.season_id,
                    realism={**fill_info, "venue_divergence_pct_entry": info.get("divergence_pct")}
                    if quote.market_type in ("spot", "perp") else None)
            if tp1 is not None:
                db.execute("UPDATE paper_positions SET tp1_price=?,tp1_close_pct=?,auto_breakeven_on_tp1=? WHERE id=?",
                           (tp1["tp1_price"], tp1["tp1_close_pct"], int(tp1["auto_breakeven_on_tp1"]), position.lastrowid))
            db.execute("UPDATE signals SET status='EXECUTED' WHERE id=?", (signal_id,))
            note = repr(fee)
            if fill_info.get("fill_model") == "orderbook_walk":
                note += f" fill_model=orderbook_walk depth_slippage_bps={fill_info['simulated_depth_slippage_bps']!r}"
            if leverage != 1 or margin_mode != "CROSS":
                note += (f" margin_mode={margin_mode} leverage={leverage} margin_usd={margin!r}"
                         f" liquidation_price={liq!r}")
            self.ledger(now, "OPEN", position.lastrowid, note)
            LOG.info("paper signal %s EXECUTED position %s", signal_id, position.lastrowid)
            return "EXECUTED"

    def remember_quote(self, quote, now):
        if (quote.market_type == "perp" and not quote.is_delayed
                and quote_is_fresh(quote, now, self.config["max_quote_age_ms"])):
            previous = self.live_perp_quotes.get(quote.symbol)
            if previous is None or quote.received_ts_ms >= previous.received_ts_ms:
                self.live_perp_quotes[quote.symbol] = quote

    def current_liquidation(self, position):
        if position["liquidation_price"] is None or position["margin_mode"] != "CROSS":
            return position["liquidation_price"]
        return position_liquidation(self.db, position, self.account().equity)

    def ratchet_stop(self, position, touch, sign):
        stop = position["stop_loss"]
        pct = position["trailing_stop_pct"]
        if pct is None:
            return stop, False
        old_peak = position["peak_favorable_price"]
        peak = touch if old_peak is None or sign * (touch - old_peak) > 0 else old_peak
        candidate = peak * (1 - sign * pct / 100)
        tightened = sign * (candidate - stop) > 0
        active = tightened or bool(position["trailing_stop_active"])
        if tightened or peak != old_peak:
            stop = candidate if tightened else stop
            self.db.execute("""
                UPDATE paper_positions SET stop_loss=?,peak_favorable_price=?,trailing_stop_active=? WHERE id=?
            """, (stop, peak, int(active), position["id"]))
        return stop, active

    def partial_close(self, position, now, pct, exit_price, sign):
        p = position
        fraction = pct / 100
        qty_closed = p["qty"] * fraction
        remaining = p["qty"] - qty_closed
        entry_fee = p["fees_usd"] * fraction
        funding = p["funding_usd"] * fraction
        fee_per_qty = exit_price * self.fee(p["market_type"])
        gross_per_qty = sign * (exit_price - p["entry_price"])
        fees = entry_fee + fee_per_qty * qty_closed
        gross = gross_per_qty * qty_closed
        net = math.fsum((gross, funding, -fees))
        partial = self.db.execute("""
            INSERT INTO position_partials(position_id,ts_ms,close_pct,qty_closed,exit_price,gross_pnl_usd,fees_usd,
                funding_realized_usd,net_pnl_usd) VALUES (?,?,?,?,?,?,?,?,?)
        """, (p["id"], now, pct, qty_closed, exit_price, gross, fees, funding, net)).lastrowid
        remaining_fees = p["fees_usd"] - entry_fee
        remaining_funding = p["funding_usd"] - funding
        unrealized = math.fsum((gross_per_qty * remaining, remaining_funding, -remaining_fees, -fee_per_qty * remaining))
        self.db.execute("""
            UPDATE paper_positions SET qty=?,margin_used_usd=?,fees_usd=?,funding_usd=?,unrealized_pnl_usd=?,
                realized_partial_pnl_usd=realized_partial_pnl_usd+? WHERE id=?
        """, (remaining, p["margin_used_usd"] * (1 - fraction), remaining_fees,
              remaining_funding, unrealized, net, p["id"]))
        if p["margin_mode"] == "CROSS" and p["liquidation_price"] is not None:
            updated, = records(self.db, "SELECT * FROM paper_positions WHERE id=?", (p["id"],))
            self.db.execute("UPDATE paper_positions SET liquidation_price=? WHERE id=?",
                            (self.current_liquidation(updated), p["id"]))
        self.ledger(now, "PARTIAL_CLOSE", p["id"], f"{pct:g}% of remaining position")
        # Import locally because the desk also uses the shared accounting helpers in this module.
        from .desk import audit

        audit(self.db, now, "SYSTEM", "POSITION_PARTIAL_CLOSED", "position", p["id"],
              "Paper position reduced", partial_id=partial, close_pct=pct, qty_closed=qty_closed,
              exit_price=exit_price, net_pnl_usd=net, remaining_qty=remaining)
        return "PARTIAL_CLOSE"

    def take_first_profit(self, position, now, exit_price, sign, stop):
        """Close the TP1 slice once, then optionally lift the stop to a fee-adjusted breakeven."""
        p = position
        self.partial_close(p, now, p["tp1_close_pct"], exit_price, sign)
        self.db.execute("UPDATE paper_positions SET tp1_hit=1 WHERE id=?", (p["id"],))
        breakeven = moved = None
        if p["auto_breakeven_on_tp1"]:
            breakeven = p["entry_price"] * (1 + sign * (2 * self.fee(p["market_type"]) + self.slip))
            if sign * (breakeven - stop) > 0:
                self.db.execute("UPDATE paper_positions SET stop_loss=? WHERE id=?", (breakeven, p["id"]))
                moved = breakeven
        from .desk import audit

        audit(self.db, now, "SYSTEM", "TP1_HIT_AUTO_BREAKEVEN" if p["auto_breakeven_on_tp1"] else "TP1_HIT",
              "position", p["id"], "First take-profit filled" + (", stop moved to breakeven" if moved else ""),
              tp1_price=p["tp1_price"], close_pct=p["tp1_close_pct"], exit_price=exit_price,
              breakeven_price=breakeven, previous_stop=stop, new_stop=moved if moved is not None else stop)
        return "PARTIAL_CLOSE"

    def on_quote(self, quote, *, delayed=False, manual=False, close_pct=100.0, atomic=True, liquidation_at=None,
                 depth=None):
        if manual and (type(close_pct) not in (int, float) or not 10 <= close_pct <= 100):
            raise ValueError("close_pct must be from 10 to 100")
        now = quote.received_ts_ms if liquidation_at is None else liquidation_at
        self.remember_quote(quote, now)
        if atomic:
            self.fund(now)
        row = self.db.execute("""
            SELECT id FROM paper_positions WHERE status='OPEN' AND symbol=? AND venue=? AND market_type=?
        """, (quote.symbol, quote.venue, quote.market_type)).fetchone()
        if row is None:
            return
        if atomic:
            self.store.check_disk(now)
        with (transaction(self.db) if atomic else nullcontext()):
            result = records(self.db, "SELECT * FROM paper_positions WHERE id=? AND status='OPEN'", row)
            if not result:
                return
            p = result[0]
            if (now < p["opened_ts_ms"] or (quote.is_delayed and not delayed)
                    or not quote_is_fresh(quote, now, self.config["max_quote_age_ms"])):
                return
            sign = 1 if p["direction"] == "LONG" else -1
            touch = quote.bid if sign == 1 else quote.ask
            liq = self.current_liquidation(p)
            if liq is not None and quote.is_delayed:
                # A delayed mover snapshot cannot establish an executable liquidation or stop.
                return
            if liq != p["liquidation_price"]:
                self.db.execute("UPDATE paper_positions SET liquidation_price=? WHERE id=?", (liq, p["id"]))
            stop, trailed = (self.ratchet_stop(p, touch, sign) if self.has_partials else (p["stop_loss"], False))
            exit_price = touch * (1 - sign * self.slip)
            if depth is not None and manual and self.DESK_GUARDS:
                from .exchange_rules import book_side, walk_orderbook

                # A requested close walks the live book; automatic stops keep the modeled fill.
                side = "SELL" if sign == 1 else "BUY"
                walked = walk_orderbook(book_side(depth, side), p["qty"] * close_pct / 100, side)
                if walked.fillable:
                    exit_price = walked.vwap_price
            gross = sign * (exit_price - p["entry_price"]) * p["qty"]
            fees = p["fees_usd"] + exit_price * p["qty"] * self.fee(p["market_type"])
            net = math.fsum((gross, p["funding_usd"], -fees))
            capped = liq is not None and p["margin_mode"] == "ISOLATED" and net < -p["margin_used_usd"]
            if capped:
                # The simplified simulator absorbs gap losses beyond isolated collateral.
                net = -p["margin_used_usd"]
                gross = net - p["funding_usd"] + fees
            if self.has_telemetry:
                from .telemetry import update_path_telemetry

                update_path_telemetry(self.db, p, touch, net, now)
            reason = None
            mark_price = quote.mark_price if quote.mark_price is not None else touch
            if liq is not None and (p["id"] in self.pending_liquidations or sign * (mark_price - liq) <= 0):
                reason = "LIQUIDATION"
            elif manual and close_pct == 100:
                reason = "SIGNAL_EXIT"
            elif sign * (touch - stop) <= 0:
                reason = "TRAILING_STOP" if trailed else "STOP_LOSS"
            elif sign * (touch - p["take_profit"]) >= 0:
                reason = "TAKE_PROFIT"
            elif manual:
                return self.partial_close(p, now, close_pct, exit_price, sign)
            elif "tp1_price" in p.keys() and p["tp1_price"] is not None and not p["tp1_hit"] \
                    and sign * (touch - p["tp1_price"]) >= 0:
                return self.take_first_profit(p, now, exit_price, sign, stop)
            if reason:
                funding = p["funding_usd"]
                if self.has_partials:
                    totals = self.db.execute("""
                        SELECT TOTAL(gross_pnl_usd),TOTAL(fees_usd),TOTAL(funding_realized_usd)
                        FROM position_partials WHERE position_id=?
                    """, (p["id"],)).fetchone()
                    gross, fees, funding = (math.fsum(pair) for pair in zip((gross, fees, funding), totals))
                    net = math.fsum((p["realized_partial_pnl_usd"], net))
                self.db.execute("""
                    UPDATE paper_positions SET status='CLOSED',closed_ts_ms=?,exit_price=?,exit_reason=?,
                        gross_pnl_usd=?,fees_usd=?,funding_usd=?,net_pnl_usd=?,unrealized_pnl_usd=0 WHERE id=?
                """, (now, exit_price, reason, gross, fees, funding, net, p["id"]))
                self.ledger(now, "CLOSE", p["id"], reason + (" · isolated loss capped at margin" if capped else ""))
                if self.has_telemetry:
                    from .telemetry import finalize_exit_telemetry

                    finalize_exit_telemetry(self.db, p["id"], now)
                    from .learner import check_policy_rollback

                    check_policy_rollback(self.db, now, self.notify)
                self.pending_liquidations.discard(p["id"])
                return reason
            elif p["unrealized_pnl_usd"] != net:
                self.db.execute("UPDATE paper_positions SET unrealized_pnl_usd=? WHERE id=?", (net, p["id"]))
                self.risk_state(now, self.account().equity)

    def on_mark(self, symbol, mark, received):
        self.fund(received)
        previous = self.marks.get(symbol)
        if ((previous is not None and mark.source_ts_ms < previous[1].source_ts_ms)
                or mark.source_ts_ms > received + MAX_FUTURE_SKEW_MS):
            return
        self.marks[symbol] = (received, mark)
        self.remember_schedule(symbol, mark, received)
        max_age = self.config["max_quote_age_ms"]
        if received - mark.source_ts_ms > max_age:
            return
        positions = records(self.db, """
            SELECT * FROM paper_positions WHERE status='OPEN' AND venue='binance'
                AND market_type='perp' AND symbol=? AND liquidation_price IS NOT NULL AND opened_ts_ms<=?
        """, (symbol, received))
        if not positions:
            return
        position, = positions
        liquidation = self.current_liquidation(position)
        sign = 1 if position["direction"] == "LONG" else -1
        if sign * (mark.price - liquidation) > 0 and position["id"] not in self.pending_liquidations:
            return
        quote = self.live_perp_quotes.get(symbol)
        self.store.check_disk(received)
        with transaction(self.db):
            if position["id"] not in self.pending_liquidations:
                self.db.execute("""
                    INSERT INTO audit_log(ts_ms,actor,event_type,entity_type,entity_id,summary,details_json)
                    VALUES (?,'SYSTEM','LIQUIDATION_TRIGGERED','position',?,'Mark crossed liquidation',
                            json_object('mark_price',?,'liquidation_price',?,'source_ts_ms',?))
                """, (received, position["id"], mark.price, liquidation, mark.source_ts_ms))
                self.pending_liquidations.add(position["id"])
            if (quote is not None and quote.received_ts_ms >= position["opened_ts_ms"]
                    and quote_is_fresh(quote, received, max_age)):
                return self.on_quote(quote, atomic=False, liquidation_at=received)

    def remember_schedule(self, symbol, mark, received):
        scheduled = mark.next_funding_ts_ms
        if scheduled is None or self.schedules.get(symbol) == scheduled or "funding_schedule" not in self.tables():
            return
        with transaction(self.db):
            self.db.execute("""
                INSERT INTO funding_schedule VALUES (?,?,?) ON CONFLICT(symbol) DO UPDATE
                    SET next_funding_ts_ms=excluded.next_funding_ts_ms, observed_ts_ms=excluded.observed_ts_ms
            """, (symbol, scheduled, received))
        self.schedules[symbol] = scheduled

    def tables(self):
        return {row[0] for row in self.db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}

    def audit_missed_funding(self, now, position_id, symbol, boundary, reason):
        exists = self.db.execute("""
            SELECT 1 FROM audit_log WHERE event_type='FUNDING_MISSED' AND entity_type='position' AND entity_id=?
                AND json_extract(details_json,'$.funding_boundary_ms')=?
        """, (position_id, boundary)).fetchone()
        if exists:
            return
        LOG.warning("funding missed for %s at %d: %s", symbol, boundary, reason)
        self.db.execute("""
            INSERT INTO audit_log(ts_ms,actor,event_type,entity_type,entity_id,summary,details_json)
            VALUES (?,'SYSTEM','FUNDING_MISSED','position',?,?,
                    json_object('symbol',?,'funding_boundary_ms',?,'reason',?))
        """, (now, position_id, f"Funding missed: {reason}", symbol, boundary, reason))

    def audit_passed_settlements(self, now, max_age):
        # A known settlement whose window closed with no charge, e.g. after a stalled loop or a restart.
        for symbol, scheduled in self.schedules.items():
            if now - scheduled <= max_age:
                continue
            for (ident,) in self.db.execute("""
                SELECT id FROM paper_positions WHERE venue='binance' AND market_type='perp' AND symbol=?
                    AND opened_ts_ms<? AND (closed_ts_ms IS NULL OR closed_ts_ms>?) AND NOT EXISTS (
                      SELECT 1 FROM paper_equity_ledger WHERE position_id=paper_positions.id
                      AND funding_boundary_ms=?)
            """, (symbol, scheduled, scheduled, scheduled)).fetchall():
                self.audit_missed_funding(now, ident, symbol, scheduled, "settlement window passed before funding ran")

    def fund(self, now):
        # A known schedule must name this exact hour. Marks without one settle on the 8 h UTC grid.
        boundary = now - now % FUNDING_HOUR
        max_age = self.config["max_funding_age_ms"]
        if self.settled_boundary is not None and boundary <= self.settled_boundary:
            return
        if now - boundary > max_age and not self.schedules:
            self.settled_boundary = boundary
            return
        self.store.check_disk(now)
        with transaction(self.db):
            self.audit_passed_settlements(now, max_age)
            positions = [] if now - boundary > max_age else records(self.db, """
                SELECT * FROM paper_positions WHERE status='OPEN' AND venue='binance'
                    AND market_type='perp' AND opened_ts_ms<? AND NOT EXISTS (
                      SELECT 1 FROM paper_equity_ledger WHERE position_id=paper_positions.id
                      AND funding_boundary_ms=?)
            """, (boundary, boundary))
            for p in positions:
                item = self.marks.get(p["symbol"])
                scheduled = self.schedules.get(p["symbol"])
                if (scheduled != boundary) if scheduled is not None else boundary % FUNDING_INTERVAL:
                    continue
                if item is None or not (
                        boundary - max_age <= item[1].source_ts_ms <= boundary
                        and item[0] <= boundary
                        and item[1].source_ts_ms <= item[0] + MAX_FUTURE_SKEW_MS
                        and item[1].next_funding_ts_ms in (None, boundary)):
                    self.audit_missed_funding(now, p["id"], p["symbol"], boundary, "no eligible pre-boundary mark")
                    continue
                received, mark = item
                sign = 1 if p["direction"] == "LONG" else -1
                payment = -sign * p["qty"] * mark.price * mark.funding_rate
                self.db.execute("""
                    UPDATE paper_positions SET funding_usd=funding_usd+?,
                        unrealized_pnl_usd=unrealized_pnl_usd+? WHERE id=?
                """, (payment, payment, p["id"]))
                self.ledger(now, "FUNDING", p["id"],
                            f"rate={mark.funding_rate} mark={mark.price} source_ms={mark.source_ts_ms} received_ms={received}",
                            boundary)
        self.settled_boundary = boundary
