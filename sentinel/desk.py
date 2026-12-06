import json
import math
import re
from dataclasses import asdict, dataclass

from .models import Quote, synthetic_quote
from .paper import (MARGIN_MODES, PAPER_LIMIT_DEFAULTS, SOFT_LIMITS, STOP_LIQUIDATION_ERROR,
                    active_season, desk_account, desk_setting, direction_cap_message, period_loss_pct, same_direction_crypto,
                    position_liquidation, quote_is_fresh, records, reserved_margin, size_trade, transaction)
from .radar_feeds import save_equity
from .strategies.base import Idea

DAY_MS = 86_400_000
MODES = {"MANUAL", "AUTO", "PAUSED"}


class Conflict(ValueError):
    pass


def audit(db, now, actor, event, entity, ident, summary, **details):
    db.execute("""
        INSERT INTO audit_log(ts_ms,actor,event_type,entity_type,entity_id,summary,details_json)
        VALUES (?,?,?,?,?,?,?)
    """, (now, actor, event, entity, ident, summary, json.dumps(details, allow_nan=False)))


def auto_count(db, now, *, excluding=None):
    return db.execute("""
        SELECT count(*) FROM trade_proposals WHERE execution_origin='AUTO'
          AND (status='EXECUTED' OR (status='APPROVED' AND expires_ts_ms>?))
          AND decided_ts_ms>=? AND (? IS NULL OR id<>?)
    """, (now, now - now % DAY_MS, excluding, excluding)).fetchone()[0]


def settings(db, now):
    out = {key: json.loads(value) for key, value in db.execute("SELECT key,value_json FROM runtime_settings")}
    out["auto_trades_today"] = db.execute("""
        SELECT count(*) FROM trade_proposals WHERE execution_origin='AUTO' AND status='EXECUTED'
          AND decided_ts_ms>=?
    """, (now - now % DAY_MS,)).fetchone()[0]
    return out


def proposal(db, ident):
    found = records(db, "SELECT * FROM trade_proposals WHERE id=?", (ident,))
    if not found:
        raise KeyError("proposal not found")
    return found[0]


def number(payload, key, default, lower, upper):
    value = payload.get(key, default)
    if (type(value) not in (int, float) or not lower <= value <= upper
            or (isinstance(value, float) and not math.isfinite(value))):
        raise ValueError(f"{key} out of bounds")
    return value


def note(payload):
    value = payload.get("note", "")
    if not isinstance(value, str) or len(value) > 500 or "\x00" in value:
        raise ValueError("note must be text up to 500 characters")
    return value


TP1_FIELDS = {"tp1_price", "tp1_close_pct", "auto_breakeven_on_tp1"}


def tp1_terms(payload, sign, entry, target):
    """Validate optional TP1 terms. TP1 must sit strictly between the entry and the take profit."""
    if not TP1_FIELDS & payload.keys() or payload.get("tp1_price") is None:
        if payload.get("tp1_close_pct") is not None or payload.get("auto_breakeven_on_tp1"):
            raise ValueError("Set a TP1 price to use a take-profit slice or auto-breakeven.")
        return None
    price = number(payload, "tp1_price", None, 1e-12, 1e12)
    pct = number(payload, "tp1_close_pct", 50, 10, 90)
    breakeven = payload.get("auto_breakeven_on_tp1", False)
    if type(breakeven) is not bool:
        raise ValueError("auto_breakeven_on_tp1 must be true or false")
    if sign * (price - entry) <= 0 or sign * (target - price) <= 0:
        raise ValueError("TP1 must be between the entry price and the Take Profit.")
    return {"tp1_price": float(price), "tp1_close_pct": float(pct), "auto_breakeven_on_tp1": breakeven}


def market_tp1(payload, sign, entry, target):
    """TP1 on a market order or plain approval; trigger and expiry belong to resting orders only."""
    if {"trigger_price", "ttl_hours"} & payload.keys():
        raise ValueError("trigger_price and ttl_hours apply to Limit and Stop Entry orders only")
    return tp1_terms(payload, sign, entry, target)


def margin_inputs(payload, defaults, *, key="leverage"):
    leverage = payload.get(key, defaults.get("default_leverage", 1))
    mode = payload.get("margin_mode", defaults.get("margin_mode", "CROSS"))
    if type(leverage) is not int or not 1 <= leverage <= 100:
        raise ValueError(f"{key} must be an integer from 1 to 100")
    if not isinstance(mode, str) or mode not in MARGIN_MODES:
        raise ValueError("margin_mode must be CROSS or ISOLATED")
    return leverage, mode


def approval_sizing(db, ident):
    result = db.execute("""
        SELECT json_extract(details_json,'$.requested_margin_usd') FROM audit_log
        WHERE entity_type='proposal' AND entity_id=? AND event_type IN ('PROPOSAL_APPROVED','MANUAL_ORDER_SUBMITTED') AND actor='USER'
        ORDER BY id DESC LIMIT 1
    """, (ident,)).fetchone()
    return result[0] if result else None


def persisted_crypto_quote(db, symbol, market, venue, now, max_age):
    result = db.execute("""
        SELECT symbol,venue,market_type,bid,ask,bid_size,ask_size,spread_bps,funding_rate,mark_price,
               source_ts_ms,received_ts_ms,is_delayed
        FROM crypto_quotes WHERE symbol=? AND venue=? AND market_type=?
        ORDER BY received_ts_ms DESC,id DESC LIMIT 1
    """, (symbol, venue, market)).fetchone()
    if result:
        quote = Quote(*result)
        if not quote.is_delayed and quote_is_fresh(quote, now, max_age):
            return quote
    return None


def approval_perp_quote(db, row, now, max_age):
    quote = persisted_crypto_quote(db, row["symbol"], "perp", row["venue"], now, max_age)
    if quote:
        return quote
    mover = db.execute("""
        SELECT price FROM radar_crypto_movers WHERE symbol=? AND received_ts_ms BETWEEN ? AND ?
    """, (row["symbol"], now-120_000, now)).fetchone()
    return synthetic_quote(row["symbol"], row["venue"], "perp", mover[0] if mover else row["ref_price"], 2, now, 1)


def control(db, now, action, ident, payload, *, max_risk_pct=1.0, max_open_positions=3, paper_config=None):
    allowed = {
        "mode": {"execution_mode", "auto_min_score", "auto_allow_gap_chase", "auto_max_daily_trades",
                 "margin_mode", "default_leverage", "daily_loss_limit_pct", "weekly_loss_limit_pct",
                 "max_same_direction_crypto", "telegram_commands_enabled", "regime_risk_scaling_enabled",
                 "risk_off_scale_factor", "auto_self_improve_enabled", "learning_apply_mode", "learning_cycle_trades",
                 "graduation_target_trades", "venue_mirror_mode", "max_depth_slippage_bps", "max_venue_divergence_pct",
                 "reconcile_auto_pause_on_drift"},
        "approve": {"risk_pct", "margin_usd", "stop_loss", "take_profit", "note", "leverage", "margin_mode",
                    "order_type", *TP1_FIELDS}, "reject": {"note"}, "close": {"close_pct", "note"},
        "modify": {"stop_loss", "take_profit", "move_to_breakeven", "trailing_stop_pct", "note", *TP1_FIELDS},
    }
    if type(payload) is not dict or set(payload) - allowed[action]:
        raise ValueError("JSON object contains unexpected fields")
    with transaction(db):
        return apply_control(db, now, action, ident, payload,
                             max_risk_pct=max_risk_pct, max_open_positions=max_open_positions, paper_config=paper_config)


def apply_control(db, now, action, ident, payload, *, max_risk_pct=1.0, max_open_positions=3, paper_config=None):
    if action == "mode":
        before = settings(db, now)
        mode = payload.get("execution_mode", before["execution_mode"])
        margin_inputs(payload, before, key="default_leverage")
        if not isinstance(mode, str) or mode not in MODES:
            raise ValueError("invalid execution_mode")
        auto_cap = 15 if "auto_self_improve_enabled" in before else 5
        if db.execute("SELECT 1 FROM schema_migrations WHERE version=22").fetchone():
            auto_cap = 35
        for key, maximum in (("auto_min_score", 100), ("auto_max_daily_trades", auto_cap)):
            if key in payload and (type(payload[key]) is not int or not 0 <= payload[key] <= maximum):
                raise ValueError(f"{key} must be an integer from 0 to {maximum}")
        if "auto_allow_gap_chase" in payload and type(payload["auto_allow_gap_chase"]) is not bool:
            raise ValueError("auto_allow_gap_chase must be boolean")
        for key, maximum in (("daily_loss_limit_pct", 25), ("weekly_loss_limit_pct", 50)):
            if key in payload and (type(payload[key]) not in (int, float) or not math.isfinite(payload[key])
                                   or not 0 <= payload[key] <= maximum):
                raise ValueError(f"{key} must be a number from 0 to {maximum}")
        if "telegram_commands_enabled" in payload and type(payload["telegram_commands_enabled"]) is not bool:
            raise ValueError("telegram_commands_enabled must be true or false")
        if "regime_risk_scaling_enabled" in payload and type(payload["regime_risk_scaling_enabled"]) is not bool:
            raise ValueError("regime_risk_scaling_enabled must be true or false")
        if "risk_off_scale_factor" in payload:
            number(payload, "risk_off_scale_factor", None, .25, 1.0)
        if "auto_self_improve_enabled" in payload and type(payload["auto_self_improve_enabled"]) is not bool:
            raise ValueError("auto_self_improve_enabled must be true or false")
        if "learning_apply_mode" in payload and payload["learning_apply_mode"] not in ("ADVISORY", "AUTO_APPLY"):
            raise ValueError("learning_apply_mode must be ADVISORY or AUTO_APPLY")
        if "venue_mirror_mode" in payload and payload["venue_mirror_mode"] not in ("SIM_ONLY", "SHADOW_MIRROR"):
            raise ValueError("venue_mirror_mode must be SIM_ONLY or SHADOW_MIRROR")
        if "reconcile_auto_pause_on_drift" in payload and type(payload["reconcile_auto_pause_on_drift"]) is not bool:
            raise ValueError("reconcile_auto_pause_on_drift must be true or false")
        if "max_depth_slippage_bps" in payload:
            number(payload, "max_depth_slippage_bps", None, 5, 200)
        if "max_venue_divergence_pct" in payload:
            number(payload, "max_venue_divergence_pct", None, .1, 5)
        for key, low, high in (("learning_cycle_trades", 10, 50), ("graduation_target_trades", 150, 500)):
            if key in payload and (type(payload[key]) is not int or not low <= payload[key] <= high):
                raise ValueError(f"{key} must be a whole number from {low} to {high}")
        if "max_same_direction_crypto" in payload and (
                type(payload["max_same_direction_crypto"]) is not int or not 1 <= payload["max_same_direction_crypto"] <= 3):
            raise ValueError("max_same_direction_crypto must be an integer from 1 to 3")
        db.executemany("""
            UPDATE runtime_settings SET value_json=?,updated_ts_ms=?,updated_by='USER' WHERE key=?
        """, ((json.dumps(value), now, key) for key, value in payload.items()))
        if before["execution_mode"] == "PAUSED" and mode != "PAUSED":
            cleared = db.execute("""
                UPDATE paper_risk_state SET soft_pause_reason=NULL,soft_pause_ts_ms=NULL
                WHERE singleton=1 AND soft_pause_reason IS NOT NULL RETURNING soft_pause_reason
            """).fetchone() if has_soft_pause(db) else None
            if cleared:
                audit(db, now, "USER", "SOFT_PAUSE_CLEARED", "settings", None,
                      f"Operator resumed {mode} after {cleared[0]}", reason=cleared[0], execution_mode=mode)
        after = settings(db, now)
        audit(db, now, "USER", "SETTINGS_CHANGED", "settings", None, f"{before['execution_mode']} → {mode}" if before["execution_mode"] != mode else "Paper settings updated",
              before=before, after=after)
        return after
    if action == "modify":
        return modify_position(db, now, ident, payload, paper_config)
    message = note(payload)
    if action == "close":
        pct = number(payload, "close_pct", 100, 10, 100)
        row = db.execute("SELECT status FROM paper_positions WHERE id=?", (ident,)).fetchone()
        if not row:
            raise KeyError("position not found")
        if row[0] != "OPEN" or db.execute("""
            SELECT 1 FROM position_close_requests WHERE position_id=? AND status='CLOSE_REQUESTED'
        """, (ident,)).fetchone():
            raise Conflict("position is closed or a close is already queued")
        request = db.execute("""
            INSERT INTO position_close_requests(position_id,requested_ts_ms,note,status,close_pct)
            VALUES (?,?,?,'CLOSE_REQUESTED',?)
        """, (ident, now, message, pct)).lastrowid
        audit(db, now, "USER", "CLOSE_REQUESTED", "position", ident, "Manual paper close queued",
              note=message, request_id=request, close_pct=pct)
        return {"id": request, "position_id": ident, "status": "CLOSE_REQUESTED", "close_pct": pct}
    row = proposal(db, ident)
    if row["status"] != "PENDING" or row["expires_ts_ms"] <= now:
        raise Conflict("proposal is no longer pending")
    if action == "reject":
        db.execute("""
            UPDATE trade_proposals SET status='REJECTED',decided_ts_ms=?,decision_note=? WHERE id=?
        """, (now, message, ident))
        audit(db, now, "USER", "PROPOSAL_REJECTED", "proposal", ident, "Manually rejected", note=message)
        return dict(proposal(db, ident))
    if row["expires_ts_ms"] - now < 5_000:
        raise Conflict("proposal expires in under 5 seconds")
    current = settings(db, now)
    leverage, margin = margin_inputs(payload, current if row["market_type"] == "perp" else {})
    if row["market_type"] != "perp":
        if leverage != 1:
            raise ValueError("only perpetual paper trades support leverage above 1x")
        margin = "CROSS"
    guard_entry(db, current["execution_mode"], row["symbol"], max_open_positions,
                market=row["market_type"], direction=row["direction"])
    if row["market_type"] == "equity_sim":
        latest = db.execute("""
            SELECT market_state FROM equity_quotes WHERE symbol=?
            ORDER BY received_ts_ms DESC,id DESC LIMIT 1
        """, (row["symbol"],)).fetchone()
        if not latest or latest[0] == "CLOSED":
            raise Conflict("equity market is closed")
    # The persisted proposal schema caps suggested risk at 1%.
    max_risk_pct = min(max_risk_pct, 1.0)
    risk = number(payload, "risk_pct", min(row["suggested_risk_pct"], max_risk_pct), .0001, max_risk_pct)
    stop = number(payload, "stop_loss", row["stop_loss"], 1e-12, 1e12)
    target = number(payload, "take_profit", row["take_profit"], 1e-12, 1e12)
    sign = 1 if row["direction"] == "LONG" else -1
    if min(sign * (row["ref_price"] - stop), sign * (target - row["ref_price"])) <= 0:
        raise ValueError("stop and target must bracket the reference in the trade direction")
    if payload.get("order_type", "MARKET") != "MARKET":
        raise ValueError("Limit and Stop Entry approvals go through the resting order path.")
    tp1 = market_tp1(payload, sign, row["ref_price"], target)
    requested_margin = None
    if "margin_usd" in payload or leverage > 1:
        limits = {**PAPER_LIMIT_DEFAULTS, **(paper_config or {}), "max_risk_pct": max_risk_pct}
        account = desk_account(db)
        equity = account.equity if account else 0.0
        reserved = reserved_margin(db)
        if "margin_usd" in payload:
            if "risk_pct" in payload:
                raise ValueError("Choose Risk % or Margin $, not both")
            available = max(0, equity * limits["max_portfolio_notional_x"] - reserved)
            if available < 10:
                raise ValueError("Available margin is below $10")
            requested_margin = number(payload, "margin_usd", None, 10, available)
        if leverage > 1:
            quote = approval_perp_quote(db, row, now, limits["max_quote_age_ms"])
            idea = Idea(row["direction"], row["ref_price"], stop, target, 0, "")
            _, reason = size_trade(quote, idea, equity, limits, reserved, risk_pct=risk,
                                   leverage=leverage, margin_mode=margin, target_margin_usd=requested_margin)
            if reason in {STOP_LIQUIDATION_ERROR, "LIQUIDATION_BEFORE_ENTRY"}:
                raise ValueError(STOP_LIQUIDATION_ERROR)
            if reason == "BRACKET_NOT_EXECUTABLE":
                raise ValueError("The displayed quote is already outside the stop or target")
    db.execute("""
        UPDATE trade_proposals SET status='APPROVED',execution_origin='MANUAL',decided_ts_ms=?,
            decision_note=?,suggested_risk_pct=?,stop_loss=?,take_profit=?,margin_mode=?,leverage=? WHERE id=?
    """, (now, message, risk, stop, target, margin, leverage, ident))
    audit(db, now, "USER", "PROPOSAL_APPROVED", "proposal", ident, "Manually approved", note=message,
          risk_pct=risk, stop_loss=stop, take_profit=target, margin_mode=margin, leverage=leverage,
          sizing_mode="MARGIN_USD" if requested_margin is not None else "RISK_PCT",
          requested_margin_usd=requested_margin, tp1=tp1)
    return dict(proposal(db, ident))


def has_soft_pause(db):
    return any(row[1] == "soft_pause_reason" for row in db.execute("PRAGMA table_info(paper_risk_state)"))


def soft_pause(db):
    if not has_soft_pause(db):
        return None, None
    row = db.execute("SELECT soft_pause_reason,soft_pause_ts_ms FROM paper_risk_state WHERE singleton=1").fetchone()
    return tuple(row) if row else (None, None)


def apply_soft_breakers(db, now, equity):
    """Pause new entries when today's or this week's loss reaches its limit. Exits keep running.

    Each limit trips at most once per period, so an operator who resumes keeps control until the next
    UTC day (or Monday for the weekly limit).
    """
    if not has_soft_pause(db) or desk_setting(db, "execution_mode") == "PAUSED":
        return None
    losses = period_loss_pct(db, now, equity)
    for reason, key, loss_key, start_key in SOFT_LIMITS:
        limit, loss = desk_setting(db, key), losses[loss_key]
        if not limit or loss is None or loss < limit:
            continue
        if db.execute("""
            SELECT 1 FROM audit_log WHERE event_type='SOFT_BREAKER_TRIPPED' AND ts_ms>=?
              AND json_extract(details_json,'$.reason')=?
        """, (losses[start_key], reason)).fetchone():
            continue
        db.execute("""
            UPDATE runtime_settings SET value_json='"PAUSED"',updated_ts_ms=?,updated_by='SYSTEM'
            WHERE key='execution_mode'
        """, (now,))
        db.execute("UPDATE paper_risk_state SET soft_pause_reason=?,soft_pause_ts_ms=? WHERE singleton=1",
                   (reason, now))
        period = "daily" if reason == "DAILY_LOSS_LIMIT" else "weekly"
        audit(db, now, "SYSTEM", "SOFT_BREAKER_TRIPPED", "settings", None,
              f"Paused after a {loss:.2f}% {period} loss (limit {limit:g}%)", reason=reason, loss_pct=loss,
              limit_pct=limit, baseline_equity_usd=losses[f"{period}_base_equity_usd"], equity_usd=equity)
        return reason
    return None


def flatten_all(db, now, payload):
    if type(payload) is not dict or set(payload) - {"note"}:
        raise ValueError("JSON object may only contain note")
    message = note(payload)
    with transaction(db):
        db.execute("""
            UPDATE runtime_settings SET value_json='"PAUSED"',updated_ts_ms=?,updated_by='USER'
            WHERE key='execution_mode'
        """, (now,))
        db.execute("UPDATE paper_risk_state SET soft_pause_reason='FLATTEN_ALL',soft_pause_ts_ms=? WHERE singleton=1",
                   (now,))
        queued, already = [], 0
        for ident, pending in db.execute("""
            SELECT p.id, EXISTS(SELECT 1 FROM position_close_requests r
                                WHERE r.position_id=p.id AND r.status='CLOSE_REQUESTED')
            FROM paper_positions p WHERE p.status='OPEN' ORDER BY p.id
        """).fetchall():
            if pending:
                already += 1
                continue
            db.execute("""
                INSERT INTO position_close_requests(position_id,requested_ts_ms,note,status,close_pct)
                VALUES (?,?,?,'CLOSE_REQUESTED',100)
            """, (ident, now, message or "Flatten all"))
            queued.append(ident)
        audit(db, now, "USER", "FLATTEN_ALL_REQUESTED", "settings", None,
              f"Flatten all: {len(queued)} close(s) queued, desk paused", queued_position_ids=queued,
              already_queued_count=already, note=message)
    return {"execution_mode": "PAUSED", "queued_position_ids": queued, "already_queued_count": already}


def guard_entry(db, mode, symbol, max_open_positions, *, market=None, direction=None):
    if mode == "PAUSED":
        raise Conflict("execution is paused")
    if db.execute("SELECT halted_ts_ms FROM paper_risk_state WHERE singleton=1 AND halted_ts_ms IS NOT NULL").fetchone():
        raise Conflict("paper drawdown circuit breaker is latched")
    open_symbols = {symbol for symbol, in db.execute("SELECT symbol FROM paper_positions WHERE status='OPEN'")}
    if symbol in open_symbols:
        raise Conflict(f"open position already exists for {symbol}")
    if len(open_symbols) >= max_open_positions:
        raise Conflict("maximum open paper positions reached")
    cap = desk_setting(db, "max_same_direction_crypto") if market in {"spot", "perp"} else None
    if cap is not None and direction in {"LONG", "SHORT"}:
        count = same_direction_crypto(db, direction)
        if count >= cap:
            raise Conflict(direction_cap_message(count, direction, cap))


def trailing_pct(payload):
    return None if payload.get("trailing_stop_pct") is None else number(payload, "trailing_stop_pct", None, .25, 25)


def instrument(symbol, market):
    if not isinstance(market, str) or market not in ("spot", "perp", "equity_sim"):
        raise ValueError("Choose a paper market.")
    if not isinstance(symbol, str):
        raise ValueError("Enter a ticker symbol.")
    symbol = symbol.strip().upper()
    pattern = r"[A-Z][A-Z0-9.\-]{0,14}" if market == "equity_sim" else r"[A-Z0-9]{2,20}USDT"
    if not re.fullmatch(pattern, symbol):
        raise ValueError("Enter a valid symbol for this market.")
    return symbol, market


def equity_sample(db, symbol):
    return next(iter(records(db, """
        SELECT * FROM equity_quotes WHERE symbol=? ORDER BY received_ts_ms DESC,id DESC LIMIT 1
    """, (symbol,))), None)


def equity_is_fresh(row, now):
    return (row and 0 <= now - row["received_ts_ms"] <= 360_000
            and 0 <= now - row["source_ts_ms"] <= 1_200_000)


@dataclass(frozen=True)
class OrderQuote:
    quote: Quote
    equity: dict | None = None

    def view(self):
        data = asdict(self.quote)
        if self.equity is not None:
            data.update(market_state=self.equity["market_state"], received_ts_ms=self.equity["received_ts_ms"],
                        source_ts_ms=self.equity["source_ts_ms"])
        return data


def equity_order_quote(row):
    return OrderQuote(synthetic_quote(row["symbol"], "yahoo_finance", "equity_sim", row["price"],
                                      3, row["received_ts_ms"], 1), dict(row))


def modify_position(db, now, ident, payload, paper_config=None):
    # Called inside the same immediate transaction as the other desk controls.
    found = records(db, "SELECT * FROM paper_positions WHERE id=?", (ident,))
    if not found or found[0]["status"] != "OPEN":
        raise Conflict("position is no longer open")
    current = found[0]
    changes = {"stop_loss", "take_profit", "trailing_stop_pct"}
    breakeven = payload.get("move_to_breakeven", False)
    if type(breakeven) is not bool or (breakeven and "stop_loss" in payload):
        raise ValueError("Choose either a Stop Loss or Move to Breakeven.")
    scaling = bool(TP1_FIELDS & payload.keys())
    if scaling and "tp1_price" not in current.keys():
        raise ValueError("This database has no scaled exits yet. Restart the engine to migrate it.")
    if scaling and current["tp1_hit"]:
        raise Conflict("TP1 has already filled for this trade.")
    if not breakeven and not scaling and not (changes & payload.keys()):
        raise ValueError("Select a protection change.")
    limits = {**PAPER_LIMIT_DEFAULTS, **(paper_config or {})}
    market = current["market_type"]
    symbol = current["symbol"]
    sign = 1 if current["direction"] == "LONG" else -1
    disabling = (not breakeven and set(payload) <= {"trailing_stop_pct", "note", "move_to_breakeven", *TP1_FIELDS}
                 and all(payload.get(key) is None for key in ("trailing_stop_pct", "tp1_price"))
                 and not payload.get("auto_breakeven_on_tp1"))
    quote = None
    if not disabling:
        if market == "equity_sim":
            row = equity_sample(db, symbol)
            if equity_is_fresh(row, now) and row["market_state"] != "CLOSED":
                quote = equity_order_quote(row).quote
        else:
            quote = persisted_crypto_quote(db, symbol, market, current["venue"], now, limits["max_quote_age_ms"])
            if not quote and market == "perp" and current["leverage"] == 1:
                last = db.execute("SELECT price FROM radar_crypto_movers WHERE symbol=? AND received_ts_ms BETWEEN ? AND ?",
                                  (symbol, now - 120_000, now)).fetchone()
                if last:
                    quote = synthetic_quote(symbol, current["venue"], market, last[0], 2, now, 1)
        if quote is None:
            raise Conflict("No fresh executable price is available for this position.")
    touch = (quote.bid if sign == 1 else quote.ask) if quote else None
    stop = number(payload, "stop_loss", current["stop_loss"], 1e-12, 1e12)
    target = number(payload, "take_profit", current["take_profit"], 1e-12, 1e12)
    if breakeven:
        fee_bps = 0 if market == "equity_sim" else limits["taker_fee_bps"][market]
        stop = current["entry_price"] * (1 + sign * (2 * fee_bps + limits["slippage_bps"]) / 10_000)
        if sign * (touch - stop) <= 0:
            raise Conflict("Price must be in profit before moving Stop Loss to breakeven")
        # The breakeven control must never loosen an already better stop.
        stop = max(stop, current["stop_loss"]) if sign == 1 else min(stop, current["stop_loss"])
    if breakeven or "stop_loss" in payload:
        if sign * (touch - stop) <= 0:
            raise ValueError("Stop Loss must be on the protective side of the current price.")
        liq = position_liquidation(db, current, desk_account(db).equity)
        if liq is not None and sign * (stop - liq) <= 0:
            raise ValueError(STOP_LIQUIDATION_ERROR)
    if "take_profit" in payload and sign * (target - touch) <= 0:
        raise ValueError("Take Profit must be on the profit side of the current price.")
    tp1 = None
    if scaling:
        tp1 = tp1_terms(payload, sign, touch if touch is not None else current["entry_price"], target)
        db.execute("UPDATE paper_positions SET tp1_price=?,tp1_close_pct=?,auto_breakeven_on_tp1=? WHERE id=?",
                   (tp1 and tp1["tp1_price"], tp1 and tp1["tp1_close_pct"],
                    int(bool(tp1 and tp1["auto_breakeven_on_tp1"])), ident))
    pct = trailing_pct(payload) if "trailing_stop_pct" in payload else current["trailing_stop_pct"]
    changed_pct = pct != current["trailing_stop_pct"]
    peak = None if pct is None else touch if changed_pct else current["peak_favorable_price"]
    active = int(pct is not None and stop == current["stop_loss"] and current["trailing_stop_active"])
    db.execute("""
        UPDATE paper_positions SET stop_loss=?,take_profit=?,trailing_stop_pct=?,peak_favorable_price=?,
            trailing_stop_active=? WHERE id=?
    """, (stop, target, pct, peak, active, ident))
    audit(db, now, "USER", "POSITION_MODIFIED", "position", ident, "Paper position protection updated",
          before={key: current[key] for key in sorted(changes)}, stop_loss=stop, take_profit=target,
          trailing_stop_pct=pct, move_to_breakeven=breakeven, note=note(payload),
          **({"tp1": tp1} if scaling else {}))
    return dict(records(db, "SELECT * FROM paper_positions WHERE id=?", (ident,))[0])


MANUAL_FIELDS = {"symbol", "market_type", "direction", "sizing_mode", "risk_pct", "margin_usd",
                 "stop_loss", "take_profit", "margin_mode", "leverage", "trailing_stop_pct", "note"}


def manual_instrument(payload):
    if type(payload) is not dict or set(payload) - MANUAL_FIELDS - {"order_type", *TP1_FIELDS}:
        raise ValueError("JSON object contains unexpected fields")
    return instrument(payload.get("symbol"), payload.get("market_type"))


def submit_manual(db, now, payload, sample, paper_config=None):
    symbol, market = manual_instrument(payload)
    limits = {**PAPER_LIMIT_DEFAULTS, **(paper_config or {})}
    with transaction(db):
        current = settings(db, now)
        direction = payload.get("direction")
        guard_entry(db, current["execution_mode"], symbol, limits["max_open_positions"], market=market,
                    direction=direction)
        if db.execute("SELECT 1 FROM trade_proposals WHERE symbol=? AND status='APPROVED' AND expires_ts_ms>?",
                      (symbol, now)).fetchone():
            raise Conflict(f"an approved paper order already exists for {symbol}")
        if direction not in ("LONG", "SHORT") or (direction == "SHORT" and market == "spot"):
            raise ValueError("Spot paper orders support Long only." if market == "spot" else "Choose Long or Short.")
        leverage, margin = margin_inputs(payload, current if market == "perp" else {})
        if market != "perp":
            if leverage != 1:
                raise ValueError("only perpetual paper trades support leverage above 1x")
            margin = "CROSS"
        if market == "equity_sim":
            if sample is None or sample.equity["market_state"] == "CLOSED":
                raise Conflict("equity market is closed or no executable quote is available")
            if not equity_is_fresh(sample.equity, now):
                raise Conflict("No fresh executable price is available for this order.")
        elif (sample is None or sample.quote.is_delayed or
              not quote_is_fresh(sample.quote, now, limits["max_quote_age_ms"])):
            raise Conflict("No fresh executable price is available for this order.")
        quote = sample.quote
        if (quote.symbol, quote.market_type) != (symbol, market):
            raise Conflict("The quote does not match the order.")
        stop = number(payload, "stop_loss", None, 1e-12, 1e12)
        target = number(payload, "take_profit", None, 1e-12, 1e12)
        maximum = min(limits["max_risk_pct"], 1.0)
        sizing = payload.get("sizing_mode")
        account = desk_account(db)
        equity = account.equity if account else 0.0
        reserved = reserved_margin(db)
        requested_margin = None
        risk = maximum
        if sizing == "RISK_PCT" and "margin_usd" not in payload:
            risk = number(payload, "risk_pct", None, .0001, maximum)
        elif sizing == "MARGIN_USD" and "risk_pct" not in payload:
            available = max(0, equity * limits["max_portfolio_notional_x"] - reserved)
            requested_margin = number(payload, "margin_usd", None, 10, available)
        else:
            raise ValueError("Choose Risk % or Margin $, and provide the matching amount.")
        reference = (quote.bid + quote.ask) / 2
        if payload.get("order_type", "MARKET") != "MARKET":
            raise ValueError("Limit and Stop Entry orders go through the resting order path.")
        tp1 = market_tp1(payload, 1 if direction == "LONG" else -1, quote.ask if direction == "LONG" else quote.bid, target)
        _, reason = size_trade(quote, Idea(direction, reference, stop, target, 0, ""),
                               equity, limits, reserved, risk_pct=risk, leverage=leverage,
                               margin_mode=margin, target_margin_usd=requested_margin)
        if reason in {STOP_LIQUIDATION_ERROR, "LIQUIDATION_BEFORE_ENTRY"}:
            raise ValueError(STOP_LIQUIDATION_ERROR)
        if reason == "BRACKET_NOT_EXECUTABLE":
            raise ValueError("The displayed quote is already outside the stop or target")
        if reason:
            raise Conflict("Paper account guard blocked this order: " + reason)
        regime = db.execute("SELECT id FROM regime_snapshots ORDER BY ts_ms DESC,id DESC LIMIT 1").fetchone()
        if not regime:
            raise Conflict("The paper desk is waiting for a market regime snapshot.")
        if sample.equity is not None:
            save_equity(db, sample.equity)
        else:
            db.execute("""
                INSERT INTO crypto_quotes(symbol,venue,market_type,bid,ask,bid_size,ask_size,spread_bps,funding_rate,
                    mark_price,source_ts_ms,received_ts_ms,is_delayed)
                SELECT ?,?,?,?,?,?,?,?,?,?,?,?,? WHERE NOT EXISTS (
                    SELECT 1 FROM crypto_quotes WHERE symbol=? AND venue=? AND market_type=? AND received_ts_ms>=?
                )
            """, (*asdict(quote).values(), symbol, quote.venue, market, quote.received_ts_ms))
        pct = trailing_pct(payload)
        rationale = note(payload) or "Manual paper order"
        asset = "crypto" if market != "equity_sim" else "commodity" if symbol in {"GLD", "USO"} else "equity"
        ident = db.execute("""
            INSERT INTO trade_proposals(created_ts_ms,expires_ts_ms,status,execution_origin,asset_class,symbol,venue,
                market_type,direction,trigger_type,catalyst_score,technical_score,macro_score,composite_score,ref_price,
                gap_pct,gap_warning,stop_loss,take_profit,suggested_risk_pct,rationale,regime_snapshot_id,decided_ts_ms,
                decision_note,margin_mode,leverage,trailing_stop_pct)
            VALUES (?,?,'APPROVED','DISCRETIONARY',?,?,?, ?,?,'MANUAL',0,0,0,0,?,0,0,?,?,?,?,?,?,?,?,?,?)
        """, (now, now + 60_000, asset, symbol, quote.venue, market, direction, reference, stop, target, risk,
              rationale, regime[0], now, rationale, margin, leverage, pct)).lastrowid
        audit(db, now, "USER", "MANUAL_ORDER_SUBMITTED", "proposal", ident, "Discretionary paper order queued",
              symbol=symbol, market_type=market, direction=direction, note=rationale, sizing_mode=sizing,
              requested_margin_usd=requested_margin, risk_pct=risk, leverage=leverage, margin_mode=margin,
              stop_loss=stop, take_profit=target, trailing_stop_pct=pct, tp1=tp1)
        return dict(proposal(db, ident))


SEASON_BALANCE = (100.0, 10_000_000.0)


def season_view(db, ident):
    cursor = db.execute("SELECT * FROM paper_seasons WHERE id=?", (ident,))
    return dict(zip([column[0] for column in cursor.description], cursor.fetchone()))


def start_new_season(db, now, payload):
    """Archive the active paper season and start a fresh account. History is kept, never deleted."""
    from .status import trade_stats

    if type(payload) is not dict or set(payload) - {"name", "starting_balance_usd", "note"}:
        raise ValueError("JSON object may only contain name, starting_balance_usd and note")
    name = payload.get("name")
    if not isinstance(name, str) or not 1 <= len(name.strip()) <= 80 or any(ord(c) < 32 for c in name):
        raise ValueError("Season name must be 1 to 80 characters")
    name = name.strip()
    balance = payload.get("starting_balance_usd")
    if type(balance) not in (int, float) or not math.isfinite(balance) or not SEASON_BALANCE[0] <= balance <= SEASON_BALANCE[1]:
        raise ValueError("Starting balance must be from $100 to $10,000,000")
    message = note(payload)
    with transaction(db):
        old = active_season(db)
        if old is None:
            raise Conflict("This database has no paper seasons yet. Restart the engine to migrate it.")
        if db.execute("SELECT 1 FROM paper_positions WHERE status='OPEN' LIMIT 1").fetchone():
            raise Conflict("Close every open paper trade before starting a new season.")
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='pending_orders'").fetchone() and db.execute(
                "SELECT 1 FROM pending_orders WHERE status='WORKING' LIMIT 1").fetchone():
            raise Conflict("Cancel your working Limit and Stop Entry orders before starting a new season.")
        if db.execute("SELECT 1 FROM trade_proposals WHERE status='APPROVED' LIMIT 1").fetchone():
            raise Conflict("An approved order is still queued. Wait for it to fill or expire first.")
        if db.execute("SELECT 1 FROM position_close_requests WHERE status='CLOSE_REQUESTED' LIMIT 1").fetchone():
            raise Conflict("A close request is still pending. Wait for it to finish first.")
        account = desk_account(db)
        stats = trade_stats(db, 0, 253_402_300_799_999, old["id"])  # every trade in the season
        drawdown = db.execute("SELECT max_drawdown_pct FROM paper_risk_state WHERE singleton=1").fetchone()
        db.execute("""
            UPDATE paper_seasons SET ended_ts_ms=?,ending_balance_usd=?,ending_equity_usd=?,net_pnl_usd=?,
                max_drawdown_pct=?,trades_closed=?,win_rate_pct=?,profit_factor=? WHERE id=?
        """, (max(now, old["started_ts_ms"]), account.balance, account.equity,
              account.equity - old["starting_balance_usd"], drawdown[0] if drawdown else None, stats["trades"],
              stats["win_rate_pct"] if stats["trades"] else None, stats["profit_factor"], old["id"]))
        number = old["season_number"] + 1
        ident = db.execute("""
            INSERT INTO paper_seasons(season_number,name,started_ts_ms,starting_balance_usd,note)
            VALUES (?,?,?,?,?)
        """, (number, name, now, float(balance), message)).lastrowid
        db.execute("""
            INSERT INTO paper_risk_state (singleton,peak_equity_usd,halted_ts_ms,max_drawdown_pct)
            VALUES (1,?,NULL,0) ON CONFLICT(singleton) DO UPDATE SET peak_equity_usd=excluded.peak_equity_usd,
                halted_ts_ms=NULL,max_drawdown_pct=0
        """, (float(balance),))
        if has_soft_pause(db):
            db.execute("UPDATE paper_risk_state SET soft_pause_reason=NULL,soft_pause_ts_ms=NULL WHERE singleton=1")
        db.execute("""
            INSERT INTO paper_equity_ledger(ts_ms,event_type,balance_usd,equity_usd,open_positions_count,
                drawdown_pct,note,season_id) VALUES (?,'INIT',?,?,0,0,?,?)
        """, (now, float(balance), float(balance), f"season {number} start", ident))
        before = settings(db, now)["execution_mode"]
        db.execute("""
            UPDATE runtime_settings SET value_json='"MANUAL"',updated_ts_ms=?,updated_by='USER'
            WHERE key='execution_mode'
        """, (now,))
        archived, active = season_view(db, old["id"]), season_view(db, ident)
        audit(db, now, "USER", "SEASON_STARTED", "season", ident, f"Started {name}", archived_season_id=old["id"],
              starting_balance_usd=float(balance), previous_execution_mode=before, note=message,
              archived_net_pnl_usd=archived["net_pnl_usd"], archived_trades=archived["trades_closed"])
    return {"archived_season": archived, "active_season": active}


ALERT_SYMBOL = re.compile(r"[A-Z0-9^.=_-]{1,20}")
MAX_ACTIVE_ALERTS = 50


def create_alert(db, now, payload):
    if type(payload) is not dict or set(payload) - {"symbol", "market_type", "condition", "target_price", "note"}:
        raise ValueError("JSON object may only contain symbol, market_type, condition, target_price and note")
    symbol = payload.get("symbol")
    if not isinstance(symbol, str) or not ALERT_SYMBOL.fullmatch(symbol):
        raise ValueError("symbol must be 1 to 20 characters of A-Z, 0-9 or ^.=_-")
    market = payload.get("market_type")
    if market not in {"spot", "perp", "equity_sim"}:
        raise ValueError("market_type must be spot, perp or equity_sim")
    condition = payload.get("condition")
    if condition not in {"ABOVE", "BELOW"}:
        raise ValueError("condition must be ABOVE or BELOW")
    target = payload.get("target_price")
    if type(target) not in (int, float) or not math.isfinite(target) or not 0 < target <= 1e12:
        raise ValueError("target_price must be a positive number")
    text = payload.get("note", "")
    if not isinstance(text, str) or len(text) > 200 or "\x00" in text:
        raise ValueError("note must be text up to 200 characters")
    with transaction(db):
        if db.execute("SELECT count(*) FROM price_alerts WHERE status='ACTIVE'").fetchone()[0] >= MAX_ACTIVE_ALERTS:
            raise Conflict(f"You already have {MAX_ACTIVE_ALERTS} active alerts. Cancel one first.")
        ident = db.execute("""
            INSERT INTO price_alerts(symbol,market_type,condition,target_price,note,created_ts_ms)
            VALUES (?,?,?,?,?,?)
        """, (symbol, market, condition, float(target), text, now)).lastrowid
        audit(db, now, "USER", "PRICE_ALERT_CREATED", "price_alert", ident, f"{symbol} {condition.lower()} {target:g}",
              symbol=symbol, market_type=market, condition=condition, target_price=float(target), note=text)
        return alert_view(db, ident)


def cancel_alert(db, now, ident):
    with transaction(db):
        row = db.execute("SELECT status FROM price_alerts WHERE id=?", (ident,)).fetchone()
        if row is None:
            raise KeyError("Unknown price alert.")
        if row[0] != "ACTIVE":
            raise Conflict("Only active alerts can be cancelled.")
        db.execute("UPDATE price_alerts SET status='CANCELLED',cancelled_ts_ms=? WHERE id=?", (now, ident))
        audit(db, now, "USER", "PRICE_ALERT_CANCELLED", "price_alert", ident, "Price alert cancelled")
        return alert_view(db, ident)


def alert_view(db, ident):
    cursor = db.execute("SELECT * FROM price_alerts WHERE id=?", (ident,))
    return dict(zip([column[0] for column in cursor.description], cursor.fetchone()))


def alert_rows(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='price_alerts'").fetchone():
        return None
    cursor = db.execute("""
        SELECT * FROM (SELECT * FROM price_alerts WHERE status='ACTIVE' ORDER BY created_ts_ms DESC,id DESC)
        UNION ALL
        SELECT * FROM (SELECT * FROM price_alerts WHERE status<>'ACTIVE'
                       ORDER BY COALESCE(triggered_ts_ms,cancelled_ts_ms) DESC,id DESC LIMIT 25)
    """)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor]
