"""Resting Limit / Stop-Entry paper orders and first-take-profit (TP1) terms. Paper only."""
import math

from .desk import (MANUAL_FIELDS, TP1_FIELDS, Conflict, audit, equity_is_fresh, manual_instrument, margin_inputs,
                   market_tp1, note, number, proposal, settings, tp1_terms, trailing_pct)
from .models import synthetic_quote
from .paper import (PAPER_LIMIT_DEFAULTS, STOP_LIQUIDATION_ERROR, active_season, desk_account, order_reserved,
                    quote_is_fresh, records, reserved_margin, size_trade, transaction)
from .radar_feeds import save_equity
from .strategies.base import Idea

ORDER_TYPES = ("MARKET", "LIMIT", "STOP_ENTRY")
ORDER_FIELDS = {"order_type", "trigger_price", "ttl_hours"} | TP1_FIELDS
APPROVE_FIELDS = {"risk_pct", "margin_usd", "stop_loss", "take_profit", "note", "leverage", "margin_mode",
                  "trailing_stop_pct"}
MAX_WORKING = 10
DEFAULT_TTL_HOURS = 24
HOUR_MS = 3_600_000
LABEL = {"LIMIT": "Limit", "STOP_ENTRY": "Stop Entry"}


def order_type(payload):
    kind = payload.get("order_type", "MARKET")
    if kind not in ORDER_TYPES:
        raise ValueError("order_type must be MARKET, LIMIT or STOP_ENTRY")
    return kind


def is_conditional(payload):
    return isinstance(payload, dict) and payload.get("order_type", "MARKET") in {"LIMIT", "STOP_ENTRY"}


def approval_tp1(db, ident):
    """The TP1 terms the operator attached to a market approval or manual order, if any."""
    row = db.execute("""
        SELECT json_extract(details_json,'$.tp1') FROM audit_log
        WHERE entity_type='proposal' AND entity_id=? AND event_type IN ('PROPOSAL_APPROVED','MANUAL_ORDER_SUBMITTED')
          AND actor='USER' ORDER BY id DESC LIMIT 1
    """, (ident,)).fetchone()
    if not row or row[0] is None:
        return None
    import json

    return json.loads(row[0])


def order_view(db, ident):
    cursor = db.execute("SELECT * FROM pending_orders WHERE id=?", (ident,))
    return dict(zip([column[0] for column in cursor.description], cursor.fetchone()))


def order_rows(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='pending_orders'").fetchone():
        return None
    cursor = db.execute("""
        SELECT * FROM (SELECT * FROM pending_orders WHERE status='WORKING' ORDER BY created_ts_ms,id)
        UNION ALL
        SELECT * FROM (SELECT * FROM pending_orders WHERE status<>'WORKING' ORDER BY resolved_ts_ms DESC,id DESC LIMIT 25)
    """)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor]


def place_conditional(db, now, payload, sample, paper_config=None, *, proposal_id=None):
    """Rest a Limit (pullback) or Stop-Entry (breakout) paper order and reserve its margin."""
    if type(payload) is not dict:
        raise ValueError("Expected a JSON object.")
    kind = order_type(payload)
    if kind == "MARKET":
        raise ValueError("Use order_type LIMIT or STOP_ENTRY for a resting order.")
    base = {key: value for key, value in payload.items() if key not in ORDER_FIELDS}
    limits = {**PAPER_LIMIT_DEFAULTS, **(paper_config or {})}
    trigger = number(payload, "trigger_price", None, 1e-12, 1e12)
    ttl = payload.get("ttl_hours", DEFAULT_TTL_HOURS)
    if type(ttl) is not int or not 1 <= ttl <= 168:
        raise ValueError("ttl_hours must be a whole number from 1 to 168")
    with transaction(db):
        current = settings(db, now)
        maximum = min(limits["max_risk_pct"], 1.0)
        account = desk_account(db)
        equity = account.equity if account else 0.0
        reserved = reserved_margin(db) + order_reserved(db)
        available = max(0, equity * limits["max_portfolio_notional_x"] - reserved)
        requested_margin = None
        if proposal_id is not None:
            if set(base) - APPROVE_FIELDS:
                raise ValueError("JSON object contains unexpected fields")
            row = proposal(db, proposal_id)
            if row["status"] != "PENDING" or row["expires_ts_ms"] - now < 5_000:
                raise Conflict("proposal is no longer pending")
            symbol, market, direction = row["symbol"], row["market_type"], row["direction"]
            stop = number(base, "stop_loss", row["stop_loss"], 1e-12, 1e12)
            target = number(base, "take_profit", row["take_profit"], 1e-12, 1e12)
            if "margin_usd" in base:
                if "risk_pct" in base:
                    raise ValueError("Choose Risk % or Margin $, not both")
                requested_margin = number(base, "margin_usd", None, 10, available)
                risk = None
            else:
                risk = number(base, "risk_pct", min(row["suggested_risk_pct"], maximum), .0001, maximum)
            pct = trailing_pct(base) if "trailing_stop_pct" in base else row["trailing_stop_pct"]
        else:
            if set(base) - MANUAL_FIELDS:
                raise ValueError("JSON object contains unexpected fields")
            symbol, market = manual_instrument(base)
            direction = base.get("direction")
            if direction not in ("LONG", "SHORT") or (direction == "SHORT" and market == "spot"):
                raise ValueError("Spot paper orders support Long only." if market == "spot" else "Choose Long or Short.")
            stop = number(base, "stop_loss", None, 1e-12, 1e12)
            target = number(base, "take_profit", None, 1e-12, 1e12)
            sizing = base.get("sizing_mode")
            if sizing == "RISK_PCT" and "margin_usd" not in base:
                risk = number(base, "risk_pct", None, .0001, maximum)
            elif sizing == "MARGIN_USD" and "risk_pct" not in base:
                requested_margin = number(base, "margin_usd", None, 10, available)
                risk = None
            else:
                raise ValueError("Choose Risk % or Margin $, and provide the matching amount.")
            pct = trailing_pct(base)
        leverage, margin = margin_inputs(base, current if market == "perp" else {})
        if market != "perp":
            if leverage != 1:
                raise ValueError("only perpetual paper trades support leverage above 1x")
            margin = "CROSS"
        message = note(base)

        # Desk guards that hold at placement; the fill re-checks every live limit.
        if current["execution_mode"] == "PAUSED":
            raise Conflict("execution is paused")
        if db.execute("SELECT 1 FROM paper_risk_state WHERE singleton=1 AND halted_ts_ms IS NOT NULL").fetchone():
            raise Conflict("paper drawdown circuit breaker is latched")
        if db.execute("SELECT count(*) FROM pending_orders WHERE status='WORKING'").fetchone()[0] >= MAX_WORKING:
            raise Conflict(f"You already have {MAX_WORKING} working orders. Cancel one first.")
        if db.execute("SELECT 1 FROM paper_positions WHERE status='OPEN' AND symbol=?", (symbol,)).fetchone():
            raise Conflict(f"open position already exists for {symbol}")
        if db.execute("SELECT 1 FROM pending_orders WHERE status='WORKING' AND symbol=?", (symbol,)).fetchone():
            raise Conflict(f"a working order already exists for {symbol}")
        if db.execute("SELECT 1 FROM trade_proposals WHERE symbol=? AND status='APPROVED' AND id IS NOT ?",
                      (symbol, proposal_id)).fetchone():
            raise Conflict(f"an approved paper order already exists for {symbol}")

        # The trigger side is judged against the price you would trade at right now.
        if market == "equity_sim":
            if sample is None or sample.equity is None or not equity_is_fresh(sample.equity, now):
                raise Conflict("No fresh price is available to place this order against.")
        elif (sample is None or sample.quote.is_delayed
              or not quote_is_fresh(sample.quote, now, limits["max_quote_age_ms"])):
            raise Conflict("No fresh price is available to place this order against.")
        quote = sample.quote
        if (quote.symbol, quote.market_type) != (symbol, market):
            raise Conflict("The quote does not match the order.")
        sign = 1 if direction == "LONG" else -1
        touch = quote.ask if sign == 1 else quote.bid
        if kind == "LIMIT" and sign * (trigger - touch) >= 0:
            raise ValueError("A Limit (pullback) entry must be " + ("below" if sign == 1 else "above")
                             + f" the current price ({touch:.10g}).")
        if kind == "STOP_ENTRY" and sign * (trigger - touch) <= 0:
            raise ValueError("A Stop Entry (breakout) must be " + ("above" if sign == 1 else "below")
                             + f" the current price ({touch:.10g}).")
        if sign * (trigger - stop) <= 0:
            raise ValueError("Stop Loss must be on the protective side of the entry price.")
        if sign * (target - trigger) <= 0:
            raise ValueError("Take Profit must be on the profit side of the entry price.")
        tp1 = tp1_terms(payload, sign, trigger, target)

        # Size at the trigger to reserve margin, using the same rules the fill will use.
        at_trigger = synthetic_quote(symbol, quote.venue, market, trigger, 0, now, 0)
        order, reason = size_trade(at_trigger, Idea(direction, trigger, stop, target, 0, ""), equity, limits, reserved,
                                   risk_pct=risk, leverage=leverage, margin_mode=margin,
                                   target_margin_usd=requested_margin, fill_price=trigger if kind == "LIMIT" else None)
        if reason in {STOP_LIQUIDATION_ERROR, "LIQUIDATION_BEFORE_ENTRY"}:
            raise ValueError(STOP_LIQUIDATION_ERROR)
        if reason == "BRACKET_NOT_EXECUTABLE":
            raise ValueError("The stop or target is not executable from the entry price.")
        if reason:
            raise Conflict("Paper account guard blocked this order: " + reason)
        _, entry, fee, _, used, liq = order
        reservation = used + fee
        if not math.isfinite(reservation) or reservation < 0:
            raise Conflict("Could not size this order.")
        regime = db.execute("SELECT id FROM regime_snapshots ORDER BY ts_ms DESC,id DESC LIMIT 1").fetchone()
        if not regime:
            raise Conflict("The paper desk is waiting for a market regime snapshot.")
        expires = now + ttl * HOUR_MS
        if proposal_id is None:
            if sample.equity is not None:
                save_equity(db, sample.equity)
            asset = "crypto" if market != "equity_sim" else "commodity" if symbol in {"GLD", "USO"} else "equity"
            rationale = message or f"Manual {LABEL[kind]} order"
            proposal_id = db.execute("""
                INSERT INTO trade_proposals(created_ts_ms,expires_ts_ms,status,execution_origin,asset_class,symbol,venue,
                    market_type,direction,trigger_type,catalyst_score,technical_score,macro_score,composite_score,
                    ref_price,gap_pct,gap_warning,stop_loss,take_profit,suggested_risk_pct,rationale,regime_snapshot_id,
                    decided_ts_ms,decision_note,margin_mode,leverage,trailing_stop_pct)
                VALUES (?,?,'APPROVED','DISCRETIONARY',?,?,?,?,?,'MANUAL',0,0,0,0,?,0,0,?,?,?,?,?,?,'',?,?,?)
            """, (now, expires, asset, symbol, quote.venue, market, direction, trigger, stop, target,
                  risk if risk is not None else maximum, rationale, regime[0], now, margin, leverage, pct)).lastrowid
        else:
            db.execute("""
                UPDATE trade_proposals SET status='APPROVED',execution_origin='MANUAL',decided_ts_ms=?,
                    suggested_risk_pct=?,stop_loss=?,take_profit=?,margin_mode=?,leverage=?,trailing_stop_pct=?
                WHERE id=?
            """, (now, risk if risk is not None else row["suggested_risk_pct"], stop, target, margin, leverage, pct,
                  proposal_id))
        season = active_season(db)
        ident = db.execute("""
            INSERT INTO pending_orders(proposal_id,season_id,created_ts_ms,expires_ts_ms,order_type,symbol,venue,
                market_type,direction,trigger_price,stop_loss,take_profit,tp1_price,tp1_close_pct,auto_breakeven_on_tp1,
                trailing_stop_pct,sizing_mode,risk_pct,requested_margin_usd,margin_mode,leverage,reserved_margin_usd,note)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (proposal_id, season["id"] if season else 1, now, expires, kind, symbol, quote.venue, market, direction,
              float(trigger), float(stop), float(target), tp1 and tp1["tp1_price"], tp1 and tp1["tp1_close_pct"],
              int(bool(tp1 and tp1["auto_breakeven_on_tp1"])), pct,
              "MARGIN_USD" if requested_margin is not None else "RISK_PCT", risk, requested_margin, margin, leverage,
              reservation, message)).lastrowid
        db.execute("UPDATE trade_proposals SET decision_note=? WHERE id=?",
                   (f"Working {kind} order #{ident}", proposal_id))
        audit(db, now, "USER", "ORDER_PLACED", "order", ident,
              f"{LABEL[kind]} {direction.lower()} {symbol} at {trigger:.10g}", proposal_id=proposal_id,
              order_type=kind, trigger_price=trigger, stop_loss=stop, take_profit=target, tp1=tp1, risk_pct=risk,
              requested_margin_usd=requested_margin, leverage=leverage, margin_mode=margin,
              reserved_margin_usd=reservation, estimated_entry=entry, estimated_liquidation=liq,
              current_price=touch, expires_ts_ms=expires, note=message)
        return order_view(db, ident)


def resolve_proposal(db, now, order, status, note_text):
    if order["proposal_id"] is not None:
        db.execute("""
            UPDATE trade_proposals SET status=?,decided_ts_ms=?,decision_note=? WHERE id=? AND status='APPROVED'
        """, (status, now, note_text, order["proposal_id"]))


def cancel_order(db, now, ident):
    with transaction(db):
        found = records(db, "SELECT * FROM pending_orders WHERE id=?", (ident,))
        if not found:
            raise KeyError("Unknown order.")
        order = dict(found[0])
        if order["status"] != "WORKING":
            raise Conflict("Only working orders can be cancelled.")
        db.execute("""
            UPDATE pending_orders SET status='CANCELLED',resolved_ts_ms=?,result_note='Cancelled by you' WHERE id=?
        """, (max(now, order["created_ts_ms"]), ident))
        resolve_proposal(db, now, order, "REJECTED", f"Working order #{ident} cancelled")
        audit(db, now, "USER", "ORDER_CANCELLED", "order", ident, "Working order cancelled",
              proposal_id=order["proposal_id"], released_margin_usd=order["reserved_margin_usd"])
        return order_view(db, ident)
