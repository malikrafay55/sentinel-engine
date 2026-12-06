import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import aiohttp
from aiohttp import ClientSession, ClientTimeout, web

from . import charts
from .auto_explain import auto_activity, explain_event
from .calendar import calendar_status, guarded_event
from .desk import (Conflict, alert_rows, audit, cancel_alert, create_alert, flatten_all, soft_pause, start_new_season, OrderQuote, control, equity_is_fresh, equity_order_quote, equity_sample,
                   instrument, manual_instrument, persisted_crypto_quote, settings, submit_manual)
from .integrations import (active_symbols, audit_management, credentials_for, edit_integration, get_row, legacy_env,
                           read_secrets, secrets_path, snapshot_integrations, test_connection)
from .models import utc_ms
from .journal import auto_readiness, calibration, execution_quality, has_journal, update_journal
from .market_intel import cached_market_intel
from .graduation import evaluate_graduation
from .reconcile import reconciliation_view
from .learner import learning_view
from .watchdog import database_path, sampled_storage_stats, watchdog_view
from .orders import cancel_order, is_conditional, order_rows, place_conditional
from .outcomes import outcome_summary, simulate_calibration
from .radar_feeds import CORE, CORE_PERPS, FEED_ERRORS, fetch_equity, fetch_live_perp_quote, funding_scanner
from .paper import (MAINTENANCE_MARGIN_RATE, PAPER_LIMIT_DEFAULTS, active_season, has_active_desk, has_tp1, margin_metrics,
                    order_reserved,
                    period_loss_pct,
                    records, transaction)
from .signal_rules import indicator_change, indicator_views, indicators, recorded_breakdown
from .status import snapshot as paper_snapshot, trade_stats

LOG = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[1] / "web"
POSITION = (
    "id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,direction,status,"
    "qty,entry_price,stop_loss,take_profit,opened_ts_ms,closed_ts_ms,exit_price,exit_reason,"
    "gross_pnl_usd,fees_usd,funding_usd,net_pnl_usd,unrealized_pnl_usd"
)
SIGNAL = (
    "id,ts_ms,strategy_name,strategy_version,symbol,venue,market_type,direction,status,"
    "entry_ref_price,stop_loss,take_profit,confidence,rationale,regime_snapshot_id,"
    "rejection_reason,trigger_close_ts_ms"
)
LEGACY_CRYPTO = "symbol,venue,market_type,bid,ask,spread_bps,funding_rate,mark_price,received_ts_ms,is_delayed"
CRYPTO = LEGACY_CRYPTO + ",bid_size,ask_size,source_ts_ms"
MACRO = "symbol,asset_class,source,price,change_pct,is_delayed,staleness_sec,source_ts_ms,received_ts_ms"
CACHE_HEADERS = {"Cache-Control": "no-cache"}


def read_only(path, query):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
        db.execute("PRAGMA busy_timeout=5000")
        db.execute("PRAGMA query_only=ON")
        deadline = time.monotonic() + 1.5
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        db.execute("BEGIN")
        return query(db)


def rows(db, sql, params=()):
    return [dict(row) for row in records(db, sql, params)]


def indexed_values(db, table, column, symbol=None):
    # Jump between groups using the leading columns of the Phase 1 indexes.
    # Identifiers are fixed by the two callers, never supplied by HTTP.
    prefix = "symbol=? AND " if symbol is not None else ""
    bound = (symbol,) if symbol is not None else ()
    item = db.execute(f"""
        SELECT {column} FROM {table} WHERE {prefix}{column} IS NOT NULL
        ORDER BY {column} LIMIT 1
    """, bound).fetchone()
    while item:
        yield item[0]
        item = db.execute(f"""
            SELECT {column} FROM {table} WHERE {prefix}{column}>?
            ORDER BY {column} LIMIT 1
        """, (*bound, item[0])).fetchone()


def market_tape(db, *, include_depth=False, now=None):
    deltas = {}
    if now is not None and db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='core_perp_deltas'").fetchone():
        deltas = dict(db.execute(
            "SELECT symbol,day_change_pct FROM core_perp_deltas WHERE received_ts_ms BETWEEN ? AND ?",
            (now - 120_000, now),
        ))
    columns = CRYPTO if include_depth else LEGACY_CRYPTO
    crypto = []
    for symbol in indexed_values(db, "crypto_quotes", "symbol"):
        venues = list(indexed_values(db, "crypto_quotes", "venue", symbol))
        for market in ("perp", "spot"):
            candidates = [
                row for venue in venues for row in rows(db, f"""
                    SELECT id,{columns} FROM crypto_quotes
                    WHERE symbol=? AND venue=? AND market_type=?
                    ORDER BY received_ts_ms DESC,id DESC LIMIT 1
                """, (symbol, venue, market))
            ]
            if candidates:
                latest = max(candidates, key=lambda row: (row["received_ts_ms"], row["id"]))
                latest.pop("id")
                if symbol in deltas:
                    latest["day_change_pct"] = deltas[symbol]
                crypto.append(latest)
    macro = []
    for symbol in indexed_values(db, "macro_quotes", "symbol"):
        candidates = [
            row for source in indexed_values(db, "macro_quotes", "source", symbol)
            for row in rows(db, f"""
                SELECT id,{MACRO} FROM macro_quotes WHERE symbol=? AND source=?
                ORDER BY received_ts_ms DESC,id DESC LIMIT 1
            """, (symbol, source))
        ]
        if candidates:
            latest = max(candidates, key=lambda row: (row["received_ts_ms"], row["id"]))
            latest.pop("id")
            macro.append(latest)
    return {"crypto": crypto, "macro": macro}


def equity_curve(db, now=None, season_id=None):
    cutoff = (utc_ms() if now is None else now) - 86_400_000
    scope = "" if season_id is None else " AND season_id=?"
    params = () if season_id is None else (season_id,)
    # Spend the point budget on marks only. Retain every discrete event even
    # when the event count alone eventually exceeds the normal payload budget.
    return rows(db, f"""
        WITH events AS MATERIALIZED (
            SELECT id,ts_ms,event_type,balance_usd,equity_usd,drawdown_pct
            FROM paper_equity_ledger WHERE event_type<>'MARK'{scope}
        ), mark_buckets AS (
            SELECT MAX(ts_ms) AS latest
            FROM paper_equity_ledger WHERE event_type='MARK'{scope}
            GROUP BY ts_ms>=?, ts_ms / CASE WHEN ts_ms>=? THEN 900000 ELSE 3600000 END
            ORDER BY latest DESC
            LIMIT (SELECT MAX(0,720-count(*)) FROM events)
        ), curve AS (
            SELECT * FROM events
            UNION ALL
            SELECT l.id,l.ts_ms,l.event_type,l.balance_usd,l.equity_usd,l.drawdown_pct
            FROM mark_buckets h JOIN paper_equity_ledger l ON l.id=(
                SELECT MAX(id) FROM paper_equity_ledger WHERE event_type='MARK' AND ts_ms=h.latest{scope}
            )
        )
        SELECT ts_ms,event_type,balance_usd,equity_usd,drawdown_pct
        FROM curve ORDER BY ts_ms,id
    """, (*params, *params, cutoff, cutoff, *params))


BENCH_MAX_POINTS = 400


def _thin(points):
    if len(points) <= BENCH_MAX_POINTS:
        return points
    step = len(points) / (BENCH_MAX_POINTS - 1)
    return [points[round(i * step)] for i in range(BENCH_MAX_POINTS - 1)] + [points[-1]]


def benchmark_series(db, start, end):
    """Raw benchmark data inside [start, end]: BTC closes, SPY session prices, and cumulative shadow R."""
    fine = end - start <= 2 * 86_400_000
    interval = "15m" if fine else "1h"
    bucket = 900_000 if fine else 3_600_000
    btc = []
    for choice in dict.fromkeys((interval, "1h")):  # Fall back to hourly bars when 15m ones are missing.
        btc = db.execute("""
            SELECT close_ts_ms, close FROM ohlcv_bars WHERE symbol='BTCUSDT' AND interval=? AND is_closed=1
              AND close_ts_ms BETWEEN ? AND ?
              AND market_type=(SELECT market_type FROM ohlcv_bars WHERE symbol='BTCUSDT' AND interval=?
                               ORDER BY market_type='spot' DESC LIMIT 1)
            ORDER BY close_ts_ms
        """, (choice, start, end, choice)).fetchall()
        if len(btc) >= 2:
            break
    spy = {}
    for ts, price in db.execute("""
        SELECT source_ts_ms, price FROM equity_quotes WHERE symbol='SPY' AND market_state<>'CLOSED'
          AND source_ts_ms BETWEEN ? AND ? ORDER BY source_ts_ms, id
    """, (start, end)):
        spy[ts // bucket] = (ts, price)
    shadow, total = [], 0.0
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='proposal_outcomes'").fetchone():
        from .outcomes import SIM_DEFAULTS, _net_r

        for row in records(db, """
            SELECT ref_price,stop_loss,take_profit,hypothetical_outcome,eval_24h_pct,resolved_ts_ms FROM proposal_outcomes
            WHERE hypothetical_outcome<>'OPEN' AND resolved_ts_ms BETWEEN ? AND ? ORDER BY resolved_ts_ms, proposal_id
        """, (start, end)):
            value = _net_r(row, SIM_DEFAULTS["cost_bps_roundtrip"])
            if value is not None:
                total += value
                shadow.append((row["resolved_ts_ms"], total))
    return {"btc": list(btc), "spy": sorted(spy.values()), "shadow_radar": shadow}


def benchmark_curves(db, equity_points):
    """Benchmarks rebased to the first equity point so every line starts at the same dollar value.

    BTC and SPY scale with price; the shadow radar adds 1% of starting equity per R (one idea at 1% risk).
    A series with fewer than 2 real points in the window is an empty list, never filled in.
    """
    points = [p for p in equity_points if p.get("ts_ms") is not None and p.get("equity_usd") is not None]
    empty = {"btc": [], "spy": [], "shadow_radar": []}
    if not points:
        return empty
    start, end, base = points[0]["ts_ms"], points[-1]["ts_ms"], points[0]["equity_usd"]
    raw = benchmark_series(db, start, end)
    out = {}
    for key in ("btc", "spy"):
        series = [(ts, price) for ts, price in raw[key] if price and price > 0]
        out[key] = _thin([{"ts_ms": ts, "raw": price, "value": base * price / series[0][1]} for ts, price in series]
                         ) if len(series) >= 2 else []
    shadow = raw["shadow_radar"]
    out["shadow_radar"] = _thin([{"ts_ms": ts, "raw": r, "value": base * (1 + .01 * (r - shadow[0][1]))}
                                 for ts, r in shadow]) if len(shadow) >= 2 else []
    return out


def trade_shape(db):
    has_radar = bool(db.execute("SELECT 1 FROM sqlite_schema WHERE name='runtime_settings'").fetchone())
    has_leverage = has_radar and bool(db.execute(
        "SELECT 1 FROM sqlite_schema WHERE name='proposal_outcomes'").fetchone())
    active_desk = has_active_desk(db)
    trade_columns = POSITION
    if active_desk:
        trade_columns += ",trailing_stop_pct,peak_favorable_price,realized_partial_pnl_usd"
    if has_tp1(db):
        trade_columns += ",tp1_price,tp1_close_pct,tp1_hit,auto_breakeven_on_tp1"
    if has_leverage:
        trade_columns += ",margin_mode,leverage,margin_used_usd,liquidation_price"
    journal = has_journal(db)
    if journal:
        trade_columns += (",approval_to_fill_ms,ref_to_fill_drift_bps,entry_quote_source,entry_quote_age_ms,"
                          "journal_tags_json,journal_note")
    if has_radar:
        trade_columns += """, (SELECT l.equity_usd FROM paper_equity_ledger l
            WHERE l.ts_ms=p.opened_ts_ms AND l.position_id=p.id AND l.event_type='OPEN'
            ORDER BY l.id LIMIT 1) AS equity_at_open_usd"""
    return has_radar, has_leverage, active_desk, journal, trade_columns


JOURNAL_LIMIT = 500


def journal_trades(db, scope, season_id=None):
    """Closed trades for the Journal: the active season (default), one past season, or all time."""
    if scope not in {"season", "all"}:
        raise ValueError("scope must be season or all")
    season = active_season(db)
    if scope == "season":
        if season_id is None:
            season_id = season["id"] if season else None
        elif not db.execute("SELECT 1 FROM paper_seasons WHERE id=?", (season_id,)).fetchone():
            raise KeyError("unknown season")
    else:
        season_id = None
    _, _, active_desk, journal, columns = trade_shape(db)
    if season is not None:
        columns += ",season_id"
    trades = rows(db, f"""
        SELECT {columns} FROM paper_positions p WHERE status='CLOSED'
        {"AND season_id=?" if season_id is not None else ""}
        ORDER BY closed_ts_ms DESC,id DESC LIMIT ?
    """, ((season_id,) if season_id is not None else ()) + (JOURNAL_LIMIT,))
    for trade in trades:
        if journal:
            trade["journal_tags"] = json.loads(trade.pop("journal_tags_json"))
        trade["partials"] = rows(db, """
            SELECT id,ts_ms,close_pct,qty_closed,exit_price,net_pnl_usd FROM position_partials
            WHERE position_id=? ORDER BY ts_ms,id
        """, (trade["id"],)) if active_desk else []
    return {"scope": scope, "season_id": season_id, "limit": JOURNAL_LIMIT, "trades": trades}


def portfolio_exposure(db, positions, tape):
    mids = {(q["symbol"], q["market_type"]): (q["bid"] + q["ask"]) / 2
            for q in tape.get("crypto", []) if q.get("bid") is not None and q.get("ask") is not None}
    long_usd = short_usd = 0.0
    longs = shorts = 0
    for position in positions:
        price = mids.get((position["symbol"], position["market_type"]))
        if price is None and position["market_type"] == "equity_sim":
            row = db.execute("SELECT price FROM equity_quotes WHERE symbol=? ORDER BY received_ts_ms DESC,id DESC LIMIT 1",
                             (position["symbol"],)).fetchone()
            price = row[0] if row else None
        notional = position["qty"] * (price if price is not None else position["entry_price"])
        crypto = position["market_type"] in {"spot", "perp"}
        if position["direction"] == "LONG":
            long_usd += notional
            longs += crypto
        else:
            short_usd += notional
            shorts += crypto
    return {"long_notional_usd": long_usd, "short_notional_usd": short_usd,
            "net_notional_usd": long_usd - short_usd, "gross_notional_usd": long_usd + short_usd,
            "open_crypto_longs": longs, "open_crypto_shorts": shorts}


def dashboard_snapshot(db, now, paper_config=None, secret_file=None, *, holidays=()):
    paper = paper_snapshot(db, signal_limit=0)
    account = {
        name: (paper["account"] or {}).get(name) for name in (
            "starting_balance_usd", "balance_usd", "equity_usd", "peak_equity_usd",
            "drawdown_pct", "max_drawdown_pct", "halted_ts_ms",
        )
    }
    season = active_season(db)
    season_id = season["id"] if season else None
    recent = trade_stats(db, now - 86_400_000 + 1, now, season_id)
    total = trade_stats(db, 0, now, season_id)
    account["scorecard"] = {
        "trades_24h": recent["trades"], "trades_total": total["trades"],
        "win_rate_pct": total["win_rate_pct"], "profit_factor": total["profit_factor"],
        "net_pnl_24h_usd": recent["net_pnl_usd"], "net_pnl_total_usd": total["net_pnl_usd"],
    }
    regimes = rows(db, """
        SELECT macro_state,vol_state,spx_change_pct,oil_change_pct,vix_level,dxy_change_pct,
               recent_macro_news_count,ts_ms,details_json
        FROM regime_snapshots ORDER BY ts_ms DESC,id DESC LIMIT 1
    """)
    regime = regimes[0] if regimes else None
    if regime is not None:
        regime["details"] = json.loads(regime.pop("details_json"))
    news = rows(db, """
        SELECT title,source,url,published_ts_ms,received_ts_ms,tags_json
        FROM news_items ORDER BY published_ts_ms DESC,id DESC LIMIT 30
    """)
    for story in news:
        story["tags"] = json.loads(story.pop("tags_json"))
    has_radar, has_leverage, active_desk, journal, trade_columns = trade_shape(db)
    position_columns = trade_columns
    if has_radar:
        position_columns += """, EXISTS(SELECT 1 FROM position_close_requests r
            WHERE r.position_id=p.id AND r.status='CLOSE_REQUESTED') AS close_requested"""
    dashboard = {
        "server_ts_ms": now, "account": account, "regime": regime,
        "market_tape": market_tape(db, include_depth=has_radar, now=now),
        "open_positions": rows(db, f"SELECT {position_columns} FROM paper_positions p WHERE status='OPEN' ORDER BY id"),
        "closed_positions": rows(db, f"""
            SELECT {trade_columns} FROM paper_positions p WHERE status='CLOSED'
{" AND season_id=?" if season_id is not None else ""}
            ORDER BY closed_ts_ms DESC,id DESC LIMIT 50
        """, () if season_id is None else (season_id,)),
        "signals": rows(db, f"SELECT {SIGNAL} FROM signals ORDER BY ts_ms DESC,id DESC LIMIT 50"),
        "equity_curve": equity_curve(db, now, season_id),
        "news": news, "feed_health": paper["feed_health"],
    }
    if season is not None:
        dashboard["active_season"] = season
        dashboard["seasons"] = rows(db, "SELECT * FROM paper_seasons ORDER BY season_number DESC")
    for position in dashboard["open_positions"] + dashboard["closed_positions"]:
        if journal:
            position["journal_tags"] = json.loads(position.pop("journal_tags_json"))
    if not has_radar:
        return dashboard
    for position in dashboard["open_positions"]:
        position["close_requested"] = bool(position["close_requested"])
        if active_desk:
            position["partials"] = rows(db, """
                SELECT id,ts_ms,close_pct,qty_closed,exit_price,net_pnl_usd FROM position_partials
                WHERE position_id=? ORDER BY ts_ms DESC,id DESC LIMIT 30
            """, (position["id"],))
    limits = {key: (paper_config or {}).get(key, default) for key, default in PAPER_LIMIT_DEFAULTS.items()}
    limits["taker_fee_bps"] = {**limits["taker_fee_bps"], "equity_sim": 0.0}
    dashboard["paper_limits"] = limits
    dashboard["settings"] = settings(db, now)
    if "daily_loss_limit_pct" in dashboard["settings"]:
        equity = account["equity_usd"]
        losses = period_loss_pct(db, now, equity) if equity is not None else {}
        reason, since = soft_pause(db)
        account.update(daily_loss_pct=losses.get("daily_loss_pct"), weekly_loss_pct=losses.get("weekly_loss_pct"),
                       soft_pause_reason=reason, soft_pause_ts_ms=since)
        dashboard["portfolio_exposure"] = portfolio_exposure(db, dashboard["open_positions"], dashboard["market_tape"])
    alerts = alert_rows(db)
    if alerts is not None:
        dashboard["price_alerts"] = alerts
    reconciliation = reconciliation_view(db)
    if reconciliation is not None:
        dashboard["reconciliation"] = reconciliation
    learning = learning_view(db, now)
    if learning is not None:
        dashboard["learning"] = learning
        dashboard["graduation"] = evaluate_graduation(db, now)
    view = watchdog_view(db)
    if view is not None:
        dashboard["watchdog"] = view
        path = database_path(db)
        dashboard["storage_stats"] = sampled_storage_stats(path, now) if path else None
        dashboard["benchmarks"] = benchmark_curves(db, dashboard["equity_curve"])
    funding = funding_scanner(db, now)
    if funding is not None:
        dashboard["funding_scanner"] = funding
        dashboard["market_intel"] = cached_market_intel(db, now)
    orders = order_rows(db)
    if orders is not None:
        dashboard["working_orders"] = orders
        account["reserved_order_margin_usd"] = order_reserved(db)
    if has_leverage:
        account["scorecard"].update(wins=total["wins"], losses=total["losses"])
        limits["maintenance_margin_rate"] = MAINTENANCE_MARGIN_RATE
        prices = {(q["symbol"], q["venue"]): q["mark_price"] or (q["bid"] + q["ask"]) / 2
                  for q in dashboard["market_tape"]["crypto"] if q["market_type"] == "perp" and not q["is_delayed"]}
        dashboard["account"].update(margin_metrics(dashboard["open_positions"], prices, dashboard["account"]["equity_usd"]))
        dashboard["outcome_summary"] = outcome_summary(db)
        dashboard["calibration"] = calibration(db)
    if journal:
        dashboard["execution_quality"] = execution_quality(db, account["starting_balance_usd"], season_id)
        dashboard["auto_readiness"] = auto_readiness(account, account["scorecard"], dashboard["feed_health"], now)
        for position in dashboard["closed_positions"]:
            position["partials"] = rows(db, """
                SELECT id,ts_ms,close_pct,qty_closed,exit_price,net_pnl_usd FROM position_partials
                WHERE position_id=? ORDER BY ts_ms,id
            """, (position["id"],)) if active_desk else []
        scan = rows(db, "SELECT ts_ms,checked_count,candidates_count FROM radar_scans ORDER BY ts_ms DESC,id DESC LIMIT 1")
        dashboard["last_scan"] = scan[0] if scan else None
        dashboard["proposal_mover_quotes"] = rows(db, """
            SELECT m.symbol,m.price,m.received_ts_ms FROM radar_crypto_movers m
            WHERE EXISTS (SELECT 1 FROM trade_proposals p WHERE p.symbol=m.symbol
                          AND p.market_type='perp' AND p.status='PENDING')
               OR EXISTS (SELECT 1 FROM paper_positions p WHERE p.symbol=m.symbol
                          AND p.market_type='perp' AND p.status='OPEN')
            ORDER BY m.symbol
        """)
    watchlist = active_symbols(db, "equity_watchlist", CORE)
    dashboard["equity_tape"] = [
        {**quote, "is_watchlist": symbol in watchlist} for symbol in indexed_values(db, "equity_quotes", "symbol")
        for quote in rows(db, """
            SELECT * FROM equity_quotes WHERE symbol=? ORDER BY received_ts_ms DESC,id DESC LIMIT 1
        """, (symbol,))
    ]
    dashboard["crypto_movers"] = rows(db, """
        SELECT * FROM radar_crypto_movers WHERE received_ts_ms>=? AND abs(day_change_pct)>=4
        ORDER BY abs(day_change_pct) DESC,symbol LIMIT 10
    """, (now-120_000,))
    dashboard["proposals"] = rows(db, """
        SELECT * FROM trade_proposals WHERE status='PENDING' ORDER BY created_ts_ms DESC,id DESC
    """) + rows(db, """
        SELECT * FROM trade_proposals WHERE status<>'PENDING' ORDER BY decided_ts_ms DESC,id DESC LIMIT 50
    """)
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='integrations'").fetchone():
        dashboard["integrations"] = snapshot_integrations(db, secret_file) if secret_file else []
        dashboard["indicators"] = indicator_views(db)
        guard = next(row for row in dashboard["indicators"] if row["key"] == "macro_event_guard")
        dashboard["macro_calendar"] = calendar_status(now, guard["params"]["window_minutes"], holidays=holidays)
        for proposal in dashboard["proposals"]:
            detail = db.execute("""
                SELECT details_json FROM audit_log
                WHERE entity_id=? AND entity_type='proposal' AND event_type='PROPOSAL_CREATED'
                ORDER BY id DESC LIMIT 1
            """, (proposal["id"],)).fetchone()
            proposal["indicator_breakdown"] = recorded_breakdown(json.loads(detail[0]), proposal["composite_score"]) if detail else []
    if journal and "execution_mode" in dashboard["settings"]:
        event, block_auto = None, False
        if "integrations" in dashboard:
            rule = indicators(db)["macro_event_guard"]
            event, block_auto = guarded_event(now, rule, holidays), rule["params"]["block_auto"]
        activity, decisions = auto_activity(
            db, now, dashboard["settings"], dashboard["proposals"], halted=account.get("halted_ts_ms") is not None,
            soft_pause=account.get("soft_pause_reason"), event=event, block_auto=block_auto)
        dashboard["auto_activity"] = activity
        for proposal in dashboard["proposals"]:
            proposal["auto_decision"] = decisions.get(proposal["id"])
    dashboard["audit_log"] = rows(db, "SELECT * FROM audit_log WHERE event_type <> 'TECHNICAL_SCAN' ORDER BY id DESC LIMIT 100")
    for event in dashboard["audit_log"]:
        event["details"] = json.loads(event.pop("details_json"))
        if event["entity_type"] == "proposal":
            event["explain"] = explain_event(event)
    return dashboard


def write_control(path, action, ident, payload, *, paper_config=None, quote=None):
    limits = {**PAPER_LIMIT_DEFAULTS, **(paper_config or {})}
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=rw", uri=True, timeout=5)) as db:
        db.execute("PRAGMA busy_timeout=5000")
        db.execute("PRAGMA foreign_keys=ON")
        if action == "manual":
            return submit_manual(db, utc_ms(), payload, quote, limits)
        if action == "freeze_baseline":
            from .performance import freeze_baseline

            return freeze_baseline(db, utc_ms(), payload)
        if action == "flatten":
            return flatten_all(db, utc_ms(), payload)
        if action == "season":
            return start_new_season(db, utc_ms(), payload)
        if action == "alert":
            return create_alert(db, utc_ms(), payload)
        if action in {"learning_run", "revision_activate", "revision_reject", "bucket_reset"}:
            from .learner import activate_revision, reject_revision, reset_bucket, run_learning_cycle

            if payload != {}:
                raise ValueError("Expected an empty request.")
            if action == "learning_run":
                return run_learning_cycle(db, utc_ms(), force=True) or {"status": "UNAVAILABLE"}
            if action == "revision_activate":
                return activate_revision(db, ident, utc_ms())
            if action == "revision_reject":
                return reject_revision(db, ident, utc_ms())
            return reset_bucket(db, utc_ms(), ident)
        if action == "order_cancel":
            if payload != {}:
                raise ValueError("Expected an empty request.")
            return cancel_order(db, utc_ms(), ident)
        if action in {"conditional", "approve_conditional"}:
            return place_conditional(db, utc_ms(), payload, quote, limits,
                                     proposal_id=ident if action == "approve_conditional" else None)
        if action == "alert_cancel":
            if payload != {}:
                raise ValueError("Expected an empty request.")
            return cancel_alert(db, utc_ms(), ident)
        if action == "journal":
            with transaction(db):
                return update_journal(db, utc_ms(), ident, payload, audit)
        return control(db, utc_ms(), action, ident, payload, max_risk_pct=limits["max_risk_pct"],
                       max_open_positions=limits["max_open_positions"], paper_config=limits)


def manage(path, action, key, payload):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=rw", uri=True, timeout=5)) as db:
        db.execute("PRAGMA foreign_keys=ON")
        if action.startswith("indicator_"):
            return indicator_change(db, action.removeprefix("indicator_"), key, payload)
        return edit_integration(db, secrets_path(path), action, key, payload)


def test_inputs(path, ident):
    return read_only(path, lambda db: dict(get_row(db, ident)))


def save_test_result(path, row, state, message):
    now = utc_ms()
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=rw", uri=True, timeout=5)) as db, transaction(db):
        if dict(get_row(db, row["id"])) != row:
            raise Conflict("The integration changed while it was being tested. Try again.")
        db.execute("""
            UPDATE integrations SET last_status=?,last_tested_ts_ms=?,last_error=? WHERE id=?
        """, (state, now, None if state == "ok" else message, row["id"]))
        audit_management(db, now, "INTEGRATION_TESTED", "integration", row["id"], "Integration tested",
                         {"kind": row["kind"], "status": state})
    return {"status": state, "message": message, "last_tested_ts_ms": now}


def encode(data):
    return json.dumps(data, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


@dataclass(frozen=True)
class Frame:
    tag: str
    body: bytes

    @classmethod
    def from_state(cls, data):
        state = {key: value for key, value in data.items() if key != "server_ts_ms"}
        return cls(hashlib.sha256(encode(state)).hexdigest(), encode(data))

    def sse(self):
        return f"id: {self.tag}\nevent: snapshot\ndata: ".encode() + self.body + b"\n\n"


def json_response(request, frame, status=200):
    headers = {**CACHE_HEADERS, "ETag": f'W/"{frame.tag}"'}
    if status == 200 and any(tag.value in (frame.tag, "*") for tag in request.if_none_match or ()):
        return web.Response(status=304, headers=headers, content_type="application/json")
    return web.Response(body=frame.body, status=status, headers=headers, content_type="application/json")


def database_health(db):
    # Touch the actual schema to distinguish a missing or unreadable DB from a process ping.
    db.execute("SELECT 1 FROM feed_health LIMIT 1").fetchone()


class SnapshotHub:
    def __init__(self, database, poll_sec, heartbeat_sec, max_clients, paper_config=None, *, holidays=()):
        self.database = database
        self.poll_sec = poll_sec
        self.heartbeat_sec = heartbeat_sec
        self.paper_config = paper_config
        self.holidays = holidays
        self.max_clients = max_clients
        self.clients = 0
        self.frame = None
        self.changed = asyncio.Event()
        self.wake = asyncio.Event()
        self.closing = False
        self.readers = {}
        self.candle_cache = charts.TTLCache(30, 100)
        self.positioning_cache = charts.TTLCache(60, 100)
        self.realism_cache = charts.TTLCache(10, 100)

    async def read(self, key, query):
        task = self.readers.get(key)
        if task is None or task.done():
            task = asyncio.create_task(asyncio.to_thread(read_only, self.database, query))
            task.add_done_callback(lambda result: result.exception() if not result.cancelled() else None)
            self.readers[key] = task
        return await asyncio.shield(task)

    async def snapshot(self):
        return await self.read("snapshot", lambda db: Frame.from_state(dashboard_snapshot(
            db, utc_ms(), self.paper_config, secrets_path(self.database), holidays=self.holidays)))

    def publish(self, frame):
        if self.frame is None or self.frame.tag != frame.tag:
            self.frame = frame
            self.changed.set()
            self.changed = asyncio.Event()

    async def poll(self):
        had_error = False
        while True:
            await self.wake.wait()
            try:
                self.publish(await self.snapshot())
                had_error = False
            except (sqlite3.Error, OSError, ValueError):
                if not had_error:
                    LOG.warning("SSE snapshot read unavailable")
                    had_error = True
            await asyncio.sleep(self.poll_sec)

    async def api_snapshot(self, request):
        try:
            return json_response(request, await self.snapshot())
        except (sqlite3.Error, OSError, ValueError):
            return json_response(request, Frame.from_state(
                {"status": "unavailable", "db_readable": False, "server_ts_ms": utc_ms()}), 503)

    async def health(self, request):
        try:
            await self.read("health", database_health)
            available = True
        except (sqlite3.Error, OSError):
            available = False
        frame = Frame.from_state({
            "status": "ok" if available else "unavailable",
            "db_readable": available, "server_ts_ms": utc_ms(),
        })
        return json_response(request, frame, 200 if available else 503)

    async def stream(self, request):
        if self.clients >= self.max_clients or self.closing:
            return web.Response(status=503, text="SSE capacity reached",
                                headers={**CACHE_HEADERS, "Retry-After": "5"})
        self.clients += 1
        if self.clients == 1:
            self.frame = None
            self.wake.set()
        response = web.StreamResponse(headers={**CACHE_HEADERS,
            "Content-Type": "text/event-stream", "X-Accel-Buffering": "no"})
        loop = asyncio.get_running_loop()
        last = request.headers.get("Last-Event-ID")
        heartbeat = loop.time() + self.heartbeat_sec
        try:
            await response.prepare(request)
            while not self.closing and request.transport and not request.transport.is_closing():
                current, changed = self.frame, self.changed
                if current and current.tag != last:
                    await asyncio.wait_for(response.write(current.sse()), timeout=3)
                    last = current.tag
                remaining = heartbeat - loop.time()
                if remaining <= 0:
                    frame = b"event: heartbeat\ndata: " + encode({"server_ts_ms": utc_ms()}) + b"\n\n"
                    await asyncio.wait_for(response.write(frame), timeout=3)
                    heartbeat = loop.time() + self.heartbeat_sec
                try:
                    await asyncio.wait_for(changed.wait(), timeout=min(1, max(0, heartbeat - loop.time())))
                except TimeoutError:
                    pass
        except TimeoutError:
            if request.transport is not None:
                request.transport.close()
            response.force_close()
        except ConnectionError:
            response.force_close()
        finally:
            self.clients -= 1
            if not self.clients:
                self.wake.clear()
        return response


@dataclass(frozen=True)
class PrivateAccess:
    """Optional private HTTPS path through a local reverse proxy that authenticates the operator.

    The proxy runs on this host, terminates HTTPS for `origin`, keeps the original Host header and
    sets `identity_header` to the signed-in account, replacing any value the client sent. Tailscale
    Serve does this with Tailscale-User-Login. Off unless both settings are present.
    """
    origin: str
    owners: frozenset
    identity_header: str = "Tailscale-User-Login"

    @property
    def host(self):
        return self.origin.split("://", 1)[1]

    @classmethod
    def from_env(cls, env):
        origin, owners = env.get("SENTINEL_PRIVATE_ORIGIN", "").strip(), env.get("SENTINEL_PRIVATE_OWNER", "").strip()
        if not origin and not owners:
            return None
        if not origin or not owners:
            raise ValueError("SENTINEL_PRIVATE_ORIGIN and SENTINEL_PRIVATE_OWNER must be set together")
        scheme, _, host = origin.partition("://")
        name = host.rsplit(":", 1)[0] if host.count(":") == 1 else host
        if (scheme != "https" or not host or any(c in host for c in "/?#@ ")
                or name in {"127.0.0.1", "localhost"} or host.endswith(":")):
            raise ValueError("SENTINEL_PRIVATE_ORIGIN must look like https://desk.example.ts.net")
        accounts = frozenset(part.strip().lower() for part in owners.split(",") if part.strip())
        header = env.get("SENTINEL_PRIVATE_IDENTITY_HEADER", "").strip() or cls.identity_header
        return cls(origin.lower(), accounts, header)


PRIVATE_ACCESS = web.AppKey("private_access", object)


def private_identity(request):
    """The authenticated owner for a request that arrived through the private proxy, else None."""
    access = request.app.get(PRIVATE_ACCESS)
    if access is None or request.host.lower() != access.host:
        return None
    identity = request.headers.get(access.identity_header, "").strip().lower()
    if not identity:
        raise web.HTTPUnauthorized(reason="sign in through the private proxy")
    if identity not in access.owners:
        raise web.HTTPForbidden(reason="account not allowed")
    return identity


def check_loopback(request, *, require_origin=False, require_action=False):
    peer = request.transport.get_extra_info("peername") if request.transport else None
    origin, host = request.headers.get("Origin"), request.host
    access = request.app.get(PRIVATE_ACCESS)
    if access is not None and peer and peer[0] == "127.0.0.1" and private_identity(request):
        expected = access.origin
    elif host.split(":", 1)[0] in {"127.0.0.1", "localhost"}:
        expected = f"http://{host}"
    else:
        expected = None
    if (not peer or peer[0] != "127.0.0.1" or expected is None
            or ((require_origin or origin) and origin != expected)
            or request.headers.get("Sec-Fetch-Site") == "cross-site"
            or (require_action and request.headers.get("X-Sentinel-Action") != "1")):
        raise web.HTTPForbidden(reason="loopback request and same origin required")


def lookup_saved_order_quote(db, symbol, market, now, core, max_age):
    if market == "equity_sim":
        row = equity_sample(db, symbol)
        return equity_order_quote(row) if equity_is_fresh(row, now) else None
    if symbol not in core and (market == "spot" or not db.execute("""
        SELECT 1 FROM radar_crypto_movers WHERE symbol=? AND received_ts_ms BETWEEN ? AND ?
    """, (symbol, now - 120_000, now)).fetchone()):
        raise ValueError("Choose a core crypto symbol or a currently scanned perpetual.")
    quote = persisted_crypto_quote(db, symbol, market, "binance", now, max_age)
    return OrderQuote(quote) if quote else None


def create_app(database, static_root=ROOT, *, poll_sec=2, heartbeat_sec=10, max_clients=10, paper_config=None,
               integration_config=None, private_access=None):
    holidays = (integration_config or {}).get("regime", {}).get("holidays", ())
    hub = SnapshotHub(database, poll_sec, heartbeat_sec, max_clients, paper_config, holidays=holidays)
    root = Path(static_root).resolve()
    config = integration_config or {}
    core = frozenset(config.get("crypto", {}).get("symbols", CORE_PERPS))
    max_age = (paper_config or {}).get("max_quote_age_ms", PAPER_LIMIT_DEFAULTS["max_quote_age_ms"])
    quote_limit = asyncio.Semaphore(3)

    async def order_quote(symbol, market):
        sample = await asyncio.to_thread(read_only, database, lambda db: lookup_saved_order_quote(
            db, symbol, market, utc_ms(), core, max_age))
        if sample or market == "spot":
            return sample
        urls = config.get("macro", {}).get("urls", ())
        if market == "equity_sim" and not urls:
            return None
        try:
            async with asyncio.timeout(5):
                async with quote_limit, ClientSession(timeout=ClientTimeout(total=5), trust_env=False) as session:
                    if market == "equity_sim":
                        equity = await fetch_equity(session, urls, symbol)
                        return equity_order_quote(equity)
                    quote, _ = await fetch_live_perp_quote(session, symbol)
                    return OrderQuote(quote)
        except (*FEED_ERRORS, TimeoutError):
            return None

    async def quote_endpoint(request):
        check_loopback(request)
        try:
            symbol, market = instrument(request.query.get("symbol"), request.query.get("market_type"))
            sample = await order_quote(symbol, market)
        except ValueError as error:
            return web.json_response({"error": str(error)}, status=400, headers={"Cache-Control": "no-store"})
        except sqlite3.OperationalError:
            return web.json_response({"error": "Quote database temporarily unavailable."}, status=503)
        if sample is None:
            return web.json_response({"error": "No fresh price is available for this symbol."}, status=409,
                                     headers={"Cache-Control": "no-store"})
        view = sample.view()
        if market in ("perp", "spot"):
            view.update(await realism_preview(symbol, market, (sample.bid + sample.ask) / 2))
        return web.json_response(view, headers={"Cache-Control": "no-store"})

    async def realism_preview(symbol, market, mid):
        """Order-book depth, exchange precision and a second-venue price for the ticket. Best effort."""
        from .exchange_rules import depth_preview, exchange_filter, fetch_orderbook_depth
        from .sanity import check_price_sanity

        def local(db):
            limit = db.execute("SELECT value_json FROM runtime_settings WHERE key='max_venue_divergence_pct'").fetchone()
            depth_limit = db.execute("SELECT value_json FROM runtime_settings WHERE key='max_depth_slippage_bps'").fetchone()
            return (exchange_filter(db, symbol, "binance", market), json.loads(limit[0]) if limit else None,
                    json.loads(depth_limit[0]) if depth_limit else None)
        try:
            flt, divergence_limit, depth_limit = await asyncio.to_thread(read_only, database, local)
        except (sqlite3.Error, OSError, ValueError):
            return {}
        if divergence_limit is None:
            return {}  # Pre-Phase-17 database.
        out = {"limits": {"max_depth_slippage_bps": depth_limit, "max_venue_divergence_pct": divergence_limit}}
        cached = hub.realism_cache.get((symbol, market))
        if cached is None:
            cached = {}
            try:
                async with upstream, ClientSession(trust_env=False) as session:
                    try:
                        book = await fetch_orderbook_depth(session, symbol, market)
                        cached["depth_preview"] = {**depth_preview(book, flt), "bids": book["bids"], "asks": book["asks"]}
                    except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError, KeyError, TypeError):
                        pass
                    sanity = await check_price_sanity(session, symbol, mid, divergence_limit)
                    cached["sanity"] = sanity.as_dict()
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
                pass
            hub.realism_cache.set((symbol, market), cached)
        out.update(cached)
        if "depth_preview" not in out and flt:
            out["depth_preview"] = {"top_bid": None, "top_ask": None, "book_depth_usd_20": None,
                                    "step_size": flt["step_size"], "min_notional": flt["min_notional"]}
        return out

    async def reconcile_endpoint(request):
        check_loopback(request, require_origin=True, require_action=True)
        from .integrations import venue_adapters
        from .reconcile import reconcile_all, reconciliation_view

        with closing(sqlite3.connect(Path(database).resolve().as_uri() + "?mode=rw", uri=True, timeout=5)) as db:
            db.execute("PRAGMA busy_timeout=5000")
            db.execute("PRAGMA foreign_keys=ON")
            if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='reconciliation_runs'").fetchone():
                return no_store({"error": "Restart the engine to migrate this database first."}, 409)
            async with ClientSession(trust_env=False) as session:
                adapters = app.get("venue_override") or venue_adapters(db, secrets_path(database), session)
                runs = await reconcile_all(db, adapters, utc_ms())
            view = reconciliation_view(db)
        message = ("Mirroring is off, so there is nothing to check." if view["mode"] != "SHADOW_MIRROR"
                   else "No demo venue is enabled with keys." if not runs else None)
        return no_store({"runs": runs, "reconciliation": view, "message": message})

    upstream = asyncio.Semaphore(3)
    yahoo_urls = tuple(config.get("macro", {}).get("urls", ()))

    def no_store(data, status=200):
        return web.json_response(data, status=status, headers={"Cache-Control": "no-store"})

    async def candles_endpoint(request):
        check_loopback(request)
        try:
            key = charts.candle_args(request.query.get("symbol"), request.query.get("market_type"),
                                     request.query.get("interval", "15m"))
        except ValueError as error:
            return no_store({"error": str(error)}, 400)
        cached = hub.candle_cache.get(key)
        if cached is not None:
            return no_store(cached)
        symbol, market, interval = key
        try:
            local = await asyncio.to_thread(read_only, database, lambda db: charts.local_candles(
                db, symbol, market, interval, utc_ms()))
        except (sqlite3.Error, OSError, ValueError):
            local = None
        try:
            if local:
                view = charts.candle_view(symbol, market, interval, local, "local_db", False)
            else:
                async with upstream, ClientSession(trust_env=False) as session:
                    found, source, delayed = await asyncio.wait_for(
                        charts.remote_candles(session, symbol, market, interval, yahoo_urls), 6)
                view = charts.candle_view(symbol, market, interval, found, source, delayed)
            hub.candle_cache.set(key, view)
        except charts.ERRORS as error:
            view = {"available": False, "reason": f"Chart data unavailable ({type(error).__name__})."}
            hub.candle_cache.set(key, view, 10)
        return no_store(view)

    async def positioning_endpoint(request):
        check_loopback(request)
        try:
            symbol = charts.positioning_symbol(request.query.get("symbol"))
        except ValueError as error:
            return no_store({"error": str(error)}, 400)
        cached = hub.positioning_cache.get(symbol)
        if cached is not None:
            return no_store(cached)
        try:
            async with upstream, ClientSession(trust_env=False) as session:
                view = await asyncio.wait_for(charts.positioning(session, symbol), 5)
        except charts.ERRORS:
            view = {"available": False, "symbol": symbol}
        hub.positioning_cache.set(symbol, view, 60 if view["available"] else 15)
        return no_store(view)

    async def weekly_review_endpoint(request):
        check_loopback(request)
        from .review_pack import review_days, weekly_review

        try:
            days = review_days(request.query.get("days"))
            now = utc_ms()
            report = await asyncio.to_thread(read_only, database, lambda db: weekly_review(db, now, days, paper_config))
        except ValueError as error:
            return no_store({"error": str(error)}, 400)
        except sqlite3.OperationalError:
            return no_store({"error": "Review database temporarily unavailable."}, 503)
        day = datetime.fromtimestamp(now / 1000, timezone.utc).strftime("%Y-%m-%d")
        return web.Response(text=report, content_type="text/markdown", charset="utf-8", headers={
            "Cache-Control": "no-store", "Content-Disposition": f'attachment; filename="sentinel-weekly-review-{day}.md"'})

    async def attribution_endpoint(request):
        check_loopback(request)
        from .attribution import attribution_view

        try:
            scope = request.query.get("scope", "season")
            result = await asyncio.to_thread(read_only, database, lambda db: attribution_view(db, scope))
        except ValueError as error:
            return no_store({"error": str(error)}, 400)
        except sqlite3.OperationalError:
            return no_store({"error": "Analytics database temporarily unavailable."}, 503)
        return no_store(result)

    async def proving_ground_endpoint(request):
        check_loopback(request)
        from .review_pack import proving_ground, proving_ground_markdown

        fmt = request.query.get("format", "md")
        if fmt not in {"md", "json"}:
            return no_store({"error": "format must be md or json"}, 400)
        try:
            dossier = await asyncio.to_thread(read_only, database, lambda db: proving_ground(db, utc_ms(), paper_config))
        except ValueError as error:
            return no_store({"error": str(error)}, 400)
        except sqlite3.OperationalError:
            return no_store({"error": "Dossier database temporarily unavailable."}, 503)
        name = f"sentinel-proving-ground-season{dossier['season']['season_number']}.{fmt}"
        headers = {"Cache-Control": "no-store", "Content-Disposition": f'attachment; filename="{name}"'}
        if fmt == "json":
            return web.Response(text=json.dumps(dossier, allow_nan=False, default=str), content_type="application/json",
                                charset="utf-8", headers=headers)
        return web.Response(text=proving_ground_markdown(dossier), content_type="text/markdown", charset="utf-8",
                            headers=headers)

    async def journal_endpoint(request):
        check_loopback(request)
        try:
            raw = request.query.get("season_id")
            season = None if raw in (None, "") else int(raw)
            if season is not None and not 1 <= season < 2**63:
                raise ValueError("invalid season_id")
            scope = request.query.get("scope", "season")
            result = await asyncio.to_thread(read_only, database, lambda db: journal_trades(db, scope, season))
        except KeyError:
            return no_store({"error": "Unknown season."}, 404)
        except ValueError as error:
            return no_store({"error": str(error)}, 400)
        except sqlite3.OperationalError:
            return no_store({"error": "Journal database temporarily unavailable."}, 503)
        return no_store(result)

    async def serve_static(request):
        requested = request.match_info.get("path") or "index.html"
        parts = requested.split("/")
        if parts[0] == "api" or any(not part or part.startswith(".") or "\\" in part for part in parts):
            raise web.HTTPNotFound(headers=CACHE_HEADERS)
        try:
            file = (root / requested).resolve(strict=True)
            if (not file.is_relative_to(root) or not file.is_file()
                    or any(Path(str(file) + suffix).is_symlink() for suffix in (".br", ".gz"))):
                raise web.HTTPNotFound(headers=CACHE_HEADERS)
        except (OSError, RuntimeError, ValueError):
            raise web.HTTPNotFound(headers=CACHE_HEADERS) from None
        return web.FileResponse(file, headers=CACHE_HEADERS)

    async def background(app):
        worker = asyncio.create_task(hub.poll())
        try:
            yield
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    async def shutdown(app):
        hub.closing = True
        hub.changed.set()

    async def performance_endpoint(request):
        from .performance import performance_view

        try:
            report = await asyncio.to_thread(read_only, database, lambda db: performance_view(db, utc_ms()))
        except sqlite3.OperationalError:
            raise web.HTTPServiceUnavailable(reason="performance database temporarily unavailable")
        return no_store(report)

    def action_handler(action, *, management=False):
        async def handle(request):
            check_loopback(request, require_origin=management or action in {"modify", "manual", "journal", "flatten",
                                                                            "season", "freeze_baseline", "simulate", "alert",
                                                                            "alert_cancel", "conditional",
                                                                            "order_cancel", "learning_run",
                                                                            "revision_activate", "revision_reject",
                                                                            "bucket_reset"},
                           require_action=True)
            if request.content_type != "application/json":
                raise web.HTTPUnsupportedMediaType(reason="application/json required")
            try:
                payload = await request.json()
                raw_id = request.match_info.get("id", "0")
                ident = int(raw_id)
                if not 0 <= ident < 2**63:
                    raise ValueError("invalid id")
                if action == "bucket_reset":
                    ident = request.match_info["key"]
                    if not 3 <= len(ident) <= 120:
                        raise ValueError("invalid setup bucket")
                if action == "close" and isinstance(payload, dict) and "close_pct" in payload:
                    check_loopback(request, require_origin=True, require_action=True)
                if action == "conditional" and not is_conditional(payload):
                    raise ValueError("order_type must be LIMIT or STOP_ENTRY")
                if action in {"manual", "conditional"} and is_conditional(payload):
                    symbol, market = instrument(payload.get("symbol"), payload.get("market_type"))
                    quote = await order_quote(symbol, market)
                    result = await asyncio.to_thread(write_control, database, "conditional", ident, payload,
                                                     paper_config=paper_config, quote=quote)
                elif action == "approve" and is_conditional(payload):
                    check_loopback(request, require_origin=True, require_action=True)
                    row = await asyncio.to_thread(read_only, database, lambda db: db.execute(
                        "SELECT symbol,market_type FROM trade_proposals WHERE id=?", (ident,)).fetchone())
                    if row is None:
                        raise KeyError("proposal not found")
                    quote = await order_quote(row[0], row[1])
                    result = await asyncio.to_thread(write_control, database, "approve_conditional", ident, payload,
                                                     paper_config=paper_config, quote=quote)
                elif action == "manual":
                    symbol, market = manual_instrument(payload)
                    quote = await order_quote(symbol, market)
                    result = await asyncio.to_thread(write_control, database, action, ident, payload,
                                                     paper_config=paper_config, quote=quote)
                elif management and action == "test":
                    if payload != {}:
                        raise ValueError("Expected an empty request.")
                    row = await asyncio.to_thread(test_inputs, database, ident)
                    file = secrets_path(database)
                    values, env = await asyncio.to_thread(lambda: (read_secrets(file), legacy_env(file)))
                    credentials = credentials_for(row, values, env)
                    state, message = await test_connection(row, credentials, integration_config or {})
                    result = await asyncio.to_thread(save_test_result, database, row, state, message)
                elif action == "simulate":
                    result = await asyncio.to_thread(read_only, database, lambda db: simulate_calibration(
                        db, payload, utc_ms()))
                elif management:
                    key = request.match_info.get("key", ident if "id" in request.match_info else None)
                    result = await asyncio.to_thread(manage, database, action, key, payload)
                else:
                    result = await asyncio.to_thread(write_control, database, action, ident, payload, paper_config=paper_config)
            except Conflict as error:
                return web.json_response({"error": str(error)}, status=409)
            except KeyError as error:
                return web.json_response({"error": error.args[0]}, status=404)
            except (ValueError, TypeError) as error:
                return web.json_response({"error": str(error)}, status=400)
            except sqlite3.OperationalError:
                return web.json_response({"error": "control database temporarily unavailable"}, status=503)
            return web.json_response(result, status=202 if action in {"close", "flatten"} else 201 if action in {"add", "manual", "season", "alert", "conditional"} or (
                action == "approve" and isinstance(result, dict) and "trigger_price" in result) else 200)
        return handle

    @web.middleware
    async def private_gate(request, handler):
        # Every path, static files included, needs the owner when it arrives under the private hostname.
        private_identity(request)
        return await handler(request)

    app = web.Application(client_max_size=8192, middlewares=[private_gate] if private_access else [])
    app[PRIVATE_ACCESS] = private_access
    app.cleanup_ctx.append(background)
    app.on_shutdown.append(shutdown)
    app.router.add_get("/api/snapshot", hub.api_snapshot)
    app.router.add_get("/api/state", hub.api_snapshot)
    app.router.add_get("/api/health", hub.health)
    app.router.add_get("/api/stream", hub.stream, allow_head=False)
    app.router.add_get("/stream", hub.stream, allow_head=False)
    app.router.add_post("/api/settings/mode", action_handler("mode"))
    for action in ("approve", "reject"):
        app.router.add_post("/api/proposals/{id:\\d+}/" + action, action_handler(action))
    app.router.add_post(r"/api/positions/{id:\d+}/close", action_handler("close"))
    app.router.add_post(r"/api/positions/{id:\d+}/modify", action_handler("modify"))
    app.router.add_post(r"/api/positions/{id:\d+}/journal", action_handler("journal"))
    app.router.add_post("/api/desk/flatten-all", action_handler("flatten"))
    app.router.add_post("/api/seasons/reset", action_handler("season"))
    app.router.add_post("/api/alerts", action_handler("alert"))
    app.router.add_post("/api/orders/conditional", action_handler("conditional"))
    app.router.add_post("/api/learning/run", action_handler("learning_run"))
    app.router.add_post(r"/api/learning/revisions/{id:\d+}/activate", action_handler("revision_activate"))
    app.router.add_post(r"/api/learning/revisions/{id:\d+}/reject", action_handler("revision_reject"))
    app.router.add_post("/api/learning/buckets/{key}/reset", action_handler("bucket_reset"))
    app.router.add_post(r"/api/orders/{id:\d+}/cancel", action_handler("order_cancel"))
    app.router.add_post(r"/api/alerts/{id:\d+}/cancel", action_handler("alert_cancel"))
    app.router.add_post("/api/calibration/simulate", action_handler("simulate"))
    app.router.add_get("/api/journal/performance", performance_endpoint)
    app.router.add_post("/api/journal/performance/freeze", action_handler("freeze_baseline"))
    app.router.add_get("/api/journal/trades", journal_endpoint, allow_head=False)
    app.router.add_get("/api/analytics/attribution", attribution_endpoint, allow_head=False)
    app.router.add_get("/api/export/proving-ground", proving_ground_endpoint, allow_head=False)
    app.router.add_get("/api/export/weekly-review", weekly_review_endpoint, allow_head=False)
    app.router.add_post("/api/orders/manual", action_handler("manual"))
    app.router.add_get("/api/quote", quote_endpoint, allow_head=False)
    app.router.add_post("/api/reconcile/run", reconcile_endpoint)
    app.router.add_get("/api/candles", candles_endpoint, allow_head=False)
    app.router.add_get("/api/positioning", positioning_endpoint, allow_head=False)
    app.router.add_post("/api/integrations", action_handler("add", management=True))
    for action in ("update", "delete", "test"):
        app.router.add_post(r"/api/integrations/{id:\d+}/" + action, action_handler(action, management=True))
    app.router.add_post("/api/indicators/reset", action_handler("indicator_reset", management=True))
    app.router.add_post("/api/indicators/{key:[a-z0-9_]+}/update", action_handler("indicator_update", management=True))
    app.router.add_get("/{path:.*}", serve_static)
    return app


def run(database, host, port, paper_config=None, integration_config=None, env=None):
    if host != "127.0.0.1" or port != 8787:
        raise ValueError("Sentinel dashboard must bind to 127.0.0.1:8787")
    private = PrivateAccess.from_env(os.environ if env is None else env)
    if private:
        LOG.info("private HTTPS access enabled for %s (%d owner account(s))", private.origin, len(private.owners))
    web.run_app(create_app(database, paper_config=paper_config, integration_config=integration_config,
                           private_access=private), host=host, port=port,
                handler_cancellation=True, shutdown_timeout=5)
