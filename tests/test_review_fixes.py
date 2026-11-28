from dataclasses import replace

from sentinel.desk import control, proposal
from sentinel.radar import emit
from test_hitl_radar import runtime
from test_paper import CONFIG, quote, store  # noqa: F401
from test_phase12b import mover

NOW = 10**12 + 7
SYMBOL = "DOGEUSDT"


def open_noncore_long(store, now=NOW):
    radar = runtime(store, now)
    radar.config["crypto"] = {"symbols": ["BTCUSDT"]}
    ident = emit(store.db, now, mover(SYMBOL, now), "LONG", "MOVER")[0]
    control(store.db, now, "approve", ident, {})
    radar.runtime.quotes[SYMBOL, "perp"] = replace(quote(SYMBOL, now+1), source_ts_ms=now+1)
    radar.execution_tick(now+2)
    assert proposal(store.db, ident)["status"] == "EXECUTED"
    return radar


def stale_mover_row(store, price, received):
    row = mover(SYMBOL, received)
    row["price"] = price
    with store.db:
        store.db.execute("DELETE FROM radar_crypto_movers")
        store.db.execute("INSERT INTO radar_crypto_movers VALUES (?,?,?,?,?,?,?)", tuple(row.values()))


def test_stale_mover_last_price_cannot_trigger_a_stop(store):
    radar = open_noncore_long(store)
    stop, = store.db.execute("SELECT stop_loss FROM paper_positions").fetchone()
    later = NOW + 5000  # The live REST book is 4 s old, the normal gap between open-perp polls.
    stale_mover_row(store, stop * .98, later - 110_000)
    radar.execution_tick(later)
    assert store.db.execute("SELECT status FROM paper_positions").fetchone() == ("OPEN",)


def test_close_request_waits_for_a_live_book_instead_of_the_mover_price(store):
    radar = open_noncore_long(store)
    later = NOW + 5000
    stale_mover_row(store, 50.0, later - 100_000)
    control(store.db, later, "close", 1, {})
    radar.execution_tick(later + 1)
    assert store.db.execute("SELECT status FROM paper_positions").fetchone() == ("OPEN",)
    assert store.db.execute("SELECT status FROM position_close_requests").fetchone() == ("CLOSE_REQUESTED",)
    radar.runtime.quotes[SYMBOL, "perp"] = replace(quote(SYMBOL, later + 2), source_ts_ms=later + 2)
    radar.execution_tick(later + 3)
    status, reason, exit_price = store.db.execute("SELECT status,exit_reason,exit_price FROM paper_positions").fetchone()
    assert (status, reason) == ("CLOSED", "SIGNAL_EXIT") and exit_price > 99


def test_margin_sizing_cannot_exceed_the_risk_limit():
    from sentinel.paper import PAPER_LIMIT_DEFAULTS, size_trade
    from sentinel.strategies.base import Idea
    limits = {**PAPER_LIMIT_DEFAULTS, **CONFIG["paper"]}
    q = quote("BTCUSDT", NOW)
    idea = Idea("LONG", 100, 90, 130, 0, "")
    by_risk, _ = size_trade(q, idea, 10_000, limits, 0, risk_pct=1.0)
    wide, _ = size_trade(q, idea, 10_000, limits, 0, risk_pct=1.0, target_margin_usd=5000)
    small, _ = size_trade(q, idea, 10_000, limits, 0, risk_pct=1.0, target_margin_usd=50)
    assert wide[0] == by_risk[0]
    assert small[0] == 50 / small[1] and small[0] < by_risk[0]


def test_approved_margin_order_risks_at_most_the_configured_percent(store):
    radar = runtime(store, NOW)
    ident = emit(store.db, NOW, mover(SYMBOL, NOW), "LONG", "MOVER")[0]
    control(store.db, NOW, "approve", ident, {"margin_usd": 5000})
    radar.runtime.quotes[SYMBOL, "perp"] = replace(quote(SYMBOL, NOW+1), source_ts_ms=NOW+1)
    radar.execution_tick(NOW+2)
    qty, entry, stop = store.db.execute("SELECT qty,entry_price,stop_loss FROM paper_positions").fetchone()
    fee, slip = CONFIG["paper"]["taker_fee_bps"]["perp"] / 1e4, CONFIG["paper"]["slippage_bps"] / 1e4
    stop_fill = stop * (1 - slip)
    loss = qty * ((entry - stop_fill) + fee * (entry + stop_fill))
    assert loss <= 100 + 1e-6


def test_paused_mode_blocks_strategy_entries(store):
    import json
    from sentinel.paper import Paper
    from sentinel.regime import classify
    from test_paper import NOW as PAPER_NOW, submit
    with store.db:
        store.db.execute("UPDATE runtime_settings SET value_json=? WHERE key='execution_mode'", (json.dumps("PAUSED"),))
    paper = Paper(store, CONFIG["paper"], PAPER_NOW)
    regime = classify(store, PAPER_NOW, CONFIG["regime"], [])
    assert submit(paper, regime) == "REJECTED_RISK"
    assert store.db.execute("SELECT rejection_reason FROM signals").fetchone() == ("EXECUTION_PAUSED",)
    assert not store.db.execute("SELECT 1 FROM paper_positions").fetchall()


def test_strategy_auto_execution_is_off_unless_configured(store):
    from sentinel.phase2 import PaperRuntime
    settings = {key: value for key, value in CONFIG.items() if key != "auto_execute_v1"}
    runtime_ = PaperRuntime(None, store, settings, NOW)
    runtime_.regime = object()  # Would raise if evaluation went past the auto_execute_v1 gate.
    runtime_.evaluate(NOW)
    assert runtime_.evaluations == 0
