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
