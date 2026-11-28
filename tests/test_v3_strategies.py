import json
import math
from dataclasses import replace

import pytest

from sentinel.backtest import replay_file, replay_quote
from sentinel.bars import Bar
from sentinel.breakout_replay import STEP, BreakoutPaper, prepare_schema, ratchet
from sentinel.history import DAY_MS, Funding, parse_bars
from sentinel.indicators import atr
from sentinel.regime import Regime
from sentinel.strategies.breakout_1d_v3 import Breakout1dV3, BreakoutIdea
from sentinel.strategies.historical_v2 import HistoricalContext
from sentinel.analytics import report
from sentinel.backup import readonly
from test_backtest_analytics import START, SYMBOL
from test_paper import CONFIG, store  # noqa: F401


MIDNIGHT = START // DAY_MS * DAY_MS


def candle(at, interval="1d", symbol=SYMBOL, market="perp", bar_range=(100, 102, 98, 100)):
    length = DAY_MS if interval == "1d" else STEP
    return Bar(symbol, "binance", market, interval, at, at + length - 1, *bar_range, 1)


def candidate_context(symbol, candles=()):
    return HistoricalContext(replay_quote(symbol, "perp", 100, MIDNIGHT, .0001),
                             Regime(1, MIDNIGHT, "NEUTRAL", "NORMAL", None), list(candles), [], MIDNIGHT - 1)


@pytest.mark.parametrize("side,trigger", [("LONG", (100, 114, 99, 110)), ("SHORT", (100, 101, 86, 90))])
def test_donchian_uses_prior_twenty_bars_only_without_lookahead(side, trigger):
    algo = Breakout1dV3()
    history = [candle(MIDNIGHT - i * DAY_MS) for i in range(60, 1, -1)]
    # This older extreme must not participate in Donchian.
    history[-21] = replace(history[-21], high=150, low=50)
    history.append(candle(MIDNIGHT - DAY_MS, bar_range=trigger))
    context = candidate_context(SYMBOL, history)
    idea = algo.evaluate(context)
    assert idea.direction == side and idea.target is None
    assert idea.trailing_stop_atr_mult == 3
    assert abs(idea.entry - idea.stop) == pytest.approx(2.5 * atr(history, 14))
    assert algo.evaluate(replace(context, candles=[*history, candle(MIDNIGHT)])) is None


def test_daily_parser_excludes_open_bar():
    rows = [[t, "100", "102", "98", "100", "1", t + DAY_MS - 1]
            for t in (MIDNIGHT - DAY_MS, MIDNIGHT)]
    result = parse_bars(rows, SYMBOL, "perp", "1d", MIDNIGHT)
    assert [bar.open_ts_ms for bar in result] == [MIDNIGHT - DAY_MS]


def test_trailing_ratchets_in_both_directions():
    bar = candle(MIDNIGHT, bar_range=(100, 112, 88, 100))
    assert ratchet("LONG", 90, bar, 2, 3) == 106
    assert ratchet("LONG", 106, bar, 4, 3) == 106
    assert ratchet("SHORT", 110, bar, 2, 3) == 94
    assert ratchet("SHORT", 94, bar, 4, 3) == 94


@pytest.mark.parametrize("side,other", [("LONG", "SHORT"), ("SHORT", "LONG")])
def test_direction_cap_ranks_strength_then_symbol_in_both_directions(store, side, other):
    prepare_schema(store.db)
    store.db.execute("""
        INSERT INTO regime_snapshots(id,ts_ms,macro_state,vol_state,recent_macro_news_count,details_json)
        VALUES (1,?,'NEUTRAL','NORMAL',0,'{}')
    """, (MIDNIGHT,))
    store.db.commit()
    paper = BreakoutPaper(store, CONFIG["paper"], MIDNIGHT, 1)
    algo = Breakout1dV3()
    symbols = ("AVAXUSDT", "BTCUSDT", "SOLUSDT", "ETHUSDT")
    candidates = []
    for symbol, direction, score in zip(symbols, (side, side, side, other), (1, 2, 2, 1), strict=True):
        context = candidate_context(symbol)
        stop = 94 if direction == "LONG" else 106
        idea = BreakoutIdea(direction, 100, stop, None, 1, "fixture", score, 3)
        candidates.append((algo, context, idea))
    paper.submit_ranked(MIDNIGHT, reversed(candidates))
    assert paper.db.execute("SELECT symbol,direction FROM paper_positions ORDER BY id").fetchall() == [
        ("BTCUSDT", side), ("ETHUSDT", other),
    ]
    assert paper.db.execute("""
        SELECT symbol,rejection_reason FROM signals WHERE status='REJECTED_RISK' ORDER BY id
    """).fetchall() == [("SOLUSDT", "MAX_SAME_DIRECTION"), ("AVAXUSDT", "MAX_SAME_DIRECTION")]


def test_4h_exit_uses_previous_stop_and_funding_reconciles(tmp_path):
    start, end = MIDNIGHT, MIDNIGHT + 2 * DAY_MS
    daily = [candle(at) for at in range(start - 60 * DAY_MS, start - DAY_MS, DAY_MS)]
    daily.append(candle(start - DAY_MS, bar_range=(100, 111, 99, 110)))
    daily.extend([candle(start, bar_range=(110, 132, 109, 125)),
                  candle(start + DAY_MS, bar_range=(125, 130, 105, 120))])
    executable = [candle(start - STEP, "4h", bar_range=(110, 111, 109, 110))]
    executable.extend(candle(at, "4h", bar_range=(110, 132, 109, 125)) for at in range(start, start + DAY_MS, STEP))
    executable.extend(candle(at, "4h", bar_range=(125, 130, 105, 120)) for at in range(start + DAY_MS, end, STEP))
    bars = {(SYMBOL, "perp", "1d"): daily, (SYMBOL, "perp", "4h"): executable,
            ("BTCUSDT", "spot", "1d"): [candle(at, market="spot") for at in range(start - DAY_MS, end, DAY_MS)]}
    events = [Funding(SYMBOL, start + hour * 3_600_000, .001) for hour in (0, 8, 16, 24, 32)]
    path = tmp_path / "audit.db"
    replay_file(path, bars, {SYMBOL: events}, {}, CONFIG, (SYMBOL,), start, end, 1,
                strategy_set="breakout_1d_v3", segment="fixture", max_same_direction=1)
    outcome = report(path)
    json.dumps(outcome, allow_nan=False)
    stats = outcome["periods"]["full"]
    with readonly(path) as db:
        qty, entry, price, fees, funding, net, target, opened, closed, reason = db.execute("""
            SELECT qty,entry_price,exit_price,fees_usd,funding_usd,net_pnl_usd,take_profit,
                   opened_ts_ms,closed_ts_ms,exit_reason FROM paper_positions
        """).fetchone()
        decision, previous, revised = db.execute("""
            SELECT decision_ms,old_stop,new_stop FROM replay_stop_updates
        """).fetchone()
        settlements = db.execute("SELECT ts_ms,payment_usd FROM replay_funding ORDER BY ts_ms").fetchall()
    assert opened == start and decision == start + DAY_MS and closed == decision + STEP - 1
    assert target is None and reason == "TRAILING_STOP" and revised > previous
    assert [ts for ts, _ in settlements] == [event.ts_ms for event in events[1:4]]
    assert funding == pytest.approx(-qty * 125 * .001 * 3, abs=1e-6)
    assert net == pytest.approx(math.fsum([(price - entry) * qty, funding, -fees]), abs=1e-6)
    assert stats["ending_equity_usd"] == pytest.approx(10_000 + net, abs=1e-6)
    assert stats["benchmarks"]["btc_spot_buy_hold"]["available"]
