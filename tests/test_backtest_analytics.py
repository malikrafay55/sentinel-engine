import gzip
import shutil
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from sentinel.analytics import benchmark, report, trade_metrics
from sentinel.backtest import HOUR, STEP, Series, intrabar_touch, replay
from sentinel.backup import backup, readonly
from sentinel.bars import Bar
from sentinel.history import Funding, bar_gaps, funding_gaps, missing_ranges
from sentinel.paper import FUNDING_INTERVAL
from sentinel.storage import open_db
from sentinel.strategies.base import Idea, Strategy
from test_paper import CONFIG, store  # noqa: F401

SYMBOL = "BTCUSDT"
START = FUNDING_INTERVAL * 62000 + HOUR


def candle(timestamp, period=STEP, low=99, high=101, market="perp"):
    return Bar(SYMBOL, "binance", market, "15m" if period == STEP else "1h", timestamp,
               timestamp+period-1, 100, high, low, 100, 1)


@pytest.mark.parametrize("side,stop,target", [("LONG", 95, 110), ("SHORT", 110, 95)])
def test_both_intrabar_levels_resolve_to_stop(side, stop, target):
    assert intrabar_touch(candle(START, low=90, high=120), side, stop, target, 0.0001) == (stop, "STOP_LOSS")
    low_open = Bar(SYMBOL, "binance", "perp", "15m", START, START+STEP-1, 90, 120, 89, 100, 1)
    if side == "LONG":
        assert intrabar_touch(low_open, side, stop, target, 0)[0] == 90


def test_coverage_and_missing_gaps():
    assert list(missing_ranges(0, 10, [(1, 3), (2, 5), (8, 9)])) == [(0, 1), (5, 8), (9, 10)]
    assert bar_gaps([candle(START), candle(START+2*STEP)], START, START+3*STEP, STEP) == [
        (START+STEP, START+2*STEP)]
    assert funding_gaps([Funding(SYMBOL, START+1, 0)], START, START+2*FUNDING_INTERVAL) == [
        (START+1, START+2*FUNDING_INTERVAL)]


class Probe(Strategy):
    name, version, interval = "fixture", "v1.0.0", "15m"

    def __init__(self):
        super().__init__({"market_type": "perp", "cooldown_sec": 0})
        self.quotes = []

    def decide(self, context):
        now = context.quote.received_ts_ms
        assert all(bar.close_ts_ms < now for bar in context.bars_15m + context.bars_1h)
        assert context.bars_15m[-1].close_ts_ms == now - 1
        self.quotes.append((context.quote.bid, context.quote.funding_rate))
        if len(self.quotes) <= 2:
            return Idea("LONG", context.quote.ask, 95, 110, .6, "synthetic")
        return None


def test_replay_zero_lookahead_multiple_trades_and_equity_reconciliation(store):
    end = START + 3 * STEP
    bars = {}
    for market in ("spot", "perp"):
        bars[SYMBOL, market, "15m"] = [
            candle(t, low=90 if t == START else 99, high=112 if START <= t < end else 101,
                   market=market)
            for t in range(START-2*HOUR, end, STEP)
        ]
        bars[SYMBOL, market, "1h"] = [candle(t, HOUR, market=market)
                                       for t in range(START-2*HOUR, START, HOUR)]
    assert Series(bars[SYMBOL, "perp", "15m"]).closed(START)[-1].high == 101
    strategy = Probe()
    replay(store, bars, {SYMBOL: [Funding(SYMBOL, START+500, .001)]}, CONFIG, (SYMBOL,),
           START, end, 1, [strategy])
    assert [rate for _,rate in strategy.quotes] == [None, .001, .001]
    trades = store.db.execute("SELECT exit_reason,net_pnl_usd FROM paper_positions ORDER BY id").fetchall()
    assert [reason for reason,_ in trades] == ["STOP_LOSS", "TAKE_PROFIT"]
    assert store.db.execute("SELECT COUNT(*) FROM replay_funding").fetchone() == (1,)
    ending = store.db.execute("SELECT equity_usd FROM paper_equity_ledger ORDER BY id DESC LIMIT 1").fetchone()[0]
    assert abs(ending - (10000 + sum(net for _,net in trades))) <= 1e-6
    stats = report(store.db_path)["periods"]
    assert stats["full"]["ending_equity_usd"] == pytest.approx(ending, abs=1e-6)
    assert stats["diagnostic_60"]["ending_equity_usd"] == stats["holdout_40"]["starting_equity_usd"]
    assert stats["full"]["trade_metrics"]["closed_trades"] == 2
    assert stats["full"]["by_strategy"][0]["strategy_name"] == "fixture"
    assert stats["full"]["by_symbol"][0]["symbol"] == SYMBOL
    assert stats["full"]["fee_funding_drag_pct"] == pytest.approx(
        (stats["full"]["fees_paid_usd"] - stats["full"]["net_funding_usd"]) / 100)
    assert stats["full"]["benchmarks"]["btc_spot_buy_hold"]["available"]


def test_attribution_arithmetic():
    trades = [
        {"net_pnl_usd": pnl, "gross_pnl_usd": pnl+1, "qty": 1, "entry_price": 100,
         "fees_usd": 2, "funding_usd": 1}
        for pnl in (40, -10, -10, 0, -5)
    ]
    stats = trade_metrics(trades)
    assert stats["profit_factor"] == 1.6
    assert (stats["expectancy_usd"], stats["expectancy_pct"]) == (3, 3)
    assert stats["max_consecutive_losses"] == 2
    assert stats["net_pnl_usd"] == 15 and stats["fees_usd"] == 10


def test_backup_seven_copies_and_ignores_uncommitted_writer(tmp_path):
    path = tmp_path / "source.db"
    target = tmp_path / "archives"
    stamp = datetime(2026, 11, 23, tzinfo=timezone.utc)
    with closing(open_db(path)) as writer:
        with writer:
            writer.execute("INSERT INTO feed_health(adapter_name,status) VALUES ('committed','ok')")
        writer.execute("INSERT INTO feed_health(adapter_name,status) VALUES ('uncommitted','ok')")
        for i in range(9):
            filename = backup(path, target, stamp + timedelta(seconds=i))
        assert writer.in_transaction
        assert len(list(target.glob("*.db.gz"))) == 7
        copy = tmp_path / "restored.db"
        with gzip.open(filename, "rb") as source, copy.open("wb") as destination:
            shutil.copyfileobj(source, destination)
        with readonly(copy) as restored:
            assert restored.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert restored.execute("SELECT adapter_name FROM feed_health").fetchall() == [("committed",)]
        with readonly(path) as reader:
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                reader.execute("DELETE FROM feed_health")
        writer.commit()
        assert writer.execute("SELECT COUNT(*) FROM feed_health").fetchone() == (2,)


def test_backup_rejects_decompressed_foreign_key_violations(tmp_path, monkeypatch):
    monkeypatch.setattr("sentinel.backup.require_disk", lambda *args: None)
    path = tmp_path / "source.db"
    target = tmp_path / "archives"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
        db.execute("CREATE TABLE child(parent_id INTEGER REFERENCES parent(id))")
        db.execute("INSERT INTO child VALUES (123)")
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    with pytest.raises(RuntimeError, match="foreign_key_check"):
        backup(path, target)
    assert not list(target.glob("*.db.gz"))
