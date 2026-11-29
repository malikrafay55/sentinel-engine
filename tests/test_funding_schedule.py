import json
from contextlib import closing

import pytest

from sentinel.crypto import Mark, normalize_mark
from sentinel.paper import FUNDING_HOUR, FUNDING_INTERVAL, Paper
from sentinel.storage import MIGRATIONS, open_db
from test_paper import BOUNDARY, CONFIG, NOW, regime, store, submit  # noqa: F401

RATE = .001


def opened(store, regime):
    paper = Paper(store, CONFIG["paper"], NOW)
    assert submit(paper, regime) == "EXECUTED"
    return paper


def observe(paper, boundary, scheduled, settle_at=None):
    paper.on_mark("BTCUSDT", Mark(RATE, 100, boundary - 5000, scheduled), boundary - 4000)
    paper.fund(boundary + 1000 if settle_at is None else settle_at)


def funded(store):
    return store.db.execute("""
        SELECT funding_boundary_ms FROM paper_equity_ledger WHERE event_type='FUNDING' ORDER BY id
    """).fetchall()


def missed(store):
    return [(json.loads(details)["funding_boundary_ms"], json.loads(details)["reason"]) for details, in
            store.db.execute("SELECT details_json FROM audit_log WHERE event_type='FUNDING_MISSED' ORDER BY id")]


def test_core_mark_stream_keeps_its_next_funding_time():
    mark = normalize_mark({"r": "0.0001", "p": "100", "E": BOUNDARY - 50, "T": BOUNDARY})
    assert mark.next_funding_ts_ms == BOUNDARY


def test_four_hour_perpetual_is_funded_at_each_known_settlement(store, regime):
    paper = opened(store, regime)
    qty, = store.db.execute("SELECT qty FROM paper_positions").fetchone()
    for boundary in (BOUNDARY, BOUNDARY + 4 * FUNDING_HOUR):
        observe(paper, boundary, boundary)
    assert funded(store) == [(BOUNDARY,), (BOUNDARY + 4 * FUNDING_HOUR,)]
    funding, = store.db.execute("SELECT funding_usd FROM paper_positions").fetchone()
    assert funding == pytest.approx(-2 * qty * 100 * RATE)
    assert missed(store) == []


def test_known_schedule_must_name_the_exact_boundary(store, regime):
    paper = opened(store, regime)
    observe(paper, BOUNDARY, BOUNDARY + 4 * FUNDING_HOUR)  # On the 8 h grid, but scheduled later.
    assert funded(store) == []
    observe(paper, BOUNDARY + 4 * FUNDING_HOUR, BOUNDARY + 4 * FUNDING_HOUR)
    assert funded(store) == [(BOUNDARY + 4 * FUNDING_HOUR,)]


def test_stale_known_schedule_does_not_fall_back_to_the_eight_hour_grid(store, regime):
    paper = opened(store, regime)
    observe(paper, BOUNDARY, BOUNDARY)
    later = BOUNDARY + FUNDING_INTERVAL
    paper.marks["BTCUSDT"] = (later - 4000, Mark(RATE, 100, later - 5000, None))  # Fresh mark, no schedule.
    paper.fund(later + 1000)
    assert funded(store) == [(BOUNDARY,)]


def test_unscheduled_marks_settle_only_on_the_eight_hour_grid(store, regime):
    paper = opened(store, regime)
    observe(paper, BOUNDARY - 4 * FUNDING_HOUR + FUNDING_INTERVAL, None)
    assert funded(store) == []
    observe(paper, BOUNDARY + FUNDING_INTERVAL, None)
    assert funded(store) == [(BOUNDARY + FUNDING_INTERVAL,)]


def test_known_settlement_missed_after_a_delay_is_audited_once(store, regime):
    paper = opened(store, regime)
    observe(paper, BOUNDARY, BOUNDARY, settle_at=BOUNDARY + 20 * 60_000)  # The loop stalled past the window.
    paper.fund(BOUNDARY + FUNDING_HOUR + 1000)
    assert funded(store) == []
    assert missed(store) == [(BOUNDARY, "settlement window passed before funding ran")]


def test_known_settlement_missed_across_a_restart_is_audited(store, regime):
    paper = opened(store, regime)
    paper.on_mark("BTCUSDT", Mark(RATE, 100, BOUNDARY - 600_000, BOUNDARY), BOUNDARY - 599_000)
    resumed = Paper(store, CONFIG["paper"], BOUNDARY + 30 * 60_000)  # Down across the settlement.
    resumed.fund(BOUNDARY + 30 * 60_000)
    assert funded(store) == []
    assert missed(store) == [(BOUNDARY, "settlement window passed before funding ran")]


def test_restart_just_before_settlement_audits_the_missing_observation(store, regime):
    paper = opened(store, regime)
    paper.on_mark("BTCUSDT", Mark(RATE, 100, BOUNDARY - 600_000, BOUNDARY), BOUNDARY - 599_000)
    resumed = Paper(store, CONFIG["paper"], BOUNDARY - 2000)  # No pre-boundary mark survives the restart.
    resumed.fund(BOUNDARY + 1000)
    assert missed(store) == [(BOUNDARY, "no eligible pre-boundary mark")]
    resumed.fund(BOUNDARY + FUNDING_HOUR + 1000)
    assert len(missed(store)) == 1


def test_settled_or_later_positions_are_not_audited(store, regime):
    paper = opened(store, regime)
    observe(paper, BOUNDARY, BOUNDARY)
    paper.fund(BOUNDARY + FUNDING_HOUR + 1000)
    assert funded(store) == [(BOUNDARY,)] and missed(store) == []


def test_hourly_funding_migration_keeps_existing_rows(tmp_path):
    prior = tmp_path / "prior"
    prior.mkdir()
    for script in sorted(MIGRATIONS.glob("*.sql"))[:9]:
        (prior / script.name).write_bytes(script.read_bytes())
    path = tmp_path / "sentinel.db"
    with closing(open_db(path, prior)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (1,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("INSERT INTO signals VALUES (1,1,'f','1','DOGEUSDT','binance','perp','LONG','EXECUTED',1,.9,1.2,.5,'f',1,NULL,0)")
        db.execute("""INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (1,1,'f','1','DOGEUSDT','binance','perp','LONG','OPEN',1,1,.9,1.2,1,0,0)""")
        db.execute("INSERT INTO paper_equity_ledger VALUES (5,28800001,'FUNDING',1,1,1,0,1,'f',28800000)")
    with closing(open_db(path)) as db:
        assert db.execute("SELECT id,funding_boundary_ms FROM paper_equity_ledger").fetchall() == [(5, 28800000)]
        db.execute("INSERT INTO paper_equity_ledger VALUES (6,14400001,'FUNDING',1,1,1,0,1,'f',14400000,1)")
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
