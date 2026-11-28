import sqlite3

import pytest

from sentinel.backtest_carry import SCHEMA, WEEK, Carry, FundingSeries, attribution, deployed_duration
from sentinel.history import DAY_MS, Funding

NOW = 1_669_248_000_000
PAIR = "BTCUSDT"


@pytest.fixture
def book():
    with sqlite3.connect(":memory:") as db:
        db.execute("PRAGMA foreign_keys=ON")
        db.executescript(SCHEMA)
        yield Carry(db, NOW, {PAIR: (100.0, 100.0)})


def test_funding_window_counts_actual_4h_settlements_and_excludes_future():
    step = DAY_MS // 6
    rates = [Funding("SOLUSDT", NOW - WEEK + i * step, .0001) for i in range(43)]
    rates[0] = Funding("SOLUSDT", NOW - WEEK, .50)
    rates.append(Funding("SOLUSDT", NOW + 1, -.50))
    series = FundingSeries(rates)
    ann, last = series.signal(NOW, variable=True)
    assert ann == pytest.approx(42 * .0001 * (365 / 7))
    assert last == [.0001] * 3
    ann_8h, _ = series.signal(NOW, variable=False)
    assert ann_8h == pytest.approx(21 * .0001 * (365 / 7))


@pytest.mark.parametrize("exit_prices", [(105, 104), (105, 112)])
def test_exact_quantity_matching_and_real_basis_pnl(book, exit_prices):
    book.set_prices(NOW, "DAILY_OPEN", {PAIR: (100.0, 103.0)})
    assert book.open(NOW, PAIR, .15)
    pos = book.positions[PAIR]
    assert pos.qty * pos.spot_entry <= 10000 / 6
    assert pos.margin == pytest.approx(pos.qty * 103)
    assert pos.margin <= 10000 / 6
    when = NOW + DAY_MS
    book.set_prices(when, "DAILY_OPEN", {PAIR: exit_prices})
    book.close(when, PAIR, "FUNDING_EXIT")
    row = attribution(book.db, (PAIR,))[0]
    basis = pos.qty * ((exit_prices[0] - 100) - (exit_prices[1] - 103))
    assert row["basis_pnl"] == pytest.approx(basis, abs=1e-6)
    assert book.totals()[-1] == pytest.approx(10000 + basis - row["fees"], abs=1e-6)


def test_round_trip_cost_and_seven_day_cooldown(book):
    assert book.open(NOW, PAIR, .20)
    pos = book.positions[PAIR]
    exit_at = NOW + 2 * DAY_MS
    book.close(exit_at, PAIR, "FUNDING_EXIT")
    total = book.db.execute("SELECT entry_fees+exit_fees FROM pairs").fetchone()[0]
    assert total == pytest.approx(.0042 * pos.qty * 100, abs=1e-6)
    assert book.totals()[-1] == pytest.approx(10_000 - total, abs=1e-6)
    assert not book.open(exit_at + WEEK - 1, PAIR, .20)
    assert book.open(exit_at + WEEK, PAIR, .20)


def test_margin_stress_on_doubled_perp_realizes_both_legs_and_reconciles(book):
    assert book.open(NOW, PAIR, .25)
    pos = book.positions[PAIR]
    book.settle(Funding(PAIR, NOW + DAY_MS // 3, .002), 101.0)
    book.settle(Funding(PAIR, NOW + 2 * DAY_MS // 3, -.001), 100.0)
    at = NOW + DAY_MS
    book.set_prices(at, "DAILY_CLOSE", {PAIR: (198.0, 200.0)})
    book.check_margin(at)
    assert not book.positions
    assert book.db.execute("SELECT reason FROM pairs").fetchall() == [("MARGIN_STRESS",)]
    row = attribution(book.db, (PAIR,))[0]
    assert row["net_funding"] == pytest.approx(pos.qty * (101*.002 - 100*.001), abs=1e-6)
    assert row["basis_pnl"] == pytest.approx(-2 * pos.qty, abs=1e-6)
    assert book.spot_cash + book.perp_cash == pytest.approx(10000 + row["net_pnl"], abs=1e-6)


def test_deployment_is_union_not_sum_of_overlapping_pairs():
    assert deployed_duration([(1, 6), (3, 5), (5, 8), (10, 12)]) == 9


def test_wallet_and_aggregate_collateral_are_funded(book):
    coins = (PAIR, "ETHUSDT", "SOLUSDT")
    book.set_prices(NOW, "DAILY_OPEN", {s: (100.0, 98.0) for s in coins})
    assert all(book.open(NOW, s, .25) for s in coins)
    spot, perp, margin, _, equity = book.totals()
    assert spot <= equity / 2 + 1e-6 and perp <= equity / 2 + 1e-6
    assert book.spot_cash >= 0 and margin <= book.perp_cash
    assert all(p.qty > 0 for p in book.positions.values())
