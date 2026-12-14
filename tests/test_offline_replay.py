import unittest

from scripts.offline_replay import DAY, HOUR, covered, exit_test, replay


def idea(i, start, symbol="A", stop=True):
    return dict(id=i, start=start, finish=start+100, symbol=symbol, direction="LONG",
                market_type="perp", score=78, risk=1, ref=100, stop=95, target=110,
                gap_warning=False, event_risk_warning=False, origin="AUTO", margin=1000,
                outcome="STOP_HIT" if stop else "TARGET_HIT", pnl=-100 if stop else 200)


def fixture(*ideas):
    return dict(trades=[], proposals=list(ideas), asof=10*DAY,
                settings=dict(auto_min_score=75, max_same_direction_crypto=2,
                              auto_max_daily_trades=35, daily_loss_limit_pct=3,
                              weekly_loss_limit_pct=6, auto_allow_gap_chase=True))


class ReplayTests(unittest.TestCase):
    def test_skipped_stops_cannot_extend_cooldown(self):
        d = fixture(idea(1, 0), idea(2, HOUR), idea(3, 4*HOUR+100))
        self.assertEqual(replay(d, ("cd4",), True)["skips"], {2: "cooldown"})

    def test_carry_and_order(self):
        d = fixture(idea(3, 200), idea(2, 100, "B"))
        d["trades"] = [dict(idea(1, 0, "C"), finish=None)]
        self.assertEqual(replay(d, ("one",), True)["n"], 0)
        self.assertEqual(replay(d, ("one",), True, carry=False)["n"], 2)

    def test_unresolved_reserves_slot_no_fake_profit(self):
        d = fixture(dict(idea(1, 0), finish=None, outcome="OPEN"), idea(2, HOUR))
        result = replay(d, paper=True)
        self.assertEqual((result["open_ids"], result["net"], result["n"]), ([1], 0, 0))
        self.assertEqual(result["skips"], {2: "occupied"})

    def test_expiry_observation_not_backdated(self):
        d = fixture(dict(idea(1, 0), outcome="EXPIRED_FLAT", expiry_pct=1,
                         expiry_ts=500), idea(2, 200))
        self.assertEqual(replay(d, paper=True)["skips"], {2: "occupied"})

    def test_breaker_persists_and_exit_settles(self):
        d = fixture(idea(1, 0), idea(2, 5, "B"), idea(3, DAY))
        d["settings"]["daily_loss_limit_pct"] = 0.5
        result = replay(d, paper=True)
        self.assertTrue(result["paused"])
        self.assertEqual(result["n"], 2)
        self.assertEqual(result["skips"], {3: "breaker"})

    def test_cost_stress_and_short_sign(self):
        d = fixture(dict(idea(1, 0, stop=False), direction="SHORT", stop=105, target=90))
        base = replay(d, paper=True)["net"]
        self.assertGreater(base, 0)
        self.assertLess(replay(d, paper=True, bps=20)["net"], base)

    def test_fixed_ledger_keeps_manual(self):
        d = fixture()
        d["trades"] = [dict(idea(1, 0), origin="MANUAL"), idea(2, HOUR)]
        self.assertEqual(replay(d)["net"], -200)
        self.assertEqual(replay(d, ("short",))["net"], -100)

    def test_path_and_no_retroactive_breakeven(self):
        t = dict(idea(1, 0), entry=100, qty=1, path=[[10, 98], [20, 106], [30, 99]])
        self.assertTrue(covered(t))
        self.assertFalse(covered(dict(t, finish=HOUR)))
        self.assertAlmostEqual(exit_test(t, "be"), -1.1193)
        self.assertEqual(exit_test(t, "control"), -100)
