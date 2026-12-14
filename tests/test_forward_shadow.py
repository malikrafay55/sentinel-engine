import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts.forward_shadow import compare, passes, sample


class ShadowTests(unittest.TestCase):
    def test_missing_and_extreme(self):
        self.assertFalse(passes({"components": None}, "all"))
        x = dict(components=json.dumps(dict(alignment=18, volume=19, momentum=26, range_quality=22)))
        self.assertTrue(passes(x, "aligned_volume"))
        self.assertTrue(passes(x, "range"))
        self.assertFalse(passes(x, "avoid_extreme"))
        self.assertFalse(passes(x, "all"))

    def test_untracked(self):
        with self.assertRaises(ValueError):
            compare(dict(asof=7, proposals=[dict(market_type="perp", start=1, outcome=None)]))

    def test_boundary_frozen_and_no_db_writes(self):
        cfg = dict(execution_mode="PAUSED", venue_mirror_mode="SIM_ONLY")
        data = dict(settings=cfg, asof=2, trades=[], proposals=[])
        with TemporaryDirectory() as tmp, closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE trade_proposals (id INTEGER)")
            db.execute("INSERT INTO trade_proposals VALUES(6)")
            db.commit()
            with patch("scripts.forward_shadow.extract", return_value=data):
                self.assertEqual(sample(db, Path(tmp), True)["first"], 7)
                db.rollback()
                self.assertEqual(sample(db, Path(tmp))["total"], 0)
                db.rollback()
                with self.assertRaises(FileExistsError):
                    sample(db, Path(tmp), True)
                db.rollback()
                cfg["execution_mode"] = "AUTO"
                with self.assertRaises(ValueError):
                    sample(db, Path(tmp))
                with self.assertRaises(sqlite3.OperationalError):
                    db.execute("DELETE FROM trade_proposals")
