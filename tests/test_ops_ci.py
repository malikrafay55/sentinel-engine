import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import yaml

from sentinel.storage import MIGRATIONS, check_migrations, open_db

ROOT = Path(__file__).resolve().parents[1]
LATEST = len(list(MIGRATIONS.glob("*.sql")))


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def run_check(*args):
    return subprocess.run([sys.executable, "-m", "sentinel", "--check-migrations", *args],
                          cwd=ROOT, capture_output=True, text=True, timeout=60)


def legacy_v3(tmp_path):
    old = tmp_path / "old"
    old.mkdir()
    for file in sorted(MIGRATIONS.glob("*.sql"))[:3]:
        (old / file.name).write_bytes(file.read_bytes())
    path = tmp_path / "legacy.db"
    with closing(open_db(path, old)) as db, db:
        db.execute("INSERT INTO regime_snapshots VALUES (1,1,'NEUTRAL','NORMAL',NULL,NULL,NULL,NULL,0,'{}')")
        db.execute("""INSERT INTO signals VALUES
            (9,1,'legacy','v1.0.0','ETHUSDT','binance','perp','SHORT','EXECUTED',100,105,90,.6,'fixture',1,NULL,0)""")
        db.execute("""
            INSERT INTO paper_positions(id,signal_id,strategy_name,strategy_version,symbol,venue,market_type,
            direction,status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
            VALUES (8,9,'legacy','v1.0.0','ETHUSDT','binance','perp','SHORT','OPEN',1,100,105,90,1,.05,0)""")
        db.execute("""INSERT INTO paper_equity_ledger(ts_ms,event_type,balance_usd,equity_usd,
            open_positions_count,drawdown_pct,position_id) VALUES (1,'OPEN',10000,10000,1,0,8)""")
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    return path


def test_check_migrations_rehearses_legacy_v3_copy_without_touching_source(tmp_path):
    path = legacy_v3(tmp_path)
    before = digest(path)
    result = run_check("--db", str(path))
    assert result.returncode == 0, result.stdout + result.stderr
    outcome = json.loads(result.stdout)
    assert outcome["status"] == "ok" and outcome["error"] is None
    assert outcome["previous_versions"] == [1, 2, 3]
    assert outcome["applied_versions"] == list(range(4, LATEST + 1))
    assert outcome["schema_version"] == LATEST
    assert outcome["integrity"] == ["ok"] and outcome["foreign_key_errors"] == []
    assert digest(path) == before
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as db:
        assert db.execute("SELECT max(version) FROM schema_migrations").fetchone() == (3,)
    assert not list(tmp_path.glob("legacy.db-journal"))


def test_check_migrations_fails_cleanly_on_corrupt_and_incompatible_files(tmp_path):
    corrupt = tmp_path / "corrupt.db"
    corrupt.write_bytes(b"this is not an sqlite database\n" * 200)
    result = run_check("--db", str(corrupt))
    assert result.returncode == 1
    outcome = json.loads(result.stdout)
    assert outcome["status"] == "failed" and "DatabaseError" in outcome["error"]
    assert "Traceback" not in result.stderr

    foreign = tmp_path / "foreign.db"
    with closing(sqlite3.connect(foreign)) as db, db:
        db.execute("CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE,"
                   " applied_ts_ms INTEGER NOT NULL) STRICT")
        db.execute("INSERT INTO schema_migrations VALUES (1,'001_something_else.sql',1)")
    before = digest(foreign)
    result = run_check("--db", str(foreign))
    assert result.returncode == 1
    assert "migration history does not match" in json.loads(result.stdout)["error"]
    assert digest(foreign) == before


def test_check_migrations_builds_a_fresh_database_when_none_exists(tmp_path):
    outcome = check_migrations(tmp_path / "missing.db")
    assert outcome["source"] == "fresh" and outcome["status"] == "ok"
    assert outcome["applied_versions"] == list(range(1, LATEST + 1))
    assert not (tmp_path / "missing.db").exists()
    assert check_migrations(None)["applied_versions"] == list(range(1, LATEST + 1))


def test_db_flag_is_rejected_outside_report_and_check_modes():
    result = subprocess.run([sys.executable, "-m", "sentinel", "--backup", "--db", "x.db"],
                            cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert result.returncode == 2 and "--db requires" in result.stderr


def test_deploy_script_is_executable_and_parses():
    script = ROOT / "scripts" / "deploy.sh"
    assert os.access(script, os.X_OK)
    assert subprocess.run(["bash", "-n", str(script)], capture_output=True).returncode == 0
    text = script.read_text()
    order = ["git status --porcelain", "git pull --ff-only", "pip check", "pytest -q",
             "--check-migrations", "--backup", "systemctl --user restart"]
    positions = [text.index(item) for item in order]
    assert positions == sorted(positions)
    assert "/home/" not in text


def test_ci_workflow_runs_every_required_gate():
    workflow = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text())
    triggers = workflow[True]
    assert triggers["push"]["branches"] == ["main"] and "pull_request" in triggers
    steps = "\n".join(step.get("run", "") + step.get("uses", "") for step in workflow["jobs"]["test"]["steps"])
    for gate in ("pip check", "pytest -q", "--check-migrations", "node --check web/app.js", "node --check web/freshness.js", "node --test tests/js/", "git ls-files"):
        assert gate in steps


def test_ci_browser_job_covers_clean_upgrade_and_private_access():
    workflow = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text())
    steps = "\n".join(step.get("run", "") for step in workflow["jobs"]["browser"]["steps"])
    for gate in ("playwright install --with-deps chromium", "browser_smoke.py clean", "browser_smoke.py upgrade",
                 "private_access_rehearsal.py"):
        assert gate in steps
    assert "playwright" not in (ROOT / "requirements.txt").read_text().lower()


def test_deploy_script_rehearses_restore_and_prints_rollout_evidence():
    text = (ROOT / "scripts" / "deploy.sh").read_text()
    for needle in ("--backup", "gunzip -c", "Rehearsing a restore", "schema:", "web health:", "dashboard: HTTP",
                   "rollback point:"):
        assert needle in text
    assert text.index("Rehearsing a restore") < text.index("Restarting services")
