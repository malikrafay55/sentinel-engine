"""Browser smoke test for the paper desk against a disposable database.

usage: python scripts/browser_smoke.py clean|upgrade

clean    builds a fresh database from every migration.
upgrade  builds a database at the previous schema, fills it with synthetic records,
         then upgrades it with the current migrations and checks nothing was lost.

Both then serve the desk on a loopback port, load it in headless Chromium and check
snapshot load, mode labelling and one settings write. Synthetic records only; nothing
here reads or writes a real database. Needs Playwright (CI installs it; it is not a
runtime dependency).
"""
import asyncio
import json
import shutil
import socket
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from aiohttp import web  # noqa: E402

from sentinel.integrations import seed_defaults  # noqa: E402
from sentinel.storage import MIGRATIONS, open_db, schema_versions  # noqa: E402
from sentinel.web import create_app  # noqa: E402

NOW = 1_780_000_000_000  # fixed synthetic clock, 2026-05-28 UTC
UPGRADE_TABLES = ("regime_snapshots", "signals", "paper_positions", "paper_equity_ledger", "trade_proposals",
                  "audit_log", "runtime_settings", "integrations")


def populate_previous_schema(db):
    """Synthetic desk history written with plain SQL valid at the previous schema."""
    db.execute("""INSERT INTO regime_snapshots(ts_ms,macro_state,vol_state,vix_level,recent_macro_news_count,details_json)
                  VALUES (?,'RISK_ON','NORMAL',17.5,0,'{}')""", (NOW,))
    regime = db.execute("SELECT max(id) FROM regime_snapshots").fetchone()[0]
    db.execute("""INSERT INTO signals(ts_ms,strategy_name,strategy_version,symbol,venue,market_type,direction,status,
                  entry_ref_price,stop_loss,take_profit,confidence,rationale,regime_snapshot_id,trigger_close_ts_ms)
                  VALUES (?,'radar','1','SMOKEUSDT','binance','perp','LONG','EXECUTED',100,98,105,.7,'synthetic',?,?)""",
               (NOW + 1, regime, NOW))
    signal = db.execute("SELECT max(id) FROM signals").fetchone()[0]
    db.execute("""INSERT INTO paper_positions(signal_id,strategy_name,strategy_version,symbol,venue,market_type,direction,
                  status,qty,entry_price,stop_loss,take_profit,opened_ts_ms,fees_usd,unrealized_pnl_usd)
                  VALUES (?,'radar','1','SMOKEUSDT','binance','perp','LONG','OPEN',1,100,98,105,?,0.04,0)""",
               (signal, NOW + 2))
    position = db.execute("SELECT max(id) FROM paper_positions").fetchone()[0]
    db.execute("""INSERT INTO paper_equity_ledger(ts_ms,event_type,balance_usd,equity_usd,open_positions_count,drawdown_pct,
                  position_id) VALUES (?,'OPEN',9999.96,9999.96,1,0,?)""", (NOW + 2, position))
    for offset, status, origin, pid in ((0, "EXECUTED", "AUTO", position), (10, "PENDING", None, None)):
        db.execute("""INSERT INTO trade_proposals(created_ts_ms,expires_ts_ms,status,execution_origin,asset_class,symbol,venue,
                      market_type,direction,trigger_type,catalyst_score,technical_score,macro_score,composite_score,ref_price,
                      gap_pct,gap_warning,stop_loss,take_profit,suggested_risk_pct,rationale,position_id,decided_ts_ms)
                      VALUES (?,?,?,?,'crypto',?,'binance','perp','LONG','MOVER',0,70,60,72,100,0,0,98,105,1,'synthetic',?,?)""",
                   (NOW + offset, NOW + offset + 3_600_000, status, origin,
                    "SMOKEUSDT" if pid else "WAITUSDT", pid, NOW + 2 if pid else None))
        db.execute("""INSERT INTO audit_log(ts_ms,actor,event_type,entity_type,entity_id,summary,details_json)
                      VALUES (?,'SYSTEM','PROPOSAL_CREATED','proposal',?,'synthetic','{"mode":"AUTO"}')""",
                   (NOW + offset, db.execute("SELECT max(id) FROM trade_proposals").fetchone()[0]))


def snapshot_rows(db):
    return {name: db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall() for name in UPGRADE_TABLES}


def build(kind, work):
    path = work / "smoke.db"
    if kind == "clean":
        with closing(open_db(path)) as db:
            seed_defaults(db, {}, NOW)
            db.commit()
        return path, None
    prior = work / "previous"
    prior.mkdir()
    scripts = sorted(MIGRATIONS.glob("*.sql"))
    for script in scripts[:-1]:
        shutil.copy(script, prior / script.name)
    with closing(open_db(path, prior)) as db, db:
        seed_defaults(db, {}, NOW)
        populate_previous_schema(db)
        before = snapshot_rows(db)
        previous = schema_versions(db)[-1]
    with closing(open_db(path)) as db:
        problems = []
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            problems.append("integrity_check failed")
        if db.execute("PRAGMA foreign_key_check").fetchall():
            problems.append("foreign_key_check failed")
        after = snapshot_rows(db)
        for name in UPGRADE_TABLES:
            if name == "runtime_settings":
                kept = {row[0]: row for row in after[name]}
                lost = [row for row in before[name] if kept.get(row[0]) != row]
            else:
                lost = [row for row in before[name] if row not in after[name]]
            if lost:
                problems.append(f"{name}: {len(lost)} row(s) changed or lost")
        version = schema_versions(db)[-1]
    return path, {"from_schema": previous, "to_schema": version, "problems": problems,
                  "rows": {name: len(rows) for name, rows in before.items()}}


def free_port():
    with closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def run_browser(path, kind, report):
    from playwright.async_api import async_playwright

    checks = []

    def check(name, ok, detail=""):
        checks.append((name, bool(ok), detail))
        print(("PASS " if ok else "FAIL ") + name + (f"  {detail}" if detail else ""), flush=True)

    port = free_port()
    runner = web.AppRunner(create_app(path, poll_sec=0.5, heartbeat_sec=2))
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    errors = []
    try:
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            for width, height in ((1440, 900), (390, 844)):
                page = await browser.new_page(viewport={"width": width, "height": height})
                page.on("console", lambda m: errors.append(m.text) if m.type == "error" else None)
                page.on("pageerror", lambda e: errors.append(str(e)))
                await page.goto(f"http://127.0.0.1:{port}/")
                await page.wait_for_function("document.querySelector('#stream-text').textContent === 'Live'",
                                             timeout=20000)
                check(f"{width}px snapshot loads and stream is live", True)
                if width == 1440:
                    check("mode labelled Manual", (await page.text_content("#mode-badge")) == "Manual")
                    if kind == "upgrade":
                        open_rows = await page.text_content("#open-body")
                        check("upgraded open position shown", "SMOKE" in open_rows)
                        await page.click("#tab-proposals")
                        check("upgraded pending proposal shown",
                              await page.locator("#proposal-grid .proposal-row").count() == 1)
                    await page.click("#tab-settings")
                    await page.wait_for_selector("#engine-fields:not([disabled])")
                    await page.click("[data-mode='PAUSED']")
                    await page.fill("#max-auto", "35")
                    await page.click("#save-engine")
                    await page.wait_for_function("document.querySelector('#mode-badge').textContent === 'Paused'",
                                                 timeout=10000)
                    with closing(sqlite3.connect(path)) as db:
                        saved = json.loads(db.execute(
                            "SELECT value_json FROM runtime_settings WHERE key='execution_mode'").fetchone()[0])
                        cap = json.loads(db.execute(
                            "SELECT value_json FROM runtime_settings WHERE key='auto_max_daily_trades'").fetchone()[0])
                    check("settings write saved PAUSED", saved == "PAUSED", saved)
                    check("daily AUTO cap saved at 35", cap == 35, str(cap))
                    await page.reload()
                    await page.wait_for_function("document.querySelector('#stream-text').textContent === 'Live'",
                                                 timeout=20000)
                    check("mode still Paused after reload", (await page.text_content("#mode-badge")) == "Paused")
                else:
                    overflow = await page.evaluate("document.documentElement.scrollWidth > window.innerWidth")
                    check("no horizontal overflow on mobile", not overflow)
                segment = {
                    "origin": "AUTO", "trigger": "CONFLUENCE", "asset_class": "crypto", "direction": "LONG",
                    "count": 30, "first_open_ms": 1796000000000, "last_close_ms": 1796200000000,
                    "metrics": {"gross_usd": 123456.78, "fees_usd": 24.56, "funding_usd": -12,
                                "net_usd": 123420.22, "closed_trade_drawdown_usd": 3022.5,
                                "avg_net_r": .25, "measured_r_count": 30,
                                "avg_depth_slippage_bps": 5.2, "depth_slippage_count": 30},
                }

                async def serve_performance(route):
                    await route.fulfill(json={"min_trades": 30, "observed": None,
                                              "baseline": {"through_ms": 1796200000000, "segments": [segment]},
                                              "prospective": {"segments": [segment]}})
                await page.route("**/api/journal/performance", serve_performance)
                await page.click("#tab-journal")
                await page.wait_for_selector("#paper-performance-body tr:nth-child(2)")
                coverage = await page.evaluate("""() => {
                    const scroll = document.querySelector('#paper-performance-card .table-scroll');
                    return { pageOverflows: document.documentElement.scrollWidth > window.innerWidth,
                             tableScrolls: scroll.scrollWidth > scroll.clientWidth };
                }""")
                check(f"{width}px performance results fit the page", not coverage["pageOverflows"])
                if width == 390:
                    check("wide performance table scrolls inside its card on mobile", coverage["tableScrolls"])
                await page.close()
            await browser.close()
    finally:
        await runner.cleanup()
    check("no console or page errors", not errors, "; ".join(errors[:3]))
    return checks


def main():
    kind = sys.argv[1] if len(sys.argv) > 1 else "clean"
    if kind not in {"clean", "upgrade"}:
        raise SystemExit(__doc__)
    with tempfile.TemporaryDirectory(prefix="sentinel-smoke-") as tmp:
        path, report = build(kind, Path(tmp))
        if report:
            print(json.dumps(report, indent=2))
            if report["problems"]:
                raise SystemExit("upgrade rehearsal failed: " + "; ".join(report["problems"]))
        checks = asyncio.run(run_browser(path, kind, report))
    failed = [name for name, ok, _ in checks if not ok]
    print(f"{kind}: {len(checks) - len(failed)}/{len(checks)} checks passed")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
