import argparse
import asyncio
import fcntl
import json
import logging
import math
import re
import signal
import sqlite3
import sys
import time
from contextlib import closing
from logging.handlers import RotatingFileHandler
from pathlib import Path

import aiohttp
import yaml

from .crypto import Binance, CryptoCollector
from .models import utc_ms
from .phase2 import PaperRuntime
from .polling import macro_symbol, news_feed, poll_loop
from .status import read_db, snapshot
from .storage import LowDiskError, Storage, open_db, require_disk
from .telegram import AlertObserver, Credentials, Telegram, format_lifecycle, initial_state, send_test

LOG = logging.getLogger("sentinel")
LOG_FORMAT = "%(asctime)sZ %(levelname)s %(name)s %(message)s"
LOG_DATE = "%Y-%m-%dT%H:%M:%S"


class BoundedLogFormatter(logging.Formatter):
    def format(self, record):
        # ASCII keeps the rotation threshold byte-exact even for provider errors.
        line = super().format(record).encode("ascii", errors="backslashreplace").decode("ascii")
        if len(line) > 4095:
            line = line[:4092] + "..."
        return line


def configure_logs(path, file_mib, backups):
    if type(file_mib) is not int or type(backups) is not int:
        raise ValueError("file_mib and backups must be integers")
    if file_mib < 1 or backups < 1 or file_mib * (1 + backups) > 50:
        raise ValueError("ingestion logs must rotate within the total 50 MiB cap")
    rotating = RotatingFileHandler(path, maxBytes=file_mib * 1024**2, backupCount=backups,
                                   encoding="ascii", delay=True)
    logging.Formatter.converter = time.gmtime
    rotating.setFormatter(BoundedLogFormatter(LOG_FORMAT, LOG_DATE))
    logging.basicConfig(
        level=logging.INFO, format=LOG_FORMAT, datefmt=LOG_DATE,
        handlers=[logging.StreamHandler(), rotating],
    )


def duration(value):
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("duration must be finite and positive")
    return seconds


def validate_web(config):
    web = config.get("web", {})
    if not isinstance(web, dict):
        raise ValueError("web must be a mapping")
    if web.get("host", "127.0.0.1") != "127.0.0.1" or (
            type(web.get("port", 8787)) is not int or web.get("port", 8787) != 8787):
        raise ValueError("web must bind to 127.0.0.1:8787")


def validate(config, enable_paper=False):
    validate_web(config)
    if type(config.get("auto_execute_v1", False)) is not bool:
        raise ValueError("auto_execute_v1 must be a boolean")
    excluded = config.get("mover_exclude_symbols", [])
    if not isinstance(excluded, list) or not all(
            isinstance(symbol, str) and re.fullmatch(r"(?=.*[A-Z])[A-Z0-9]+", symbol)
            for symbol in excluded):
        raise ValueError("mover_exclude_symbols must be a list of uppercase symbols")
    radar = config.get("radar", {})
    if not isinstance(radar, dict) or type(radar.get("enabled", True)) is not bool:
        raise ValueError("radar.enabled must be a boolean")
    policy = config["retention"]
    limits = {"crypto_days": 7, "macro_days": 30, "news_days": 30, "interval_sec": 60}
    for name, ceiling in limits.items():
        if type(policy[name]) is not int or not 1 <= policy[name] <= ceiling:
            raise ValueError(f"{name} must be a positive integer <= {ceiling}")
    if type(policy["minimum_free_gib"]) is not int or policy["minimum_free_gib"] < 5:
        raise ValueError("minimum_free_gib must be an integer >= 5")
    crypto = config["crypto"]
    if not crypto["symbols"] or len(set(crypto["symbols"])) != len(crypto["symbols"]):
        raise ValueError("configure distinct crypto symbols")
    for value in (crypto["write_interval_sec"], crypto["mark_ttl_sec"],
                  crypto["idle_timeout_sec"], crypto["reconnect_max_sec"],
                  config["macro"]["poll_sec"], config["news"]["poll_sec"]):
        if not math.isfinite(value) or value < 1:
            raise ValueError("intervals must be finite and >= 1 second")
    if not config["macro"]["symbols"] or not config["macro"]["urls"] or not config["news"]["feeds"]:
        raise ValueError("configure at least one macro symbol and URL and one news feed")
    cap = config["news"]["max_entries_per_feed"]
    if type(cap) is not int or not 1 <= cap <= 500:
        raise ValueError("max_entries_per_feed must be in [1, 500]")
    if not enable_paper:
        return
    paper = config["paper"]
    bounded = {
        "max_risk_pct": 100, "max_position_notional_x": 1, "max_portfolio_notional_x": 1,
        "max_drawdown_pct": 100,
    }
    for name, ceiling in bounded.items():
        if not 0 < paper[name] <= ceiling:
            raise ValueError(f"{name} must be positive and <= {ceiling}")
    if type(paper["max_open_positions"]) is not int or paper["max_open_positions"] < 1:
        raise ValueError("max_open_positions must be a positive integer")
    if not math.isfinite(paper["starting_balance_usd"]) or paper["starting_balance_usd"] <= 0:
        raise ValueError("starting_balance_usd must be finite and positive")
    if not all(0 <= value < 10_000 for value in (paper["slippage_bps"], *paper["taker_fee_bps"].values())):
        raise ValueError("fees and slippage must be nonnegative and below 10000 bps")
    if paper["taker_fee_bps"].keys() != {"spot", "perp"}:
        raise ValueError("configure both market taker fees")
    for name in ("max_quote_age_ms", "max_funding_age_ms", "signal_window_ms", "ledger_mark_sec"):
        if type(paper[name]) is not int or paper[name] <= 0:
            raise ValueError(f"{name} must be a positive integer")
    bars = config["bars"]
    if not (200 <= bars["warmup_bars"] <= 500 and bars["retain_per_series"] >= bars["warmup_bars"]
            and bars["poll_sec"] >= 5):
        raise ValueError("invalid bar warm-up, retention or polling interval")
    if config["strategies"]["macro_trend_v1"]["market_type"] not in {"spot", "perp"} or (
            config["strategies"]["funding_snapback_v1"]["market_type"] != "perp"):
        raise ValueError("invalid strategy market")
    trend = config["strategies"]["macro_trend_v1"]
    funding = config["strategies"]["funding_snapback_v1"]
    for settings in (trend, funding):
        for name in ("atr_period", "rsi_period"):
            if type(settings[name]) is not int or not 1 <= settings[name] <= 198:
                raise ValueError(f"{name} must fit within the closed indicator history")
        if not math.isfinite(settings["reward_risk"]) or settings["reward_risk"] <= 0:
            raise ValueError("reward_risk must be finite and positive")
        if type(settings["cooldown_sec"]) is not int or settings["cooldown_sec"] < 0:
            raise ValueError("cooldown_sec must be a nonnegative integer")
    if (not all(type(trend[name]) is int for name in ("ema_fast", "ema_slow"))
            or not 1 <= trend["ema_fast"] < trend["ema_slow"] <= 200):
        raise ValueError("EMA periods must be ordered within the closed indicator history")
    if not (0 <= trend["rsi_pullback_min"] <= trend["rsi_pullback_max"] <= 100
            and 0 <= funding["rsi_oversold"] < funding["rsi_overbought"] <= 100):
        raise ValueError("RSI thresholds must be ordered in [0, 100]")
    for value in (trend["stop_atr"], funding["extreme_rate"], funding["stop_atr_15m"],
                  funding["stop_atr_1h_floor"]):
        if not math.isfinite(value) or value <= 0:
            raise ValueError("ATR multipliers and funding extreme must be finite and positive")


def clock_delta_ms(baseline, current):
    return (current[0] - baseline[0]) - (current[1] - baseline[1])


async def watch_clock(store):
    loop = asyncio.get_running_loop()
    baseline = (utc_ms(), loop.time() * 1000)
    store.health("clock", baseline[0], "ok")
    degraded = False
    while True:
        await asyncio.sleep(5)
        current = (utc_ms(), loop.time() * 1000)
        shifted = clock_delta_ms(baseline, current)
        if abs(shifted) > 2000:
            message = f"wall clock moved {shifted:+.0f} ms relative to monotonic time"
            store.health("clock", current[0], "degraded", error=message)
            LOG.warning("%s", message)
            baseline = current
            degraded = True
        elif degraded:
            store.health("clock", current[0], "ok")
            degraded = False


async def maintain(store):
    while True:
        removed = store.prune(utc_ms())
        if any(removed.values()):
            LOG.info("retention removed %s", removed)
        await asyncio.sleep(store.policy["interval_sec"])


def start_notifications(store, *, managed=False):
    credential_loader = None
    if managed:
        from .integrations import credentials_for, integration_rows, legacy_env, read_secrets, secrets_path

        secret_file = secrets_path(store.db_path)

        def credential_loader():
            active = integration_rows(store.db, "telegram", enabled=True)
            if not active:
                return None
            values = credentials_for(active[0], read_secrets(secret_file), legacy_env(secret_file))
            return Credentials.from_values(values.get("token"), values.get("chat_id"))

    credentials = credential_loader() if managed else Credentials.from_env()
    if credentials is None and not managed:
        LOG.warning("Telegram disabled: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID is unset or invalid")
        return None
    try:
        state, signal_id, event_id = initial_state(store.db)
        sender = Telegram(credentials, credential_loader=credential_loader)
        observer = AlertObserver(sender, store, state, signal_id, event_id)
        sender.offer(format_lifecycle("started / resumed", state))
    except Exception:
        LOG.warning("Telegram startup notification unavailable")
        return None
    store.health_listener = observer.observe_health
    return sender, asyncio.create_task(sender.run()), asyncio.create_task(observer.collect())


async def stop_notifications(notifications, store, clean):
    sender, send_task, collect_task = notifications
    store.health_listener = None
    collect_task.cancel()
    await asyncio.gather(collect_task, return_exceptions=True)
    if clean:
        try:
            sender.offer(format_lifecycle("stopped cleanly", snapshot(store.db, signal_limit=0)))
        except Exception:
            LOG.warning("Telegram shutdown notification unavailable")
    if not send_task.done():
        try:
            await asyncio.wait_for(sender.queue.join(), timeout=3)
        except TimeoutError:
            LOG.warning("Telegram shutdown drain reached its three-second deadline")
    send_task.cancel()
    await asyncio.gather(send_task, return_exceptions=True)


async def run_ingestion(store, config, seconds, enable_paper=False):
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signum, stop.set)

    started = loop.time()
    started_utc = utc_ms()
    runtime = loop.call_at(started + seconds, stop.set) if seconds is not None else None
    macro, news = config["macro"], config["news"]
    options = aiohttp.ClientTimeout(total=12, connect=5, sock_read=8)
    headers = {"User-Agent": "Mozilla/5.0 (compatible; Sentinel-Ingestion/0.1)"}
    notifications = None
    clean = False
    try:
        async with aiohttp.ClientSession(timeout=options, headers=headers) as session:
            paper = PaperRuntime(session, store, config, started_utc) if enable_paper else None
            if paper is not None:
                notifications = start_notifications(store, managed=config.get("radar", {}).get("enabled", False))
                store.health("storage", utc_ms(), "ok")
            crypto = CryptoCollector(session, store, config["crypto"], Binance(config["crypto"]), paper)
            async with asyncio.TaskGroup() as group:
                workers = [
                    group.create_task(crypto.run(), name="crypto"),
                    group.create_task(poll_loop("macro", store, macro["poll_sec"], lambda: [
                        macro_symbol(session, macro["urls"], symbol, asset)
                        for symbol, asset in macro["symbols"].items()
                    ]), name="macro"),
                    group.create_task(maintain(store), name="retention"),
                    group.create_task(watch_clock(store), name="clock"),
                ]
                if paper is not None and config.get("radar", {}).get("enabled"):
                    from .desk import settings as runtime_settings
                    from .radar import Radar
                    from .radar_feeds import mover_loop

                    radar = Radar(session, store, paper, config, notifications[0] if notifications else None)
                    workers += [group.create_task(radar.news_loop(), name="news"),
                                group.create_task(radar.run(), name="radar"),
                                group.create_task(radar.outcome_loop(), name="outcomes"),
                                group.create_task(radar.equity_loop(), name="equities"),
                                group.create_task(radar.open_perp_loop(), name="open_perps"),
                                group.create_task(radar.webhook_loop(), name="webhooks"),
                                group.create_task(mover_loop(session, store, config.get("mover_exclude_symbols", ()),
                                                                ranges=radar.mover_ranges,
                                                                exclusions_loader=radar.muted_movers),
                                                  name="crypto_movers")]
                    LOG.info("radar execution_mode=%s auto_execute_v1=%s",
                             runtime_settings(store.db, utc_ms())["execution_mode"], config.get("auto_execute_v1", False))
                else:
                    workers.append(group.create_task(poll_loop("news", store, news["poll_sec"], lambda: [
                        news_feed(session, source, url, news["max_entries_per_feed"])
                        for source, url in news["feeds"].items()
                    ]), name="news"))
                if paper is not None:
                    workers += [group.create_task(paper.bars.run(), name="bars"),
                                group.create_task(paper.run(), name="paper")]
                if store.db.execute("SELECT 1 FROM sqlite_schema WHERE name='watchdog_incidents'").fetchone():
                    from .watchdog import Watchdog

                    # Local SQLite and filesystem checks only; alerts go to Telegram when it is set up.
                    watchdog = Watchdog(store, notifications[0] if notifications else None, started_ts_ms=started_utc)
                    workers.append(group.create_task(watchdog.run(), name="watchdog"))
                if paper is not None and notifications is not None:
                    from .telegram_ops import CommandPoller

                    # Idle until the operator turns commands on in Settings; read-only plus /pause.
                    poller = CommandPoller(store, notifications[0], paper_config=config.get("paper"))
                    workers.append(group.create_task(poller.run(), name="telegram_commands"))
                LOG.info("started duration=%s paper=%s",
                         f"{seconds:.3f}s" if seconds is not None else "until stopped", enable_paper)
                await stop.wait()
                elapsed = loop.time() - started
                for worker in workers:
                    worker.cancel()
            LOG.info("all adapter tasks stopped active_elapsed=%.3fs", elapsed)
            if paper is not None:
                paper.paper.mark_account(utc_ms())
            clean = True
    finally:
        if notifications is not None:
            await stop_notifications(notifications, store, clean)
        if runtime is not None:
            runtime.cancel()
        for signum in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(signum)


def main():
    parser = argparse.ArgumentParser(description="Sentinel public market data and paper account")
    parser.add_argument("--seconds", type=duration, help="stop ingestion after this many seconds")
    parser.add_argument("--config", type=Path, default=Path("config.yaml"))
    parser.add_argument("--host", help="dashboard listen address")
    parser.add_argument("--port", type=int, help="dashboard listen port")
    parser.add_argument("--days", type=int, help="number of historical days to replay")
    parser.add_argument("--symbols", help="comma-separated Binance USDT markets")
    parser.add_argument("--half-spread-bps", type=float, help="historical modeled half-spread in bps")
    parser.add_argument("--strategy-set", choices=("v1", "v2", "trend_v2_solo", "breakout_1d_v3"),
                        help="offline strategy family, default v1")
    parser.add_argument("--split-reset", action="store_true", help="run independent 60/40 replay accounts")
    parser.add_argument("--folds", type=int, help="partition the replay into equal independent folds")
    parser.add_argument("--risk-per-trade-pct", type=float, help="override risk per trade in the replay only")
    parser.add_argument("--max-same-direction", type=int, help="cap positions per side in the daily breakout replay")
    parser.add_argument("--end-ts-ms", type=int, help="replay end at an exact UTC execution-bar boundary")
    parser.add_argument("--out", type=Path, help="new replay database under data/backtests")
    parser.add_argument("--db", type=Path, help="database to read for attribution")
    parser.add_argument("--json-out", type=Path, help="write attribution JSON to a new file")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--paper", action="store_true", help="enable the simulated account and strategies")
    modes.add_argument("--status", action="store_true", help="print the paper and feed status as read-only JSON")
    modes.add_argument("--test-telegram", action="store_true", help="send one test notification from the environment")
    modes.add_argument("--web", action="store_true", help="run the loopback paper trading desk API and UI")
    modes.add_argument("--backtest", action="store_true", help="replay public Binance historical bars")
    modes.add_argument("--report", action="store_true", help="report from an existing read-only database")
    modes.add_argument("--backup", action="store_true", help="make a verified online SQLite backup")
    modes.add_argument("--check-migrations", action="store_true",
                       help="rehearse pending migrations on a temporary copy of the database and print JSON")
    args = parser.parse_args()
    offline = args.backtest or args.report or args.backup or args.check_migrations
    if (args.status or args.test_telegram or args.web or offline) and args.seconds is not None:
        parser.error("--seconds is only for ingestion")
    if (args.host is not None or args.port is not None) and not args.web:
        parser.error("--host and --port require --web")
    if not args.backtest and (args.split_reset or any(value is not None for value in (
            args.days, args.symbols, args.out, args.half_spread_bps, args.strategy_set,
            args.folds, args.risk_per_trade_pct, args.max_same_direction, args.end_ts_ms))):
        parser.error("historical replay options require --backtest")
    if (args.json_out is not None and not args.report) or (args.db is not None and not (args.report or args.check_migrations)):
        parser.error("--json-out requires --report; --db requires --report or --check-migrations")
    if not (args.paper or args.status or args.test_telegram or args.web or offline) and args.seconds is None:
        parser.error("ingestion-only mode requires --seconds")
    if args.test_telegram:
        return asyncio.run(send_test())
    root = args.config.resolve().parent
    try:
        if sqlite3.sqlite_version_info < (3, 45, 1):
            raise RuntimeError("SQLite >= 3.45.1 required")
        config = yaml.safe_load(args.config.read_text(encoding="utf-8"))
        db_path = root / config["database"]
        if args.backtest:
            from .backtest import run_backtest
            from .history import normalize_symbols

            directory = root / "data" / "backtests"
            if directory.resolve() != directory:
                raise ValueError("backtest directory must be a real project directory")
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            paths = args.out or (Path("data/backtests") / f"run-{utc_ms()}.db")
            result = run_backtest(directory, root / paths, args.days if args.days is not None else 90,
                                  normalize_symbols(args.symbols or "BTCUSDT,ETHUSDT,SOLUSDT"), config,
                                  args.half_spread_bps if args.half_spread_bps is not None else 1.0,
                                  strategy_set=args.strategy_set or "v1", split_reset=args.split_reset,
                                  folds=args.folds, risk=args.risk_per_trade_pct, end_ms=args.end_ts_ms,
                                  max_same_direction=args.max_same_direction)
            print(result)
            return 0
        if args.report:
            from .analytics import report, summary

            outcome = report(root / args.db if args.db is not None else db_path)
            if args.json_out is not None:
                with (root / args.json_out).open("x", encoding="utf-8") as destination:
                    json.dump(outcome, destination, indent=2, allow_nan=False)
                    destination.write("\n")
            summary(outcome)
            return 0
        if args.check_migrations:
            from .storage import check_migrations

            outcome = check_migrations(root / args.db if args.db is not None else db_path)
            print(json.dumps(outcome, indent=2, allow_nan=False))
            return 0 if outcome["status"] == "ok" else 1
        if args.backup:
            from .backup import backup

            print("Verified backup:", backup(db_path, root / "data" / "backups"))
            return 0
        if args.web:
            from .web import run

            validate_web(config)
            settings = config.get("web", {})
            host = args.host if args.host is not None else settings.get("host", "127.0.0.1")
            port = args.port if args.port is not None else settings.get("port", 8787)
            if not isinstance(host, str) or not host.strip() or type(port) is not int or not 1 <= port <= 65535:
                raise ValueError("dashboard needs a listen address and a port in [1, 65535]")
            run(db_path, host, port, config.get("paper"), config)
            return 0
        if args.status:
            print(json.dumps(read_db(db_path, snapshot), indent=2, allow_nan=False))
            return 0
        validate(config, args.paper)
        log_path = root / config["logs"]["path"]
        for path in (db_path.parent, log_path.parent):
            path.mkdir(parents=True, exist_ok=True)
            require_disk(path, config["retention"]["minimum_free_gib"] * 1024**3)
        with (db_path.parent / ".ingestion.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise RuntimeError("ingestion is already running for this data directory") from error
            configure_logs(log_path, config["logs"]["file_mib"], config["logs"]["backups"])
            with closing(open_db(db_path)) as db:
                from .integrations import seed_defaults
                from .signal_rules import seed_indicators

                now = utc_ms()
                seed_defaults(db, config, now)
                seed_indicators(db, now)
                store = Storage(db, db_path, config["retention"], log_path=log_path)
                asyncio.run(run_ingestion(store, config, args.seconds, args.paper))
                store.prune(utc_ms())
                busy, _, _ = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                if busy:
                    LOG.warning("an external SQLite reader prevented checkpoint truncation")
                LOG.info("database checkpointed and closing (busy=%d)", busy)
    except (LowDiskError, OSError, sqlite3.Error, aiohttp.ClientError, KeyError, TypeError, ValueError, RuntimeError,
            yaml.YAMLError, ExceptionGroup) as error:
        LOG.error("ingestion aborted: %s", error, exc_info=isinstance(error, ExceptionGroup))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
