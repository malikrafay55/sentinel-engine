# Sentinel Engine

Phase 1 collects public Binance BBO and perpetual mark/funding, Yahoo Finance
cross-asset context, and publisher RSS headlines into a local SQLite database.
It requires Linux, Python 3.12, and SQLite 3.45.1 or newer.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pytest
.venv/bin/python -m sentinel --seconds 120
```

The command reads `config.yaml`, immediately polls the HTTP feeds and runs the
WebSocket channels concurrently. It stops on the monotonic deadline, SIGINT,
or SIGTERM. Paths in the YAML resolve relative to the configuration file.
The database, runtime logs and environment are excluded from Git.

Binance Spot bookTicker contains no source timestamp. Its spot rows use NULL
for that field and keep the UTC receipt time. Futures BBO uses the exchange
event time and may carry the latest mark and funding from a separate stream.
All macro rows carry the delayed flag and the signed age of the source quote.
News hashes normalized headlines and summaries and uses the publisher's
publication time for retention. Retention is checked at startup, periodically
and on clean shutdown. A local disk-space breach aborts ingestion and emits a
log entry. The process reports it in SQLite when the database is writable.

Add `--paper` to enable the Phase 2 simulated account, closed-candle collection,
regime snapshots and versioned strategies. Existing paper account state is
resumed on the same database. The engine uses only public market endpoints.
Shutdown preserves open simulated positions and their last observed marks.

```sh
.venv/bin/python -m sentinel --status
.venv/bin/python -m sentinel --test-telegram
systemctl --user status sentinel-engine.service
```

`--status` reads the existing SQLite database and prints JSON. With no duration,
`--paper` runs until signalled. The user unit passes the optional `.env` to the
process. Use `.env.example` as the template and keep `.env` owner-readable only.
`--test-telegram` uses environment variables of the invoking process. After
review, enable and start the installed user unit with
`systemctl --user enable --now sentinel-engine.service`.

The paper trading desk runs separately with
`.venv/bin/python -m sentinel --web` on `127.0.0.1:8787`. Its UI supports
operator approval in MANUAL mode and rule-based execution in AUTO mode.
PAUSED suspends new paper entries. Approvals, rejections, close requests,
and settings changes use the loopback action API. On a remote host, use a
localhost-only SSH forward to reach the desk. Static assets are served from
`web/` alongside `/api/health`, `/api/snapshot`, and the SSE endpoint
`/api/stream`.

`docs/private-access.md` covers the SSH forward and the optional private HTTPS
path. `docs/release-checks.md` lists what CI checks on every pull request and
the evidence to keep during an authorised rollout.

Historical diagnostics and backup run as separate commands.

```sh
.venv/bin/python -m sentinel --backtest --days 90 --out data/backtests/v1_90d_baseline.db
.venv/bin/python -m sentinel --report --db data/backtests/v1_90d_baseline.db
.venv/bin/python -m sentinel --backup
```

Replay uses closed Binance bars, synthetic bid/ask spreads and actual historical
funding rates. Macro, VIX and news inputs are absent. Results are diagnostic.
The optional user backup timer runs at 00:15 UTC once enabled after review.
