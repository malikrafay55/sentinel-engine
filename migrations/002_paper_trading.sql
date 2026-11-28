CREATE TABLE ohlcv_bars (
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot', 'perp')),
    interval TEXT NOT NULL CHECK (interval IN ('15m', '1h')),
    open_ts_ms INTEGER NOT NULL CHECK (open_ts_ms >= 0),
    close_ts_ms INTEGER NOT NULL CHECK (close_ts_ms > open_ts_ms),
    open REAL NOT NULL CHECK (open > 0),
    high REAL NOT NULL CHECK (high >= open AND high >= close),
    low REAL NOT NULL CHECK (low > 0 AND low <= open AND low <= close),
    close REAL NOT NULL CHECK (close > 0),
    volume REAL NOT NULL CHECK (volume >= 0),
    is_closed INTEGER NOT NULL CHECK (is_closed IN (0, 1)),
    PRIMARY KEY (symbol, venue, market_type, interval, open_ts_ms)
) STRICT, WITHOUT ROWID;

CREATE TABLE regime_snapshots (
    id INTEGER PRIMARY KEY,
    ts_ms INTEGER NOT NULL CHECK (ts_ms >= 0),
    macro_state TEXT NOT NULL CHECK (macro_state IN ('RISK_ON', 'RISK_OFF', 'NEUTRAL', 'MARKET_CLOSED')),
    vol_state TEXT NOT NULL CHECK (vol_state IN ('LOW', 'NORMAL', 'HIGH')),
    spx_change_pct REAL,
    oil_change_pct REAL,
    vix_level REAL,
    dxy_change_pct REAL,
    recent_macro_news_count INTEGER NOT NULL CHECK (recent_macro_news_count >= 0),
    details_json TEXT NOT NULL CHECK (json_valid(details_json) AND json_type(details_json) = 'object')
) STRICT;

CREATE INDEX regime_ts_idx ON regime_snapshots (ts_ms);

CREATE TABLE signals (
    id INTEGER PRIMARY KEY,
    ts_ms INTEGER NOT NULL CHECK (ts_ms >= 0),
    strategy_name TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot', 'perp')),
    direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
    status TEXT NOT NULL CHECK (status IN ('EMITTED', 'EXECUTED', 'REJECTED_RISK', 'EXPIRED')),
    entry_ref_price REAL NOT NULL CHECK (entry_ref_price > 0),
    stop_loss REAL NOT NULL CHECK (stop_loss > 0),
    take_profit REAL NOT NULL CHECK (take_profit > 0),
    confidence REAL NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    rationale TEXT NOT NULL,
    regime_snapshot_id INTEGER NOT NULL REFERENCES regime_snapshots (id),
    rejection_reason TEXT,
    trigger_close_ts_ms INTEGER NOT NULL CHECK (trigger_close_ts_ms >= 0 AND trigger_close_ts_ms <= ts_ms),
    UNIQUE (strategy_name, strategy_version, symbol, venue, market_type, trigger_close_ts_ms),
    CHECK (market_type = 'perp' OR direction = 'LONG')
) STRICT;

CREATE INDEX signal_cooldown_idx ON signals (strategy_name, symbol, ts_ms);

CREATE TABLE paper_positions (
    id INTEGER PRIMARY KEY,
    signal_id INTEGER NOT NULL UNIQUE REFERENCES signals (id),
    strategy_name TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot', 'perp')),
    direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
    status TEXT NOT NULL CHECK (status IN ('OPEN', 'CLOSED')),
    qty REAL NOT NULL CHECK (qty > 0),
    entry_price REAL NOT NULL CHECK (entry_price > 0),
    stop_loss REAL NOT NULL CHECK (stop_loss > 0),
    take_profit REAL NOT NULL CHECK (take_profit > 0),
    opened_ts_ms INTEGER NOT NULL CHECK (opened_ts_ms >= 0),
    closed_ts_ms INTEGER,
    exit_price REAL CHECK (exit_price > 0),
    exit_reason TEXT CHECK (exit_reason IN ('STOP_LOSS', 'TAKE_PROFIT', 'TRAILING_STOP', 'SIGNAL_EXIT', 'KILL_SWITCH')),
    gross_pnl_usd REAL NOT NULL DEFAULT 0,
    fees_usd REAL NOT NULL CHECK (fees_usd >= 0),
    funding_usd REAL NOT NULL DEFAULT 0,
    net_pnl_usd REAL NOT NULL DEFAULT 0,
    unrealized_pnl_usd REAL NOT NULL,
    CHECK (market_type = 'perp' OR direction = 'LONG'),
    CHECK ((status = 'OPEN' AND closed_ts_ms IS NULL AND exit_price IS NULL AND exit_reason IS NULL)
        OR (status = 'CLOSED' AND closed_ts_ms IS NOT NULL AND closed_ts_ms >= opened_ts_ms
            AND exit_price IS NOT NULL AND exit_reason IS NOT NULL AND unrealized_pnl_usd = 0))
) STRICT;

CREATE UNIQUE INDEX one_open_per_symbol_idx ON paper_positions (symbol) WHERE status = 'OPEN';

CREATE TABLE paper_equity_ledger (
    id INTEGER PRIMARY KEY,
    ts_ms INTEGER NOT NULL CHECK (ts_ms >= 0),
    event_type TEXT NOT NULL CHECK (event_type IN ('INIT', 'OPEN', 'FUNDING', 'CLOSE', 'MARK')),
    balance_usd REAL NOT NULL,
    equity_usd REAL NOT NULL,
    open_positions_count INTEGER NOT NULL CHECK (open_positions_count >= 0),
    drawdown_pct REAL NOT NULL CHECK (drawdown_pct >= 0),
    position_id INTEGER REFERENCES paper_positions (id),
    note TEXT,
    funding_boundary_ms INTEGER,
    CHECK ((event_type = 'FUNDING' AND position_id IS NOT NULL AND funding_boundary_ms IS NOT NULL
            AND funding_boundary_ms >= 0 AND funding_boundary_ms <= ts_ms AND funding_boundary_ms % 28800000 = 0)
        OR (event_type <> 'FUNDING' AND funding_boundary_ms IS NULL))
) STRICT;

CREATE UNIQUE INDEX paper_init_idx ON paper_equity_ledger (event_type) WHERE event_type = 'INIT';
CREATE UNIQUE INDEX paper_funding_once_idx ON paper_equity_ledger (position_id, funding_boundary_ms)
    WHERE event_type = 'FUNDING';
CREATE INDEX paper_ledger_ts_idx ON paper_equity_ledger (ts_ms);

CREATE TABLE paper_risk_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    peak_equity_usd REAL NOT NULL CHECK (peak_equity_usd > 0),
    halted_ts_ms INTEGER CHECK (halted_ts_ms >= 0)
) STRICT;
