CREATE TABLE core_perp_deltas (
    symbol TEXT PRIMARY KEY CHECK (symbol IN ('BTCUSDT','ETHUSDT','SOLUSDT')),
    day_change_pct REAL NOT NULL,
    received_ts_ms INTEGER NOT NULL
) STRICT;
