CREATE TABLE crypto_quotes (
    id INTEGER PRIMARY KEY,
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot', 'perp')),
    bid REAL NOT NULL CHECK (bid > 0),
    ask REAL NOT NULL CHECK (ask >= bid),
    bid_size REAL NOT NULL CHECK (bid_size > 0),
    ask_size REAL NOT NULL CHECK (ask_size > 0),
    spread_bps REAL NOT NULL CHECK (spread_bps >= 0),
    funding_rate REAL,
    mark_price REAL CHECK (mark_price > 0),
    source_ts_ms INTEGER,
    received_ts_ms INTEGER NOT NULL,
    is_delayed INTEGER NOT NULL CHECK (is_delayed IN (0, 1))
) STRICT;

CREATE INDEX crypto_received_idx ON crypto_quotes (received_ts_ms);
CREATE INDEX crypto_instrument_idx ON crypto_quotes (symbol, venue, market_type, received_ts_ms);

CREATE TABLE macro_quotes (
    id INTEGER PRIMARY KEY,
    symbol TEXT NOT NULL,
    asset_class TEXT NOT NULL CHECK (asset_class IN ('index', 'commodity', 'fx', 'vol')),
    source TEXT NOT NULL,
    price REAL NOT NULL,
    change_pct REAL NOT NULL,
    source_ts_ms INTEGER NOT NULL,
    received_ts_ms INTEGER NOT NULL,
    is_delayed INTEGER NOT NULL CHECK (is_delayed IN (0, 1)),
    staleness_sec REAL NOT NULL
) STRICT;

CREATE INDEX macro_received_idx ON macro_quotes (received_ts_ms);
CREATE INDEX macro_symbol_idx ON macro_quotes (symbol, source, received_ts_ms);

CREATE TABLE news_items (
    id INTEGER PRIMARY KEY,
    content_sha256 TEXT NOT NULL UNIQUE CHECK (length(content_sha256) = 64),
    source TEXT NOT NULL,
    title TEXT NOT NULL,
    url TEXT NOT NULL,
    published_ts_ms INTEGER NOT NULL,
    received_ts_ms INTEGER NOT NULL,
    tags_json TEXT NOT NULL CHECK (json_valid(tags_json) AND json_type(tags_json) = 'array'),
    raw_summary TEXT NOT NULL
) STRICT;

CREATE INDEX news_published_idx ON news_items (published_ts_ms);

CREATE TABLE feed_health (
    adapter_name TEXT PRIMARY KEY NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ok', 'degraded', 'error')),
    last_ok_ts_ms INTEGER,
    last_error TEXT,
    error_count INTEGER NOT NULL DEFAULT 0 CHECK (error_count >= 0),
    reconnect_count INTEGER NOT NULL DEFAULT 0 CHECK (reconnect_count >= 0),
    rows_written INTEGER NOT NULL DEFAULT 0 CHECK (rows_written >= 0)
) STRICT;
