-- Phase 15A: resting Limit / Stop-Entry paper orders and an automated first take-profit slice.
CREATE TABLE pending_orders (
    id INTEGER PRIMARY KEY,
    proposal_id INTEGER REFERENCES trade_proposals (id),
    season_id INTEGER NOT NULL DEFAULT 1 REFERENCES paper_seasons (id),
    created_ts_ms INTEGER NOT NULL CHECK (created_ts_ms >= 1),
    expires_ts_ms INTEGER NOT NULL CHECK (expires_ts_ms > created_ts_ms),
    status TEXT NOT NULL DEFAULT 'WORKING' CHECK (status IN ('WORKING', 'FILLED', 'CANCELLED', 'EXPIRED', 'FAILED')),
    order_type TEXT NOT NULL CHECK (order_type IN ('LIMIT', 'STOP_ENTRY')),
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot', 'perp', 'equity_sim')),
    direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
    trigger_price REAL NOT NULL CHECK (trigger_price > 0),
    stop_loss REAL NOT NULL CHECK (stop_loss > 0),
    take_profit REAL NOT NULL CHECK (take_profit > 0),
    tp1_price REAL CHECK (tp1_price IS NULL OR tp1_price > 0),
    tp1_close_pct REAL CHECK (tp1_close_pct IS NULL OR (tp1_close_pct >= 10 AND tp1_close_pct <= 90)),
    auto_breakeven_on_tp1 INTEGER NOT NULL DEFAULT 0 CHECK (auto_breakeven_on_tp1 IN (0, 1)),
    trailing_stop_pct REAL CHECK (trailing_stop_pct IS NULL OR (trailing_stop_pct >= 0.25 AND trailing_stop_pct <= 25.0)),
    sizing_mode TEXT NOT NULL DEFAULT 'RISK_PCT' CHECK (sizing_mode IN ('RISK_PCT', 'MARGIN_USD')),
    risk_pct REAL CHECK (risk_pct IS NULL OR (risk_pct >= 0.0001 AND risk_pct <= 2.0)),
    requested_margin_usd REAL CHECK (requested_margin_usd IS NULL OR requested_margin_usd >= 10),
    margin_mode TEXT NOT NULL DEFAULT 'CROSS' CHECK (margin_mode IN ('CROSS', 'ISOLATED')),
    leverage INTEGER NOT NULL DEFAULT 1 CHECK (leverage BETWEEN 1 AND 100),
    reserved_margin_usd REAL NOT NULL DEFAULT 0 CHECK (reserved_margin_usd >= 0),
    note TEXT NOT NULL DEFAULT '' CHECK (length(note) <= 500),
    resolved_ts_ms INTEGER CHECK (resolved_ts_ms IS NULL OR resolved_ts_ms >= created_ts_ms),
    position_id INTEGER UNIQUE REFERENCES paper_positions (id),
    result_note TEXT,
    CHECK (market_type = 'perp' OR leverage = 1),
    CHECK (market_type <> 'spot' OR direction = 'LONG'),
    CHECK ((status = 'WORKING') = (resolved_ts_ms IS NULL)),
    CHECK ((status = 'FILLED') = (position_id IS NOT NULL)),
    CHECK ((sizing_mode = 'RISK_PCT') = (risk_pct IS NOT NULL AND requested_margin_usd IS NULL)
        OR (sizing_mode = 'MARGIN_USD' AND requested_margin_usd IS NOT NULL)),
    CHECK ((tp1_price IS NULL) = (tp1_close_pct IS NULL)),
    CHECK (tp1_price IS NOT NULL OR auto_breakeven_on_tp1 = 0)
) STRICT;
CREATE INDEX pending_orders_status_symbol_idx ON pending_orders (status, symbol);
CREATE INDEX pending_orders_status_expiry_idx ON pending_orders (status, expires_ts_ms);
CREATE INDEX pending_orders_proposal_idx ON pending_orders (proposal_id);

ALTER TABLE paper_positions ADD COLUMN tp1_price REAL CHECK (tp1_price IS NULL OR tp1_price > 0);
ALTER TABLE paper_positions ADD COLUMN tp1_close_pct REAL
    CHECK (tp1_close_pct IS NULL OR (tp1_close_pct >= 10 AND tp1_close_pct <= 90));
ALTER TABLE paper_positions ADD COLUMN tp1_hit INTEGER NOT NULL DEFAULT 0 CHECK (tp1_hit IN (0, 1));
ALTER TABLE paper_positions ADD COLUMN auto_breakeven_on_tp1 INTEGER NOT NULL DEFAULT 0
    CHECK (auto_breakeven_on_tp1 IN (0, 1));
