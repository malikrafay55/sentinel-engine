-- Binance settles some USDT perpetuals every 4 h or 1 h. Allow any whole-hour funding boundary.
ALTER TABLE paper_equity_ledger RENAME TO paper_equity_ledger_v9;

CREATE TABLE paper_equity_ledger (
    id INTEGER PRIMARY KEY,
    ts_ms INTEGER NOT NULL CHECK (ts_ms >= 0),
    event_type TEXT NOT NULL CHECK (event_type IN ('INIT', 'OPEN', 'FUNDING', 'PARTIAL_CLOSE', 'CLOSE', 'MARK')),
    balance_usd REAL NOT NULL,
    equity_usd REAL NOT NULL,
    open_positions_count INTEGER NOT NULL CHECK (open_positions_count >= 0),
    drawdown_pct REAL NOT NULL CHECK (drawdown_pct >= 0),
    position_id INTEGER REFERENCES paper_positions (id),
    note TEXT,
    funding_boundary_ms INTEGER,
    CHECK ((event_type = 'FUNDING' AND position_id IS NOT NULL AND funding_boundary_ms IS NOT NULL
            AND funding_boundary_ms >= 0 AND funding_boundary_ms <= ts_ms AND funding_boundary_ms % 3600000 = 0)
        OR (event_type <> 'FUNDING' AND funding_boundary_ms IS NULL))
) STRICT;

INSERT INTO paper_equity_ledger SELECT * FROM paper_equity_ledger_v9;
DROP TABLE paper_equity_ledger_v9;

CREATE UNIQUE INDEX paper_init_idx ON paper_equity_ledger (event_type) WHERE event_type = 'INIT';
CREATE UNIQUE INDEX paper_funding_once_idx ON paper_equity_ledger (position_id, funding_boundary_ms)
    WHERE event_type = 'FUNDING';
CREATE INDEX paper_ledger_ts_idx ON paper_equity_ledger (ts_ms);
CREATE INDEX paper_periodic_mark_ts_idx ON paper_equity_ledger (ts_ms) WHERE event_type = 'MARK';

-- Last known next settlement per perpetual, kept across restarts so missed settlements can be audited.
CREATE TABLE funding_schedule (
    symbol TEXT PRIMARY KEY,
    next_funding_ts_ms INTEGER NOT NULL CHECK (next_funding_ts_ms > 0),
    observed_ts_ms INTEGER NOT NULL CHECK (observed_ts_ms > 0)
) STRICT;
CREATE INDEX audit_entity_event_idx ON audit_log (entity_type, entity_id, event_type);
