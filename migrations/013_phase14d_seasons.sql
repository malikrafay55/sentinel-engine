-- Phase 14D: paper account seasons. History is never deleted: every position and ledger row keeps
-- the season it belonged to, and a new season starts its own INIT row.
CREATE TABLE paper_seasons (
    id INTEGER PRIMARY KEY,
    season_number INTEGER NOT NULL UNIQUE CHECK (season_number >= 1),
    name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 80),
    started_ts_ms INTEGER NOT NULL CHECK (started_ts_ms >= 0),
    ended_ts_ms INTEGER CHECK (ended_ts_ms IS NULL OR ended_ts_ms >= started_ts_ms),
    starting_balance_usd REAL NOT NULL CHECK (starting_balance_usd > 0),
    ending_balance_usd REAL,
    ending_equity_usd REAL,
    net_pnl_usd REAL,
    max_drawdown_pct REAL,
    trades_closed INTEGER CHECK (trades_closed IS NULL OR trades_closed >= 0),
    win_rate_pct REAL,
    profit_factor REAL,
    note TEXT NOT NULL DEFAULT '' CHECK (length(note) <= 500)
) STRICT;

-- At most one season is active.
CREATE UNIQUE INDEX one_active_season_idx ON paper_seasons ((ended_ts_ms IS NULL)) WHERE ended_ts_ms IS NULL;

INSERT INTO paper_seasons (id, season_number, name, started_ts_ms, starting_balance_usd)
SELECT 1, 1, 'Season 1',
    COALESCE((SELECT MIN(ts_ms) FROM paper_equity_ledger WHERE event_type = 'INIT'),
             CAST(unixepoch('subsec') * 1000 AS INTEGER)),
    COALESCE((SELECT balance_usd FROM paper_equity_ledger WHERE event_type = 'INIT' ORDER BY ts_ms, id LIMIT 1),
             10000.0);

CREATE TRIGGER paper_seasons_keep BEFORE DELETE ON paper_seasons
BEGIN SELECT RAISE(ABORT, 'paper seasons are permanent history'); END;

-- SQLite cannot add a REFERENCES column with a non-NULL default while foreign keys are on,
-- so the season link is a CHECKed column guarded by triggers instead of a declared foreign key.
ALTER TABLE paper_positions ADD COLUMN season_id INTEGER NOT NULL DEFAULT 1 CHECK (season_id >= 1);
ALTER TABLE paper_equity_ledger ADD COLUMN season_id INTEGER NOT NULL DEFAULT 1 CHECK (season_id >= 1);

CREATE TRIGGER paper_positions_season_insert BEFORE INSERT ON paper_positions
WHEN NOT EXISTS (SELECT 1 FROM paper_seasons WHERE id = NEW.season_id)
BEGIN SELECT RAISE(ABORT, 'unknown paper season'); END;
CREATE TRIGGER paper_positions_season_update BEFORE UPDATE OF season_id ON paper_positions
WHEN NOT EXISTS (SELECT 1 FROM paper_seasons WHERE id = NEW.season_id)
BEGIN SELECT RAISE(ABORT, 'unknown paper season'); END;
CREATE TRIGGER paper_ledger_season_insert BEFORE INSERT ON paper_equity_ledger
WHEN NOT EXISTS (SELECT 1 FROM paper_seasons WHERE id = NEW.season_id)
BEGIN SELECT RAISE(ABORT, 'unknown paper season'); END;
CREATE TRIGGER paper_ledger_season_update BEFORE UPDATE OF season_id ON paper_equity_ledger
WHEN NOT EXISTS (SELECT 1 FROM paper_seasons WHERE id = NEW.season_id)
BEGIN SELECT RAISE(ABORT, 'unknown paper season'); END;

DROP INDEX IF EXISTS paper_init_idx;
CREATE UNIQUE INDEX paper_init_idx ON paper_equity_ledger (season_id, event_type) WHERE event_type = 'INIT';
CREATE INDEX paper_positions_season_idx ON paper_positions (season_id, status, closed_ts_ms DESC);
CREATE INDEX paper_ledger_season_idx ON paper_equity_ledger (season_id, ts_ms, id);
