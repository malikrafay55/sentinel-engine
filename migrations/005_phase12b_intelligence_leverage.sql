-- Rebuild the position parent and its FK children under the existing migration transaction.
DROP TRIGGER audit_radar_trade_close;
ALTER TABLE trade_proposals ADD COLUMN margin_mode TEXT NOT NULL DEFAULT 'CROSS'
    CHECK (margin_mode IN ('CROSS','ISOLATED'));
ALTER TABLE trade_proposals ADD COLUMN leverage INTEGER NOT NULL DEFAULT 1
    CHECK (leverage BETWEEN 1 AND 100 AND (market_type='perp' OR leverage=1));
ALTER TABLE paper_positions RENAME TO paper_positions_v4;
ALTER TABLE paper_equity_ledger RENAME TO paper_equity_ledger_v4;
ALTER TABLE trade_proposals RENAME TO trade_proposals_v4;
ALTER TABLE position_close_requests RENAME TO position_close_requests_v4;


CREATE TABLE paper_positions (
    id INTEGER PRIMARY KEY,
    signal_id INTEGER NOT NULL UNIQUE REFERENCES signals (id),
    strategy_name TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot', 'perp', 'equity_sim')),
    direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
    status TEXT NOT NULL CHECK (status IN ('OPEN', 'CLOSED')),
    qty REAL NOT NULL CHECK (qty > 0),
    entry_price REAL NOT NULL CHECK (entry_price > 0),
    stop_loss REAL NOT NULL CHECK (stop_loss > 0),
    take_profit REAL NOT NULL CHECK (take_profit > 0),
    opened_ts_ms INTEGER NOT NULL CHECK (opened_ts_ms >= 0),
    closed_ts_ms INTEGER,
    exit_price REAL CHECK (exit_price > 0),
    exit_reason TEXT CHECK (exit_reason IN ('STOP_LOSS', 'TAKE_PROFIT', 'TRAILING_STOP', 'SIGNAL_EXIT', 'KILL_SWITCH', 'LIQUIDATION')),
    gross_pnl_usd REAL NOT NULL DEFAULT 0,
    fees_usd REAL NOT NULL CHECK (fees_usd >= 0),
    funding_usd REAL NOT NULL DEFAULT 0,
    net_pnl_usd REAL NOT NULL DEFAULT 0,
    unrealized_pnl_usd REAL NOT NULL,
    margin_mode TEXT NOT NULL DEFAULT 'CROSS' CHECK (margin_mode IN ('CROSS','ISOLATED')),
    leverage INTEGER NOT NULL DEFAULT 1 CHECK (leverage BETWEEN 1 AND 100),
    margin_used_usd REAL NOT NULL DEFAULT 0 CHECK (margin_used_usd >= 0),
    liquidation_price REAL CHECK (liquidation_price > 0),
    CHECK (market_type='perp' OR leverage=1),
    CHECK (market_type <> 'spot' OR direction = 'LONG'),
    CHECK ((status = 'OPEN' AND closed_ts_ms IS NULL AND exit_price IS NULL AND exit_reason IS NULL)
        OR (status = 'CLOSED' AND closed_ts_ms IS NOT NULL AND closed_ts_ms >= opened_ts_ms
            AND exit_price IS NOT NULL AND exit_reason IS NOT NULL AND unrealized_pnl_usd = 0))
) STRICT;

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

CREATE TABLE trade_proposals (
    id INTEGER PRIMARY KEY,
    created_ts_ms INTEGER NOT NULL CHECK (created_ts_ms BETWEEN 1 AND 253402300799999),
    expires_ts_ms INTEGER NOT NULL CHECK (expires_ts_ms BETWEEN created_ts_ms+1 AND 253402300799999),
    status TEXT NOT NULL CHECK (status IN ('PENDING','APPROVED','EXECUTED','REJECTED','EXPIRED','FAILED')),
    execution_origin TEXT CHECK (execution_origin IN ('AUTO','MANUAL')),
    asset_class TEXT NOT NULL CHECK (asset_class IN ('crypto','equity','commodity')),
    symbol TEXT NOT NULL, venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot','perp','equity_sim')),
    direction TEXT NOT NULL CHECK (direction IN ('LONG','SHORT')),
    trigger_type TEXT NOT NULL CHECK (trigger_type IN ('CATALYST','TECHNICAL','MOVER','CONFLUENCE')),
    catalyst_score REAL NOT NULL CHECK (catalyst_score BETWEEN 0 AND 100),
    technical_score REAL NOT NULL CHECK (technical_score BETWEEN 0 AND 100),
    macro_score REAL NOT NULL CHECK (macro_score BETWEEN 0 AND 100),
    composite_score REAL NOT NULL CHECK (composite_score BETWEEN 0 AND 100),
    ref_price REAL NOT NULL CHECK (ref_price>0), gap_pct REAL NOT NULL,
    gap_warning INTEGER NOT NULL CHECK (gap_warning IN (0,1)),
    stop_loss REAL NOT NULL CHECK (stop_loss>0), take_profit REAL NOT NULL CHECK (take_profit>0),
    suggested_risk_pct REAL NOT NULL CHECK (suggested_risk_pct>0 AND suggested_risk_pct<=1),
    headline TEXT, headline_url TEXT, rationale TEXT NOT NULL,
    regime_snapshot_id INTEGER REFERENCES regime_snapshots(id),
    decided_ts_ms INTEGER CHECK (decided_ts_ms BETWEEN created_ts_ms AND 253402300799999),
    decision_note TEXT, position_id INTEGER UNIQUE REFERENCES paper_positions(id),
    margin_mode TEXT NOT NULL DEFAULT 'CROSS' CHECK (margin_mode IN ('CROSS','ISOLATED')),
    leverage INTEGER NOT NULL DEFAULT 1 CHECK (leverage BETWEEN 1 AND 100 AND (market_type='perp' OR leverage=1)),
    CHECK (status NOT IN ('APPROVED','EXECUTED') OR execution_origin IS NOT NULL),
    CHECK ((status='EXECUTED') = (position_id IS NOT NULL))
) STRICT;

CREATE TABLE position_close_requests (
    id INTEGER PRIMARY KEY,
    position_id INTEGER NOT NULL REFERENCES paper_positions(id),
    requested_ts_ms INTEGER NOT NULL CHECK (requested_ts_ms BETWEEN 1 AND 253402300799999),
    note TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('CLOSE_REQUESTED','CLOSED','FAILED')),
    result TEXT
) STRICT;

INSERT INTO paper_positions
SELECT p.*, 'CROSS', 1, p.qty*p.entry_price, NULL FROM paper_positions_v4 p;
INSERT INTO paper_equity_ledger SELECT * FROM paper_equity_ledger_v4;
INSERT INTO trade_proposals SELECT * FROM trade_proposals_v4;
INSERT INTO position_close_requests SELECT * FROM position_close_requests_v4;
DROP TABLE position_close_requests_v4;
DROP TABLE trade_proposals_v4;
DROP TABLE paper_equity_ledger_v4;
DROP TABLE paper_positions_v4;


CREATE UNIQUE INDEX one_open_per_symbol_idx ON paper_positions (symbol) WHERE status = 'OPEN';
CREATE UNIQUE INDEX paper_init_idx ON paper_equity_ledger (event_type) WHERE event_type = 'INIT';
CREATE UNIQUE INDEX paper_funding_once_idx ON paper_equity_ledger (position_id, funding_boundary_ms)
    WHERE event_type = 'FUNDING';
CREATE INDEX paper_ledger_ts_idx ON paper_equity_ledger (ts_ms);
CREATE INDEX paper_periodic_mark_ts_idx ON paper_equity_ledger (ts_ms) WHERE event_type = 'MARK';
CREATE INDEX paper_closed_ts_idx ON paper_positions (closed_ts_ms) WHERE status = 'CLOSED';
CREATE INDEX radar_dedup ON trade_proposals(symbol,direction,created_ts_ms DESC);
CREATE INDEX radar_queue ON trade_proposals(status,expires_ts_ms,id);
CREATE INDEX radar_decisions ON trade_proposals(decided_ts_ms DESC,id DESC);
CREATE INDEX radar_auto ON trade_proposals(execution_origin,status,decided_ts_ms);
CREATE INDEX radar_regime ON trade_proposals(regime_snapshot_id);
CREATE UNIQUE INDEX radar_close_pending ON position_close_requests(position_id) WHERE status='CLOSE_REQUESTED';

CREATE INDEX radar_rejected_symbol_time ON trade_proposals(symbol,direction,decided_ts_ms)
    WHERE status='REJECTED';


CREATE TRIGGER audit_radar_trade_close AFTER UPDATE OF status ON paper_positions
WHEN NEW.status='CLOSED' AND OLD.status='OPEN'
BEGIN
    INSERT INTO audit_log(ts_ms,actor,event_type,entity_type,entity_id,summary,details_json)
    SELECT NEW.closed_ts_ms,'SYSTEM','POSITION_CLOSED','position',NEW.id,NEW.exit_reason,
           json_object('proposal_id',id,'net_pnl_usd',NEW.net_pnl_usd)
    FROM trade_proposals WHERE position_id=NEW.id;
END;

ALTER TABLE runtime_settings RENAME TO runtime_settings_v4;

CREATE TABLE runtime_settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL CHECK (json_valid(value_json)),
    updated_ts_ms INTEGER NOT NULL CHECK (updated_ts_ms BETWEEN 0 AND 253402300799999),
    updated_by TEXT NOT NULL CHECK (updated_by IN ('SYSTEM','USER')),
    CHECK (CASE key
        WHEN 'execution_mode' THEN json_extract(value_json,'$') IN ('MANUAL','AUTO','PAUSED')
        WHEN 'auto_min_score' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 0 AND 100
        WHEN 'auto_allow_gap_chase' THEN json_type(value_json) IN ('true','false')
        WHEN 'auto_max_daily_trades' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 0 AND 5
        WHEN 'margin_mode' THEN json_extract(value_json,'$') IN ('CROSS','ISOLATED')
        WHEN 'default_leverage' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 1 AND 100
        ELSE 0 END IS TRUE)
) STRICT;

INSERT INTO runtime_settings SELECT * FROM runtime_settings_v4;
DROP TABLE runtime_settings_v4;
INSERT OR IGNORE INTO runtime_settings VALUES
    ('margin_mode','"CROSS"',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('default_leverage','1',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM');

CREATE TABLE radar_scans (
    id INTEGER PRIMARY KEY,
    ts_ms INTEGER NOT NULL,
    regime_state TEXT,
    checked_count INTEGER NOT NULL,
    candidates_count INTEGER NOT NULL,
    details_json TEXT NOT NULL CHECK (json_valid(details_json))
) STRICT;
CREATE INDEX radar_scans_ts_idx ON radar_scans(ts_ms);

CREATE TABLE proposal_outcomes (
    proposal_id INTEGER PRIMARY KEY REFERENCES trade_proposals(id),
    symbol TEXT NOT NULL, market_type TEXT NOT NULL, direction TEXT NOT NULL, trigger_type TEXT NOT NULL,
    composite_score REAL NOT NULL, ref_price REAL NOT NULL, stop_loss REAL NOT NULL,
    take_profit REAL NOT NULL, created_ts_ms INTEGER NOT NULL,
    eval_1h_price REAL, eval_1h_pct REAL, eval_1h_ts_ms INTEGER,
    eval_4h_price REAL, eval_4h_pct REAL, eval_4h_ts_ms INTEGER,
    eval_24h_price REAL, eval_24h_pct REAL, eval_24h_ts_ms INTEGER,
    mfe_pct REAL NOT NULL DEFAULT 0, mae_pct REAL NOT NULL DEFAULT 0,
    hypothetical_outcome TEXT NOT NULL DEFAULT 'OPEN'
        CHECK (hypothetical_outcome IN ('OPEN','TARGET_HIT','STOP_HIT','EXPIRED_FLAT')),
    resolved_ts_ms INTEGER, last_checked_ts_ms INTEGER
) STRICT;
CREATE INDEX outcome_state_created_idx ON proposal_outcomes(hypothetical_outcome,created_ts_ms);
CREATE INDEX outcome_created_idx ON proposal_outcomes(created_ts_ms);
