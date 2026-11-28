ALTER TABLE paper_positions ADD COLUMN trailing_stop_pct REAL
    CHECK (trailing_stop_pct IS NULL OR trailing_stop_pct BETWEEN 0.25 AND 25.0);
ALTER TABLE paper_positions ADD COLUMN peak_favorable_price REAL CHECK (peak_favorable_price IS NULL OR peak_favorable_price > 0);
ALTER TABLE paper_positions ADD COLUMN realized_partial_pnl_usd REAL NOT NULL DEFAULT 0;
ALTER TABLE paper_positions ADD COLUMN trailing_stop_active INTEGER NOT NULL DEFAULT 0 CHECK (trailing_stop_active IN (0,1));
ALTER TABLE position_close_requests ADD COLUMN close_pct REAL NOT NULL DEFAULT 100.0 CHECK (close_pct > 0 AND close_pct <= 100.0);

-- Move the proposal child with its parent so foreign keys remain enabled during the rebuild.
DROP TRIGGER audit_radar_trade_close;
ALTER TABLE paper_equity_ledger RENAME TO paper_equity_ledger_v8;
ALTER TABLE trade_proposals RENAME TO trade_proposals_v8;
ALTER TABLE proposal_outcomes RENAME TO proposal_outcomes_v8;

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
            AND funding_boundary_ms >= 0 AND funding_boundary_ms <= ts_ms AND funding_boundary_ms % 28800000 = 0)
        OR (event_type <> 'FUNDING' AND funding_boundary_ms IS NULL))
) STRICT;

CREATE TABLE trade_proposals (
    id INTEGER PRIMARY KEY,
    created_ts_ms INTEGER NOT NULL CHECK (created_ts_ms BETWEEN 1 AND 253402300799999),
    expires_ts_ms INTEGER NOT NULL CHECK (expires_ts_ms BETWEEN created_ts_ms+1 AND 253402300799999),
    status TEXT NOT NULL CHECK (status IN ('PENDING','APPROVED','EXECUTED','REJECTED','EXPIRED','FAILED')),
    execution_origin TEXT CHECK (execution_origin IN ('AUTO','MANUAL','DISCRETIONARY')),
    asset_class TEXT NOT NULL CHECK (asset_class IN ('crypto','equity','commodity')),
    symbol TEXT NOT NULL, venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot','perp','equity_sim')),
    direction TEXT NOT NULL CHECK (direction IN ('LONG','SHORT')),
    trigger_type TEXT NOT NULL CHECK (trigger_type IN ('CATALYST','TECHNICAL','MOVER','CONFLUENCE','MANUAL')),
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
    event_risk_warning INTEGER NOT NULL DEFAULT 0 CHECK (event_risk_warning IN (0,1)),
    sec_item_codes TEXT,
    ai_verdict_json TEXT CHECK (ai_verdict_json IS NULL OR (json_valid(ai_verdict_json) AND json_type(ai_verdict_json)='object')),
    trailing_stop_pct REAL CHECK (trailing_stop_pct IS NULL OR trailing_stop_pct BETWEEN 0.25 AND 25.0),
    CHECK (status NOT IN ('APPROVED','EXECUTED') OR execution_origin IS NOT NULL),
    CHECK ((status='EXECUTED') = (position_id IS NOT NULL))
) STRICT;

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

INSERT INTO paper_equity_ledger SELECT * FROM paper_equity_ledger_v8;
INSERT INTO trade_proposals SELECT *,NULL FROM trade_proposals_v8;
INSERT INTO proposal_outcomes SELECT * FROM proposal_outcomes_v8;
DROP TABLE proposal_outcomes_v8;
DROP TABLE trade_proposals_v8;
DROP TABLE paper_equity_ledger_v8;

CREATE UNIQUE INDEX paper_init_idx ON paper_equity_ledger (event_type) WHERE event_type = 'INIT';
CREATE UNIQUE INDEX paper_funding_once_idx ON paper_equity_ledger (position_id, funding_boundary_ms)
    WHERE event_type = 'FUNDING';
CREATE INDEX paper_ledger_ts_idx ON paper_equity_ledger (ts_ms);
CREATE INDEX paper_periodic_mark_ts_idx ON paper_equity_ledger (ts_ms) WHERE event_type = 'MARK';
CREATE INDEX radar_dedup ON trade_proposals(symbol,direction,created_ts_ms DESC);
CREATE INDEX radar_queue ON trade_proposals(status,expires_ts_ms,id);
CREATE INDEX radar_decisions ON trade_proposals(decided_ts_ms DESC,id DESC);
CREATE INDEX radar_auto ON trade_proposals(execution_origin,status,decided_ts_ms);
CREATE INDEX radar_regime ON trade_proposals(regime_snapshot_id);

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

CREATE INDEX outcome_state_created_idx ON proposal_outcomes(hypothetical_outcome,created_ts_ms);
CREATE INDEX outcome_created_idx ON proposal_outcomes(created_ts_ms);

CREATE TABLE position_partials (
    id INTEGER PRIMARY KEY,
    position_id INTEGER NOT NULL REFERENCES paper_positions(id),
    ts_ms INTEGER NOT NULL,
    close_pct REAL NOT NULL CHECK (close_pct > 0 AND close_pct < 100),
    qty_closed REAL NOT NULL CHECK (qty_closed > 0),
    exit_price REAL NOT NULL CHECK (exit_price > 0),
    gross_pnl_usd REAL NOT NULL,
    fees_usd REAL NOT NULL CHECK (fees_usd >= 0),
    funding_realized_usd REAL NOT NULL,
    net_pnl_usd REAL NOT NULL
) STRICT;
CREATE INDEX position_partials_time_idx ON position_partials(position_id, ts_ms);
