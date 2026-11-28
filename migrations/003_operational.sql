ALTER TABLE paper_risk_state ADD COLUMN max_drawdown_pct REAL NOT NULL DEFAULT 0
    CHECK (max_drawdown_pct >= 0);

UPDATE paper_risk_state SET max_drawdown_pct = COALESCE(
    (SELECT MAX(drawdown_pct) FROM paper_equity_ledger), 0
);

CREATE INDEX paper_periodic_mark_ts_idx ON paper_equity_ledger (ts_ms) WHERE event_type = 'MARK';
CREATE INDEX signals_regime_idx ON signals (regime_snapshot_id);
CREATE INDEX paper_closed_ts_idx ON paper_positions (closed_ts_ms) WHERE status = 'CLOSED';
