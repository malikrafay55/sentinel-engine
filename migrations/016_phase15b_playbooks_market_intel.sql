-- Phase 15B: funding and basis scanner storage, and regime risk playbook settings.
ALTER TABLE runtime_settings RENAME TO runtime_settings_v15;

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
        WHEN 'daily_loss_limit_pct' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 0 AND 25
        WHEN 'weekly_loss_limit_pct' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 0 AND 50
        WHEN 'max_same_direction_crypto' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 1 AND 3
        WHEN 'telegram_commands_enabled' THEN json_type(value_json) IN ('true','false')
        WHEN 'regime_risk_scaling_enabled' THEN json_type(value_json) IN ('true','false')
        WHEN 'risk_off_scale_factor' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 0.25 AND 1.0
        ELSE 0 END IS TRUE)
) STRICT;

INSERT INTO runtime_settings SELECT * FROM runtime_settings_v15;
DROP TABLE runtime_settings_v15;
INSERT OR IGNORE INTO runtime_settings VALUES
    ('regime_risk_scaling_enabled','true',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('risk_off_scale_factor','0.5',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM');

-- Latest funding and mark/index basis per scanned USDT perpetual. One row per symbol, replaced each scan.
CREATE TABLE perp_funding_snapshots (
    symbol TEXT PRIMARY KEY CHECK (length(symbol) BETWEEN 5 AND 24),
    mark_price REAL NOT NULL CHECK (mark_price > 0),
    index_price REAL NOT NULL CHECK (index_price > 0),
    basis_bps REAL NOT NULL,
    funding_rate REAL NOT NULL CHECK (abs(funding_rate) < 1),
    funding_interval_hours INTEGER NOT NULL DEFAULT 8 CHECK (funding_interval_hours BETWEEN 1 AND 24),
    annualized_funding_pct REAL NOT NULL,
    next_funding_ts_ms INTEGER NOT NULL CHECK (next_funding_ts_ms >= 0),
    received_ts_ms INTEGER NOT NULL CHECK (received_ts_ms > 0)
) STRICT;
