-- Phase 14B: soft loss breakers, same-direction crypto cap and flatten-all pause reason.
-- runtime_settings has no foreign keys or triggers, so it is rebuilt in place to widen its CHECK.
ALTER TABLE runtime_settings RENAME TO runtime_settings_v11;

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
        ELSE 0 END IS TRUE)
) STRICT;

INSERT INTO runtime_settings SELECT * FROM runtime_settings_v11;
DROP TABLE runtime_settings_v11;
INSERT OR IGNORE INTO runtime_settings VALUES
    ('daily_loss_limit_pct','3.0',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('weekly_loss_limit_pct','6.0',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('max_same_direction_crypto','2',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM');

ALTER TABLE paper_risk_state ADD COLUMN soft_pause_reason TEXT
    CHECK (soft_pause_reason IS NULL OR soft_pause_reason IN ('DAILY_LOSS_LIMIT','WEEKLY_LOSS_LIMIT','FLATTEN_ALL'));
ALTER TABLE paper_risk_state ADD COLUMN soft_pause_ts_ms INTEGER
    CHECK (soft_pause_ts_ms IS NULL OR soft_pause_ts_ms >= 0);
