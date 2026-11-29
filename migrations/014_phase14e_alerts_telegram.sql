-- Phase 14E: opt-in Telegram commands and custom price alerts.
-- runtime_settings has no foreign keys or triggers, so it is rebuilt in place to widen its CHECK.
ALTER TABLE runtime_settings RENAME TO runtime_settings_v13;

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
        ELSE 0 END IS TRUE)
) STRICT;

INSERT INTO runtime_settings SELECT * FROM runtime_settings_v13;
DROP TABLE runtime_settings_v13;
INSERT OR IGNORE INTO runtime_settings VALUES
    ('telegram_commands_enabled','false',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM');

CREATE TABLE price_alerts (
    id INTEGER PRIMARY KEY,
    symbol TEXT NOT NULL CHECK (length(symbol) BETWEEN 1 AND 20),
    market_type TEXT NOT NULL CHECK (market_type IN ('spot', 'perp', 'equity_sim')),
    condition TEXT NOT NULL CHECK (condition IN ('ABOVE', 'BELOW')),
    target_price REAL NOT NULL CHECK (target_price > 0),
    note TEXT NOT NULL DEFAULT '' CHECK (length(note) <= 200),
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'TRIGGERED', 'CANCELLED')),
    created_ts_ms INTEGER NOT NULL CHECK (created_ts_ms >= 1),
    triggered_ts_ms INTEGER CHECK (triggered_ts_ms IS NULL OR triggered_ts_ms >= created_ts_ms),
    triggered_price REAL CHECK (triggered_price IS NULL OR triggered_price > 0),
    cancelled_ts_ms INTEGER CHECK (cancelled_ts_ms IS NULL OR cancelled_ts_ms >= created_ts_ms),
    CHECK ((status = 'TRIGGERED') = (triggered_ts_ms IS NOT NULL AND triggered_price IS NOT NULL)),
    CHECK ((status = 'CANCELLED') = (cancelled_ts_ms IS NOT NULL))
) STRICT;
CREATE INDEX price_alerts_status_idx ON price_alerts (status, symbol);
