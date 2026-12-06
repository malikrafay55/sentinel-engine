-- Widen the configurable paper AUTO entry limit while preserving saved settings.
ALTER TABLE runtime_settings RENAME TO runtime_settings_v21;

CREATE TABLE runtime_settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL CHECK (json_valid(value_json)),
    updated_ts_ms INTEGER NOT NULL CHECK (updated_ts_ms BETWEEN 0 AND 253402300799999),
    updated_by TEXT NOT NULL CHECK (updated_by IN ('SYSTEM','USER')),
    CHECK (CASE key
        WHEN 'execution_mode' THEN json_extract(value_json,'$') IN ('MANUAL','AUTO','PAUSED')
        WHEN 'auto_min_score' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 0 AND 100
        WHEN 'auto_allow_gap_chase' THEN json_type(value_json) IN ('true','false')
        WHEN 'auto_max_daily_trades' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 0 AND 35
        WHEN 'margin_mode' THEN json_extract(value_json,'$') IN ('CROSS','ISOLATED')
        WHEN 'default_leverage' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 1 AND 100
        WHEN 'daily_loss_limit_pct' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 0 AND 25
        WHEN 'weekly_loss_limit_pct' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 0 AND 50
        WHEN 'max_same_direction_crypto' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 1 AND 3
        WHEN 'telegram_commands_enabled' THEN json_type(value_json) IN ('true','false')
        WHEN 'regime_risk_scaling_enabled' THEN json_type(value_json) IN ('true','false')
        WHEN 'risk_off_scale_factor' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 0.25 AND 1.0
        WHEN 'auto_self_improve_enabled' THEN json_type(value_json) IN ('true','false')
        WHEN 'learning_apply_mode' THEN json_extract(value_json,'$') IN ('ADVISORY','AUTO_APPLY') AND json_type(value_json)='text'
        WHEN 'learning_cycle_trades' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 10 AND 50
        WHEN 'graduation_target_trades' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 150 AND 500
        WHEN 'venue_mirror_mode' THEN json_type(value_json)='text' AND json_extract(value_json,'$') IN ('SIM_ONLY','SHADOW_MIRROR')
        WHEN 'max_depth_slippage_bps' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 5 AND 200
        WHEN 'max_venue_divergence_pct' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 0.1 AND 5
        WHEN 'reconcile_auto_pause_on_drift' THEN json_type(value_json) IN ('true','false')
        ELSE 0 END IS TRUE)
) STRICT;

INSERT INTO runtime_settings SELECT * FROM runtime_settings_v21;
DROP TABLE runtime_settings_v21;
