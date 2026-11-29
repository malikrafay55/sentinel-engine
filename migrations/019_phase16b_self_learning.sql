-- Phase 16B: bounded self-learning. Everything new is off until the operator turns it on.
ALTER TABLE runtime_settings RENAME TO runtime_settings_v18;

CREATE TABLE runtime_settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL CHECK (json_valid(value_json)),
    updated_ts_ms INTEGER NOT NULL CHECK (updated_ts_ms BETWEEN 0 AND 253402300799999),
    updated_by TEXT NOT NULL CHECK (updated_by IN ('SYSTEM','USER')),
    CHECK (CASE key
        WHEN 'execution_mode' THEN json_extract(value_json,'$') IN ('MANUAL','AUTO','PAUSED')
        WHEN 'auto_min_score' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 0 AND 100
        WHEN 'auto_allow_gap_chase' THEN json_type(value_json) IN ('true','false')
        WHEN 'auto_max_daily_trades' THEN json_type(value_json)='integer' AND json_extract(value_json,'$') BETWEEN 0 AND 15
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
        ELSE 0 END IS TRUE)
) STRICT;

INSERT INTO runtime_settings SELECT * FROM runtime_settings_v18;
DROP TABLE runtime_settings_v18;
INSERT OR IGNORE INTO runtime_settings VALUES
    ('auto_self_improve_enabled','false',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('learning_apply_mode','"ADVISORY"',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('learning_cycle_trades','15',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('graduation_target_trades','200',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM');

-- Immutable versioned parameter sets. Only status and the activation stamps ever change.
CREATE TABLE policy_revisions (
    id INTEGER PRIMARY KEY,
    version_number INTEGER NOT NULL UNIQUE CHECK (version_number >= 1),
    created_ts_ms INTEGER NOT NULL CHECK (created_ts_ms > 0),
    status TEXT NOT NULL CHECK (status IN ('PROPOSED', 'ACTIVE', 'SUPERSEDED', 'REJECTED', 'ROLLED_BACK')),
    origin TEXT NOT NULL CHECK (origin IN ('BASELINE', 'LEARNER', 'ROLLBACK', 'USER')),
    parent_revision_id INTEGER REFERENCES policy_revisions (id),
    sample_trades INTEGER NOT NULL DEFAULT 0 CHECK (sample_trades >= 0),
    params_json TEXT NOT NULL CHECK (json_valid(params_json) AND json_type(params_json) = 'object'),
    diff_json TEXT NOT NULL CHECK (json_valid(diff_json) AND json_type(diff_json) = 'object'),
    validation_json TEXT NOT NULL CHECK (json_valid(validation_json) AND json_type(validation_json) = 'object'),
    summary TEXT NOT NULL CHECK (length(summary) BETWEEN 1 AND 1000),
    activated_ts_ms INTEGER,
    deactivated_ts_ms INTEGER,
    CHECK (status <> 'ACTIVE' OR activated_ts_ms IS NOT NULL)
) STRICT;
CREATE UNIQUE INDEX one_active_policy_idx ON policy_revisions ((status = 'ACTIVE')) WHERE status = 'ACTIVE';
CREATE TRIGGER policy_revisions_immutable BEFORE UPDATE OF version_number, created_ts_ms, origin, parent_revision_id,
    sample_trades, params_json, diff_json, validation_json, summary ON policy_revisions
BEGIN SELECT RAISE(ABORT, 'policy revisions are immutable'); END;
CREATE TRIGGER policy_revisions_keep BEFORE DELETE ON policy_revisions
BEGIN SELECT RAISE(ABORT, 'policy revisions are permanent history'); END;

-- Empirical-Bayes memory per setup: trigger | asset class | direction | market mood.
CREATE TABLE setup_bucket_rules (
    bucket_key TEXT PRIMARY KEY CHECK (length(bucket_key) BETWEEN 3 AND 120),
    sample_executed INTEGER NOT NULL DEFAULT 0 CHECK (sample_executed >= 0),
    sample_shadow INTEGER NOT NULL DEFAULT 0 CHECK (sample_shadow >= 0),
    raw_avg_r REAL NOT NULL DEFAULT 0,
    shrunk_avg_r REAL NOT NULL DEFAULT 0,
    action TEXT NOT NULL DEFAULT 'NORMAL' CHECK (action IN ('NORMAL', 'PROBE_HALF', 'SUPPRESSED')),
    size_multiplier REAL NOT NULL DEFAULT 1.0 CHECK (size_multiplier BETWEEN 0.0 AND 1.0),
    suppress_until_ts_ms INTEGER,
    updated_ts_ms INTEGER NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    CHECK ((action = 'SUPPRESSED') = (suppress_until_ts_ms IS NOT NULL))
) STRICT;
