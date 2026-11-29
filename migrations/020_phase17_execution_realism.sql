-- Phase 17: execution realism, demo-venue mirroring, reconciliation and price sanity.
-- Everything new defaults to the local simulator only; nothing here can reach a live order host.

-- 1. Two built-in demo venue integration kinds.
CREATE TABLE integrations_v20 (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('rss_feed','sec_edgar','telegram','webhook','equity_watchlist','mover_exclude',
                                       'llm_provider','binance_demo','alpaca_paper')),
    name TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
    config_json TEXT NOT NULL CHECK (json_valid(config_json) AND json_type(config_json)='object'),
    secret_key TEXT,
    last_status TEXT CHECK (last_status IN ('ok','degraded','error','unconfigured')),
    last_tested_ts_ms INTEGER,
    last_error TEXT,
    created_ts_ms INTEGER NOT NULL,
    updated_ts_ms INTEGER NOT NULL,
    UNIQUE (kind,name)
) STRICT;
INSERT INTO integrations_v20 SELECT * FROM integrations;
DROP TABLE integrations;
ALTER TABLE integrations_v20 RENAME TO integrations;

-- 2. Execution-realism settings.
ALTER TABLE runtime_settings RENAME TO runtime_settings_v19;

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
        WHEN 'venue_mirror_mode' THEN json_type(value_json)='text' AND json_extract(value_json,'$') IN ('SIM_ONLY','SHADOW_MIRROR')
        WHEN 'max_depth_slippage_bps' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 5 AND 200
        WHEN 'max_venue_divergence_pct' THEN json_type(value_json) IN ('integer','real') AND json_extract(value_json,'$') BETWEEN 0.1 AND 5
        WHEN 'reconcile_auto_pause_on_drift' THEN json_type(value_json) IN ('true','false')
        ELSE 0 END IS TRUE)
) STRICT;

INSERT INTO runtime_settings SELECT * FROM runtime_settings_v19;
DROP TABLE runtime_settings_v19;
INSERT OR IGNORE INTO runtime_settings VALUES
    ('venue_mirror_mode','"SIM_ONLY"',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('max_depth_slippage_bps','35.0',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('max_venue_divergence_pct','0.75',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM'),
    ('reconcile_auto_pause_on_drift','true',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM');

-- A venue sync problem can pause the desk like the loss breakers do.
CREATE TABLE paper_risk_state_v20 (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    peak_equity_usd REAL NOT NULL CHECK (peak_equity_usd > 0),
    halted_ts_ms INTEGER CHECK (halted_ts_ms >= 0),
    max_drawdown_pct REAL NOT NULL DEFAULT 0 CHECK (max_drawdown_pct >= 0),
    soft_pause_reason TEXT CHECK (soft_pause_reason IS NULL OR soft_pause_reason IN
        ('DAILY_LOSS_LIMIT','WEEKLY_LOSS_LIMIT','FLATTEN_ALL','VENUE_DRIFT')),
    soft_pause_ts_ms INTEGER CHECK (soft_pause_ts_ms IS NULL OR soft_pause_ts_ms >= 0)
) STRICT;
INSERT INTO paper_risk_state_v20 SELECT singleton,peak_equity_usd,halted_ts_ms,max_drawdown_pct,soft_pause_reason,soft_pause_ts_ms
FROM paper_risk_state;
DROP TABLE paper_risk_state;
ALTER TABLE paper_risk_state_v20 RENAME TO paper_risk_state;

-- 3. Exchange precision and minimum-size rules. Sizes are exact decimal strings.
CREATE TABLE exchange_filters (
    symbol TEXT NOT NULL,
    venue TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot','perp')),
    tick_size TEXT NOT NULL CHECK (CAST(tick_size AS REAL) > 0),
    step_size TEXT NOT NULL CHECK (CAST(step_size AS REAL) > 0),
    min_qty REAL NOT NULL CHECK (min_qty > 0),
    min_notional REAL NOT NULL CHECK (min_notional >= 0),
    max_leverage INTEGER CHECK (max_leverage IS NULL OR max_leverage BETWEEN 1 AND 125),
    fetched_ts_ms INTEGER NOT NULL,
    PRIMARY KEY (symbol, venue, market_type)
) STRICT;

-- 4. Demo-venue mirror ledger.
CREATE TABLE venue_orders (
    id INTEGER PRIMARY KEY,
    position_id INTEGER REFERENCES paper_positions(id),
    venue TEXT NOT NULL CHECK (venue IN ('binance_demo','alpaca_paper')),
    symbol TEXT NOT NULL,
    market_type TEXT NOT NULL CHECK (market_type IN ('spot','perp','equity_sim')),
    role TEXT NOT NULL CHECK (role IN ('ENTRY','STOP','TAKE_PROFIT','PARTIAL_CLOSE','CLOSE')),
    side TEXT NOT NULL CHECK (side IN ('BUY','SELL')),
    order_type TEXT NOT NULL CHECK (order_type IN ('MARKET','STOP_MARKET','TAKE_PROFIT_MARKET','LIMIT','BRACKET','STOP')),
    client_order_id TEXT NOT NULL UNIQUE,
    exchange_order_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('SUBMITTED','WORKING','FILLED','PARTIALLY_FILLED','CANCELLED','REJECTED','FAILED')),
    requested_qty REAL NOT NULL CHECK (requested_qty > 0),
    filled_qty REAL NOT NULL DEFAULT 0 CHECK (filled_qty >= 0),
    trigger_price REAL CHECK (trigger_price IS NULL OR trigger_price > 0),
    sim_fill_price REAL CHECK (sim_fill_price IS NULL OR sim_fill_price > 0),
    venue_fill_price REAL CHECK (venue_fill_price IS NULL OR venue_fill_price > 0),
    sim_vs_venue_slippage_bps REAL,
    latency_ms INTEGER CHECK (latency_ms IS NULL OR latency_ms >= 0),
    error_text TEXT CHECK (error_text IS NULL OR length(error_text) <= 500),
    created_ts_ms INTEGER NOT NULL,
    updated_ts_ms INTEGER NOT NULL CHECK (updated_ts_ms >= created_ts_ms)
) STRICT;
CREATE INDEX venue_orders_position_idx ON venue_orders (position_id, role);
CREATE INDEX venue_orders_status_idx ON venue_orders (venue, status);

-- 5. Reconciliation audit trail (pruned after 30 days).
CREATE TABLE reconciliation_runs (
    id INTEGER PRIMARY KEY,
    ts_ms INTEGER NOT NULL,
    venue TEXT NOT NULL CHECK (venue IN ('binance_demo','alpaca_paper')),
    status TEXT NOT NULL CHECK (status IN ('OK','DRIFT_DETECTED','REPAIRED','ERROR')),
    local_open_count INTEGER NOT NULL DEFAULT 0 CHECK (local_open_count >= 0),
    venue_open_count INTEGER NOT NULL DEFAULT 0 CHECK (venue_open_count >= 0),
    naked_positions_count INTEGER NOT NULL DEFAULT 0 CHECK (naked_positions_count >= 0),
    ghost_positions_count INTEGER NOT NULL DEFAULT 0 CHECK (ghost_positions_count >= 0),
    missing_venue_count INTEGER NOT NULL DEFAULT 0 CHECK (missing_venue_count >= 0),
    orphaned_orders_cancelled INTEGER NOT NULL DEFAULT 0 CHECK (orphaned_orders_cancelled >= 0),
    summary TEXT NOT NULL CHECK (length(summary) BETWEEN 1 AND 500),
    details_json TEXT NOT NULL CHECK (json_valid(details_json) AND json_type(details_json)='object')
) STRICT;
CREATE INDEX reconciliation_venue_idx ON reconciliation_runs (venue, ts_ms DESC);

-- 6. Fill realism on each trade's dossier.
ALTER TABLE trade_telemetry ADD COLUMN fill_model TEXT CHECK (fill_model IS NULL OR fill_model IN ('orderbook_walk','modeled_bps'));
ALTER TABLE trade_telemetry ADD COLUMN simulated_depth_slippage_bps REAL;
ALTER TABLE trade_telemetry ADD COLUMN venue_fill_price REAL CHECK (venue_fill_price IS NULL OR venue_fill_price > 0);
ALTER TABLE trade_telemetry ADD COLUMN sim_vs_venue_drift_bps REAL;
ALTER TABLE trade_telemetry ADD COLUMN venue_divergence_pct_entry REAL CHECK (venue_divergence_pct_entry IS NULL OR venue_divergence_pct_entry >= 0);

-- 7. Venue and price-sanity watchdog incidents.
CREATE TABLE watchdog_incidents_v20 (
    id INTEGER PRIMARY KEY,
    check_key TEXT NOT NULL CHECK (check_key IN ('QUOTE_FREEZE', 'HIGH_FILL_DRIFT', 'WAL_BLOAT', 'DB_GROWTH',
                                                 'PROPOSAL_BURST', 'DISCONNECTED_ADAPTER', 'VENUE_DRIFT',
                                                 'NAKED_POSITION', 'PRICE_DIVERGENCE')),
    severity TEXT NOT NULL CHECK (severity IN ('WARN', 'CRITICAL')),
    status TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'RESOLVED')),
    opened_ts_ms INTEGER NOT NULL CHECK (opened_ts_ms > 0),
    resolved_ts_ms INTEGER CHECK (resolved_ts_ms IS NULL OR resolved_ts_ms >= opened_ts_ms),
    summary TEXT NOT NULL CHECK (length(summary) BETWEEN 1 AND 300),
    details_json TEXT NOT NULL CHECK (json_valid(details_json) AND json_type(details_json) = 'object'),
    CHECK ((status = 'RESOLVED') = (resolved_ts_ms IS NOT NULL))
) STRICT;
INSERT INTO watchdog_incidents_v20 SELECT * FROM watchdog_incidents;
DROP TABLE watchdog_incidents;
ALTER TABLE watchdog_incidents_v20 RENAME TO watchdog_incidents;
CREATE UNIQUE INDEX one_open_incident_idx ON watchdog_incidents (check_key) WHERE status = 'OPEN';
CREATE INDEX watchdog_resolved_idx ON watchdog_incidents (status, resolved_ts_ms DESC);
