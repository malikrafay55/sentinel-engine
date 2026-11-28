CREATE TABLE integrations (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('rss_feed','sec_edgar','telegram','webhook','equity_watchlist','mover_exclude')),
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

CREATE TABLE signal_indicators (
    key TEXT PRIMARY KEY,
    category TEXT NOT NULL CHECK (category IN ('momentum','volume','volatility','macro','catalyst','risk_guard')),
    label TEXT NOT NULL,
    description TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
    weight REAL NOT NULL CHECK (weight BETWEEN 0 AND 100),
    params_json TEXT NOT NULL CHECK (json_valid(params_json) AND json_type(params_json)='object'),
    updated_ts_ms INTEGER NOT NULL,
    updated_by TEXT NOT NULL CHECK (updated_by IN ('SYSTEM','USER'))
) STRICT;

CREATE INDEX audit_proposal_indicator_idx ON audit_log(entity_id,id DESC)
    WHERE entity_type='proposal' AND event_type='PROPOSAL_CREATED';
