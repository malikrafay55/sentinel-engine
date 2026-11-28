CREATE TABLE integrations_phase13a (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('rss_feed','sec_edgar','telegram','webhook','equity_watchlist','mover_exclude','llm_provider')),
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

INSERT INTO integrations_phase13a SELECT * FROM integrations;
DROP TABLE integrations;
ALTER TABLE integrations_phase13a RENAME TO integrations;

ALTER TABLE trade_proposals ADD COLUMN event_risk_warning INTEGER NOT NULL DEFAULT 0
    CHECK (event_risk_warning IN (0,1));
ALTER TABLE trade_proposals ADD COLUMN sec_item_codes TEXT;
ALTER TABLE trade_proposals ADD COLUMN ai_verdict_json TEXT
    CHECK (ai_verdict_json IS NULL OR (json_valid(ai_verdict_json) AND json_type(ai_verdict_json)='object'));

CREATE TABLE llm_triage_cache (
    content_sha256 TEXT PRIMARY KEY,
    created_ts_ms INTEGER NOT NULL,
    model TEXT NOT NULL,
    verdict_json TEXT NOT NULL CHECK (json_valid(verdict_json) AND json_type(verdict_json)='object')
) STRICT;
CREATE INDEX llm_triage_cache_created_idx ON llm_triage_cache(created_ts_ms);

CREATE TABLE llm_triage_calls (
    id INTEGER PRIMARY KEY,
    ts_ms INTEGER NOT NULL
) STRICT;
CREATE INDEX llm_triage_calls_ts_idx ON llm_triage_calls(ts_ms);
CREATE INDEX audit_catalyst_news_idx ON audit_log(entity_id)
    WHERE entity_type='news' AND event_type='CATALYST_CLASSIFIED';

INSERT INTO integrations(kind,name,enabled,config_json,secret_key,created_ts_ms,updated_ts_ms) VALUES (
    'llm_provider','AI Headline Filter',0,
    '{"_system_key":"llm_provider:AI Headline Filter","base_url":"https://openrouter.ai/api/v1","model":"","allow_local_gateway":false,"max_calls_per_hour":20,"timeout_sec":5}',
    'llm_api_key',CAST(unixepoch('subsec') * 1000 AS INTEGER),CAST(unixepoch('subsec') * 1000 AS INTEGER)
);

INSERT INTO signal_indicators(key,category,label,description,enabled,weight,params_json,updated_ts_ms,updated_by)
VALUES ('macro_event_guard','risk_guard','Major Economic Event Guard',
        'Flags ideas near economic releases and can pause automatic paper entries.',
        1,0,'{"window_minutes":30,"block_auto":true}',CAST(unixepoch('subsec') * 1000 AS INTEGER),'SYSTEM');
