-- Phase 15C: local system watchdog incidents. One open incident per check at a time.
CREATE TABLE watchdog_incidents (
    id INTEGER PRIMARY KEY,
    check_key TEXT NOT NULL CHECK (check_key IN ('QUOTE_FREEZE', 'HIGH_FILL_DRIFT', 'WAL_BLOAT', 'DB_GROWTH',
                                                 'PROPOSAL_BURST', 'DISCONNECTED_ADAPTER')),
    severity TEXT NOT NULL CHECK (severity IN ('WARN', 'CRITICAL')),
    status TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'RESOLVED')),
    opened_ts_ms INTEGER NOT NULL CHECK (opened_ts_ms > 0),
    resolved_ts_ms INTEGER CHECK (resolved_ts_ms IS NULL OR resolved_ts_ms >= opened_ts_ms),
    summary TEXT NOT NULL CHECK (length(summary) BETWEEN 1 AND 300),
    details_json TEXT NOT NULL CHECK (json_valid(details_json) AND json_type(details_json) = 'object'),
    CHECK ((status = 'RESOLVED') = (resolved_ts_ms IS NOT NULL))
) STRICT;
CREATE UNIQUE INDEX one_open_incident_idx ON watchdog_incidents (check_key) WHERE status = 'OPEN';
CREATE INDEX watchdog_resolved_idx ON watchdog_incidents (status, resolved_ts_ms DESC);
