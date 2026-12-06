CREATE TABLE paper_performance_baseline (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    frozen_ts_ms INTEGER NOT NULL CHECK (frozen_ts_ms > 0),
    report_json TEXT NOT NULL CHECK (json_valid(report_json) AND json_type(report_json) = 'object')
) STRICT;

CREATE TRIGGER paper_performance_baseline_no_update
BEFORE UPDATE ON paper_performance_baseline
BEGIN
    SELECT RAISE(ABORT, 'The paper performance baseline is immutable');
END;

CREATE TRIGGER paper_performance_baseline_no_delete
BEFORE DELETE ON paper_performance_baseline
BEGIN
    SELECT RAISE(ABORT, 'The paper performance baseline is immutable');
END;
