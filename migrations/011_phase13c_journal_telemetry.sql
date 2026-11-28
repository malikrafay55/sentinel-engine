-- Phase 13C: entry execution telemetry and the trade journal. Existing rows keep NULL telemetry.
ALTER TABLE paper_positions ADD COLUMN approval_to_fill_ms INTEGER
    CHECK (approval_to_fill_ms IS NULL OR approval_to_fill_ms >= 0);
ALTER TABLE paper_positions ADD COLUMN ref_to_fill_drift_bps REAL;
ALTER TABLE paper_positions ADD COLUMN entry_quote_source TEXT
    CHECK (entry_quote_source IS NULL OR entry_quote_source IN ('live_bbo','mover_rest_24hr','equity_delayed'));
ALTER TABLE paper_positions ADD COLUMN entry_quote_age_ms INTEGER
    CHECK (entry_quote_age_ms IS NULL OR entry_quote_age_ms >= 0);
ALTER TABLE paper_positions ADD COLUMN journal_tags_json TEXT NOT NULL DEFAULT '[]'
    CHECK (json_valid(journal_tags_json) AND json_type(journal_tags_json) = 'array');
ALTER TABLE paper_positions ADD COLUMN journal_note TEXT NOT NULL DEFAULT ''
    CHECK (length(journal_note) <= 500);
