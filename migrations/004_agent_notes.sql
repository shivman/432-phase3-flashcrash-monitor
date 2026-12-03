-- Agent / Black Swan notes (Phase 3 side layer). Written AFTER an alert fires.
-- Never on the hot path: Go rules still own detect → Redis → alert.
CREATE TABLE IF NOT EXISTS serving.agent_notes (
    note_id        UUID PRIMARY KEY,
    alert_id       UUID,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    symbol         TEXT,
    asset_class    TEXT,
    label          TEXT NOT NULL,  -- detected_crash | tail_event | demo_simulated | needs_news_context | suspect_fake_risk
    fake_risk      TEXT NOT NULL DEFAULT 'none', -- none | review | high
    reason         TEXT NOT NULL,
    rule_id        TEXT,
    severity       TEXT,
    metric_value   DOUBLE PRECISION,
    source_adapter TEXT,
    black_swan_note TEXT
);
CREATE INDEX IF NOT EXISTS agent_notes_created ON serving.agent_notes (created_at DESC);
CREATE INDEX IF NOT EXISTS agent_notes_symbol ON serving.agent_notes (symbol, created_at DESC);
CREATE INDEX IF NOT EXISTS agent_notes_label ON serving.agent_notes (label, created_at DESC);
