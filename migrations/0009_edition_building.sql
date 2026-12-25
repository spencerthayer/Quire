-- Phase 5: `editions` rows double as the durable build queue.
-- 'draft' is waiting to be built and 'generating' is being built.

ALTER TABLE editions ADD COLUMN trigger_type TEXT NOT NULL DEFAULT 'manual'
    CHECK (trigger_type IN ('manual', 'daily', 'weekly'));
-- Covers articles discovered after window_start, up to and including window_end.
ALTER TABLE editions ADD COLUMN window_start TEXT;
ALTER TABLE editions ADD COLUMN window_end TEXT;
ALTER TABLE editions ADD COLUMN include_briefing INTEGER NOT NULL DEFAULT 0
    CHECK (include_briefing IN (0, 1));
ALTER TABLE editions ADD COLUMN briefing_id INTEGER REFERENCES ai_briefings(id) ON DELETE SET NULL;
ALTER TABLE editions ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE editions ADD COLUMN next_eligible_at TEXT;
ALTER TABLE editions ADD COLUMN last_error TEXT;

-- At most one scheduled edition of each kind per local date.
CREATE UNIQUE INDEX idx_editions_schedule
    ON editions(trigger_type, publication_date)
    WHERE trigger_type != 'manual';
