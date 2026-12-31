-- Phase 6: delivery state of a finished edition. NULL means it was never requested.
-- `editions.status` keeps describing the build only.

ALTER TABLE editions ADD COLUMN delivery_status TEXT
    CHECK (delivery_status IN ('queued', 'sending', 'delivered', 'failed'));
ALTER TABLE editions ADD COLUMN delivery_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE editions ADD COLUMN delivery_next_at TEXT;
ALTER TABLE editions ADD COLUMN delivery_error TEXT;
-- The ID that ElevenReader assigned, if it reported one.
ALTER TABLE editions ADD COLUMN delivery_ref TEXT;
ALTER TABLE editions ADD COLUMN delivered_at TEXT;

CREATE INDEX idx_editions_delivery ON editions(delivery_status)
    WHERE delivery_status IN ('queued', 'sending');
