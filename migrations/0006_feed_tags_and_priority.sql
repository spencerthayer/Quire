ALTER TABLE feeds ADD COLUMN tags TEXT NOT NULL DEFAULT '';
ALTER TABLE feeds ADD COLUMN source_priority INTEGER NOT NULL DEFAULT 0
    CHECK (source_priority BETWEEN 0 AND 100);

CREATE INDEX idx_feeds_source_priority ON feeds(source_priority DESC, name COLLATE NOCASE);
