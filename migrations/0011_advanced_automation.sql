-- Phase 7: per-feed rules, publication profiles, and the activity log.

-- Per-feed rules. Keywords are comma-separated, like tags.
ALTER TABLE feeds ADD COLUMN allow_keywords TEXT NOT NULL DEFAULT '';
ALTER TABLE feeds ADD COLUMN block_keywords TEXT NOT NULL DEFAULT '';
ALTER TABLE feeds ADD COLUMN min_words INTEGER NOT NULL DEFAULT 0
    CHECK (min_words BETWEEN 0 AND 100000);
ALTER TABLE feeds ADD COLUMN use_feed_text INTEGER NOT NULL DEFAULT 0
    CHECK (use_feed_text IN (0, 1));
ALTER TABLE feeds ADD COLUMN content_selector TEXT NOT NULL DEFAULT '';

-- Words in the full text. NULL for articles without full text and for those extracted
-- before this migration; both pass every length rule.
ALTER TABLE articles ADD COLUMN word_count INTEGER;

CREATE TABLE edition_profiles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL COLLATE NOCASE UNIQUE,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    -- Comma-separated: mon,tue,wed,thu,fri,sat,sun
    days TEXT NOT NULL,
    -- 24-hour HH:MM in the application timezone
    time TEXT NOT NULL,
    -- Only articles from feeds with one of these tags. Empty means every feed.
    tags TEXT NOT NULL DEFAULT '',
    max_articles INTEGER NOT NULL DEFAULT 20 CHECK (max_articles BETWEEN 1 AND 100),
    max_per_feed INTEGER NOT NULL DEFAULT 5 CHECK (max_per_feed BETWEEN 1 AND 100),
    min_relevance INTEGER NOT NULL DEFAULT 0 CHECK (min_relevance BETWEEN 0 AND 100),
    min_words INTEGER NOT NULL DEFAULT 0 CHECK (min_words BETWEEN 0 AND 100000),
    briefing INTEGER NOT NULL DEFAULT 1 CHECK (briefing IN (0, 1)),
    deliver INTEGER NOT NULL DEFAULT 0 CHECK (deliver IN (0, 1)),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

-- Profiles replace the single daily and weekly schedule from Phase 5.
INSERT INTO edition_profiles
    (name, days, time, max_articles, max_per_feed, min_relevance, briefing, deliver)
SELECT
    kind.name,
    CASE kind.key
        WHEN 'edition_daily_enabled' THEN 'mon,tue,wed,thu,fri,sat,sun'
        ELSE COALESCE(
            (SELECT substr(lower(value), 1, 3) FROM settings WHERE key = 'edition_weekday'), 'sun')
    END,
    COALESCE((SELECT value FROM settings WHERE key = 'edition_time'), '06:00'),
    COALESCE((SELECT CAST(value AS INTEGER) FROM settings WHERE key = 'edition_max_articles'), 20),
    COALESCE((SELECT CAST(value AS INTEGER) FROM settings WHERE key = 'edition_max_per_feed'), 5),
    COALESCE((SELECT CAST(value AS INTEGER) FROM settings WHERE key = 'edition_min_relevance'), 0),
    COALESCE((SELECT value = 'true' FROM settings WHERE key = 'edition_briefing'), 1),
    COALESCE((SELECT value = 'true' FROM settings WHERE key = 'elevenreader_auto'), 0)
FROM (
    SELECT 'edition_daily_enabled' AS key, 'Daily Edition' AS name
    UNION ALL
    SELECT 'edition_weekly_enabled', 'Weekly Edition'
) AS kind
INNER JOIN settings s ON s.key = kind.key AND s.value = 'true';

DELETE FROM settings
WHERE key IN (
    'edition_daily_enabled', 'edition_weekly_enabled', 'edition_time', 'edition_weekday',
    'edition_max_articles', 'edition_max_per_feed', 'edition_min_relevance',
    'edition_briefing', 'elevenreader_auto'
);

ALTER TABLE editions ADD COLUMN scheduled INTEGER NOT NULL DEFAULT 0 CHECK (scheduled IN (0, 1));
ALTER TABLE editions ADD COLUMN profile_id INTEGER
    REFERENCES edition_profiles(id) ON DELETE SET NULL;
UPDATE editions
SET scheduled = 1,
    profile_id = (
        SELECT p.id FROM edition_profiles p
        WHERE p.name = CASE editions.trigger_type
            WHEN 'daily' THEN 'Daily Edition' ELSE 'Weekly Edition' END
    )
WHERE trigger_type != 'manual';
DROP INDEX idx_editions_schedule;
ALTER TABLE editions DROP COLUMN trigger_type;

-- At most one scheduled edition of each profile per local date.
CREATE UNIQUE INDEX idx_editions_schedule
    ON editions(profile_id, publication_date)
    WHERE scheduled = 1;

-- A briefing made for an edition covers the same feeds and lengths as its profile.
ALTER TABLE ai_briefings ADD COLUMN tags TEXT NOT NULL DEFAULT '';
ALTER TABLE ai_briefings ADD COLUMN min_words INTEGER NOT NULL DEFAULT 0;

-- The activity log. It is also the durable queue for notifications.
CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    message TEXT NOT NULL,
    edition_id INTEGER REFERENCES editions(id) ON DELETE SET NULL,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    -- NULL means that no notification is wanted.
    notify_status TEXT CHECK (notify_status IN ('queued', 'sent', 'failed')),
    notify_attempts INTEGER NOT NULL DEFAULT 0,
    notify_next_at TEXT,
    notify_error TEXT
);
CREATE INDEX idx_events_notify ON events(id) WHERE notify_status = 'queued';
CREATE INDEX idx_events_edition ON events(edition_id);
CREATE INDEX idx_editions_profile ON editions(profile_id);
