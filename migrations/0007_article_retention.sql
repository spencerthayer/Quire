-- URLs of articles removed by the retention policy. Feeds often keep listing old
-- entries; ingestion skips these URLs so a pruned article is not re-imported.
CREATE TABLE pruned_articles (
    canonical_url TEXT PRIMARY KEY NOT NULL,
    pruned_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
) WITHOUT ROWID;
