-- Phase 4: AI analysis results, briefings, the durable AI job queue, and the
-- spending ledger.

CREATE TABLE article_analyses (
    article_id INTEGER PRIMARY KEY NOT NULL,
    category TEXT NOT NULL,
    topics TEXT NOT NULL DEFAULT '',
    -- NULL when no topic profile was configured at analysis time.
    relevance INTEGER CHECK (relevance BETWEEN 0 AND 100),
    -- NULL when only a headline was available.
    summary TEXT,
    model TEXT NOT NULL,
    analyzed_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    FOREIGN KEY (article_id) REFERENCES articles(id) ON DELETE CASCADE
);

CREATE INDEX idx_article_analyses_category ON article_analyses(category);
CREATE INDEX idx_article_analyses_relevance ON article_analyses(relevance DESC);

CREATE TABLE ai_briefings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    window_hours INTEGER NOT NULL CHECK (window_hours BETWEEN 1 AND 744),
    title TEXT,
    -- JSON: {introduction, sections: [{heading, text, sources: [{article_id, title, url}]}]}
    content TEXT,
    article_count INTEGER NOT NULL DEFAULT 0,
    model TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    completed_at TEXT
);

-- One row per article or briefing, so neither can have two active jobs.
CREATE TABLE ai_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    article_id INTEGER UNIQUE,
    briefing_id INTEGER UNIQUE,
    trigger_type TEXT NOT NULL DEFAULT 'auto' CHECK (trigger_type IN ('auto', 'manual')),
    status TEXT NOT NULL DEFAULT 'queued' CHECK (
        status IN ('queued', 'processing', 'completed', 'failed')
    ),
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    next_eligible_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    claim_token TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    CHECK ((article_id IS NULL) != (briefing_id IS NULL)),
    FOREIGN KEY (article_id) REFERENCES articles(id) ON DELETE CASCADE,
    FOREIGN KEY (briefing_id) REFERENCES ai_briefings(id) ON DELETE CASCADE
);

CREATE INDEX idx_ai_jobs_eligible ON ai_jobs(status, next_eligible_at);

-- One row per model request. The row is written with the worst-case cost before the
-- request is sent and corrected afterwards, so a crash or timeout still counts
-- against the budget. Rows outlive the article they were spent on.
CREATE TABLE ai_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    purpose TEXT NOT NULL CHECK (purpose IN ('analysis', 'briefing')),
    model TEXT NOT NULL,
    input_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    -- Millionths of a US dollar.
    cost_microusd INTEGER NOT NULL,
    estimated INTEGER NOT NULL DEFAULT 1 CHECK (estimated IN (0, 1)),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE INDEX idx_ai_usage_created_at ON ai_usage(created_at);
