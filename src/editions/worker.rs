//! Queues scheduled editions and builds them one at a time.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sqlx::{FromRow, SqlitePool};
use tokio::sync::{Notify, watch};
use tracing::{info, warn};

use crate::ai::{self, AUTO_ANALYZE_DAYS, AiSettings};
use crate::config::AppConfig;
use crate::db::{self, with_write_retry};
use crate::editions::{self, EditionSettings, QueuedEdition, utc_text};
use crate::error::{AppError, AppResult};
use crate::export::{self, Publication, PublicationArticle};

/// How long an edition waits for extraction, analysis, and its briefing.
const MAX_WAIT_MINUTES: i64 = 30;
const ERROR_PAUSE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct EditionWorker {
    pool: SqlitePool,
    config: Arc<AppConfig>,
    wake: Arc<Notify>,
    shutdown: watch::Receiver<bool>,
}

#[derive(FromRow)]
struct ArticleRow {
    title: String,
    source: String,
    author: Option<String>,
    published_at: Option<String>,
    canonical_url: String,
    summary: Option<String>,
    extracted_content: String,
}

impl EditionWorker {
    pub fn new(
        pool: SqlitePool,
        config: Arc<AppConfig>,
        wake: Arc<Notify>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            pool,
            config,
            wake,
            shutdown,
        }
    }

    pub async fn run_loop(self, poll: Duration) -> bool {
        let mut shutdown = self.shutdown.clone();
        while !*shutdown.borrow() {
            let wait = match self.process_next().await {
                Ok(true) => continue,
                Ok(false) => poll,
                Err(err) => {
                    warn!(error = ?err, "Edition worker failed");
                    ERROR_PAUSE
                }
            };
            tokio::select! {
                _ = shutdown.changed() => {}
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(wait) => {}
            }
        }
        true
    }

    /// Queue scheduled editions that are due, then build the first one that is ready.
    /// Returns whether one was built.
    pub async fn process_next(&self) -> AppResult<bool> {
        let db_settings = db::get_all_settings(&self.pool).await?;
        let settings = EditionSettings::resolve(&self.config, &db_settings);
        let ai = AiSettings::resolve(&self.config, &db_settings);
        let auto_ai = ai.auto_enabled && ai.endpoint.is_ok();

        editions::enqueue_due_editions(
            &self.pool,
            &settings,
            settings.briefing && auto_ai,
            Utc::now(),
        )
        .await?;
        for edition in editions::list_queued_editions(&self.pool).await? {
            if !self.is_ready(&edition, &ai, auto_ai).await? {
                continue;
            }
            return self.build(&edition, &settings).await;
        }
        Ok(false)
    }

    async fn is_ready(
        &self,
        edition: &QueuedEdition,
        ai: &AiSettings,
        auto_ai: bool,
    ) -> AppResult<bool> {
        let now = Utc::now();
        let queued_at = parse_utc(&edition.created_at);
        if queued_at.is_none_or(|t| now - t >= ChronoDuration::minutes(MAX_WAIT_MINUTES)) {
            return Ok(true);
        }

        // A manual edition uses what is there now.
        if edition.trigger_type != "manual" {
            let (unfinished,): (bool,) = sqlx::query_as(
                "SELECT EXISTS (
                     SELECT 1 FROM articles a
                     WHERE a.discovered_at > ?1 AND a.discovered_at <= ?2
                       AND (
                           EXISTS (
                               SELECT 1 FROM article_extraction_jobs e
                               WHERE e.article_id = a.id AND e.status IN ('queued', 'processing')
                           )
                           OR (?3 AND a.discovered_at >= ?4 AND NOT EXISTS (
                               SELECT 1 FROM ai_jobs j
                               WHERE j.article_id = a.id AND j.status IN ('completed', 'failed')
                           ))
                       )
                 )",
            )
            .bind(&edition.window_start)
            .bind(&edition.window_end)
            .bind(auto_ai)
            .bind(utc_text(
                now - ChronoDuration::days(i64::from(AUTO_ANALYZE_DAYS)),
            ))
            .fetch_one(&self.pool)
            .await?;
            if unfinished {
                return Ok(false);
            }
        }

        if !edition.include_briefing || ai.endpoint.is_err() {
            return Ok(true);
        }
        let Some(briefing_id) = edition.briefing_id else {
            self.request_briefing(edition, now).await?;
            return Ok(false);
        };
        let (active,): (bool,) = sqlx::query_as(
            "SELECT EXISTS (
                 SELECT 1 FROM ai_jobs
                 WHERE briefing_id = ? AND status IN ('queued', 'processing')
             )",
        )
        .bind(briefing_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(!active)
    }

    async fn request_briefing(&self, edition: &QueuedEdition, now: DateTime<Utc>) -> AppResult<()> {
        let covered = parse_utc(&edition.window_start).map_or(24, |start| {
            // Rounded up, so the first articles of the period are included.
            (now - start).num_minutes().div_euclid(60) + 1
        });
        let hours = covered.clamp(1, 744) as u32;
        let edition_id = edition.id;
        with_write_retry(&self.pool, |tx| {
            Box::pin(async move {
                let briefing_id = ai::enqueue_briefing_in_tx(tx, hours).await?;
                sqlx::query("UPDATE editions SET briefing_id = ? WHERE id = ?")
                    .bind(briefing_id)
                    .bind(edition_id)
                    .execute(&mut **tx)
                    .await?;
                Ok(())
            })
        })
        .await?;
        self.wake.notify_waiters();
        Ok(())
    }

    async fn build(&self, edition: &QueuedEdition, settings: &EditionSettings) -> AppResult<bool> {
        let Some(count) = editions::compose_edition(&self.pool, edition, settings).await? else {
            return Ok(false);
        };
        if count == 0 {
            editions::fail_edition(
                &self.pool,
                edition.id,
                "No full-text articles in this period match the edition settings.",
                false,
            )
            .await?;
            return Ok(true);
        }
        match self.write(edition, settings).await {
            Ok(()) => {
                info!(
                    edition_id = edition.id,
                    articles = count,
                    "Edition completed"
                );
                Ok(true)
            }
            Err(err) => {
                editions::fail_edition(
                    &self.pool,
                    edition.id,
                    "The files could not be created; see the log.",
                    true,
                )
                .await?;
                Err(err)
            }
        }
    }

    async fn write(&self, edition: &QueuedEdition, settings: &EditionSettings) -> AppResult<()> {
        let rows: Vec<ArticleRow> = sqlx::query_as(
            "SELECT a.title, COALESCE(f.name, '(removed feed)') AS source, a.author,
                    a.published_at, a.canonical_url, an.summary, a.extracted_content
             FROM edition_articles ea
             INNER JOIN articles a ON a.id = ea.article_id
             LEFT JOIN feeds f ON f.id = a.feed_id
             LEFT JOIN article_analyses an ON an.article_id = a.id
             WHERE ea.edition_id = ?
             ORDER BY ea.position",
        )
        .bind(edition.id)
        .fetch_all(&self.pool)
        .await?;
        let briefing: Option<(String, String)> = sqlx::query_as(
            "SELECT title, content FROM ai_briefings
             WHERE id = ? AND title IS NOT NULL AND content IS NOT NULL",
        )
        .bind(edition.briefing_id)
        .fetch_optional(&self.pool)
        .await?;
        let briefing = briefing
            .map(|(title, json)| serde_json::from_str(&json).map(|content| (title, content)))
            .transpose()
            .map_err(anyhow::Error::from)?;

        let publication = Publication {
            title: edition.title.clone(),
            published: parse_utc(&edition.window_end).unwrap_or_else(Utc::now),
            briefing,
            articles: rows
                .into_iter()
                .map(|row| PublicationArticle {
                    title: row.title,
                    source: row.source,
                    author: row.author,
                    date: row.published_at.as_deref().and_then(parse_utc).map(|t| {
                        t.with_timezone(&settings.timezone)
                            .format("%B %-d, %Y")
                            .to_string()
                    }),
                    url: row.canonical_url,
                    summary: row.summary,
                    html: row.extracted_content,
                })
                .collect(),
        };
        let dir = editions::editions_dir(&self.config.data_dir);
        let stem = editions::file_stem(edition.id);
        tokio::task::spawn_blocking(move || export::write_files(&dir, &stem, &publication))
            .await
            .map_err(anyhow::Error::from)?
            .map_err(AppError::Internal)?;
        let deliver = settings.deliver && edition.trigger_type != "manual";
        editions::complete_edition(&self.pool, edition.id, deliver).await
    }
}

fn parse_utc(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}
