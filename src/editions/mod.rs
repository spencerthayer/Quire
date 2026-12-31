//! Edition scheduling, article selection, and the build queue. [`worker`] runs the queue
//! and `crate::export` writes the files.

pub mod worker;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use chrono::{
    DateTime, Datelike, Days, Duration as ChronoDuration, NaiveDate, NaiveTime, SecondsFormat,
    TimeZone, Utc, Weekday,
};
use chrono_tz::Tz;
use sqlx::{FromRow, SqlitePool};

use crate::config::AppConfig;
use crate::db::with_write_retry;
use crate::error::{AppError, AppResult};

const MAX_ATTEMPTS: i64 = 3;

#[derive(Debug, Clone)]
pub struct EditionSettings {
    pub daily: bool,
    pub weekly: bool,
    pub time: NaiveTime,
    pub weekday: Weekday,
    pub timezone: Tz,
    pub max_articles: i64,
    pub max_per_feed: i64,
    pub min_relevance: i64,
    /// Add a briefing to scheduled editions when automatic AI analysis is on.
    pub briefing: bool,
    /// Send scheduled editions to ElevenReader.
    pub deliver: bool,
}

impl EditionSettings {
    pub fn resolve(config: &AppConfig, db_settings: &HashMap<String, String>) -> Self {
        // `option_value` only returns validated values, so the fallbacks are never used.
        let value = |key: &str| config.option_value(key, db_settings).0;
        let number = |key: &str| value(key).parse::<i64>().unwrap_or(0);
        Self {
            daily: value("edition_daily_enabled") == "true",
            weekly: value("edition_weekly_enabled") == "true",
            time: NaiveTime::parse_from_str(&value("edition_time"), "%H:%M").unwrap_or_default(),
            weekday: value("edition_weekday").parse().unwrap_or(Weekday::Sun),
            timezone: config
                .resolve_runtime_ingestion(db_settings)
                .timezone
                .parse()
                .unwrap_or(Tz::UTC),
            max_articles: number("edition_max_articles"),
            max_per_feed: number("edition_max_per_feed"),
            min_relevance: number("edition_min_relevance"),
            briefing: value("edition_briefing") == "true",
            deliver: value("elevenreader_auto") == "true"
                && config.elevenreader_refresh_token.is_some(),
        }
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct EditionRow {
    pub id: i64,
    pub title: String,
    pub publication_date: String,
    pub trigger_type: String,
    pub status: String,
    pub article_count: i64,
    pub output_file_path: Option<String>,
    pub last_error: Option<String>,
    pub delivery_status: Option<String>,
    pub delivery_error: Option<String>,
}

impl EditionRow {
    pub fn file_name(&self, extension: &str) -> String {
        match self.trigger_type.as_str() {
            "manual" => format!("quire-{}-{}.{extension}", self.publication_date, self.id),
            kind => format!("quire-{kind}-{}.{extension}", self.publication_date),
        }
    }
}

const EDITION_SQL: &str = "
    SELECT e.id, e.title, e.publication_date, e.trigger_type, e.status,
           (SELECT COUNT(*) FROM edition_articles ea WHERE ea.edition_id = e.id) AS article_count,
           e.output_file_path, e.last_error, e.delivery_status, e.delivery_error
    FROM editions e";

pub async fn list_editions(pool: &SqlitePool, limit: i64) -> AppResult<Vec<EditionRow>> {
    Ok(
        sqlx::query_as(&format!("{EDITION_SQL} ORDER BY e.id DESC LIMIT ?"))
            .bind(limit)
            .fetch_all(pool)
            .await?,
    )
}

pub async fn get_edition(pool: &SqlitePool, id: i64) -> AppResult<EditionRow> {
    sqlx::query_as(&format!("{EDITION_SQL} WHERE e.id = ?"))
        .bind(id)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Edition with ID {id} was not found.")))
}

pub fn editions_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("editions")
}

fn file_stem(id: i64) -> String {
    format!("edition-{id}")
}

pub fn edition_file(data_dir: &Path, id: i64, extension: &str) -> PathBuf {
    editions_dir(data_dir).join(format!("{}.{extension}", file_stem(id)))
}

fn utc_text(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Secs, true)
}

// ---------------------------------------------------------------------------
// Scheduling
// ---------------------------------------------------------------------------

/// The UTC moment of a local time. A time skipped by a clock change moves one hour later.
fn slot_at(timezone: Tz, date: NaiveDate, time: NaiveTime) -> DateTime<Utc> {
    let local = date.and_time(time);
    timezone
        .from_local_datetime(&local)
        .earliest()
        .or_else(|| {
            timezone
                .from_local_datetime(&(local + ChronoDuration::hours(1)))
                .earliest()
        })
        .map_or_else(|| local.and_utc(), |t| t.with_timezone(&Utc))
}

/// The most recent scheduled moment that has passed, with its local date.
fn latest_slot(
    now: DateTime<Utc>,
    settings: &EditionSettings,
    weekday: Option<Weekday>,
) -> Option<(NaiveDate, DateTime<Utc>)> {
    let today = now.with_timezone(&settings.timezone).date_naive();
    (0..=7)
        .filter_map(|back| today.checked_sub_days(Days::new(back)))
        .filter(|date| weekday.is_none_or(|w| date.weekday() == w))
        .map(|date| (date, slot_at(settings.timezone, date, settings.time)))
        .find(|(_, slot)| *slot <= now)
}

/// Queue scheduled editions whose time has passed. Each one starts where the last
/// finished edition of its kind ended, so an outage neither repeats nor skips articles.
/// Returns the number queued.
pub async fn enqueue_due_editions(
    pool: &SqlitePool,
    settings: &EditionSettings,
    include_briefing: bool,
    now: DateTime<Utc>,
) -> AppResult<usize> {
    let today = now.with_timezone(&settings.timezone).date_naive();
    let mut queued = 0;
    for (kind, label, enabled, weekday, days) in [
        ("daily", "Daily Edition", settings.daily, None, 1),
        (
            "weekly",
            "Weekly Edition",
            settings.weekly,
            Some(settings.weekday),
            7,
        ),
    ] {
        if !enabled {
            continue;
        }
        let Some((date, end)) = latest_slot(now, settings, weekday) else {
            continue;
        };
        let (latest_date, covered_until): (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT MAX(publication_date),
                    MAX(CASE WHEN status IN ('completed', 'delivered') THEN window_end END)
             FROM editions WHERE trigger_type = ?",
        )
        .bind(kind)
        .fetch_one(pool)
        .await?;
        let due = match latest_date {
            Some(latest) => latest < date.to_string(),
            // Turning a schedule on does not produce an edition for an earlier day.
            None => date == today,
        };
        if !due {
            continue;
        }

        let previous_slot = date
            .checked_sub_days(Days::new(days))
            .map_or(end, |d| slot_at(settings.timezone, d, settings.time));
        let start = covered_until
            .and_then(|t| DateTime::parse_from_rfc3339(&t).ok())
            .map(|t| t.with_timezone(&Utc))
            // After a longer break, only the latest period is covered.
            .filter(|t| *t < end && end - *t <= ChronoDuration::days(days as i64 * 7))
            .unwrap_or(previous_slot);
        let result = sqlx::query(
            "INSERT INTO editions
                 (title, publication_date, trigger_type, window_start, window_end, include_briefing)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT DO NOTHING",
        )
        .bind(edition_title(label, date))
        .bind(date.to_string())
        .bind(kind)
        .bind(utc_text(start))
        .bind(utc_text(end))
        .bind(include_briefing)
        .execute(pool)
        .await?;
        queued += result.rows_affected() as usize;
    }
    Ok(queued)
}

/// Queue an edition of the articles discovered in the last `days` days.
pub async fn enqueue_manual_edition(
    pool: &SqlitePool,
    settings: &EditionSettings,
    days: u32,
    include_briefing: bool,
) -> AppResult<i64> {
    let now = Utc::now();
    let date = now.with_timezone(&settings.timezone).date_naive();
    let result = sqlx::query(
        "INSERT INTO editions
             (title, publication_date, window_start, window_end, include_briefing)
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(edition_title("Edition", date))
    .bind(date.to_string())
    .bind(utc_text(now - ChronoDuration::days(i64::from(days))))
    .bind(utc_text(now))
    .bind(include_briefing)
    .execute(pool)
    .await?;
    Ok(result.last_insert_rowid())
}

fn edition_title(label: &str, date: NaiveDate) -> String {
    format!("{label}, {}", date.format("%B %-d, %Y"))
}

// ---------------------------------------------------------------------------
// Build queue
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, FromRow)]
pub struct QueuedEdition {
    pub id: i64,
    pub title: String,
    pub trigger_type: String,
    pub window_start: String,
    pub window_end: String,
    pub include_briefing: bool,
    pub briefing_id: Option<i64>,
    pub created_at: String,
}

pub async fn list_queued_editions(pool: &SqlitePool) -> AppResult<Vec<QueuedEdition>> {
    Ok(sqlx::query_as(
        "SELECT id, title, trigger_type, window_start, window_end, include_briefing,
                briefing_id, created_at
         FROM editions
         WHERE status = 'draft'
           AND window_start IS NOT NULL AND window_end IS NOT NULL
           AND (next_eligible_at IS NULL
                OR next_eligible_at <= strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
         ORDER BY id",
    )
    .fetch_all(pool)
    .await?)
}

/// Claim a queued edition and store its articles in reading order: relevance, then
/// source priority, then newest. Articles without a score count as 50 and are never
/// removed by the minimum. Returns `None` if the edition is no longer queued, or the
/// number of articles.
pub async fn compose_edition(
    pool: &SqlitePool,
    edition: &QueuedEdition,
    settings: &EditionSettings,
) -> AppResult<Option<u64>> {
    with_write_retry(pool, |tx| {
        let edition = edition.clone();
        let (min_relevance, max_per_feed, max_articles) = (
            settings.min_relevance,
            settings.max_per_feed,
            settings.max_articles,
        );
        Box::pin(async move {
            let claimed = sqlx::query(
                "UPDATE editions
                 SET status = 'generating',
                     attempts = attempts + 1,
                     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
                 WHERE id = ? AND status = 'draft'",
            )
            .bind(edition.id)
            .execute(&mut **tx)
            .await?;
            if claimed.rows_affected() == 0 {
                return Ok(None);
            }
            sqlx::query("DELETE FROM edition_articles WHERE edition_id = ?")
                .bind(edition.id)
                .execute(&mut **tx)
                .await?;
            let inserted = sqlx::query(
                "WITH eligible AS (
                     SELECT a.id, a.feed_id,
                            COALESCE(an.relevance, 50) AS score,
                            COALESCE((
                                SELECT MAX(f.source_priority)
                                FROM article_feed_sources s
                                INNER JOIN feeds f ON f.id = s.feed_id
                                WHERE s.article_id = a.id
                            ), 0) AS priority,
                            COALESCE(a.published_at, a.discovered_at) AS dated
                     FROM articles a
                     LEFT JOIN article_analyses an ON an.article_id = a.id
                     WHERE a.discovered_at > ?2 AND a.discovered_at <= ?3
                       AND a.extracted_content_type = 'html'
                       AND trim(COALESCE(a.extracted_content, '')) != ''
                       AND (an.relevance IS NULL OR an.relevance >= ?4)
                 ),
                 ranked AS (
                     SELECT *, ROW_NUMBER() OVER (
                         PARTITION BY feed_id
                         ORDER BY score DESC, priority DESC, dated DESC, id DESC
                     ) AS feed_rank
                     FROM eligible
                 )
                 INSERT INTO edition_articles (edition_id, article_id, position)
                 SELECT ?1, id, ROW_NUMBER() OVER (
                     ORDER BY score DESC, priority DESC, dated DESC, id DESC
                 ) - 1 AS place
                 FROM ranked
                 WHERE feed_rank <= ?5
                 ORDER BY place
                 LIMIT ?6",
            )
            .bind(edition.id)
            .bind(&edition.window_start)
            .bind(&edition.window_end)
            .bind(min_relevance)
            .bind(max_per_feed)
            .bind(max_articles)
            .execute(&mut **tx)
            .await?;
            Ok(Some(inserted.rows_affected()))
        })
    })
    .await
}

/// Mark the files as ready, and queue their delivery in the same step when requested.
async fn complete_edition(pool: &SqlitePool, id: i64, deliver: bool) -> AppResult<()> {
    sqlx::query(
        "UPDATE editions
         SET status = 'completed', output_file_path = ?, last_error = NULL,
             delivery_status = CASE WHEN ? THEN 'queued' END,
             updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
         WHERE id = ? AND status = 'generating'",
    )
    .bind(format!("editions/{}.epub", file_stem(id)))
    .bind(deliver)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Requeue a failed build, or give up on it. A failed edition releases its articles so
/// the retention policy can delete them.
async fn fail_edition(pool: &SqlitePool, id: i64, error: &str, retryable: bool) -> AppResult<()> {
    with_write_retry(pool, |tx| {
        let error = error.to_string();
        Box::pin(async move {
            sqlx::query(
                "UPDATE editions
                 SET status = CASE WHEN ?1 AND attempts < ?2 THEN 'draft' ELSE 'failed' END,
                     next_eligible_at =
                         strftime('%Y-%m-%dT%H:%M:%SZ', 'now', (attempts * 2) || ' minutes'),
                     last_error = ?3,
                     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
                 WHERE id = ?4 AND status = 'generating'",
            )
            .bind(retryable)
            .bind(MAX_ATTEMPTS)
            .bind(&error)
            .bind(id)
            .execute(&mut **tx)
            .await?;
            sqlx::query(
                "DELETE FROM edition_articles
                 WHERE edition_id IN (SELECT id FROM editions WHERE id = ? AND status = 'failed')",
            )
            .bind(id)
            .execute(&mut **tx)
            .await?;
            Ok(())
        })
    })
    .await
}

/// Requeue builds interrupted by a crash. Called once at startup.
pub async fn recover_interrupted_editions(pool: &SqlitePool) -> AppResult<u64> {
    let ids: Vec<(i64,)> = sqlx::query_as("SELECT id FROM editions WHERE status = 'generating'")
        .fetch_all(pool)
        .await?;
    for (id,) in &ids {
        fail_edition(pool, *id, "Interrupted by an unexpected restart.", true).await?;
    }
    Ok(ids.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(time: &str) -> EditionSettings {
        EditionSettings {
            daily: true,
            weekly: true,
            time: NaiveTime::parse_from_str(time, "%H:%M").unwrap(),
            weekday: Weekday::Sun,
            timezone: Tz::America__Los_Angeles,
            max_articles: 20,
            max_per_feed: 5,
            min_relevance: 0,
            briefing: false,
            deliver: false,
        }
    }

    fn slot(now: &str, time: &str, weekday: Option<Weekday>) -> String {
        let (date, at) = latest_slot(now.parse().unwrap(), &settings(time), weekday).unwrap();
        format!("{date} {}", utc_text(at))
    }

    #[test]
    fn finds_the_latest_local_slot_across_clock_changes() {
        // Winter (UTC-8), just before and at 06:00.
        assert_eq!(
            slot("2026-12-25T13:59:59Z", "06:00", None),
            "2026-12-24 2026-12-24T14:00:00Z"
        );
        assert_eq!(
            slot("2026-12-25T14:00:00Z", "06:00", None),
            "2026-12-25 2026-12-25T14:00:00Z"
        );
        // 02:30 does not exist on 2026-03-08 and becomes 03:30 PDT.
        assert_eq!(
            slot("2026-03-08T12:00:00Z", "02:30", None),
            "2026-03-08 2026-03-08T10:30:00Z"
        );
        // 01:30 happens twice on 2026-11-01; the first one counts.
        assert_eq!(
            slot("2026-11-01T12:00:00Z", "01:30", None),
            "2026-11-01 2026-11-01T08:30:00Z"
        );
        // Sunday before the scheduled time: last Sunday's slot.
        assert_eq!(
            slot("2026-12-20T13:00:00Z", "06:00", Some(Weekday::Sun)),
            "2026-12-13 2026-12-13T14:00:00Z"
        );
    }
}
