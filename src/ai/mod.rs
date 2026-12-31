//! AI analysis of stored articles. This module reads and writes SQLite only; it is
//! independent of feed fetching. [`client`] talks to the model server and [`worker`]
//! runs the queue.

pub mod client;
pub mod worker;

use std::collections::HashMap;

use chrono::{Duration as ChronoDuration, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, Sqlite, SqlitePool, Transaction};
use url::Url;

use crate::articles::{LONG_ENOUGH_SQL, generate_claim_token};
use crate::config::{AppConfig, ConfigSource, SecretString, validate_service_url};
use crate::db::with_write_retry;
use crate::error::{AppError, AppResult};

pub const CATEGORIES: [&str; 10] = [
    "Technology",
    "Science",
    "Business",
    "Politics",
    "World",
    "Health",
    "Environment",
    "Culture",
    "Sports",
    "Other",
];

/// Automatic analysis skips older articles, so turning it on does not spend money on
/// the whole archive. Older articles can still be analyzed one at a time.
pub const AUTO_ANALYZE_DAYS: u32 = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AiProvider {
    Ollama,
    OpenAi,
    OpenRouter,
}

impl AiProvider {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "ollama" => Some(Self::Ollama),
            "openai" => Some(Self::OpenAi),
            "openrouter" => Some(Self::OpenRouter),
            _ => None,
        }
    }

    fn default_base_url(self) -> &'static str {
        match self {
            Self::Ollama => "http://localhost:11434",
            Self::OpenAi => "https://api.openai.com/v1",
            Self::OpenRouter => "https://openrouter.ai/api/v1",
        }
    }
}

#[derive(Debug, Clone)]
pub struct AiEndpoint {
    pub provider: AiProvider,
    pub base_url: Url,
    pub model: String,
    pub api_key: Option<SecretString>,
    /// US dollars per million tokens.
    pub input_price: f64,
    pub output_price: f64,
}

impl AiEndpoint {
    /// Dollars per million tokens equals millionths of a dollar per token.
    fn cost_microusd(&self, input_tokens: u32, output_tokens: u32) -> i64 {
        (f64::from(input_tokens) * self.input_price + f64::from(output_tokens) * self.output_price)
            .ceil() as i64
    }
}

#[derive(Debug, Clone)]
pub struct AiSettings {
    pub auto_enabled: bool,
    pub topic_profile: String,
    pub daily_budget_usd: f64,
    pub monthly_budget_usd: f64,
    /// The error says which setting is missing or wrong.
    pub endpoint: Result<AiEndpoint, String>,
}

impl AiSettings {
    pub async fn load(pool: &SqlitePool, config: &AppConfig) -> AppResult<Self> {
        Ok(Self::resolve(
            config,
            &crate::db::get_all_settings(pool).await?,
        ))
    }

    pub fn resolve(config: &AppConfig, db_settings: &HashMap<String, String>) -> Self {
        let value = |key: &str| config.option_value(key, db_settings).0;
        let number = |key: &str| value(key).parse::<f64>().ok();
        Self {
            auto_enabled: value("ai_enabled") == "true",
            topic_profile: value("ai_topic_profile"),
            // An unreadable budget means no spending.
            daily_budget_usd: number("ai_daily_budget_usd").unwrap_or(0.0),
            monthly_budget_usd: number("ai_monthly_budget_usd").unwrap_or(0.0),
            endpoint: resolve_endpoint(config, db_settings),
        }
    }
}

fn resolve_endpoint(
    config: &AppConfig,
    db_settings: &HashMap<String, String>,
) -> Result<AiEndpoint, String> {
    let value = |key: &str| config.option_value(key, db_settings).0;
    let provider = AiProvider::parse(&value("ai_provider"))
        .ok_or("AI is not configured. Choose an AI provider in Settings.")?;
    let model = value("ai_model");
    if model.is_empty() {
        return Err("Set the AI model in Settings.".to_string());
    }

    let (configured_url, url_source) = config.option_value("ai_base_url", db_settings);
    let base_url = if configured_url.is_empty() {
        provider.default_base_url()
    } else {
        &configured_url
    };
    let base_url = validate_service_url(base_url, "AI Base URL").map_err(|e| e.to_string())?;

    // The login is optional, so anyone who can open Settings can change the base URL. The
    // key must not follow it to a server they control.
    let api_key = config
        .ai_api_key
        .clone()
        .filter(|_| provider != AiProvider::Ollama);
    if api_key.is_some() && url_source == ConfigSource::Database {
        return Err(
            "QUIRE_AI_API_KEY is only sent to a base URL that is set with QUIRE_AI_BASE_URL. \
             Set it there, or clear the AI base URL in Settings."
                .to_string(),
        );
    }

    let price = |key: &str| match value(key).parse::<f64>() {
        Ok(price) => Ok(price),
        Err(_) if provider == AiProvider::Ollama => Ok(0.0),
        Err(_) => Err(
            "Set the AI input and output token prices in Settings so the budget can be enforced. \
             Use 0 for a server that is free to use."
                .to_string(),
        ),
    };
    Ok(AiEndpoint {
        provider,
        base_url,
        model,
        api_key,
        input_price: price("ai_input_price")?,
        output_price: price("ai_output_price")?,
    })
}

// ---------------------------------------------------------------------------
// Spending ledger
// ---------------------------------------------------------------------------

/// Record the worst-case cost of a request before sending it. Returns the ledger row,
/// or an explanation when the request could exceed a budget. Days and months are UTC.
pub async fn reserve_spend(
    pool: &SqlitePool,
    settings: &AiSettings,
    endpoint: &AiEndpoint,
    purpose: &'static str,
    input_tokens: u32,
    output_tokens: u32,
) -> AppResult<Result<i64, String>> {
    let cost = endpoint.cost_microusd(input_tokens, output_tokens);
    let budgets = [
        ("daily", settings.daily_budget_usd),
        ("monthly", settings.monthly_budget_usd),
    ];
    with_write_retry(pool, |tx| {
        let model = endpoint.model.clone();
        Box::pin(async move {
            let (today, month): (i64, i64) = sqlx::query_as(SPEND_SQL).fetch_one(&mut **tx).await?;
            for ((period, budget), spent) in budgets.into_iter().zip([today, month]) {
                if cost > 0 && (spent + cost) as f64 > budget * 1e6 {
                    return Ok(Err(format!(
                        "Paused: the next request could exceed the {period} AI budget of ${budget:.2} \
                         (${:.4} used).",
                        spent as f64 / 1e6
                    )));
                }
            }
            let row = sqlx::query(
                "INSERT INTO ai_usage (purpose, model, input_tokens, output_tokens, cost_microusd)
                 VALUES (?, ?, ?, ?, ?)",
            )
            .bind(purpose)
            .bind(&model)
            .bind(input_tokens)
            .bind(output_tokens)
            .bind(cost)
            .execute(&mut **tx)
            .await?;
            Ok(Ok(row.last_insert_rowid()))
        })
    })
    .await
}

const SPEND_SQL: &str = "
    SELECT
        COALESCE(SUM(CASE WHEN created_at >= strftime('%Y-%m-%dT00:00:00Z', 'now')
                          THEN cost_microusd END), 0),
        COALESCE(SUM(cost_microusd), 0)
    FROM ai_usage
    WHERE created_at >= strftime('%Y-%m-01T00:00:00Z', 'now')";

/// Replace a reservation with the token counts the server reported.
pub async fn settle_spend(
    pool: &SqlitePool,
    usage_id: i64,
    endpoint: &AiEndpoint,
    (input_tokens, output_tokens): (u32, u32),
) -> AppResult<()> {
    sqlx::query(
        "UPDATE ai_usage
         SET input_tokens = ?, output_tokens = ?, cost_microusd = ?, estimated = 0
         WHERE id = ?",
    )
    .bind(input_tokens)
    .bind(output_tokens)
    .bind(endpoint.cost_microusd(input_tokens, output_tokens))
    .bind(usage_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Remove a reservation for a request the server did not process.
pub async fn cancel_spend(pool: &SqlitePool, usage_id: i64) -> AppResult<()> {
    sqlx::query("DELETE FROM ai_usage WHERE id = ?")
        .bind(usage_id)
        .execute(pool)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Job queue
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, FromRow)]
pub struct ClaimedAiJob {
    pub id: i64,
    pub article_id: Option<i64>,
    pub briefing_id: Option<i64>,
    pub claim_token: String,
}

/// Articles that automatic analysis should pick up: recent, never queued before, and
/// with extraction settled so the best available text is used.
const UNQUEUED_ARTICLES_SQL: &str = "
    SELECT a.id
    FROM articles a
    WHERE a.discovered_at >= ?1
      AND NOT EXISTS (SELECT 1 FROM ai_jobs j WHERE j.article_id = a.id)
      AND NOT EXISTS (
          SELECT 1 FROM article_extraction_jobs e
          WHERE e.article_id = a.id AND e.status IN ('queued', 'processing')
      )";

/// Claim the next job. Manual requests come first, then the newest articles. Automatic
/// jobs are only created and claimed when `auto` is true.
pub async fn claim_next_ai_job(pool: &SqlitePool, auto: bool) -> AppResult<Option<ClaimedAiJob>> {
    let cutoff = (Utc::now() - ChronoDuration::days(i64::from(AUTO_ANALYZE_DAYS)))
        .to_rfc3339_opts(SecondsFormat::Secs, true);

    // Polling must not take the write lock when there is nothing to do.
    let (has_work,): (bool,) = sqlx::query_as(&format!(
        "SELECT (?2 AND EXISTS ({UNQUEUED_ARTICLES_SQL} AND {LONG_ENOUGH_SQL}))
             OR EXISTS (
                 SELECT 1 FROM ai_jobs
                 WHERE status = 'queued'
                   AND next_eligible_at <= strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
                   AND (?2 OR trigger_type = 'manual')
             )"
    ))
    .bind(&cutoff)
    .bind(auto)
    .fetch_one(pool)
    .await?;
    if !has_work {
        return Ok(None);
    }

    with_write_retry(pool, |tx| {
        let cutoff = cutoff.clone();
        Box::pin(async move {
            if auto {
                sqlx::query(&format!(
                    "INSERT INTO ai_jobs (article_id) {UNQUEUED_ARTICLES_SQL} AND {LONG_ENOUGH_SQL}"
                ))
                .bind(&cutoff)
                .execute(&mut **tx)
                .await?;
            }
            let job = sqlx::query_as::<_, ClaimedAiJob>(
                "UPDATE ai_jobs
                 SET status = 'processing',
                     attempts = attempts + 1,
                     claim_token = ?1,
                     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
                 WHERE id = (
                     SELECT id FROM ai_jobs
                     WHERE status = 'queued'
                       AND next_eligible_at <= strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
                       AND (?2 OR trigger_type = 'manual')
                     ORDER BY trigger_type = 'manual' DESC, article_id DESC, id
                     LIMIT 1
                 )
                 RETURNING id, article_id, briefing_id, claim_token",
            )
            .bind(generate_claim_token())
            .bind(auto)
            .fetch_optional(&mut **tx)
            .await?;
            Ok(job)
        })
    })
    .await
}

/// Put a job back without counting the attempt: the budget, the provider, or a shutdown
/// stopped it, not the job itself.
pub async fn postpone_ai_job(
    pool: &SqlitePool,
    job: &ClaimedAiJob,
    reason: Option<&str>,
) -> AppResult<()> {
    sqlx::query(
        "UPDATE ai_jobs
         SET status = 'queued',
             attempts = attempts - 1,
             claim_token = NULL,
             last_error = COALESCE(?, last_error),
             updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
         WHERE id = ? AND claim_token = ? AND status = 'processing'",
    )
    .bind(reason)
    .bind(job.id)
    .bind(&job.claim_token)
    .execute(pool)
    .await?;
    Ok(())
}

/// Record a failed attempt. The job is retried after 2, then 4 minutes, until its
/// attempts run out.
pub async fn fail_ai_job(
    pool: &SqlitePool,
    job: &ClaimedAiJob,
    error: &str,
    retryable: bool,
) -> AppResult<()> {
    sqlx::query(
        "UPDATE ai_jobs
         SET status = CASE WHEN ?1 AND attempts < max_attempts THEN 'queued' ELSE 'failed' END,
             next_eligible_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now', (attempts * 2) || ' minutes'),
             claim_token = NULL,
             last_error = ?2,
             updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
         WHERE id = ?3 AND claim_token = ?4 AND status = 'processing'",
    )
    .bind(retryable)
    .bind(error)
    .bind(job.id)
    .bind(&job.claim_token)
    .execute(pool)
    .await?;
    Ok(())
}

/// Return jobs interrupted by a crash to the queue. Called once at startup.
pub async fn recover_interrupted_ai_jobs(pool: &SqlitePool) -> AppResult<u64> {
    let result = sqlx::query(
        "UPDATE ai_jobs
         SET status = CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'failed' END,
             claim_token = NULL,
             last_error = 'Interrupted by an unexpected restart.',
             updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
         WHERE status = 'processing'",
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// Queue a manual analysis, replacing any earlier result when it finishes. Returns
/// false when the article is being analyzed right now.
pub async fn enqueue_article_analysis(pool: &SqlitePool, article_id: i64) -> AppResult<bool> {
    let exists: Option<(i64,)> = sqlx::query_as("SELECT id FROM articles WHERE id = ?")
        .bind(article_id)
        .fetch_optional(pool)
        .await?;
    if exists.is_none() {
        return Err(AppError::NotFound(format!(
            "Article with ID {article_id} was not found."
        )));
    }
    let result = sqlx::query(
        "INSERT INTO ai_jobs (article_id, trigger_type) VALUES (?, 'manual')
         ON CONFLICT(article_id) DO UPDATE SET
             trigger_type = 'manual',
             status = 'queued',
             attempts = 0,
             next_eligible_at = excluded.next_eligible_at,
             last_error = NULL,
             updated_at = excluded.updated_at
         WHERE ai_jobs.status != 'processing'",
    )
    .bind(article_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

pub async fn enqueue_briefing(pool: &SqlitePool, window_hours: u32) -> AppResult<i64> {
    with_write_retry(pool, |tx| {
        Box::pin(enqueue_briefing_in_tx(tx, window_hours, String::new(), 0))
    })
    .await
}

/// `tags` and `min_words` limit the articles, as in a publication profile.
pub async fn enqueue_briefing_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    window_hours: u32,
    tags: String,
    min_words: i64,
) -> AppResult<i64> {
    let id =
        sqlx::query("INSERT INTO ai_briefings (window_hours, tags, min_words) VALUES (?, ?, ?)")
            .bind(window_hours)
            .bind(tags)
            .bind(min_words)
            .execute(&mut **tx)
            .await?
            .last_insert_rowid();
    sqlx::query("INSERT INTO ai_jobs (briefing_id, trigger_type) VALUES (?, 'manual')")
        .bind(id)
        .execute(&mut **tx)
        .await?;
    Ok(id)
}

const COMPLETE_JOB_SQL: &str = "
    UPDATE ai_jobs
    SET status = 'completed',
        claim_token = NULL,
        last_error = NULL,
        updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
    WHERE id = ? AND claim_token = ? AND status = 'processing'";

// ---------------------------------------------------------------------------
// Article analysis
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, FromRow)]
pub struct ArticleAnalysis {
    pub category: String,
    /// Comma-separated, like feed tags.
    pub topics: String,
    pub relevance: Option<i64>,
    pub summary: Option<String>,
    pub model: String,
    #[sqlx(default)]
    pub analyzed_at: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct AiJobState {
    pub status: String,
    pub last_error: Option<String>,
}

/// Store the result. Does nothing when the job was deleted or claimed again meanwhile.
pub async fn complete_article_job(
    pool: &SqlitePool,
    job: &ClaimedAiJob,
    article_id: i64,
    analysis: &ArticleAnalysis,
) -> AppResult<()> {
    with_write_retry(pool, |tx| {
        let (job, analysis) = (job.clone(), analysis.clone());
        Box::pin(async move {
            let owned = sqlx::query(COMPLETE_JOB_SQL)
                .bind(job.id)
                .bind(&job.claim_token)
                .execute(&mut **tx)
                .await?;
            if owned.rows_affected() == 0 {
                return Ok(());
            }
            sqlx::query(
                "INSERT OR REPLACE INTO article_analyses
                     (article_id, category, topics, relevance, summary, model)
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(article_id)
            .bind(&analysis.category)
            .bind(&analysis.topics)
            .bind(analysis.relevance)
            .bind(&analysis.summary)
            .bind(&analysis.model)
            .execute(&mut **tx)
            .await?;
            Ok(())
        })
    })
    .await
}

pub async fn get_article_analysis(
    pool: &SqlitePool,
    article_id: i64,
) -> AppResult<Option<ArticleAnalysis>> {
    Ok(sqlx::query_as(
        "SELECT category, topics, relevance, summary, model, analyzed_at
         FROM article_analyses WHERE article_id = ?",
    )
    .bind(article_id)
    .fetch_optional(pool)
    .await?)
}

pub async fn get_article_job_state(
    pool: &SqlitePool,
    article_id: i64,
) -> AppResult<Option<AiJobState>> {
    Ok(
        sqlx::query_as("SELECT status, last_error FROM ai_jobs WHERE article_id = ?")
            .bind(article_id)
            .fetch_optional(pool)
            .await?,
    )
}

// ---------------------------------------------------------------------------
// Briefings
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BriefingContent {
    pub introduction: String,
    pub sections: Vec<BriefingSection>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BriefingSection {
    pub heading: String,
    pub text: String,
    pub sources: Vec<BriefingSource>,
}

/// Title and URL are copied so a briefing stays readable after its articles expire.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct BriefingSource {
    pub article_id: i64,
    pub title: String,
    pub url: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct BriefingRow {
    pub id: i64,
    pub window_hours: i64,
    pub title: Option<String>,
    pub content: Option<String>,
    pub article_count: i64,
    pub model: Option<String>,
    pub created_at: String,
    pub status: String,
    pub last_error: Option<String>,
}

pub async fn list_briefings(pool: &SqlitePool, limit: i64) -> AppResult<Vec<BriefingRow>> {
    Ok(sqlx::query_as(
        "SELECT b.id, b.window_hours, b.title, b.content, b.article_count, b.model,
                b.created_at, j.status, j.last_error
         FROM ai_briefings b
         INNER JOIN ai_jobs j ON j.briefing_id = b.id
         ORDER BY b.id DESC
         LIMIT ?",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?)
}

pub async fn complete_briefing_job(
    pool: &SqlitePool,
    job: &ClaimedAiJob,
    briefing_id: i64,
    title: &str,
    content: &BriefingContent,
    article_count: usize,
    model: &str,
) -> AppResult<()> {
    let content = serde_json::to_string(content).map_err(anyhow::Error::from)?;
    with_write_retry(pool, |tx| {
        let (job, content) = (job.clone(), content.clone());
        let (title, model) = (title.to_string(), model.to_string());
        Box::pin(async move {
            let owned = sqlx::query(COMPLETE_JOB_SQL)
                .bind(job.id)
                .bind(&job.claim_token)
                .execute(&mut **tx)
                .await?;
            if owned.rows_affected() == 0 {
                return Ok(());
            }
            sqlx::query(
                "UPDATE ai_briefings
                 SET title = ?, content = ?, article_count = ?, model = ?,
                     completed_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
                 WHERE id = ?",
            )
            .bind(&title)
            .bind(&content)
            .bind(article_count as i64)
            .bind(&model)
            .bind(briefing_id)
            .execute(&mut **tx)
            .await?;
            Ok(())
        })
    })
    .await
}

// ---------------------------------------------------------------------------
// Dashboard
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, FromRow)]
pub struct AiOverview {
    pub analyzed: i64,
    pub queued: i64,
    pub failed: i64,
    pub month_tokens: i64,
    pub last_error: Option<String>,
    #[sqlx(skip)]
    pub today_usd: f64,
    #[sqlx(skip)]
    pub month_usd: f64,
}

pub async fn get_ai_overview(pool: &SqlitePool) -> AppResult<AiOverview> {
    let mut overview: AiOverview = sqlx::query_as(
        "SELECT
            (SELECT COUNT(*) FROM article_analyses) AS analyzed,
            (SELECT COUNT(*) FROM ai_jobs WHERE status IN ('queued', 'processing')) AS queued,
            (SELECT COUNT(*) FROM ai_jobs WHERE status = 'failed') AS failed,
            (SELECT COALESCE(SUM(input_tokens + output_tokens), 0) FROM ai_usage
             WHERE created_at >= strftime('%Y-%m-01T00:00:00Z', 'now')) AS month_tokens,
            (SELECT last_error FROM ai_jobs
             WHERE last_error IS NOT NULL
             ORDER BY updated_at DESC, id DESC LIMIT 1) AS last_error",
    )
    .fetch_one(pool)
    .await?;
    let (today, month): (i64, i64) = sqlx::query_as(SPEND_SQL).fetch_one(pool).await?;
    overview.today_usd = today as f64 / 1e6;
    overview.month_usd = month as f64 / 1e6;
    Ok(overview)
}
