//! Sends finished editions to a reading service. [`Delivery`] hides the service, so the
//! queue does not depend on the unofficial ElevenReader API.

pub mod elevenreader;
pub mod worker;

use std::pin::Pin;
use std::time::Duration;

use sqlx::SqlitePool;

use crate::error::{AppError, AppResult};

const MAX_ATTEMPTS: i64 = 6;

pub struct Document {
    pub file_name: String,
    pub content_type: &'static str,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DeliveryError {
    /// The service did not accept anything, so sending again is safe.
    Retry {
        message: String,
        after: Option<Duration>,
    },
    /// Sending the same document again would fail the same way.
    Rejected(String),
    /// The document may have arrived. Sending again could create a duplicate.
    Unclear(String),
}

pub type DeliveryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<String>, DeliveryError>> + Send + 'a>>;

pub trait Delivery: Send + Sync {
    /// Upload a document and return the ID the service gave it, if any.
    fn deliver<'a>(&'a self, document: &'a Document) -> DeliveryFuture<'a>;
}

/// Queue a finished edition. Returns false when it is already queued, being sent, or
/// delivered.
pub async fn enqueue_delivery(pool: &SqlitePool, edition_id: i64) -> AppResult<bool> {
    let built: Option<(bool,)> =
        sqlx::query_as("SELECT output_file_path IS NOT NULL FROM editions WHERE id = ?")
            .bind(edition_id)
            .fetch_optional(pool)
            .await?;
    match built {
        None => {
            return Err(AppError::NotFound(format!(
                "Edition with ID {edition_id} was not found."
            )));
        }
        Some((false,)) => {
            return Err(AppError::Conflict(
                "This edition has not been built.".to_string(),
            ));
        }
        Some((true,)) => {}
    }
    let result = sqlx::query(
        "UPDATE editions
         SET delivery_status = 'queued', delivery_attempts = 0, delivery_next_at = NULL,
             delivery_error = NULL
         WHERE id = ? AND (delivery_status IS NULL OR delivery_status = 'failed')",
    )
    .bind(edition_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

async fn claim_next_delivery(pool: &SqlitePool) -> AppResult<Option<i64>> {
    // Polling must not take the write lock when there is nothing to do.
    let next: Option<(i64,)> = sqlx::query_as(
        "SELECT id FROM editions
         WHERE delivery_status = 'queued'
           AND (delivery_next_at IS NULL
                OR delivery_next_at <= strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
         ORDER BY id LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    let Some((id,)) = next else {
        return Ok(None);
    };
    let claimed = sqlx::query(
        "UPDATE editions
         SET delivery_status = 'sending', delivery_attempts = delivery_attempts + 1
         WHERE id = ? AND delivery_status = 'queued'",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok((claimed.rows_affected() > 0).then_some(id))
}

async fn finish_delivery(
    pool: &SqlitePool,
    id: i64,
    result: &Result<Option<String>, DeliveryError>,
) -> AppResult<()> {
    match result {
        Ok(reference) => {
            sqlx::query(
                "UPDATE editions
                 SET delivery_status = 'delivered', delivery_error = NULL, delivery_ref = ?,
                     delivered_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
                 WHERE id = ? AND delivery_status = 'sending'",
            )
            .bind(reference)
            .bind(id)
            .execute(pool)
            .await?;
        }
        Err(err) => {
            let (message, retry, after) = match err {
                DeliveryError::Retry { message, after } => {
                    (message, true, after.unwrap_or_default())
                }
                DeliveryError::Rejected(message) | DeliveryError::Unclear(message) => {
                    (message, false, Duration::ZERO)
                }
            };
            let after = after.min(Duration::from_secs(24 * 3600)).as_secs() as i64;
            // Waits 5, 10, 20, 40, then 80 minutes, or longer if the service asks.
            sqlx::query(
                "UPDATE editions
                 SET delivery_status =
                         CASE WHEN ?1 AND delivery_attempts < ?2 THEN 'queued' ELSE 'failed' END,
                     delivery_next_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now',
                         max(?3, 300 << (delivery_attempts - 1)) || ' seconds'),
                     delivery_error = ?4
                 WHERE id = ?5 AND delivery_status = 'sending'",
            )
            .bind(retry)
            .bind(MAX_ATTEMPTS)
            .bind(after)
            .bind(message)
            .bind(id)
            .execute(pool)
            .await?;
        }
    }
    Ok(())
}

/// A crash during an upload leaves its outcome unknown, so it is not sent again
/// automatically. Called once at startup.
pub async fn recover_interrupted_deliveries(pool: &SqlitePool) -> AppResult<u64> {
    let result = sqlx::query(
        "UPDATE editions SET delivery_status = 'failed', delivery_error = ?
         WHERE delivery_status = 'sending'",
    )
    .bind(INTERRUPTED)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

const INTERRUPTED: &str = "Quire stopped during the upload. The edition may have arrived, so check your library before trying again.";
