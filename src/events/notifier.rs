//! Sends queued events to an ntfy topic or a webhook, one at a time.

use std::sync::Arc;
use std::time::Duration;

use reqwest::StatusCode;
use sqlx::SqlitePool;
use tokio::sync::{Notify, watch};
use tracing::warn;

use crate::config::AppConfig;
use crate::db;
use crate::error::AppResult;
use crate::events::{EventKind, EventRow};

const MAX_ATTEMPTS: i64 = 6;
const ERROR_PAUSE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct Notifier {
    pool: SqlitePool,
    config: Arc<AppConfig>,
    /// `None` when no address is configured.
    http: Option<reqwest::Client>,
    wake: Arc<Notify>,
    shutdown: watch::Receiver<bool>,
}

enum SendError {
    Retry(String),
    Rejected(String),
}

impl Notifier {
    pub fn new(
        pool: SqlitePool,
        config: Arc<AppConfig>,
        wake: Arc<Notify>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        // Redirects are refused so the token only reaches the configured address.
        let http = config.notify_url.as_ref().and_then(|_| {
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
                .build()
                .inspect_err(|err| warn!(error = ?err, "Notification client could not start"))
                .ok()
        });
        Self {
            pool,
            config,
            http,
            wake,
            shutdown,
        }
    }

    pub async fn run_loop(self, poll: Duration) -> bool {
        let mut shutdown = self.shutdown.clone();
        while !*shutdown.borrow() {
            // A notification cut off by a shutdown is sent again after the restart.
            let step = tokio::select! {
                step = self.process_next() => step,
                _ = shutdown.changed() => break,
            };
            let wait = match step {
                Ok(true) => continue,
                Ok(false) => poll,
                Err(err) => {
                    warn!(error = ?err, "Notification worker failed");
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

    /// Handle the next queued event. Returns whether there was one.
    pub async fn process_next(&self) -> AppResult<bool> {
        let event: Option<EventRow> = sqlx::query_as(
            "SELECT id, kind, message, edition_id, created_at, notify_status, notify_error
             FROM events
             WHERE notify_status = 'queued'
               AND (notify_next_at IS NULL
                    OR notify_next_at <= strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
             ORDER BY id LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await?;
        let Some(event) = event else {
            return Ok(false);
        };
        let db_settings = db::get_all_settings(&self.pool).await?;
        let option = |key| self.config.option_value(key, &db_settings).0;
        let kind = EventKind::parse(&event.kind);
        let wanted = kind.is_some_and(|k| {
            k == EventKind::Test || k.is_failure() || option("notify_events") == "all"
        });

        let (Some(http), Some(kind), true) = (&self.http, kind, wanted) else {
            // Dropped now, so that turning notifications on does not send old events.
            sqlx::query("UPDATE events SET notify_status = NULL WHERE id = ?")
                .bind(event.id)
                .execute(&self.pool)
                .await?;
            return Ok(true);
        };

        let result = self
            .send(http, kind, &event, &option("notify_format"))
            .await;
        let (retry, error) = match result {
            Ok(()) => {
                sqlx::query(
                    "UPDATE events SET notify_status = 'sent', notify_error = NULL WHERE id = ?",
                )
                .bind(event.id)
                .execute(&self.pool)
                .await?;
                return Ok(true);
            }
            Err(SendError::Retry(error)) => (true, error),
            Err(SendError::Rejected(error)) => (false, error),
        };
        warn!(event_id = event.id, error, "Notification failed");
        // Waits 1, 2, 4, 8, then 16 minutes.
        sqlx::query(
            "UPDATE events
             SET notify_attempts = notify_attempts + 1,
                 notify_status =
                     CASE WHEN ?1 AND notify_attempts + 1 < ?2 THEN 'queued' ELSE 'failed' END,
                 notify_next_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now',
                     (60 << notify_attempts) || ' seconds'),
                 notify_error = ?3
             WHERE id = ?4",
        )
        .bind(retry)
        .bind(MAX_ATTEMPTS)
        .bind(error)
        .bind(event.id)
        .execute(&self.pool)
        .await?;
        Ok(true)
    }

    /// Error messages never contain the address, because it can include a secret.
    async fn send(
        &self,
        http: &reqwest::Client,
        kind: EventKind,
        event: &EventRow,
        format: &str,
    ) -> Result<(), SendError> {
        let Some(url) = &self.config.notify_url else {
            return Ok(());
        };
        let request = http.post(url.expose_secret());
        let mut request = if format == "json" {
            request.json(&serde_json::json!({
                "event": kind.as_str(),
                "failure": kind.is_failure(),
                "title": kind.label(),
                "message": event.message,
                "edition_id": event.edition_id,
                "created_at": event.created_at,
            }))
        } else {
            let (priority, tag) = if kind.is_failure() {
                ("high", "warning")
            } else {
                ("default", "newspaper")
            };
            request
                .header("Title", format!("Quire: {}", kind.label()))
                .header("Priority", priority)
                .header("Tags", tag)
                .body(event.message.clone())
        };
        if let Some(token) = &self.config.notify_token {
            request = request.bearer_auth(token.expose_secret());
        }
        let status = request
            .send()
            .await
            .map_err(|_| SendError::Retry("The server could not be reached.".to_string()))?
            .status();
        let message = format!("The server answered HTTP {}.", status.as_u16());
        match status {
            _ if status.is_success() => Ok(()),
            StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT => {
                Err(SendError::Retry(message))
            }
            _ if status.is_server_error() => Err(SendError::Retry(message)),
            _ => Err(SendError::Rejected(message)),
        }
    }
}
