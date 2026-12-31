//! The activity log: what happened to editions, deliveries, and failing feeds. Events are
//! recorded in the transaction that causes them, and [`notifier`] sends them out.

pub mod notifier;

use sqlx::{FromRow, SqliteConnection, SqlitePool};

use crate::error::AppResult;

/// Older events are deleted.
const MAX_EVENTS: i64 = 2000;
/// A feed is reported once it has failed this many times in a row.
pub const FEED_FAILING_AFTER: i64 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    EditionReady,
    EditionFailed,
    DeliveryQueued,
    DeliverySent,
    DeliveryRetry,
    DeliveryFailed,
    FeedFailing,
    FeedRecovered,
    Test,
}

impl EventKind {
    const ALL: [Self; 9] = [
        Self::EditionReady,
        Self::EditionFailed,
        Self::DeliveryQueued,
        Self::DeliverySent,
        Self::DeliveryRetry,
        Self::DeliveryFailed,
        Self::FeedFailing,
        Self::FeedRecovered,
        Self::Test,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::EditionReady => "edition_ready",
            Self::EditionFailed => "edition_failed",
            Self::DeliveryQueued => "delivery_queued",
            Self::DeliverySent => "delivery_sent",
            Self::DeliveryRetry => "delivery_retry",
            Self::DeliveryFailed => "delivery_failed",
            Self::FeedFailing => "feed_failing",
            Self::FeedRecovered => "feed_recovered",
            Self::Test => "test",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == raw)
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::EditionReady => "Edition ready",
            Self::EditionFailed => "Edition failed",
            Self::DeliveryQueued => "Delivery queued",
            Self::DeliverySent => "Delivery sent",
            Self::DeliveryRetry => "Delivery delayed",
            Self::DeliveryFailed => "Delivery failed",
            Self::FeedFailing => "Feed failing",
            Self::FeedRecovered => "Feed recovered",
            Self::Test => "Test notification",
        }
    }

    pub fn is_failure(self) -> bool {
        matches!(
            self,
            Self::EditionFailed | Self::DeliveryFailed | Self::FeedFailing
        )
    }

    /// Intermediate steps are only logged.
    fn notifies(self) -> bool {
        !matches!(self, Self::DeliveryQueued | Self::DeliveryRetry)
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct EventRow {
    pub id: i64,
    pub kind: String,
    pub message: String,
    pub edition_id: Option<i64>,
    pub created_at: String,
    pub notify_status: Option<String>,
    pub notify_error: Option<String>,
}

/// Add an event. Pass the connection of the transaction that causes it.
pub async fn record(
    conn: &mut SqliteConnection,
    kind: EventKind,
    edition_id: Option<i64>,
    message: &str,
) -> AppResult<()> {
    let message: String = message.chars().take(1000).collect();
    let id = sqlx::query(
        "INSERT INTO events (kind, message, edition_id, notify_status) VALUES (?, ?, ?, ?)",
    )
    .bind(kind.as_str())
    .bind(message)
    .bind(edition_id)
    .bind(kind.notifies().then_some("queued"))
    .execute(&mut *conn)
    .await?
    .last_insert_rowid();
    sqlx::query("DELETE FROM events WHERE id <= ?")
        .bind(id - MAX_EVENTS)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Record when a feed starts failing repeatedly, and when it works again.
pub async fn record_feed_health(
    conn: &mut SqliteConnection,
    feed_name: &str,
    failures_before: i64,
    failures_after: i64,
    error: Option<&str>,
) -> AppResult<()> {
    if failures_before < FEED_FAILING_AFTER && failures_after >= FEED_FAILING_AFTER {
        let message = format!(
            "{feed_name} failed {failures_after} times in a row. {}",
            error.unwrap_or_default()
        );
        record(conn, EventKind::FeedFailing, None, message.trim_end()).await?;
    } else if failures_before >= FEED_FAILING_AFTER && failures_after == 0 {
        let message = format!("{feed_name} works again.");
        record(conn, EventKind::FeedRecovered, None, &message).await?;
    }
    Ok(())
}

pub async fn list_events(pool: &SqlitePool, limit: i64) -> AppResult<Vec<EventRow>> {
    Ok(sqlx::query_as(
        "SELECT id, kind, message, edition_id, created_at, notify_status, notify_error
         FROM events ORDER BY id DESC LIMIT ?",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?)
}
