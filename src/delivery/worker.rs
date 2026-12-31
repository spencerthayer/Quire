//! Runs the delivery queue, one upload at a time.

use std::sync::Arc;
use std::time::Duration;

use sqlx::SqlitePool;
use tokio::sync::{Notify, watch};
use tracing::{info, warn};

use crate::config::AppConfig;
use crate::db;
use crate::delivery::{self, Delivery, DeliveryError, Document, INTERRUPTED};
use crate::editions;
use crate::error::AppResult;

const ERROR_PAUSE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct DeliveryWorker {
    pool: SqlitePool,
    config: Arc<AppConfig>,
    /// `None` without a refresh token; queued editions then wait.
    service: Option<Arc<dyn Delivery>>,
    wake: Arc<Notify>,
    shutdown: watch::Receiver<bool>,
}

impl DeliveryWorker {
    pub fn new(
        pool: SqlitePool,
        config: Arc<AppConfig>,
        service: Option<Arc<dyn Delivery>>,
        wake: Arc<Notify>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            pool,
            config,
            service,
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
                    warn!(error = ?err, "Delivery worker failed");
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

    /// Send the next queued edition. Returns whether there was one.
    pub async fn process_next(&self) -> AppResult<bool> {
        let Some(service) = &self.service else {
            return Ok(false);
        };
        let Some(id) = delivery::claim_next_delivery(&self.pool).await? else {
            return Ok(false);
        };
        let result = match self.load(id).await {
            Ok(document) => {
                let mut shutdown = self.shutdown.clone();
                tokio::select! {
                    result = service.deliver(&document) => result,
                    _ = shutdown.wait_for(|stop| *stop) => {
                        Err(DeliveryError::Unclear(INTERRUPTED.to_string()))
                    }
                }
            }
            Err(err) => {
                warn!(edition_id = id, error = ?err, "Edition file could not be read");
                Err(DeliveryError::Rejected(
                    "The edition file could not be read.".to_string(),
                ))
            }
        };
        match &result {
            Ok(_) => info!(edition_id = id, "Edition delivered"),
            Err(err) => warn!(edition_id = id, error = ?err, "Edition delivery failed"),
        }
        delivery::finish_delivery(&self.pool, id, &result).await?;
        self.wake.notify_waiters();
        Ok(true)
    }

    async fn load(&self, id: i64) -> AppResult<Document> {
        let db_settings = db::get_all_settings(&self.pool).await?;
        let format = self
            .config
            .option_value("elevenreader_format", &db_settings)
            .0;
        let edition = editions::get_edition(&self.pool, id).await?;
        let path = editions::edition_file(&self.config.data_dir, id, &format);
        Ok(Document {
            file_name: edition.file_name(&format),
            content_type: if format == "txt" {
                "text/plain"
            } else {
                "application/epub+zip"
            },
            bytes: tokio::fs::read(path).await.map_err(anyhow::Error::from)?,
        })
    }
}
