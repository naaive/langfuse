use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use tokio::sync::Notify;

use crate::analytics::Analytics;
use crate::ingestion::{self, IngestionEvent};
use crate::storage::BlobStorage;

pub const INGESTION_QUEUE: &str = "ingestion";

/// Payload for an ingestion job. The raw event lives in blob storage (source of
/// truth); the job only references it.
#[derive(Debug, Serialize, Deserialize)]
pub struct IngestionJob {
    pub project_id: String,
    pub blob_key: String,
}

/// Durable, polling job queue backed by SQLite. Replaces Redis/BullMQ.
#[derive(Clone)]
pub struct JobQueue {
    pool: SqlitePool,
    notify: Arc<Notify>,
}

#[derive(Debug, sqlx::FromRow)]
struct ClaimedJob {
    id: i64,
    queue: String,
    payload: String,
    attempts: i64,
    max_attempts: i64,
}

impl JobQueue {
    pub fn new(pool: SqlitePool) -> Self {
        JobQueue {
            pool,
            notify: Arc::new(Notify::new()),
        }
    }

    pub async fn enqueue(&self, queue: &str, payload: &impl Serialize) -> Result<()> {
        let payload = serde_json::to_string(payload)?;
        sqlx::query("INSERT INTO jobs (queue, payload) VALUES (?1, ?2)")
            .bind(queue)
            .bind(payload)
            .execute(&self.pool)
            .await?;
        self.notify.notify_one();
        Ok(())
    }

    async fn claim_one(&self) -> Result<Option<ClaimedJob>> {
        let job = sqlx::query_as::<_, ClaimedJob>(
            "UPDATE jobs
             SET status = 'processing',
                 attempts = attempts + 1,
                 updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
             WHERE id = (
                 SELECT id FROM jobs
                 WHERE status = 'pending'
                   AND run_at <= strftime('%Y-%m-%dT%H:%M:%fZ','now')
                 ORDER BY id LIMIT 1
             )
             RETURNING id, queue, payload, attempts, max_attempts",
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(job)
    }

    async fn mark_done(&self, id: i64) -> Result<()> {
        sqlx::query(
            "UPDATE jobs SET status='done', updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?1",
        )
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn retry_or_fail(&self, job: &ClaimedJob, err: &str) -> Result<()> {
        if job.attempts < job.max_attempts {
            // exponential backoff: 2^attempts seconds.
            let delay = 2_i64.saturating_pow(job.attempts.min(10) as u32);
            let run_at = (chrono::Utc::now() + chrono::Duration::seconds(delay))
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
            sqlx::query(
                "UPDATE jobs SET status='pending', run_at=?2, last_error=?3,
                 updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?1",
            )
            .bind(job.id)
            .bind(run_at)
            .bind(err)
            .execute(&self.pool)
            .await?;
        } else {
            sqlx::query(
                "UPDATE jobs SET status='failed', last_error=?2,
                 updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?1",
            )
            .bind(job.id)
            .bind(err)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    /// Spawns `concurrency` worker tasks that drain the queue.
    pub fn spawn_workers(
        &self,
        concurrency: usize,
        analytics: Analytics,
        storage: BlobStorage,
    ) {
        for i in 0..concurrency.max(1) {
            let q = self.clone();
            let analytics = analytics.clone();
            let storage = storage.clone();
            tokio::spawn(async move {
                tracing::info!(worker = i, "queue worker started");
                q.run(analytics, storage).await;
            });
        }
    }

    async fn run(self, analytics: Analytics, storage: BlobStorage) {
        loop {
            match self.claim_one().await {
                Ok(Some(job)) => {
                    let result = process_job(&job, &analytics, &storage).await;
                    let outcome = match result {
                        Ok(()) => self.mark_done(job.id).await,
                        Err(e) => {
                            tracing::warn!(job = job.id, error = %e, "job failed");
                            self.retry_or_fail(&job, &e.to_string()).await
                        }
                    };
                    if let Err(e) = outcome {
                        tracing::error!(job = job.id, error = %e, "failed to update job status");
                    }
                    // immediately look for more work
                    continue;
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::error!(error = %e, "failed to claim job");
                }
            }
            // Idle: wait for a notification or poll periodically (for delayed retries).
            tokio::select! {
                _ = self.notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }
}

async fn process_job(
    job: &ClaimedJob,
    analytics: &Analytics,
    storage: &BlobStorage,
) -> Result<()> {
    match job.queue.as_str() {
        INGESTION_QUEUE => {
            let payload: IngestionJob = serde_json::from_str(&job.payload)?;
            let bytes = storage.get(&payload.blob_key).await?;
            let event: IngestionEvent = serde_json::from_slice(&bytes)?;
            ingestion::process_event(analytics, &payload.project_id, &event).await?;
            Ok(())
        }
        other => Err(anyhow::anyhow!("unknown queue: {other}")),
    }
}
