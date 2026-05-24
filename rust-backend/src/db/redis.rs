use anyhow::Context;
use redis::aio::ConnectionManager;

use crate::config::RedisConfig;

/// Thin wrapper around a multiplexed, auto-reconnecting Redis connection.
/// Cloning is cheap (the manager is internally reference counted).
#[derive(Clone)]
pub struct RedisClient {
    manager: ConnectionManager,
}

impl RedisClient {
    pub async fn connect(cfg: &RedisConfig) -> anyhow::Result<Self> {
        let client =
            redis::Client::open(cfg.url.as_str()).context("invalid REDIS connection string")?;
        let manager = ConnectionManager::new(client)
            .await
            .context("failed to connect to Redis")?;
        Ok(Self { manager })
    }

    /// GETEX with TTL refresh. Returns None on any error so auth fails open to
    /// the Postgres path, matching the TS fetchApiKeyFromRedis behavior.
    pub async fn getex(&self, key: &str, ttl_seconds: u64) -> Option<String> {
        let mut conn = self.manager.clone();
        let result: redis::RedisResult<Option<String>> = redis::cmd("GETEX")
            .arg(key)
            .arg("EX")
            .arg(ttl_seconds)
            .query_async(&mut conn)
            .await;
        match result {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, "redis GETEX failed");
                None
            }
        }
    }

    pub async fn set_ex(&self, key: &str, value: &str, ttl_seconds: u64) {
        let mut conn = self.manager.clone();
        let result: redis::RedisResult<()> = redis::cmd("SET")
            .arg(key)
            .arg(value)
            .arg("EX")
            .arg(ttl_seconds)
            .query_async(&mut conn)
            .await;
        if let Err(e) = result {
            tracing::warn!(error = %e, "redis SET failed");
        }
    }

    pub async fn del(&self, key: &str) {
        let mut conn = self.manager.clone();
        let _: redis::RedisResult<()> = redis::cmd("DEL").arg(key).query_async(&mut conn).await;
    }

    #[allow(dead_code)]
    pub async fn ping(&self) -> anyhow::Result<()> {
        let mut conn = self.manager.clone();
        redis::cmd("PING")
            .query_async::<()>(&mut conn)
            .await
            .context("redis PING failed")?;
        Ok(())
    }
}
