use std::time::Duration;

/// Runtime configuration sourced from the same environment variables that the
/// TypeScript Langfuse deployment uses, so this binary is drop-in compatible
/// with existing infrastructure config.
#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub version: String,

    pub database_url: String,

    pub clickhouse_url: String,
    pub clickhouse_user: String,
    pub clickhouse_password: String,
    pub clickhouse_db: String,

    pub redis: Option<RedisConfig>,

    pub salt: String,

    pub api_key_cache_enabled: bool,
    pub api_key_cache_ttl_seconds: u64,

    /// NEXT_PUBLIC_LANGFUSE_CLOUD_REGION. Presence switches plan resolution to
    /// the cloud code path, matching getOrganizationPlanServerSide.
    pub cloud_region: Option<String>,
    /// LANGFUSE_EE_LICENSE_KEY, used to resolve the self-hosted plan tier.
    pub ee_license_key: Option<String>,

    /// In-process ingestion worker tuning.
    pub ingestion_channel_capacity: usize,
    pub ingestion_batch_size: usize,
    pub ingestion_flush_interval: Duration,
}

#[derive(Debug, Clone)]
pub struct RedisConfig {
    /// Fully-resolved redis connection URL (redis:// or rediss://).
    pub url: String,
}

fn env_opt(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

fn env_or(key: &str, default: &str) -> String {
    env_opt(key).unwrap_or_else(|| default.to_string())
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let database_url =
            env_opt("DATABASE_URL").ok_or_else(|| anyhow::anyhow!("DATABASE_URL is required"))?;

        let clickhouse_url = env_opt("CLICKHOUSE_URL")
            .ok_or_else(|| anyhow::anyhow!("CLICKHOUSE_URL is required"))?;
        let clickhouse_user = env_opt("CLICKHOUSE_USER")
            .ok_or_else(|| anyhow::anyhow!("CLICKHOUSE_USER is required"))?;
        let clickhouse_password = env_or("CLICKHOUSE_PASSWORD", "");
        let clickhouse_db = env_or("CLICKHOUSE_DB", "default");

        let salt = env_opt("SALT").ok_or_else(|| anyhow::anyhow!("SALT is required"))?;

        let redis = Self::resolve_redis()?;

        let api_key_cache_enabled = env_or("LANGFUSE_CACHE_API_KEY_ENABLED", "true") == "true";
        let api_key_cache_ttl_seconds = env_or("LANGFUSE_CACHE_API_KEY_TTL_SECONDS", "300")
            .parse()
            .unwrap_or(300);

        let port = env_or("PORT", "3000").parse().unwrap_or(3000);

        Ok(Self {
            port,
            version: crate::VERSION.to_string(),
            database_url,
            clickhouse_url: clickhouse_url.trim_end_matches('/').to_string(),
            clickhouse_user,
            clickhouse_password,
            clickhouse_db,
            redis,
            salt,
            api_key_cache_enabled,
            api_key_cache_ttl_seconds,
            cloud_region: env_opt("NEXT_PUBLIC_LANGFUSE_CLOUD_REGION"),
            ee_license_key: env_opt("LANGFUSE_EE_LICENSE_KEY"),
            ingestion_channel_capacity: env_or("LANGFUSE_INGESTION_QUEUE_CAPACITY", "10000")
                .parse()
                .unwrap_or(10_000),
            ingestion_batch_size: env_or("LANGFUSE_INGESTION_BATCH_SIZE", "1000")
                .parse()
                .unwrap_or(1000),
            ingestion_flush_interval: Duration::from_millis(
                env_or("LANGFUSE_INGESTION_FLUSH_INTERVAL_MS", "1000")
                    .parse()
                    .unwrap_or(1000),
            ),
        })
    }

    /// Resolves the Redis connection the same way the shared TS createRedisClient
    /// does: prefer REDIS_CONNECTION_STRING, otherwise assemble from host/port/auth.
    fn resolve_redis() -> anyhow::Result<Option<RedisConfig>> {
        if let Some(conn) = env_opt("REDIS_CONNECTION_STRING") {
            return Ok(Some(RedisConfig { url: conn }));
        }

        let Some(host) = env_opt("REDIS_HOST") else {
            return Ok(None);
        };
        let port = env_or("REDIS_PORT", "6379");
        let auth = env_opt("REDIS_AUTH");
        let tls = env_or("REDIS_TLS_ENABLED", "false") == "true";

        let scheme = if tls { "rediss" } else { "redis" };
        let url = match auth {
            // ioredis sends the password as the AUTH argument (no username).
            Some(pw) => format!("{scheme}://:{pw}@{host}:{port}"),
            None => format!("{scheme}://{host}:{port}"),
        };

        Ok(Some(RedisConfig { url }))
    }
}
