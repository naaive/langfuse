use std::sync::Arc;

use anyhow::Context;
use tokio::net::TcpListener;

use langfuse_backend::config::Config;
use langfuse_backend::db::{postgres, ClickhouseClient, RedisClient};
use langfuse_backend::shutdown::ShutdownState;
use langfuse_backend::state::AppState;
use langfuse_backend::{api, ingestion, telemetry};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    telemetry::init();

    let config = Arc::new(Config::from_env()?);
    tracing::info!(
        version = %config.version,
        port = config.port,
        "starting langfuse-backend"
    );

    let pg = postgres::connect(&config.database_url)
        .await
        .context("failed to connect to Postgres")?;
    let clickhouse = ClickhouseClient::new(&config)?;

    let redis = match &config.redis {
        Some(cfg) => match RedisClient::connect(cfg).await {
            Ok(client) => {
                tracing::info!("connected to Redis");
                Some(client)
            }
            Err(e) => {
                tracing::warn!(error = %e, "Redis unavailable; continuing without API key cache");
                None
            }
        },
        None => {
            tracing::info!("no Redis configured; API key cache disabled");
            None
        }
    };

    let shutdown = ShutdownState::new();
    let (ingest, worker_handle) = ingestion::spawn(
        clickhouse.clone(),
        config.ingestion_channel_capacity,
        config.ingestion_batch_size,
        config.ingestion_flush_interval,
        shutdown.clone(),
    );

    let state = AppState {
        config: config.clone(),
        pg,
        redis,
        clickhouse,
        ingest,
        shutdown: shutdown.clone(),
    };

    let app = api::router(state);
    let addr = format!("0.0.0.0:{}", config.port);
    let listener = TcpListener::bind(&addr)
        .await
        .with_context(|| format!("failed to bind {addr}"))?;
    tracing::info!(%addr, "listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.wait_for_signal())
        .await
        .context("server error")?;

    // Let the ingestion worker drain its buffer before exiting.
    if let Err(e) = worker_handle.await {
        tracing::warn!(error = %e, "ingestion worker join failed");
    }

    tracing::info!("shutdown complete");
    Ok(())
}
