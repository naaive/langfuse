use std::sync::Arc;

use anyhow::{Context, Result};
use tower_http::trace::TraceLayer;

use langfuse::analytics::Analytics;
use langfuse::config::Config;
use langfuse::queue::JobQueue;
use langfuse::state::AppState;
use langfuse::storage::BlobStorage;
use langfuse::store::ConfigStore;
use langfuse::{api, auth};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "langfuse=info,tower_http=info".into()),
        )
        .init();

    let config = Config::from_env();
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("create data dir {}", config.data_dir.display()))?;
    std::fs::create_dir_all(config.blob_dir())?;

    tracing::info!(data_dir = %config.data_dir.display(), "starting langfuse (single-binary)");

    let store = ConfigStore::connect(&config.sqlite_path())
        .await
        .context("open sqlite store")?;
    let analytics = Analytics::open(&config.duckdb_path()).context("open duckdb analytics store")?;
    let storage = BlobStorage::new(config.blob_dir());
    let queue = JobQueue::new(store.pool.clone());

    bootstrap(&config, &store).await.context("bootstrap")?;

    queue.spawn_workers(config.worker_concurrency, analytics.clone(), storage.clone());

    let state = AppState {
        config: Arc::new(config.clone()),
        store,
        analytics,
        storage,
        queue,
    };

    let app = api::router(state).layer(TraceLayer::new_for_http());

    let addr = format!("{}:{}", config.host, config.port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("bind {addr}"))?;
    tracing::info!(%addr, "listening");
    axum::serve(listener, app).await.context("server error")?;
    Ok(())
}

/// Ensures a default org/project exists and that at least one API key is
/// available. Honors LANGFUSE_INIT_* env vars; otherwise generates a key on
/// first start and logs it once.
async fn bootstrap(config: &Config, store: &ConfigStore) -> Result<()> {
    let org_id = config
        .init_org_id
        .clone()
        .unwrap_or_else(|| "default-org".to_string());
    let org_name = config
        .init_org_name
        .clone()
        .unwrap_or_else(|| "Default Organization".to_string());
    let project_id = config
        .init_project_id
        .clone()
        .unwrap_or_else(|| "default-project".to_string());
    let project_name = config
        .init_project_name
        .clone()
        .unwrap_or_else(|| "Default Project".to_string());

    store.ensure_organization(&org_id, &org_name).await?;
    store.ensure_project(&project_id, &org_id, &project_name).await?;

    // Explicit keys provided via env: create them if not already present.
    if let (Some(public), Some(secret)) =
        (config.init_public_key.clone(), config.init_secret_key.clone())
    {
        if store.find_api_key_by_public(&public).await?.is_none() {
            create_key(config, store, &project_id, &public, &secret).await?;
            tracing::info!(public_key = %public, "created API key from LANGFUSE_INIT_PROJECT_* env");
        }
        return Ok(());
    }

    // No keys at all: generate one and surface it to the operator.
    if store.count_api_keys().await? == 0 {
        let (public, secret) = auth::generate_key_pair();
        create_key(config, store, &project_id, &public, &secret).await?;
        tracing::warn!(
            "no API keys found; generated one for project '{project_id}':\n  \
             public key: {public}\n  secret key: {secret}\n  \
             (store the secret now \u{2014} it will not be shown again)"
        );
    }
    Ok(())
}

async fn create_key(
    config: &Config,
    store: &ConfigStore,
    project_id: &str,
    public: &str,
    secret: &str,
) -> Result<()> {
    let id = uuid::Uuid::new_v4().to_string();
    let hashed = auth::hash_secret(secret, &config.salt);
    let display = auth::display_secret(secret);
    store
        .create_api_key(&id, project_id, public, &hashed, &display, None)
        .await?;
    Ok(())
}
