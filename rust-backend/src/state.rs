use std::sync::Arc;

use sqlx::PgPool;

use crate::config::Config;
use crate::db::{ClickhouseClient, RedisClient};
use crate::ingestion::IngestSender;
use crate::shutdown::ShutdownState;

/// Shared, cheaply-clonable application state injected into every handler.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub pg: PgPool,
    pub redis: Option<RedisClient>,
    pub clickhouse: ClickhouseClient,
    pub ingest: IngestSender,
    pub shutdown: ShutdownState,
}

impl AppState {
    /// Version string with the leading `v` stripped, matching the TS responses
    /// that return `VERSION.replace("v", "")`.
    pub fn version(&self) -> String {
        self.config.version.trim_start_matches('v').to_string()
    }
}
