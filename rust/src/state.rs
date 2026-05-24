use std::sync::Arc;

use crate::analytics::Analytics;
use crate::config::Config;
use crate::queue::JobQueue;
use crate::storage::BlobStorage;
use crate::store::ConfigStore;

/// Shared application state injected into every request handler.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub store: ConfigStore,
    pub analytics: Analytics,
    pub storage: BlobStorage,
    pub queue: JobQueue,
}
