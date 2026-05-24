pub mod health;
pub mod ingestion;
pub mod projects;

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::Router;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use crate::state::AppState;

/// Builds the public API router. Routes mirror the Next.js `pages/api/public/*`
/// paths so existing SDKs and infra probes work unchanged.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/public/health", get(health::health))
        .route("/api/public/ready", get(health::ready))
        .route("/api/public/projects", get(projects::list_projects))
        .route("/api/public/ingestion", post(ingestion::ingestion))
        // The TS endpoint accepts up to 4.5mb bodies.
        .layer(DefaultBodyLimit::max(5 * 1024 * 1024))
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
        .with_state(state)
}
