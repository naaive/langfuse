pub mod api;
pub mod auth;
pub mod config;
pub mod db;
pub mod error;
pub mod ingestion;
pub mod shutdown;
pub mod state;
pub mod telemetry;

/// Kept in sync with `web/src/constants/VERSION.ts`.
pub const VERSION: &str = "v3.173.0";
