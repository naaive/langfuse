use tracing_subscriber::{fmt, prelude::*, EnvFilter};

/// Initializes structured logging. Honors RUST_LOG; defaults to info.
/// Emits JSON when LANGFUSE_LOG_FORMAT=json, otherwise human-readable.
pub fn init() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,sqlx=warn,hyper=warn"));

    let json = std::env::var("LANGFUSE_LOG_FORMAT")
        .map(|v| v.eq_ignore_ascii_case("json"))
        .unwrap_or(false);

    let registry = tracing_subscriber::registry().with(filter);

    if json {
        registry
            .with(fmt::layer().json().flatten_event(true))
            .init();
    } else {
        registry.with(fmt::layer()).init();
    }
}
