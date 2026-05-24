use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use serde::Deserialize;
use serde_json::json;

use crate::ingestion::events::ch_datetime;
use crate::state::AppState;

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct HealthQuery {
    #[serde(rename = "failIfNoRecentEvents")]
    fail_if_no_recent_events: Option<String>,
    #[serde(rename = "failIfDatabaseUnavailable")]
    fail_if_database_unavailable: Option<String>,
}

fn unavailable(state: &AppState, status: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "status": status, "version": state.version() })),
    )
        .into_response()
}

/// Port of `GET /api/public/health`.
pub async fn health(State(state): State<AppState>, Query(query): Query<HealthQuery>) -> Response {
    let fail_if_no_recent_events = query.fail_if_no_recent_events.as_deref() == Some("true");
    let fail_if_db_unavailable = query.fail_if_database_unavailable.as_deref() == Some("true");

    if fail_if_db_unavailable {
        if let Err(e) = sqlx::query("SELECT 1;").execute(&state.pg).await {
            tracing::error!(error = %e, "couldn't connect to database");
            return unavailable(&state, "Database not available");
        }
    }

    if fail_if_no_recent_events {
        let now = ch_datetime(&Some(
            Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ));

        let traces = state
            .clickhouse
            .query_json(
                "SELECT id FROM traces \
                 WHERE timestamp <= {now: DateTime64(3)} \
                 AND timestamp >= {now: DateTime64(3)} - INTERVAL 3 MINUTE \
                 LIMIT 1",
                &[("now", now.clone())],
            )
            .await;

        let observations = state
            .clickhouse
            .query_json(
                "SELECT id FROM observations \
                 WHERE start_time <= {now: DateTime64(3)} \
                 AND start_time >= {now: DateTime64(3)} - INTERVAL 3 MINUTE \
                 LIMIT 1",
                &[("now", now)],
            )
            .await;

        match (traces, observations) {
            (Ok(t), Ok(o)) => {
                if t.is_empty() || o.is_empty() {
                    let what = if t.is_empty() {
                        "traces"
                    } else {
                        "observations"
                    };
                    return unavailable(&state, &format!("No {what} within the last 3 minutes"));
                }
            }
            (Err(e), _) | (_, Err(e)) => {
                tracing::error!(error = %e, "couldn't fetch recent events");
                return unavailable(&state, "Couldn't fetch recent events");
            }
        }
    }

    (
        StatusCode::OK,
        Json(json!({ "status": "OK", "version": state.version() })),
    )
        .into_response()
}

/// Port of `GET /api/public/ready`.
pub async fn ready(State(state): State<AppState>) -> Response {
    if state.shutdown.is_sigterm_received() {
        tracing::info!("readiness check failed: shutting down");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "status": "SIGTERM / SIGINT received, shutting down",
                "version": state.version(),
            })),
        )
            .into_response();
    }

    (
        StatusCode::OK,
        Json(json!({ "status": "OK", "version": state.version() })),
    )
        .into_response()
}
