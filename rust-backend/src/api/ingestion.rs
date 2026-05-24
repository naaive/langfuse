use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

use crate::auth::verify_auth_header_and_return_scope;
use crate::error::{AppError, AppResult};
use crate::ingestion::process_batch;
use crate::state::AppState;

/// Port of `POST /api/public/ingestion`.
///
/// Stages: (1) auth + suspension check, (2) parse/validate the batch, (3) hand
/// the resulting records to the in-process worker for async ClickHouse writes,
/// returning a 207 multi-status body identical in shape to the TS endpoint.
pub async fn ingestion(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> AppResult<Response> {
    let auth_header = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
    let scope = verify_auth_header_and_return_scope(&state, auth_header).await?;

    let Some(project_id) = scope.project_id.clone() else {
        return Err(AppError::Unauthorized(
            "Missing projectId in scope. Are you using an organization key?".into(),
        ));
    };

    if scope.is_ingestion_suspended {
        return Err(AppError::Forbidden(
            "Ingestion suspended: Usage threshold exceeded. Please upgrade your plan.".into(),
        ));
    }

    let payload: Value = serde_json::from_slice(&body)
        .map_err(|_| AppError::InvalidRequest("Invalid request data".into()))?;

    let batch = match payload.get("batch") {
        Some(Value::Array(items)) => items.clone(),
        _ => {
            return Ok((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "message": "Invalid request data",
                    "errors": ["batch must be an array"],
                })),
            )
                .into_response())
        }
    };

    let (records, result) = process_batch(&batch, &project_id);

    for record in records {
        if state.ingest.send(record).await.is_err() {
            tracing::error!("ingestion worker channel closed; dropping record");
            return Err(AppError::Internal(anyhow::anyhow!(
                "ingestion pipeline unavailable"
            )));
        }
    }

    Ok((StatusCode::MULTI_STATUS, Json(json!(result))).into_response())
}
