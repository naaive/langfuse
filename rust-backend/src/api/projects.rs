use axum::extract::State;
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

use crate::auth::{verify_auth_header_and_return_scope, AccessLevel};
use crate::error::{AppError, AppResult};
use crate::state::AppState;

#[derive(Debug, sqlx::FromRow)]
struct ProjectRow {
    id: String,
    name: String,
    retention_days: Option<i32>,
    metadata: Option<Value>,
    org_id: String,
    org_name: String,
}

/// Port of `GET /api/public/projects`.
pub async fn list_projects(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> AppResult<Response> {
    let auth_header = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
    let scope = verify_auth_header_and_return_scope(&state, auth_header).await?;

    let project_id = match (scope.access_level, &scope.project_id) {
        (AccessLevel::Project, Some(id)) => id.clone(),
        _ => {
            return Ok((
                StatusCode::FORBIDDEN,
                Json(json!({
                    "message": "Invalid API key. Are you using an organization key?"
                })),
            )
                .into_response())
        }
    };

    let rows = sqlx::query_as::<_, ProjectRow>(
        r#"SELECT p.id, p.name, p.retention_days AS retention_days,
                  p.metadata, o.id AS org_id, o.name AS org_name
           FROM projects p
           JOIN organizations o ON p.org_id = o.id
           WHERE p.id = $1 AND p.deleted_at IS NULL"#,
    )
    .bind(&project_id)
    .fetch_all(&state.pg)
    .await
    .map_err(|e| AppError::Internal(e.into()))?;

    let data: Vec<Value> = rows
        .into_iter()
        .map(|p| {
            let mut obj = json!({
                "id": p.id,
                "name": p.name,
                "organization": { "id": p.org_id, "name": p.org_name },
                "metadata": p.metadata.unwrap_or_else(|| json!({})),
            });
            if let Some(days) = p.retention_days {
                if days != 0 {
                    obj["retentionDays"] = json!(days);
                }
            }
            obj
        })
        .collect();

    Ok((StatusCode::OK, Json(json!({ "data": data }))).into_response())
}
