use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

/// Mirrors the Langfuse `BaseError` hierarchy in `@langfuse/shared`. Each variant
/// maps to the same HTTP status and JSON shape the TS public API returns:
/// `{ "error": <name>, "message": <message> }`.
#[derive(Debug, thiserror::Error)]
#[allow(dead_code)]
pub enum AppError {
    #[error("{0}")]
    MethodNotAllowed(String),

    #[error("{0}")]
    Unauthorized(String),

    #[error("{0}")]
    Forbidden(String),

    #[error("{0}")]
    NotFound(String),

    #[error("{0}")]
    InvalidRequest(String),

    #[error("{0}")]
    Internal(#[from] anyhow::Error),
}

impl AppError {
    fn parts(&self) -> (StatusCode, &'static str) {
        match self {
            AppError::MethodNotAllowed(_) => {
                (StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowedError")
            }
            AppError::Unauthorized(_) => (StatusCode::UNAUTHORIZED, "UnauthorizedError"),
            AppError::Forbidden(_) => (StatusCode::FORBIDDEN, "ForbiddenError"),
            AppError::NotFound(_) => (StatusCode::NOT_FOUND, "LangfuseNotFoundError"),
            AppError::InvalidRequest(_) => (StatusCode::BAD_REQUEST, "InvalidRequestError"),
            AppError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError"),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, name) = self.parts();

        // Internal errors must not leak details to the client, matching the TS
        // handler which returns a generic message on 500s.
        if matches!(self, AppError::Internal(_)) {
            tracing::error!(error = %self, "internal server error");
            return (status, Json(json!({ "error": "Internal Server Error" }))).into_response();
        }

        (
            status,
            Json(json!({ "error": name, "message": self.to_string() })),
        )
            .into_response()
    }
}

pub type AppResult<T> = Result<T, AppError>;
