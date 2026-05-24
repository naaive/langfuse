use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::analytics::{ObservationFilter, ScoreFilter, TraceFilter};
use crate::auth::{constant_time_eq, hash_secret, parse_basic_auth};
use crate::error::{AppError, AppResult};
use crate::ingestion::{classify, entity_id, EventKind, IngestionBatch};
use crate::queue::{IngestionJob, INGESTION_QUEUE};
use crate::state::AppState;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/public/health", get(health))
        .route("/api/public/ready", get(ready))
        .route("/api/public/ingestion", post(ingest))
        .route("/api/public/traces", get(list_traces))
        .route("/api/public/traces/{traceId}", get(get_trace))
        .route("/api/public/observations", get(list_observations))
        .route("/api/public/observations/{observationId}", get(get_observation))
        .route("/api/public/scores", get(list_scores))
        .route("/api/public/scores/{scoreId}", get(get_score))
        .route("/api/public/projects", get(list_projects))
        .with_state(state)
}

// --- auth -------------------------------------------------------------------

pub struct AuthContext {
    pub project_id: String,
}

async fn authenticate(state: &AppState, headers: &HeaderMap) -> AppResult<AuthContext> {
    let header = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| AppError::Unauthorized("missing Authorization header".into()))?;
    let (public_key, secret_key) = parse_basic_auth(header)
        .ok_or_else(|| AppError::Unauthorized("invalid Authorization header".into()))?;
    let rec = state
        .store
        .find_api_key_by_public(&public_key)
        .await?
        .ok_or_else(|| AppError::Unauthorized("invalid credentials".into()))?;
    let provided = hash_secret(&secret_key, &state.config.salt);
    if !constant_time_eq(&provided, &rec.hashed_secret_key) {
        return Err(AppError::Unauthorized("invalid credentials".into()));
    }
    let _ = state.store.touch_api_key(&rec.id).await;
    Ok(AuthContext {
        project_id: rec.project_id,
    })
}

// --- shared query / pagination ---------------------------------------------

#[derive(Debug, Default, Deserialize)]
struct ListQuery {
    page: Option<i64>,
    limit: Option<i64>,
    #[serde(rename = "userId")]
    user_id: Option<String>,
    name: Option<String>,
    #[serde(rename = "sessionId")]
    session_id: Option<String>,
    environment: Option<String>,
    #[serde(rename = "fromTimestamp")]
    from_timestamp: Option<String>,
    #[serde(rename = "toTimestamp")]
    to_timestamp: Option<String>,
    #[serde(rename = "traceId")]
    trace_id: Option<String>,
    #[serde(rename = "observationId")]
    observation_id: Option<String>,
    #[serde(rename = "type")]
    obs_type: Option<String>,
    source: Option<String>,
    #[serde(rename = "dataType")]
    data_type: Option<String>,
}

struct Page {
    page: i64,
    limit: i64,
    offset: i64,
}

fn paginate(q: &ListQuery) -> Page {
    let page = q.page.unwrap_or(1).max(1);
    let limit = q.limit.unwrap_or(50).clamp(1, 100);
    Page {
        page,
        limit,
        offset: (page - 1) * limit,
    }
}

fn parse_ts(s: &Option<String>) -> Option<i64> {
    s.as_deref()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.timestamp_micros())
}

fn meta(page: &Page, total: i64) -> Value {
    let total_pages = if page.limit > 0 {
        (total + page.limit - 1) / page.limit
    } else {
        0
    };
    json!({
        "page": page.page,
        "limit": page.limit,
        "totalItems": total,
        "totalPages": total_pages,
    })
}

// --- handlers ---------------------------------------------------------------

async fn health() -> impl IntoResponse {
    Json(json!({ "status": "OK", "version": env!("CARGO_PKG_VERSION") }))
}

async fn ready() -> impl IntoResponse {
    StatusCode::OK
}

async fn ingest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(batch): Json<IngestionBatch>,
) -> AppResult<Response> {
    let auth = authenticate(&state, &headers).await?;

    let mut successes: Vec<Value> = Vec::new();
    let mut errors: Vec<Value> = Vec::new();

    for event in &batch.batch {
        let event_id = event.id.clone().unwrap_or_default();
        let category = match classify(&event.event_type) {
            EventKind::Trace => "trace",
            EventKind::Observation => "observation",
            EventKind::Score => "score",
            EventKind::Ignored => {
                successes.push(json!({ "id": event_id, "status": 200 }));
                continue;
            }
        };

        let eid = entity_id(event);
        let event_ref = if event_id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            event_id.clone()
        };
        let blob_key = format!(
            "events/{}/{}/{}/{}.json",
            auth.project_id, category, eid, event_ref
        );

        let bytes = match serde_json::to_vec(event) {
            Ok(b) => b,
            Err(e) => {
                errors.push(json!({ "id": event_id, "status": 400, "message": e.to_string() }));
                continue;
            }
        };
        if let Err(e) = state.storage.put(&blob_key, bytes).await {
            errors.push(json!({ "id": event_id, "status": 500, "message": e.to_string() }));
            continue;
        }
        let job = IngestionJob {
            project_id: auth.project_id.clone(),
            blob_key,
        };
        if let Err(e) = state.queue.enqueue(INGESTION_QUEUE, &job).await {
            errors.push(json!({ "id": event_id, "status": 500, "message": e.to_string() }));
            continue;
        }
        successes.push(json!({ "id": event_id, "status": 201 }));
    }

    Ok((
        StatusCode::MULTI_STATUS,
        Json(json!({ "successes": successes, "errors": errors })),
    )
        .into_response())
}

async fn list_traces(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ListQuery>,
) -> AppResult<Json<Value>> {
    let auth = authenticate(&state, &headers).await?;
    let page = paginate(&q);
    let filter = TraceFilter {
        user_id: q.user_id.clone(),
        name: q.name.clone(),
        session_id: q.session_id.clone(),
        environment: q.environment.clone(),
        from_us: parse_ts(&q.from_timestamp),
        to_us: parse_ts(&q.to_timestamp),
    };
    let (data, total) = state
        .analytics
        .list_traces(auth.project_id, filter, page.limit, page.offset)
        .await?;
    Ok(Json(json!({ "data": data, "meta": meta(&page, total) })))
}

async fn get_trace(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(trace_id): Path<String>,
) -> AppResult<Json<Value>> {
    let auth = authenticate(&state, &headers).await?;
    let trace = state
        .analytics
        .get_trace(auth.project_id.clone(), trace_id.clone())
        .await?
        .ok_or_else(|| AppError::NotFound(format!("trace {trace_id} not found")))?;
    let observations = state
        .analytics
        .observations_for_trace(auth.project_id.clone(), trace_id.clone())
        .await?;
    let scores = state
        .analytics
        .scores_for_trace(auth.project_id, trace_id)
        .await?;

    let mut value = serde_json::to_value(trace).map_err(|e| AppError::Other(e.into()))?;
    if let Value::Object(ref mut map) = value {
        map.insert("observations".into(), serde_json::to_value(observations).unwrap_or(Value::Null));
        map.insert("scores".into(), serde_json::to_value(scores).unwrap_or(Value::Null));
    }
    Ok(Json(value))
}

async fn list_observations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ListQuery>,
) -> AppResult<Json<Value>> {
    let auth = authenticate(&state, &headers).await?;
    let page = paginate(&q);
    let filter = ObservationFilter {
        trace_id: q.trace_id.clone(),
        name: q.name.clone(),
        obs_type: q.obs_type.clone(),
        environment: q.environment.clone(),
        from_us: parse_ts(&q.from_timestamp),
        to_us: parse_ts(&q.to_timestamp),
    };
    let (data, total) = state
        .analytics
        .list_observations(auth.project_id, filter, page.limit, page.offset)
        .await?;
    Ok(Json(json!({ "data": data, "meta": meta(&page, total) })))
}

async fn get_observation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(observation_id): Path<String>,
) -> AppResult<Json<Value>> {
    let auth = authenticate(&state, &headers).await?;
    let obs = state
        .analytics
        .get_observation(auth.project_id, observation_id.clone())
        .await?
        .ok_or_else(|| AppError::NotFound(format!("observation {observation_id} not found")))?;
    Ok(Json(serde_json::to_value(obs).unwrap_or(Value::Null)))
}

async fn list_scores(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ListQuery>,
) -> AppResult<Json<Value>> {
    let auth = authenticate(&state, &headers).await?;
    let page = paginate(&q);
    let filter = ScoreFilter {
        trace_id: q.trace_id.clone(),
        observation_id: q.observation_id.clone(),
        name: q.name.clone(),
        source: q.source.clone(),
        data_type: q.data_type.clone(),
        environment: q.environment.clone(),
        from_us: parse_ts(&q.from_timestamp),
        to_us: parse_ts(&q.to_timestamp),
    };
    let (data, total) = state
        .analytics
        .list_scores(auth.project_id, filter, page.limit, page.offset)
        .await?;
    Ok(Json(json!({ "data": data, "meta": meta(&page, total) })))
}

async fn get_score(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(score_id): Path<String>,
) -> AppResult<Json<Value>> {
    let auth = authenticate(&state, &headers).await?;
    let score = state
        .analytics
        .get_score(auth.project_id, score_id.clone())
        .await?
        .ok_or_else(|| AppError::NotFound(format!("score {score_id} not found")))?;
    Ok(Json(serde_json::to_value(score).unwrap_or(Value::Null)))
}

async fn list_projects(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> AppResult<Json<Value>> {
    let auth = authenticate(&state, &headers).await?;
    let project = state
        .store
        .get_project(&auth.project_id)
        .await?
        .ok_or_else(|| AppError::NotFound("project not found".into()))?;
    Ok(Json(json!({
        "data": [{
            "id": project.id,
            "name": project.name,
            "orgId": project.org_id,
            "retentionDays": project.retention_days,
            "createdAt": project.created_at,
        }]
    })))
}
