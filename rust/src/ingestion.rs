use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::analytics::{Analytics, ObservationRow, ScoreRow, TraceRow};

/// One event in an ingestion batch (Langfuse `/api/public/ingestion` format).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IngestionEvent {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(default)]
    pub timestamp: Option<String>,
    #[serde(default)]
    pub body: Value,
}

#[derive(Debug, Deserialize)]
pub struct IngestionBatch {
    pub batch: Vec<IngestionEvent>,
    #[serde(default)]
    #[allow(dead_code)]
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    Trace,
    Observation,
    Score,
    Ignored,
}

pub fn classify(event_type: &str) -> EventKind {
    match event_type {
        "trace-create" | "trace-update" => EventKind::Trace,
        "span-create" | "span-update" | "generation-create" | "generation-update"
        | "event-create" | "observation-create" | "observation-update" => EventKind::Observation,
        "score-create" => EventKind::Score,
        _ => EventKind::Ignored,
    }
}

/// The entity id an event targets, used for blob storage paths.
pub fn entity_id(event: &IngestionEvent) -> String {
    get_str(&event.body, "id")
        .or_else(|| event.id.clone())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
}

// --- value helpers ----------------------------------------------------------

fn get_str(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(|x| x.as_str()).map(|s| s.to_string())
}

fn get_bool(v: &Value, key: &str) -> Option<bool> {
    v.get(key).and_then(|x| x.as_bool())
}

fn get_f64(v: &Value, key: &str) -> Option<f64> {
    v.get(key).and_then(|x| x.as_f64())
}

fn get_i64(v: &Value, key: &str) -> Option<i64> {
    v.get(key).and_then(|x| x.as_i64())
}

/// Returns a child object/array/scalar serialized as compact JSON text, or None
/// if absent/null. Strings are kept as-is (already JSON-serializable on read).
fn get_json(v: &Value, key: &str) -> Option<String> {
    match v.get(key) {
        None | Some(Value::Null) => None,
        Some(other) => Some(other.to_string()),
    }
}

fn parse_ts(s: Option<&str>) -> Option<i64> {
    let s = s?;
    chrono::DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.timestamp_micros())
}

fn now_us() -> i64 {
    chrono::Utc::now().timestamp_micros()
}

fn observation_type(event_type: &str, body: &Value) -> String {
    match event_type {
        "generation-create" | "generation-update" => "GENERATION".to_string(),
        "event-create" => "EVENT".to_string(),
        "span-create" | "span-update" => "SPAN".to_string(),
        _ => get_str(body, "type")
            .map(|t| t.to_uppercase())
            .unwrap_or_else(|| "SPAN".to_string()),
    }
}

// --- conversion -------------------------------------------------------------

pub fn to_trace_row(project_id: &str, event: &IngestionEvent) -> Result<TraceRow> {
    let body = &event.body;
    let id = get_str(body, "id")
        .or_else(|| event.id.clone())
        .ok_or_else(|| anyhow!("trace event missing id"))?;
    let ts = parse_ts(get_str(body, "timestamp").as_deref())
        .or_else(|| parse_ts(event.timestamp.as_deref()))
        .unwrap_or_else(now_us);
    let event_ts = parse_ts(event.timestamp.as_deref()).unwrap_or_else(now_us);

    Ok(TraceRow {
        id,
        project_id: project_id.to_string(),
        timestamp_us: ts,
        name: get_str(body, "name"),
        user_id: get_str(body, "userId"),
        session_id: get_str(body, "sessionId"),
        release: get_str(body, "release"),
        version: get_str(body, "version"),
        public: get_bool(body, "public"),
        bookmarked: get_bool(body, "bookmarked"),
        tags: get_json(body, "tags"),
        input: get_json(body, "input"),
        output: get_json(body, "output"),
        metadata: get_json(body, "metadata"),
        environment: Some(get_str(body, "environment").unwrap_or_else(|| "default".to_string())),
        event_ts_us: event_ts,
    })
}

pub fn to_observation_row(project_id: &str, event: &IngestionEvent) -> Result<ObservationRow> {
    let body = &event.body;
    let id = get_str(body, "id")
        .or_else(|| event.id.clone())
        .ok_or_else(|| anyhow!("observation event missing id"))?;
    let start = parse_ts(get_str(body, "startTime").as_deref())
        .or_else(|| parse_ts(event.timestamp.as_deref()))
        .unwrap_or_else(now_us);
    let event_ts = parse_ts(event.timestamp.as_deref()).unwrap_or_else(now_us);

    Ok(ObservationRow {
        id,
        project_id: project_id.to_string(),
        trace_id: get_str(body, "traceId"),
        obs_type: observation_type(&event.event_type, body),
        parent_observation_id: get_str(body, "parentObservationId"),
        start_time_us: start,
        end_time_us: parse_ts(get_str(body, "endTime").as_deref()),
        completion_start_time_us: parse_ts(get_str(body, "completionStartTime").as_deref()),
        name: get_str(body, "name"),
        level: get_str(body, "level"),
        status_message: get_str(body, "statusMessage"),
        input: get_json(body, "input"),
        output: get_json(body, "output"),
        metadata: get_json(body, "metadata"),
        provided_model_name: get_str(body, "model"),
        model_parameters: get_json(body, "modelParameters"),
        usage_details: get_json(body, "usageDetails").or_else(|| get_json(body, "usage")),
        cost_details: get_json(body, "costDetails"),
        total_cost: get_f64(body, "totalCost"),
        prompt_name: get_str(body, "promptName"),
        prompt_version: get_i64(body, "promptVersion"),
        version: get_str(body, "version"),
        environment: Some(get_str(body, "environment").unwrap_or_else(|| "default".to_string())),
        event_ts_us: event_ts,
    })
}

pub fn to_score_row(project_id: &str, event: &IngestionEvent) -> Result<ScoreRow> {
    let body = &event.body;
    let id = get_str(body, "id")
        .or_else(|| event.id.clone())
        .ok_or_else(|| anyhow!("score event missing id"))?;
    let ts = parse_ts(get_str(body, "timestamp").as_deref())
        .or_else(|| parse_ts(event.timestamp.as_deref()))
        .unwrap_or_else(now_us);
    let event_ts = parse_ts(event.timestamp.as_deref()).unwrap_or_else(now_us);

    // `value` may be numeric (NUMERIC/BOOLEAN) or a string (CATEGORICAL).
    let (value, string_value, inferred_type) = match body.get("value") {
        Some(Value::Number(n)) => (n.as_f64(), None, "NUMERIC"),
        Some(Value::String(s)) => (None, Some(s.clone()), "CATEGORICAL"),
        Some(Value::Bool(b)) => (Some(if *b { 1.0 } else { 0.0 }), None, "BOOLEAN"),
        _ => (None, get_str(body, "stringValue"), "CATEGORICAL"),
    };

    Ok(ScoreRow {
        id,
        project_id: project_id.to_string(),
        trace_id: get_str(body, "traceId"),
        observation_id: get_str(body, "observationId"),
        session_id: get_str(body, "sessionId"),
        timestamp_us: ts,
        name: get_str(body, "name"),
        value,
        string_value,
        data_type: Some(get_str(body, "dataType").unwrap_or_else(|| inferred_type.to_string())),
        source: Some(get_str(body, "source").unwrap_or_else(|| "API".to_string())),
        comment: get_str(body, "comment"),
        config_id: get_str(body, "configId"),
        environment: Some(get_str(body, "environment").unwrap_or_else(|| "default".to_string())),
        event_ts_us: event_ts,
    })
}

/// Parses a single event and writes it into the analytical store.
pub async fn process_event(
    analytics: &Analytics,
    project_id: &str,
    event: &IngestionEvent,
) -> Result<()> {
    match classify(&event.event_type) {
        EventKind::Trace => analytics.upsert_trace(to_trace_row(project_id, event)?).await,
        EventKind::Observation => {
            analytics
                .upsert_observation(to_observation_row(project_id, event)?)
                .await
        }
        EventKind::Score => analytics.upsert_score(to_score_row(project_id, event)?).await,
        EventKind::Ignored => Ok(()),
    }
}
