use serde::Serialize;
use serde_json::Value;

use crate::ingestion::events::{ChRecord, ObservationBody, TraceBody};

/// Per-event success entry in the 207 multi-status response.
#[derive(Debug, Serialize)]
pub struct EventSuccess {
    pub id: String,
    pub status: u16,
}

/// Per-event error entry in the 207 multi-status response.
#[derive(Debug, Serialize)]
pub struct EventError {
    pub id: String,
    pub status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct BatchResult {
    pub successes: Vec<EventSuccess>,
    pub errors: Vec<EventError>,
}

enum ParsedEvent {
    Records(Vec<ChRecord>),
    /// Accepted no-op (e.g. sdk-log), recorded as a success with no persistence.
    Noop,
    Invalid(String),
    Unsupported(String),
}

/// Validates and converts a single raw ingestion event into ClickHouse records.
fn parse_event(value: &Value) -> (String, ParsedEvent) {
    let id = value
        .get("id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_default();

    let event_type = match value.get("type").and_then(|v| v.as_str()) {
        Some(t) => t.to_string(),
        None => {
            return (id, ParsedEvent::Invalid("Missing event type".into()));
        }
    };

    if id.is_empty() {
        return (id, ParsedEvent::Invalid("Missing event id".into()));
    }

    let body = value.get("body").cloned().unwrap_or(Value::Null);
    let event_ts = value
        .get("timestamp")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let parsed = match event_type.as_str() {
        "trace-create" => match serde_json::from_value::<TraceBody>(body) {
            Ok(b) => ParsedEvent::Records(vec![b.into_record("__PROJECT__", &id, &event_ts)]),
            Err(e) => ParsedEvent::Invalid(e.to_string()),
        },

        // Observation create/update family (incl. legacy observation events).
        t if observation_type(t).is_some() || t.starts_with("observation-") => {
            match serde_json::from_value::<ObservationBody>(body) {
                Ok(b) => {
                    let obs_type = resolve_observation_type(t, &b.obs_type);
                    if b.id.is_none() {
                        ParsedEvent::Invalid("Observation event requires an id".into())
                    } else {
                        ParsedEvent::Records(vec![b.into_record(
                            "__PROJECT__",
                            &obs_type,
                            &event_ts,
                        )])
                    }
                }
                Err(e) => ParsedEvent::Invalid(e.to_string()),
            }
        }

        "sdk-log" => ParsedEvent::Noop,

        // Known event types not yet persisted by this slice.
        "score-create" | "dataset-run-item-create" => ParsedEvent::Unsupported(format!(
            "Event type '{event_type}' is not yet handled by the Rust backend"
        )),

        other => ParsedEvent::Invalid(format!("Unknown event type: {other}")),
    };

    (id, parsed)
}

/// Maps an event type to the ClickHouse observation `type` value, or None when
/// the event is not an observation-producing type.
fn observation_type(event_type: &str) -> Option<&'static str> {
    Some(match event_type {
        "event-create" => "EVENT",
        "span-create" | "span-update" => "SPAN",
        "generation-create" | "generation-update" => "GENERATION",
        "agent-create" => "AGENT",
        "tool-create" => "TOOL",
        "chain-create" => "CHAIN",
        "retriever-create" => "RETRIEVER",
        "evaluator-create" => "EVALUATOR",
        "embedding-create" => "EMBEDDING",
        "guardrail-create" => "GUARDRAIL",
        _ => return None,
    })
}

/// Resolves the observation type, honoring the legacy body `type` for
/// observation-create / observation-update events.
fn resolve_observation_type(event_type: &str, body_type: &Option<String>) -> String {
    if event_type.starts_with("observation-") {
        return match body_type.as_deref() {
            Some("GENERATION") => "GENERATION",
            Some("EVENT") => "EVENT",
            _ => "SPAN",
        }
        .to_string();
    }
    observation_type(event_type).unwrap_or("SPAN").to_string()
}

/// Validates an entire batch, rewriting the placeholder project id with the
/// authenticated project. Returns the records to persist plus the 207 result.
pub fn process_batch(batch: &[Value], project_id: &str) -> (Vec<ChRecord>, BatchResult) {
    let mut records = Vec::new();
    let mut successes = Vec::new();
    let mut errors = Vec::new();

    for event in batch {
        let (id, parsed) = parse_event(event);
        match parsed {
            ParsedEvent::Records(mut recs) => {
                for rec in &mut recs {
                    if let Value::Object(map) = &mut rec.row {
                        map.insert(
                            "project_id".to_string(),
                            Value::String(project_id.to_string()),
                        );
                    }
                }
                records.extend(recs);
                successes.push(EventSuccess { id, status: 201 });
            }
            ParsedEvent::Noop => {
                successes.push(EventSuccess { id, status: 201 });
            }
            ParsedEvent::Invalid(message) => errors.push(EventError {
                id,
                status: 400,
                message: Some("Invalid request data".into()),
                error: Some(message),
            }),
            ParsedEvent::Unsupported(message) => errors.push(EventError {
                id,
                status: 422,
                message: Some("Unsupported event type".into()),
                error: Some(message),
            }),
        }
    }

    (records, BatchResult { successes, errors })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn valid_trace_event_produces_a_record() {
        let batch = vec![json!({
            "id": "evt-1",
            "type": "trace-create",
            "timestamp": "2024-01-01T00:00:00.000Z",
            "body": { "name": "my-trace", "userId": "u1" }
        })];
        let (records, result) = process_batch(&batch, "proj-9");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].table, "traces");
        assert_eq!(records[0].row["project_id"], json!("proj-9"));
        assert_eq!(result.successes.len(), 1);
        assert_eq!(result.successes[0].status, 201);
        assert!(result.errors.is_empty());
    }

    #[test]
    fn generation_event_maps_to_observation() {
        let batch = vec![json!({
            "id": "evt-2",
            "type": "generation-create",
            "timestamp": "2024-01-01T00:00:00.000Z",
            "body": { "id": "obs-2", "traceId": "t-2", "model": "gpt-4o" }
        })];
        let (records, result) = process_batch(&batch, "proj-9");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].table, "observations");
        assert_eq!(records[0].row["type"], json!("GENERATION"));
        assert_eq!(records[0].row["provided_model_name"], json!("gpt-4o"));
        assert_eq!(result.successes.len(), 1);
    }

    #[test]
    fn missing_id_is_reported_as_error() {
        let batch = vec![json!({
            "type": "trace-create",
            "timestamp": "2024-01-01T00:00:00.000Z",
            "body": {}
        })];
        let (records, result) = process_batch(&batch, "proj-9");
        assert!(records.is_empty());
        assert_eq!(result.errors.len(), 1);
        assert_eq!(result.errors[0].status, 400);
    }

    #[test]
    fn score_event_is_reported_unsupported() {
        let batch = vec![json!({
            "id": "evt-3",
            "type": "score-create",
            "timestamp": "2024-01-01T00:00:00.000Z",
            "body": { "name": "quality", "value": 1 }
        })];
        let (records, result) = process_batch(&batch, "proj-9");
        assert!(records.is_empty());
        assert_eq!(result.errors.len(), 1);
        assert_eq!(result.errors[0].status, 422);
    }

    #[test]
    fn legacy_observation_uses_body_type() {
        let batch = vec![json!({
            "id": "evt-4",
            "type": "observation-create",
            "timestamp": "2024-01-01T00:00:00.000Z",
            "body": { "id": "obs-4", "traceId": "t-4", "type": "GENERATION" }
        })];
        let (records, _) = process_batch(&batch, "proj-9");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].row["type"], json!("GENERATION"));
    }
}
