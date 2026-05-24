use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Map, Value};

pub const DEFAULT_ENVIRONMENT: &str = "default";

/// A row destined for a specific ClickHouse table.
#[derive(Debug, Clone)]
pub struct ChRecord {
    pub table: &'static str,
    pub row: Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TraceBody {
    pub id: Option<String>,
    pub timestamp: Option<String>,
    pub name: Option<String>,
    pub input: Option<Value>,
    pub output: Option<Value>,
    pub session_id: Option<String>,
    pub user_id: Option<String>,
    pub environment: Option<String>,
    pub metadata: Option<Value>,
    pub release: Option<String>,
    pub version: Option<String>,
    pub public: Option<bool>,
    pub tags: Option<Vec<String>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ObservationBody {
    pub id: Option<String>,
    pub trace_id: Option<String>,
    #[serde(rename = "type")]
    pub obs_type: Option<String>,
    pub name: Option<String>,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub completion_start_time: Option<String>,
    pub environment: Option<String>,
    pub metadata: Option<Value>,
    pub input: Option<Value>,
    pub output: Option<Value>,
    pub level: Option<String>,
    pub status_message: Option<String>,
    pub parent_observation_id: Option<String>,
    pub version: Option<String>,
    pub model: Option<String>,
    pub model_parameters: Option<Value>,
    pub usage_details: Option<Value>,
    pub cost_details: Option<Value>,
    pub usage: Option<Value>,
    pub prompt_name: Option<String>,
    pub prompt_version: Option<i64>,
}

/// Normalizes an ISO-8601 timestamp (with offset) to the ClickHouse DateTime64(3)
/// wire format `YYYY-MM-DD HH:MM:SS.mmm` in UTC. Falls back to `now` on absence
/// or parse failure.
pub fn ch_datetime(value: &Option<String>) -> String {
    let now = || Utc::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
    let Some(raw) = value else { return now() };
    match chrono::DateTime::parse_from_rfc3339(raw) {
        Ok(dt) => dt
            .with_timezone(&Utc)
            .format("%Y-%m-%d %H:%M:%S%.3f")
            .to_string(),
        Err(_) => now(),
    }
}

fn ch_datetime_opt(value: &Option<String>) -> Option<String> {
    let raw = value.as_ref()?;
    chrono::DateTime::parse_from_rfc3339(raw).ok().map(|dt| {
        dt.with_timezone(&Utc)
            .format("%Y-%m-%d %H:%M:%S%.3f")
            .to_string()
    })
}

fn now_ch() -> String {
    Utc::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string()
}

/// Stringifies arbitrary JSON for a `Nullable(String)` column. `null`/absent
/// stays JSON null so the column is NULL.
fn json_string(value: &Option<Value>) -> Value {
    match value {
        None | Some(Value::Null) => Value::Null,
        Some(Value::String(s)) => Value::String(s.clone()),
        Some(other) => Value::String(other.to_string()),
    }
}

/// Converts arbitrary metadata into a `Map(String, String)`. Object values are
/// kept as strings (JSON-stringified when non-string); non-object metadata is
/// wrapped under a `metadata` key, matching the TS conversion.
fn metadata_map(value: &Option<Value>) -> Value {
    let mut out = Map::new();
    match value {
        Some(Value::Object(obj)) => {
            for (k, v) in obj {
                out.insert(k.clone(), stringify_scalar(v));
            }
        }
        Some(Value::Null) | None => {}
        Some(other) => {
            out.insert("metadata".to_string(), stringify_scalar(other));
        }
    }
    Value::Object(out)
}

fn stringify_scalar(v: &Value) -> Value {
    match v {
        Value::String(s) => Value::String(s.clone()),
        other => Value::String(other.to_string()),
    }
}

/// Converts a JSON object of numeric values into `Map(String, UInt64)`.
fn usage_map(value: &Option<Value>) -> Value {
    let mut out = Map::new();
    if let Some(Value::Object(obj)) = value {
        for (k, v) in obj {
            if let Some(n) = v.as_u64() {
                out.insert(k.clone(), json!(n));
            } else if let Some(f) = v.as_f64() {
                if f >= 0.0 {
                    out.insert(k.clone(), json!(f as u64));
                }
            }
        }
    }
    Value::Object(out)
}

/// Converts a JSON object of numeric values into `Map(String, Decimal64(12))`.
fn cost_map(value: &Option<Value>) -> Value {
    let mut out = Map::new();
    if let Some(Value::Object(obj)) = value {
        for (k, v) in obj {
            if let Some(f) = v.as_f64() {
                if f >= 0.0 {
                    out.insert(k.clone(), json!(f));
                }
            }
        }
    }
    Value::Object(out)
}

/// Normalizes the legacy `usage` shape ({input, output, total}) into the
/// usage-details map used by the observations table.
fn usage_details_from_legacy(usage: &Option<Value>) -> Option<Value> {
    let Some(Value::Object(obj)) = usage else {
        return None;
    };
    let mut out = Map::new();
    for key in ["input", "output", "total"] {
        if let Some(n) = obj.get(key).and_then(|v| v.as_u64()) {
            out.insert(key.to_string(), json!(n));
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(Value::Object(out))
    }
}

fn sanitize_environment(env: &Option<String>) -> String {
    env.clone()
        .unwrap_or_else(|| DEFAULT_ENVIRONMENT.to_string())
}

impl TraceBody {
    pub fn into_record(
        self,
        project_id: &str,
        envelope_id: &str,
        event_ts: &Option<String>,
    ) -> ChRecord {
        let id = self
            .id
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| envelope_id.to_string());
        let now = now_ch();

        let row = json!({
            "id": id,
            "timestamp": ch_datetime(&self.timestamp),
            "name": self.name.unwrap_or_default(),
            "user_id": self.user_id,
            "metadata": metadata_map(&self.metadata),
            "release": self.release,
            "version": self.version,
            "project_id": project_id,
            "environment": sanitize_environment(&self.environment),
            "public": self.public.unwrap_or(false),
            "bookmarked": false,
            "tags": self.tags.unwrap_or_default(),
            "input": json_string(&self.input),
            "output": json_string(&self.output),
            "session_id": self.session_id,
            "created_at": now,
            "updated_at": now,
            "event_ts": ch_datetime(event_ts),
            "is_deleted": 0,
        });

        ChRecord {
            table: "traces",
            row,
        }
    }
}

impl ObservationBody {
    pub fn into_record(
        self,
        project_id: &str,
        observation_type: &str,
        event_ts: &Option<String>,
    ) -> ChRecord {
        let now = now_ch();
        let usage_details = self
            .usage_details
            .clone()
            .or_else(|| usage_details_from_legacy(&self.usage));

        let row = json!({
            "id": self.id.unwrap_or_default(),
            "trace_id": self.trace_id.unwrap_or_default(),
            "project_id": project_id,
            "environment": sanitize_environment(&self.environment),
            "type": observation_type,
            "parent_observation_id": self.parent_observation_id,
            "start_time": ch_datetime(&self.start_time),
            "end_time": ch_datetime_opt(&self.end_time),
            "name": self.name.unwrap_or_default(),
            "metadata": metadata_map(&self.metadata),
            "level": self.level.unwrap_or_else(|| "DEFAULT".to_string()),
            "status_message": self.status_message,
            "version": self.version,
            "input": json_string(&self.input),
            "output": json_string(&self.output),
            "provided_model_name": self.model,
            "model_parameters": json_string(&self.model_parameters),
            "provided_usage_details": usage_map(&usage_details),
            "usage_details": usage_map(&usage_details),
            "provided_cost_details": cost_map(&self.cost_details),
            "cost_details": cost_map(&self.cost_details),
            "total_cost": Value::Null,
            "completion_start_time": ch_datetime_opt(&self.completion_start_time),
            "prompt_name": self.prompt_name,
            "prompt_version": self.prompt_version,
            "created_at": now,
            "updated_at": now,
            "event_ts": ch_datetime(event_ts),
            "is_deleted": 0,
        });

        ChRecord {
            table: "observations",
            row,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datetime_is_converted_to_clickhouse_format() {
        let got = ch_datetime(&Some("2024-01-02T03:04:05.678Z".to_string()));
        assert_eq!(got, "2024-01-02 03:04:05.678");
    }

    #[test]
    fn datetime_with_offset_is_normalized_to_utc() {
        let got = ch_datetime(&Some("2024-01-02T05:04:05.000+02:00".to_string()));
        assert_eq!(got, "2024-01-02 03:04:05.000");
    }

    #[test]
    fn metadata_object_values_are_stringified() {
        let md = json!({ "a": "x", "b": 2, "c": { "d": 1 } });
        let map = metadata_map(&Some(md));
        assert_eq!(map["a"], json!("x"));
        assert_eq!(map["b"], json!("2"));
        assert_eq!(map["c"], json!("{\"d\":1}"));
    }

    #[test]
    fn non_object_metadata_is_wrapped() {
        let map = metadata_map(&Some(json!("hello")));
        assert_eq!(map["metadata"], json!("hello"));
    }

    #[test]
    fn trace_record_falls_back_to_envelope_id() {
        let body = TraceBody::default();
        let rec = body.into_record("proj-1", "evt-1", &None);
        assert_eq!(rec.table, "traces");
        assert_eq!(rec.row["id"], json!("evt-1"));
        assert_eq!(rec.row["project_id"], json!("proj-1"));
        assert_eq!(rec.row["environment"], json!("default"));
        assert_eq!(rec.row["is_deleted"], json!(0));
    }

    #[test]
    fn observation_maps_usage_details() {
        let body = ObservationBody {
            id: Some("obs-1".into()),
            trace_id: Some("trace-1".into()),
            usage_details: Some(json!({ "input": 10, "output": 5 })),
            ..Default::default()
        };
        let rec = body.into_record("proj-1", "GENERATION", &None);
        assert_eq!(rec.table, "observations");
        assert_eq!(rec.row["type"], json!("GENERATION"));
        assert_eq!(rec.row["usage_details"]["input"], json!(10));
        assert_eq!(rec.row["provided_usage_details"]["output"], json!(5));
    }
}
