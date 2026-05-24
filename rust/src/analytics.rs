use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use duckdb::types::Value;
use duckdb::{params_from_iter, Connection};
use serde::Serialize;

/// Embedded columnar OLAP store (DuckDB) for the high-volume analytical
/// entities: traces, observations and scores. Replaces the ClickHouse
/// dependency. The DuckDB connection is synchronous, so every access runs on a
/// blocking thread and is serialized behind a mutex (single-writer model, which
/// is appropriate for small/medium deployments).
#[derive(Clone)]
pub struct Analytics {
    conn: Arc<Mutex<Connection>>,
}

const DDL: &str = r#"
CREATE TABLE IF NOT EXISTS traces (
    project_id    VARCHAR NOT NULL,
    id            VARCHAR NOT NULL,
    timestamp_us  BIGINT  NOT NULL,
    name          VARCHAR,
    user_id       VARCHAR,
    session_id    VARCHAR,
    release       VARCHAR,
    version       VARCHAR,
    public        BOOLEAN,
    bookmarked    BOOLEAN,
    tags          VARCHAR,
    input         VARCHAR,
    output        VARCHAR,
    metadata      VARCHAR,
    environment   VARCHAR,
    created_at_us BIGINT  NOT NULL,
    updated_at_us BIGINT  NOT NULL,
    event_ts_us   BIGINT  NOT NULL,
    PRIMARY KEY (project_id, id)
);

CREATE TABLE IF NOT EXISTS observations (
    project_id               VARCHAR NOT NULL,
    id                       VARCHAR NOT NULL,
    trace_id                 VARCHAR,
    type                     VARCHAR NOT NULL,
    parent_observation_id    VARCHAR,
    start_time_us            BIGINT  NOT NULL,
    end_time_us              BIGINT,
    completion_start_time_us BIGINT,
    name                     VARCHAR,
    level                    VARCHAR,
    status_message           VARCHAR,
    input                    VARCHAR,
    output                   VARCHAR,
    metadata                 VARCHAR,
    provided_model_name      VARCHAR,
    model_parameters         VARCHAR,
    usage_details            VARCHAR,
    cost_details             VARCHAR,
    total_cost               DOUBLE,
    prompt_name              VARCHAR,
    prompt_version           BIGINT,
    version                  VARCHAR,
    environment              VARCHAR,
    created_at_us            BIGINT  NOT NULL,
    updated_at_us            BIGINT  NOT NULL,
    event_ts_us              BIGINT  NOT NULL,
    PRIMARY KEY (project_id, id)
);

CREATE TABLE IF NOT EXISTS scores (
    project_id     VARCHAR NOT NULL,
    id             VARCHAR NOT NULL,
    trace_id       VARCHAR,
    observation_id VARCHAR,
    session_id     VARCHAR,
    timestamp_us   BIGINT  NOT NULL,
    name           VARCHAR,
    value          DOUBLE,
    string_value   VARCHAR,
    data_type      VARCHAR,
    source         VARCHAR,
    comment        VARCHAR,
    config_id      VARCHAR,
    environment    VARCHAR,
    created_at_us  BIGINT  NOT NULL,
    updated_at_us  BIGINT  NOT NULL,
    event_ts_us    BIGINT  NOT NULL,
    PRIMARY KEY (project_id, id)
);
"#;

// ---------------------------------------------------------------------------
// Upsert input rows (already parsed from ingestion events).
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TraceRow {
    pub id: String,
    pub project_id: String,
    pub timestamp_us: i64,
    pub name: Option<String>,
    pub user_id: Option<String>,
    pub session_id: Option<String>,
    pub release: Option<String>,
    pub version: Option<String>,
    pub public: Option<bool>,
    pub bookmarked: Option<bool>,
    pub tags: Option<String>,
    pub input: Option<String>,
    pub output: Option<String>,
    pub metadata: Option<String>,
    pub environment: Option<String>,
    pub event_ts_us: i64,
}

#[derive(Debug, Clone)]
pub struct ObservationRow {
    pub id: String,
    pub project_id: String,
    pub trace_id: Option<String>,
    pub obs_type: String,
    pub parent_observation_id: Option<String>,
    pub start_time_us: i64,
    pub end_time_us: Option<i64>,
    pub completion_start_time_us: Option<i64>,
    pub name: Option<String>,
    pub level: Option<String>,
    pub status_message: Option<String>,
    pub input: Option<String>,
    pub output: Option<String>,
    pub metadata: Option<String>,
    pub provided_model_name: Option<String>,
    pub model_parameters: Option<String>,
    pub usage_details: Option<String>,
    pub cost_details: Option<String>,
    pub total_cost: Option<f64>,
    pub prompt_name: Option<String>,
    pub prompt_version: Option<i64>,
    pub version: Option<String>,
    pub environment: Option<String>,
    pub event_ts_us: i64,
}

#[derive(Debug, Clone)]
pub struct ScoreRow {
    pub id: String,
    pub project_id: String,
    pub trace_id: Option<String>,
    pub observation_id: Option<String>,
    pub session_id: Option<String>,
    pub timestamp_us: i64,
    pub name: Option<String>,
    pub value: Option<f64>,
    pub string_value: Option<String>,
    pub data_type: Option<String>,
    pub source: Option<String>,
    pub comment: Option<String>,
    pub config_id: Option<String>,
    pub environment: Option<String>,
    pub event_ts_us: i64,
}

// ---------------------------------------------------------------------------
// API output rows.
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Trace {
    pub id: String,
    pub project_id: String,
    pub timestamp: String,
    pub name: Option<String>,
    pub user_id: Option<String>,
    pub session_id: Option<String>,
    pub release: Option<String>,
    pub version: Option<String>,
    pub public: bool,
    pub bookmarked: bool,
    pub tags: serde_json::Value,
    pub input: serde_json::Value,
    pub output: serde_json::Value,
    pub metadata: serde_json::Value,
    pub environment: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Observation {
    pub id: String,
    pub project_id: String,
    pub trace_id: Option<String>,
    #[serde(rename = "type")]
    pub obs_type: String,
    pub parent_observation_id: Option<String>,
    pub start_time: String,
    pub end_time: Option<String>,
    pub completion_start_time: Option<String>,
    pub name: Option<String>,
    pub level: Option<String>,
    pub status_message: Option<String>,
    pub input: serde_json::Value,
    pub output: serde_json::Value,
    pub metadata: serde_json::Value,
    pub model: Option<String>,
    pub model_parameters: serde_json::Value,
    pub usage_details: serde_json::Value,
    pub cost_details: serde_json::Value,
    pub total_cost: Option<f64>,
    pub prompt_name: Option<String>,
    pub prompt_version: Option<i64>,
    pub version: Option<String>,
    pub environment: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Score {
    pub id: String,
    pub project_id: String,
    pub trace_id: Option<String>,
    pub observation_id: Option<String>,
    pub session_id: Option<String>,
    pub timestamp: String,
    pub name: Option<String>,
    pub value: Option<f64>,
    pub string_value: Option<String>,
    pub data_type: Option<String>,
    pub source: Option<String>,
    pub comment: Option<String>,
    pub config_id: Option<String>,
    pub environment: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

// ---------------------------------------------------------------------------
// Filters.
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone)]
pub struct TraceFilter {
    pub user_id: Option<String>,
    pub name: Option<String>,
    pub session_id: Option<String>,
    pub environment: Option<String>,
    pub from_us: Option<i64>,
    pub to_us: Option<i64>,
}

#[derive(Debug, Default, Clone)]
pub struct ObservationFilter {
    pub trace_id: Option<String>,
    pub name: Option<String>,
    pub obs_type: Option<String>,
    pub environment: Option<String>,
    pub from_us: Option<i64>,
    pub to_us: Option<i64>,
}

#[derive(Debug, Default, Clone)]
pub struct ScoreFilter {
    pub trace_id: Option<String>,
    pub observation_id: Option<String>,
    pub name: Option<String>,
    pub source: Option<String>,
    pub data_type: Option<String>,
    pub environment: Option<String>,
    pub from_us: Option<i64>,
    pub to_us: Option<i64>,
}

// ---------------------------------------------------------------------------
// Value helpers.
// ---------------------------------------------------------------------------

fn vt(o: Option<String>) -> Value {
    o.map(Value::Text).unwrap_or(Value::Null)
}
fn vb(o: Option<bool>) -> Value {
    o.map(Value::Boolean).unwrap_or(Value::Null)
}
fn vi(i: i64) -> Value {
    Value::BigInt(i)
}
fn voi(o: Option<i64>) -> Value {
    o.map(Value::BigInt).unwrap_or(Value::Null)
}
fn vof(o: Option<f64>) -> Value {
    o.map(Value::Double).unwrap_or(Value::Null)
}

fn us_to_rfc3339(us: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp_micros(us)
        .unwrap_or_else(chrono::Utc::now)
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn json_or_null(s: Option<String>) -> serde_json::Value {
    match s {
        Some(t) => serde_json::from_str(&t).unwrap_or(serde_json::Value::String(t)),
        None => serde_json::Value::Null,
    }
}

fn json_array(s: Option<String>) -> serde_json::Value {
    match s {
        Some(t) => serde_json::from_str(&t).unwrap_or_else(|_| serde_json::Value::Array(vec![])),
        None => serde_json::Value::Array(vec![]),
    }
}

impl Analytics {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch(DDL)?;
        Ok(Analytics {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(DDL)?;
        Ok(Analytics {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    async fn with_conn<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T> + Send + 'static,
    {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let guard = conn.lock().expect("analytics mutex poisoned");
            f(&guard)
        })
        .await
        .map_err(anyhow::Error::new)?
    }

    // --- writes ---------------------------------------------------------

    pub async fn upsert_trace(&self, r: TraceRow) -> Result<()> {
        self.with_conn(move |c| {
            let sql = r#"
            INSERT INTO traces
                (project_id,id,timestamp_us,name,user_id,session_id,release,version,public,bookmarked,
                 tags,input,output,metadata,environment,created_at_us,updated_at_us,event_ts_us)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (project_id,id) DO UPDATE SET
                timestamp_us = LEAST(traces.timestamp_us, excluded.timestamp_us),
                name        = COALESCE(excluded.name, traces.name),
                user_id     = COALESCE(excluded.user_id, traces.user_id),
                session_id  = COALESCE(excluded.session_id, traces.session_id),
                release     = COALESCE(excluded.release, traces.release),
                version     = COALESCE(excluded.version, traces.version),
                public      = COALESCE(excluded.public, traces.public),
                bookmarked  = COALESCE(excluded.bookmarked, traces.bookmarked),
                tags        = COALESCE(excluded.tags, traces.tags),
                input       = COALESCE(excluded.input, traces.input),
                output      = COALESCE(excluded.output, traces.output),
                metadata    = COALESCE(excluded.metadata, traces.metadata),
                environment = COALESCE(excluded.environment, traces.environment),
                updated_at_us = GREATEST(traces.updated_at_us, excluded.updated_at_us),
                event_ts_us   = GREATEST(traces.event_ts_us, excluded.event_ts_us)
            "#;
            let params = vec![
                Value::Text(r.project_id),
                Value::Text(r.id),
                vi(r.timestamp_us),
                vt(r.name),
                vt(r.user_id),
                vt(r.session_id),
                vt(r.release),
                vt(r.version),
                vb(r.public),
                vb(r.bookmarked),
                vt(r.tags),
                vt(r.input),
                vt(r.output),
                vt(r.metadata),
                vt(r.environment),
                vi(r.event_ts_us),
                vi(r.event_ts_us),
                vi(r.event_ts_us),
            ];
            c.execute(sql, params_from_iter(params))?;
            Ok(())
        })
        .await
    }

    pub async fn upsert_observation(&self, r: ObservationRow) -> Result<()> {
        self.with_conn(move |c| {
            let sql = r#"
            INSERT INTO observations
                (project_id,id,trace_id,type,parent_observation_id,start_time_us,end_time_us,
                 completion_start_time_us,name,level,status_message,input,output,metadata,
                 provided_model_name,model_parameters,usage_details,cost_details,total_cost,
                 prompt_name,prompt_version,version,environment,created_at_us,updated_at_us,event_ts_us)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (project_id,id) DO UPDATE SET
                trace_id              = COALESCE(excluded.trace_id, observations.trace_id),
                type                  = COALESCE(excluded.type, observations.type),
                parent_observation_id = COALESCE(excluded.parent_observation_id, observations.parent_observation_id),
                start_time_us         = LEAST(observations.start_time_us, excluded.start_time_us),
                end_time_us           = COALESCE(excluded.end_time_us, observations.end_time_us),
                completion_start_time_us = COALESCE(excluded.completion_start_time_us, observations.completion_start_time_us),
                name                  = COALESCE(excluded.name, observations.name),
                level                 = COALESCE(excluded.level, observations.level),
                status_message        = COALESCE(excluded.status_message, observations.status_message),
                input                 = COALESCE(excluded.input, observations.input),
                output                = COALESCE(excluded.output, observations.output),
                metadata              = COALESCE(excluded.metadata, observations.metadata),
                provided_model_name   = COALESCE(excluded.provided_model_name, observations.provided_model_name),
                model_parameters      = COALESCE(excluded.model_parameters, observations.model_parameters),
                usage_details         = COALESCE(excluded.usage_details, observations.usage_details),
                cost_details          = COALESCE(excluded.cost_details, observations.cost_details),
                total_cost            = COALESCE(excluded.total_cost, observations.total_cost),
                prompt_name           = COALESCE(excluded.prompt_name, observations.prompt_name),
                prompt_version        = COALESCE(excluded.prompt_version, observations.prompt_version),
                version               = COALESCE(excluded.version, observations.version),
                environment           = COALESCE(excluded.environment, observations.environment),
                updated_at_us         = GREATEST(observations.updated_at_us, excluded.updated_at_us),
                event_ts_us           = GREATEST(observations.event_ts_us, excluded.event_ts_us)
            "#;
            let params = vec![
                Value::Text(r.project_id),
                Value::Text(r.id),
                vt(r.trace_id),
                Value::Text(r.obs_type),
                vt(r.parent_observation_id),
                vi(r.start_time_us),
                voi(r.end_time_us),
                voi(r.completion_start_time_us),
                vt(r.name),
                vt(r.level),
                vt(r.status_message),
                vt(r.input),
                vt(r.output),
                vt(r.metadata),
                vt(r.provided_model_name),
                vt(r.model_parameters),
                vt(r.usage_details),
                vt(r.cost_details),
                vof(r.total_cost),
                vt(r.prompt_name),
                voi(r.prompt_version),
                vt(r.version),
                vt(r.environment),
                vi(r.event_ts_us),
                vi(r.event_ts_us),
                vi(r.event_ts_us),
            ];
            c.execute(sql, params_from_iter(params))?;
            Ok(())
        })
        .await
    }

    pub async fn upsert_score(&self, r: ScoreRow) -> Result<()> {
        self.with_conn(move |c| {
            let sql = r#"
            INSERT INTO scores
                (project_id,id,trace_id,observation_id,session_id,timestamp_us,name,value,string_value,
                 data_type,source,comment,config_id,environment,created_at_us,updated_at_us,event_ts_us)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (project_id,id) DO UPDATE SET
                trace_id       = COALESCE(excluded.trace_id, scores.trace_id),
                observation_id = COALESCE(excluded.observation_id, scores.observation_id),
                session_id     = COALESCE(excluded.session_id, scores.session_id),
                timestamp_us   = LEAST(scores.timestamp_us, excluded.timestamp_us),
                name           = COALESCE(excluded.name, scores.name),
                value          = COALESCE(excluded.value, scores.value),
                string_value   = COALESCE(excluded.string_value, scores.string_value),
                data_type      = COALESCE(excluded.data_type, scores.data_type),
                source         = COALESCE(excluded.source, scores.source),
                comment        = COALESCE(excluded.comment, scores.comment),
                config_id      = COALESCE(excluded.config_id, scores.config_id),
                environment    = COALESCE(excluded.environment, scores.environment),
                updated_at_us  = GREATEST(scores.updated_at_us, excluded.updated_at_us),
                event_ts_us    = GREATEST(scores.event_ts_us, excluded.event_ts_us)
            "#;
            let params = vec![
                Value::Text(r.project_id),
                Value::Text(r.id),
                vt(r.trace_id),
                vt(r.observation_id),
                vt(r.session_id),
                vi(r.timestamp_us),
                vt(r.name),
                vof(r.value),
                vt(r.string_value),
                vt(r.data_type),
                vt(r.source),
                vt(r.comment),
                vt(r.config_id),
                vt(r.environment),
                vi(r.event_ts_us),
                vi(r.event_ts_us),
                vi(r.event_ts_us),
            ];
            c.execute(sql, params_from_iter(params))?;
            Ok(())
        })
        .await
    }

    // --- reads ----------------------------------------------------------

    pub async fn list_traces(
        &self,
        project_id: String,
        f: TraceFilter,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<Trace>, i64)> {
        self.with_conn(move |c| {
            let mut conds = vec!["project_id = ?".to_string()];
            let mut params: Vec<Value> = vec![Value::Text(project_id)];
            push_eq(&mut conds, &mut params, "user_id", f.user_id);
            push_eq(&mut conds, &mut params, "name", f.name);
            push_eq(&mut conds, &mut params, "session_id", f.session_id);
            push_eq(&mut conds, &mut params, "environment", f.environment);
            push_range(&mut conds, &mut params, "timestamp_us", f.from_us, f.to_us);
            let where_clause = conds.join(" AND ");

            let total: i64 = {
                let sql = format!("SELECT COUNT(*) FROM traces WHERE {where_clause}");
                let mut stmt = c.prepare(&sql)?;
                stmt.query_row(params_from_iter(params.iter().cloned()), |row| row.get(0))?
            };

            let sql = format!(
                "SELECT project_id,id,timestamp_us,name,user_id,session_id,release,version,public,\
                 bookmarked,tags,input,output,metadata,environment,created_at_us,updated_at_us \
                 FROM traces WHERE {where_clause} ORDER BY timestamp_us DESC LIMIT ? OFFSET ?"
            );
            params.push(vi(limit));
            params.push(vi(offset));
            let mut stmt = c.prepare(&sql)?;
            let rows = stmt
                .query_map(params_from_iter(params), map_trace)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok((rows, total))
        })
        .await
    }

    pub async fn get_trace(&self, project_id: String, id: String) -> Result<Option<Trace>> {
        self.with_conn(move |c| {
            let sql = "SELECT project_id,id,timestamp_us,name,user_id,session_id,release,version,public,\
                 bookmarked,tags,input,output,metadata,environment,created_at_us,updated_at_us \
                 FROM traces WHERE project_id = ? AND id = ?";
            let mut stmt = c.prepare(sql)?;
            let mut rows = stmt.query_map(
                params_from_iter(vec![Value::Text(project_id), Value::Text(id)]),
                map_trace,
            )?;
            match rows.next() {
                Some(r) => Ok(Some(r?)),
                None => Ok(None),
            }
        })
        .await
    }

    pub async fn list_observations(
        &self,
        project_id: String,
        f: ObservationFilter,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<Observation>, i64)> {
        self.with_conn(move |c| {
            let mut conds = vec!["project_id = ?".to_string()];
            let mut params: Vec<Value> = vec![Value::Text(project_id)];
            push_eq(&mut conds, &mut params, "trace_id", f.trace_id);
            push_eq(&mut conds, &mut params, "name", f.name);
            push_eq(&mut conds, &mut params, "type", f.obs_type);
            push_eq(&mut conds, &mut params, "environment", f.environment);
            push_range(&mut conds, &mut params, "start_time_us", f.from_us, f.to_us);
            let where_clause = conds.join(" AND ");

            let total: i64 = {
                let sql = format!("SELECT COUNT(*) FROM observations WHERE {where_clause}");
                let mut stmt = c.prepare(&sql)?;
                stmt.query_row(params_from_iter(params.iter().cloned()), |row| row.get(0))?
            };

            let sql = format!("SELECT {OBS_COLS} FROM observations WHERE {where_clause} ORDER BY start_time_us DESC LIMIT ? OFFSET ?");
            params.push(vi(limit));
            params.push(vi(offset));
            let mut stmt = c.prepare(&sql)?;
            let rows = stmt
                .query_map(params_from_iter(params), map_observation)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok((rows, total))
        })
        .await
    }

    pub async fn get_observation(
        &self,
        project_id: String,
        id: String,
    ) -> Result<Option<Observation>> {
        self.with_conn(move |c| {
            let sql = format!("SELECT {OBS_COLS} FROM observations WHERE project_id = ? AND id = ?");
            let mut stmt = c.prepare(&sql)?;
            let mut rows = stmt.query_map(
                params_from_iter(vec![Value::Text(project_id), Value::Text(id)]),
                map_observation,
            )?;
            match rows.next() {
                Some(r) => Ok(Some(r?)),
                None => Ok(None),
            }
        })
        .await
    }

    pub async fn observations_for_trace(
        &self,
        project_id: String,
        trace_id: String,
    ) -> Result<Vec<Observation>> {
        self.with_conn(move |c| {
            let sql = format!("SELECT {OBS_COLS} FROM observations WHERE project_id = ? AND trace_id = ? ORDER BY start_time_us ASC");
            let mut stmt = c.prepare(&sql)?;
            let rows = stmt
                .query_map(
                    params_from_iter(vec![Value::Text(project_id), Value::Text(trace_id)]),
                    map_observation,
                )?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
    }

    pub async fn list_scores(
        &self,
        project_id: String,
        f: ScoreFilter,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<Score>, i64)> {
        self.with_conn(move |c| {
            let mut conds = vec!["project_id = ?".to_string()];
            let mut params: Vec<Value> = vec![Value::Text(project_id)];
            push_eq(&mut conds, &mut params, "trace_id", f.trace_id);
            push_eq(&mut conds, &mut params, "observation_id", f.observation_id);
            push_eq(&mut conds, &mut params, "name", f.name);
            push_eq(&mut conds, &mut params, "source", f.source);
            push_eq(&mut conds, &mut params, "data_type", f.data_type);
            push_eq(&mut conds, &mut params, "environment", f.environment);
            push_range(&mut conds, &mut params, "timestamp_us", f.from_us, f.to_us);
            let where_clause = conds.join(" AND ");

            let total: i64 = {
                let sql = format!("SELECT COUNT(*) FROM scores WHERE {where_clause}");
                let mut stmt = c.prepare(&sql)?;
                stmt.query_row(params_from_iter(params.iter().cloned()), |row| row.get(0))?
            };

            let sql = format!("SELECT {SCORE_COLS} FROM scores WHERE {where_clause} ORDER BY timestamp_us DESC LIMIT ? OFFSET ?");
            params.push(vi(limit));
            params.push(vi(offset));
            let mut stmt = c.prepare(&sql)?;
            let rows = stmt
                .query_map(params_from_iter(params), map_score)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok((rows, total))
        })
        .await
    }

    pub async fn get_score(&self, project_id: String, id: String) -> Result<Option<Score>> {
        self.with_conn(move |c| {
            let sql = format!("SELECT {SCORE_COLS} FROM scores WHERE project_id = ? AND id = ?");
            let mut stmt = c.prepare(&sql)?;
            let mut rows = stmt.query_map(
                params_from_iter(vec![Value::Text(project_id), Value::Text(id)]),
                map_score,
            )?;
            match rows.next() {
                Some(r) => Ok(Some(r?)),
                None => Ok(None),
            }
        })
        .await
    }

    pub async fn scores_for_trace(
        &self,
        project_id: String,
        trace_id: String,
    ) -> Result<Vec<Score>> {
        self.with_conn(move |c| {
            let sql = format!("SELECT {SCORE_COLS} FROM scores WHERE project_id = ? AND trace_id = ? ORDER BY timestamp_us ASC");
            let mut stmt = c.prepare(&sql)?;
            let rows = stmt
                .query_map(
                    params_from_iter(vec![Value::Text(project_id), Value::Text(trace_id)]),
                    map_score,
                )?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
    }
}

fn push_eq(conds: &mut Vec<String>, params: &mut Vec<Value>, col: &str, val: Option<String>) {
    if let Some(v) = val {
        conds.push(format!("{col} = ?"));
        params.push(Value::Text(v));
    }
}

fn push_range(
    conds: &mut Vec<String>,
    params: &mut Vec<Value>,
    col: &str,
    from: Option<i64>,
    to: Option<i64>,
) {
    if let Some(v) = from {
        conds.push(format!("{col} >= ?"));
        params.push(Value::BigInt(v));
    }
    if let Some(v) = to {
        conds.push(format!("{col} <= ?"));
        params.push(Value::BigInt(v));
    }
}

const OBS_COLS: &str = "project_id,id,trace_id,type,parent_observation_id,start_time_us,end_time_us,\
    completion_start_time_us,name,level,status_message,input,output,metadata,provided_model_name,\
    model_parameters,usage_details,cost_details,total_cost,prompt_name,prompt_version,version,\
    environment,created_at_us,updated_at_us";

const SCORE_COLS: &str = "project_id,id,trace_id,observation_id,session_id,timestamp_us,name,value,\
    string_value,data_type,source,comment,config_id,environment,created_at_us,updated_at_us";

fn map_trace(row: &duckdb::Row<'_>) -> duckdb::Result<Trace> {
    Ok(Trace {
        project_id: row.get(0)?,
        id: row.get(1)?,
        timestamp: us_to_rfc3339(row.get(2)?),
        name: row.get(3)?,
        user_id: row.get(4)?,
        session_id: row.get(5)?,
        release: row.get(6)?,
        version: row.get(7)?,
        public: row.get::<_, Option<bool>>(8)?.unwrap_or(false),
        bookmarked: row.get::<_, Option<bool>>(9)?.unwrap_or(false),
        tags: json_array(row.get(10)?),
        input: json_or_null(row.get(11)?),
        output: json_or_null(row.get(12)?),
        metadata: json_or_null(row.get(13)?),
        environment: row.get(14)?,
        created_at: us_to_rfc3339(row.get(15)?),
        updated_at: us_to_rfc3339(row.get(16)?),
    })
}

fn map_observation(row: &duckdb::Row<'_>) -> duckdb::Result<Observation> {
    Ok(Observation {
        project_id: row.get(0)?,
        id: row.get(1)?,
        trace_id: row.get(2)?,
        obs_type: row.get(3)?,
        parent_observation_id: row.get(4)?,
        start_time: us_to_rfc3339(row.get(5)?),
        end_time: row.get::<_, Option<i64>>(6)?.map(us_to_rfc3339),
        completion_start_time: row.get::<_, Option<i64>>(7)?.map(us_to_rfc3339),
        name: row.get(8)?,
        level: row.get(9)?,
        status_message: row.get(10)?,
        input: json_or_null(row.get(11)?),
        output: json_or_null(row.get(12)?),
        metadata: json_or_null(row.get(13)?),
        model: row.get(14)?,
        model_parameters: json_or_null(row.get(15)?),
        usage_details: json_or_null(row.get(16)?),
        cost_details: json_or_null(row.get(17)?),
        total_cost: row.get(18)?,
        prompt_name: row.get(19)?,
        prompt_version: row.get(20)?,
        version: row.get(21)?,
        environment: row.get(22)?,
        created_at: us_to_rfc3339(row.get(23)?),
        updated_at: us_to_rfc3339(row.get(24)?),
    })
}

fn map_score(row: &duckdb::Row<'_>) -> duckdb::Result<Score> {
    Ok(Score {
        project_id: row.get(0)?,
        id: row.get(1)?,
        trace_id: row.get(2)?,
        observation_id: row.get(3)?,
        session_id: row.get(4)?,
        timestamp: us_to_rfc3339(row.get(5)?),
        name: row.get(6)?,
        value: row.get(7)?,
        string_value: row.get(8)?,
        data_type: row.get(9)?,
        source: row.get(10)?,
        comment: row.get(11)?,
        config_id: row.get(12)?,
        environment: row.get(13)?,
        created_at: us_to_rfc3339(row.get(14)?),
        updated_at: us_to_rfc3339(row.get(15)?),
    })
}
