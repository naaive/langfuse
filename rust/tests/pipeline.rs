use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use base64::Engine;
use serde_json::{json, Value};
use tower::ServiceExt;

use langfuse::analytics::{Analytics, TraceRow};
use langfuse::config::Config;
use langfuse::queue::JobQueue;
use langfuse::state::AppState;
use langfuse::storage::BlobStorage;
use langfuse::store::ConfigStore;
use langfuse::{api, auth};

const PUBLIC: &str = "pk-lf-test";
const SECRET: &str = "sk-lf-test";

fn test_config(dir: &std::path::Path) -> Config {
    Config {
        host: "127.0.0.1".into(),
        port: 0,
        data_dir: dir.to_path_buf(),
        salt: "test-salt".into(),
        worker_concurrency: 2,
        init_org_id: None,
        init_org_name: None,
        init_project_id: None,
        init_project_name: None,
        init_public_key: None,
        init_secret_key: None,
    }
}

async fn setup() -> (axum::Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    std::fs::create_dir_all(config.blob_dir()).unwrap();

    let store = ConfigStore::connect(&config.sqlite_path()).await.unwrap();
    store.ensure_organization("org", "Org").await.unwrap();
    store.ensure_project("proj", "org", "Project").await.unwrap();
    let hashed = auth::hash_secret(SECRET, &config.salt);
    let display = auth::display_secret(SECRET);
    store
        .create_api_key("key1", "proj", PUBLIC, &hashed, &display, None)
        .await
        .unwrap();

    let analytics = Analytics::open(&config.duckdb_path()).unwrap();
    let storage = BlobStorage::new(config.blob_dir());
    let queue = JobQueue::new(store.pool.clone());
    queue.spawn_workers(config.worker_concurrency, analytics.clone(), storage.clone());

    let state = AppState {
        config: Arc::new(config),
        store,
        analytics,
        storage,
        queue,
    };
    (api::router(state), dir)
}

fn basic_auth() -> String {
    let raw = format!("{PUBLIC}:{SECRET}");
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(raw)
    )
}

async fn body_json(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn ingest_processes_and_reads_back() {
    let (app, _dir) = setup().await;

    let batch = json!({
        "batch": [
            {"id":"e1","type":"trace-create","timestamp":"2026-05-24T00:00:00.000Z",
             "body":{"id":"trace-1","name":"my-trace","userId":"u1","input":{"q":"hi"},"tags":["a","b"]}},
            {"id":"e2","type":"generation-create","timestamp":"2026-05-24T00:00:01.000Z",
             "body":{"id":"obs-1","traceId":"trace-1","name":"gen","model":"gpt-4",
                     "startTime":"2026-05-24T00:00:01.000Z","input":{"p":"x"},"output":"hello",
                     "usageDetails":{"input":5,"output":3}}},
            {"id":"e3","type":"score-create","timestamp":"2026-05-24T00:00:02.000Z",
             "body":{"id":"score-1","traceId":"trace-1","name":"quality","value":0.9}}
        ]
    });

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/public/ingestion")
                .header(header::AUTHORIZATION, basic_auth())
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(batch.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::MULTI_STATUS);
    let body = body_json(resp).await;
    assert_eq!(body["successes"].as_array().unwrap().len(), 3);
    assert!(body["errors"].as_array().unwrap().is_empty());

    // The worker processes asynchronously; poll until the trace appears.
    let mut listed = Value::Null;
    for _ in 0..50 {
        let r = app
            .clone()
            .oneshot(
                Request::get("/api/public/traces")
                    .header(header::AUTHORIZATION, basic_auth())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let b = body_json(r).await;
        if b["meta"]["totalItems"].as_i64().unwrap_or(0) >= 1 {
            listed = b;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(listed["meta"]["totalItems"].as_i64().unwrap(), 1);
    assert_eq!(listed["data"][0]["name"], "my-trace");
    assert_eq!(listed["data"][0]["userId"], "u1");
    assert_eq!(listed["data"][0]["tags"][0], "a");
    assert_eq!(listed["data"][0]["input"]["q"], "hi");

    // Trace detail bundles its observations and scores.
    let mut detail = Value::Null;
    for _ in 0..50 {
        let r = app
            .clone()
            .oneshot(
                Request::get("/api/public/traces/trace-1")
                    .header(header::AUTHORIZATION, basic_auth())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let b = body_json(r).await;
        let obs = b["observations"].as_array().map(|a| a.len()).unwrap_or(0);
        let sc = b["scores"].as_array().map(|a| a.len()).unwrap_or(0);
        if obs >= 1 && sc >= 1 {
            detail = b;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(detail["observations"][0]["type"], "GENERATION");
    assert_eq!(detail["observations"][0]["model"], "gpt-4");
    assert_eq!(detail["observations"][0]["usageDetails"]["input"], 5);
    assert_eq!(detail["scores"][0]["value"], 0.9);
    assert_eq!(detail["scores"][0]["name"], "quality");
}

#[tokio::test]
async fn requires_authentication() {
    let (app, _dir) = setup().await;
    let r = app
        .oneshot(
            Request::get("/api/public/traces")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn rejects_bad_secret() {
    let (app, _dir) = setup().await;
    let bad = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("pk-lf-test:wrong")
    );
    let r = app
        .oneshot(
            Request::get("/api/public/traces")
                .header(header::AUTHORIZATION, bad)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn upsert_merges_partial_updates() {
    let dir = tempfile::tempdir().unwrap();
    let a = Analytics::open(&dir.path().join("a.duckdb")).unwrap();

    let base = TraceRow {
        id: "t".into(),
        project_id: "p".into(),
        timestamp_us: 2_000,
        name: Some("original".into()),
        user_id: Some("u1".into()),
        session_id: None,
        release: None,
        version: None,
        public: None,
        bookmarked: None,
        tags: None,
        input: Some("\"in\"".into()),
        output: None,
        metadata: None,
        environment: Some("default".into()),
        event_ts_us: 2_000,
    };
    a.upsert_trace(base).await.unwrap();

    // A later update that only carries an output (and an earlier timestamp).
    let update = TraceRow {
        id: "t".into(),
        project_id: "p".into(),
        timestamp_us: 1_000,
        name: None,
        user_id: None,
        session_id: None,
        release: None,
        version: None,
        public: None,
        bookmarked: None,
        tags: None,
        input: None,
        output: Some("\"out\"".into()),
        metadata: None,
        environment: None,
        event_ts_us: 3_000,
    };
    a.upsert_trace(update).await.unwrap();

    let t = a
        .get_trace("p".into(), "t".into())
        .await
        .unwrap()
        .expect("trace exists");

    // Existing fields preserved, new field applied.
    assert_eq!(t.name.as_deref(), Some("original"));
    assert_eq!(t.user_id.as_deref(), Some("u1"));
    assert_eq!(t.input, json!("in"));
    assert_eq!(t.output, json!("out"));
    // timestamp keeps the earliest (LEAST) value.
    assert!(t.timestamp.starts_with("1970-01-01T00:00:00.001"));
}
