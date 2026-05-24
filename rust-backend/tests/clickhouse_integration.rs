//! End-to-end tests for the ClickHouse transport and the in-process ingestion
//! worker. These run against a local mock HTTP server that captures requests, so
//! no external ClickHouse is required.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{RawQuery, State};
use axum::routing::post;
use axum::Router;
use serde_json::json;
use tokio::net::TcpListener;

use langfuse_backend::db::ClickhouseClient;
use langfuse_backend::ingestion::{self, events::ChRecord};
use langfuse_backend::shutdown::ShutdownState;

#[derive(Clone, Default)]
struct Captured {
    /// (query_string, body) for each received request.
    requests: Arc<Mutex<Vec<(String, String)>>>,
}

async fn mock_handler(
    State(captured): State<Captured>,
    RawQuery(query): RawQuery,
    body: String,
) -> String {
    captured
        .requests
        .lock()
        .unwrap()
        .push((query.unwrap_or_default(), body));
    // Canned JSONEachRow response for SELECT queries.
    "{\"id\":\"x\"}\n".to_string()
}

async fn start_mock() -> (String, Captured) {
    let captured = Captured::default();
    let app = Router::new()
        .route("/", post(mock_handler))
        .with_state(captured.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), captured)
}

fn client(url: String) -> ClickhouseClient {
    ClickhouseClient::from_parts(url, "user".into(), "pass".into(), "default".into()).unwrap()
}

#[tokio::test]
async fn insert_sends_jsoneachrow_payload() {
    let (url, captured) = start_mock().await;
    let ch = client(url);

    ch.insert("traces", &[json!({ "id": "t1", "project_id": "p1" })])
        .await
        .unwrap();

    let requests = captured.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let (query, body) = &requests[0];
    assert!(query.contains("traces"), "query was: {query}");
    assert!(query.contains("FORMAT"), "query was: {query}");
    assert!(body.contains("\"id\":\"t1\""), "body was: {body}");
    assert!(body.ends_with('\n'));
}

#[tokio::test]
async fn empty_insert_makes_no_request() {
    let (url, captured) = start_mock().await;
    let ch = client(url);

    ch.insert("traces", &[]).await.unwrap();

    assert!(captured.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn query_json_binds_params_and_parses_rows() {
    let (url, captured) = start_mock().await;
    let ch = client(url);

    let rows = ch
        .query_json(
            "SELECT id FROM traces WHERE timestamp <= {now: DateTime64(3)}",
            &[("now", "2024-01-01 00:00:00.000".to_string())],
        )
        .await
        .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], json!("x"));

    let requests = captured.requests.lock().unwrap();
    let (query, body) = &requests[0];
    assert!(query.contains("param_now="), "query was: {query}");
    assert!(body.contains("SELECT id FROM traces"), "body was: {body}");
    assert!(body.contains("FORMAT JSONEachRow"), "body was: {body}");
}

#[tokio::test]
async fn ingestion_worker_flushes_records_to_clickhouse() {
    let (url, captured) = start_mock().await;
    let ch = client(url);

    let shutdown = ShutdownState::new();
    let (tx, _handle) = ingestion::spawn(
        ch,
        100,
        1, // batch_size 1 => flush on every record
        Duration::from_millis(50),
        shutdown,
    );

    tx.send(ChRecord {
        table: "traces",
        row: json!({ "id": "t9", "project_id": "p1" }),
    })
    .await
    .unwrap();

    // Poll briefly for the async flush to land.
    let mut flushed = false;
    for _ in 0..40 {
        {
            let requests = captured.requests.lock().unwrap();
            flushed = requests
                .iter()
                .any(|(q, b)| q.contains("traces") && b.contains("\"id\":\"t9\""));
        }
        if flushed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(flushed, "worker should have flushed the trace insert");
}
