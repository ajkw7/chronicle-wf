#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chronicle_engine::WorkflowClient;
use chronicle_server::build_router;
use chronicle_storage::MemoryStore;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn send_http(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    (status, body.to_owned())
}

#[tokio::test]
async fn http_api_lifecycle() {
    let store = Arc::new(MemoryStore::with_system_clock());
    let client = WorkflowClient::new(store);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, build_router(client)).await.unwrap();
    });

    let (status, _) = send_http(addr, "GET", "/healthz", None).await;
    assert_eq!(status, 200);

    let start_body = json!({
        "workflow_id": "api-wf-1",
        "workflow_type": "order_saga",
        "task_queue": "orders",
        "input": { "order_id": "api-wf-1" }
    })
    .to_string();
    let (status, body) = send_http(addr, "POST", "/api/v1/workflows", Some(&start_body)).await;
    assert_eq!(status, 201);
    let created: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(created["workflow_id"], "api-wf-1");

    let (status, body) =
        send_http(addr, "POST", "/api/v1/workflows/api-wf-1/signal/approve", Some("{\"ok\":true}"))
            .await;
    assert_eq!(status, 202);
    assert!(body.contains("true"));

    let (status, body) = send_http(addr, "GET", "/api/v1/workflows/api-wf-1/history", None).await;
    assert_eq!(status, 200);
    let history: Value = serde_json::from_str(&body).unwrap();
    assert!(history.as_array().unwrap().len() >= 3);

    let (status, body) = send_http(addr, "GET", "/api/v1/stats", None).await;
    assert_eq!(status, 200);
    let stats: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(stats["workflows_running"], 1);

    let (status, _) = send_http(addr, "GET", "/api/v1/dlq", None).await;
    assert_eq!(status, 200);
    let (status, _) = send_http(addr, "GET", "/api/v1/outbox", None).await;
    assert_eq!(status, 200);

    server.abort();
}
