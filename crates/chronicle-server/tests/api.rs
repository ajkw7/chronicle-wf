#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chronicle_core::{
    Command, CommandSeq, OutboxId, RetryPolicy, StartWorkflowRequest, TaskQueue, WorkflowId,
    WorkflowIdReusePolicy,
};
use chronicle_engine::WorkflowClient;
use chronicle_server::{build_router, build_router_with_auth, serve};
use chronicle_storage::{MemoryStore, WalStore, WorkflowStore};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn send_http(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, String) {
    send_with_header(addr, method, path, body, "").await
}

/// `header` is a complete header line including its line break, or empty.
async fn send_with_header(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
    header: &str,
) -> (u16, String) {
    let (status, _, body) = exchange(addr, method, path, body, header).await;
    (status, body)
}

/// Returns the status, the response head and the body.
async fn exchange(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
    header: &str,
) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{header}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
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
    (status, head.to_owned(), body.to_owned())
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

    let (status, body) = send_http(
        addr,
        "POST",
        "/api/v1/workflows/api-wf-1/signal/approve",
        Some("{\"ok\":true}"),
    )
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

#[tokio::test]
async fn bearer_token_is_enforced_when_configured() {
    let client = WorkflowClient::new(Arc::new(MemoryStore::with_system_clock()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router_with_auth(client, Some("s3cret".into()));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    assert_eq!(send_http(addr, "GET", "/healthz", None).await.0, 200);
    let routes = [
        ("GET", "/api/v1/stats"),
        ("GET", "/api/v1/workflows"),
        ("POST", "/api/v1/workflows"),
        ("GET", "/api/v1/workflows/x"),
        ("GET", "/api/v1/workflows/x/history"),
        ("POST", "/api/v1/workflows/x/signal/s"),
        ("POST", "/api/v1/workflows/x/cancel"),
        ("GET", "/api/v1/dlq"),
        ("POST", "/api/v1/dlq/x/redrive"),
        ("DELETE", "/api/v1/dlq/x"),
        ("GET", "/api/v1/outbox"),
    ];
    for (method, path) in routes {
        for header in [
            "",
            "Authorization: Bearer wrong!\r\n",
            "Authorization: Bearer s3cre\r\n",
            "Authorization: Bearer \r\n",
            "Authorization: Basic s3cret\r\n",
        ] {
            let (status, _) = send_with_header(addr, method, path, Some("{}"), header).await;
            assert_eq!(status, 401, "{method} {path} with {header:?}");
        }
        let header = "Authorization: Bearer s3cret\r\n";
        let (status, _) = send_with_header(addr, method, path, Some("{}"), header).await;
        assert_ne!(status, 401, "{method} {path}");
    }
    server.abort();
}

#[tokio::test]
async fn serving_beyond_loopback_requires_a_token() {
    for (addr, token) in [
        ("0.0.0.0:0", None),
        ("[::]:0", None),
        ("0.0.0.0:0", Some("")),
    ] {
        let client = WorkflowClient::new(Arc::new(MemoryStore::with_system_clock()));
        let serving = serve(addr.parse().unwrap(), client, token.map(str::to_owned));
        let refused = tokio::time::timeout(std::time::Duration::from_secs(5), serving).await;
        assert!(refused.expect("it was served").is_err());
    }
    for (addr, token) in [
        ("127.0.0.1:0", None),
        ("[::1]:0", None),
        ("0.0.0.0:0", Some("t")),
    ] {
        chronicle_server::check_bind(addr.parse().unwrap(), token).unwrap();
    }
}

async fn spawn_server(store: &Arc<dyn WorkflowStore>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(WorkflowClient::new(Arc::clone(store)));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

/// Returns the items and the cursor of the next page.
async fn get_page(addr: std::net::SocketAddr, path: &str) -> (Vec<Value>, Option<String>) {
    let (status, head, body) = exchange(addr, "GET", path, None, "").await;
    assert_eq!(status, 200, "{path}: {body}");
    let next = head
        .lines()
        .find_map(|line| line.strip_prefix("x-next-cursor: "))
        .map(str::to_owned);
    (serde_json::from_str(&body).unwrap(), next)
}

/// Follows the cursors from `cursor` to the end and returns the pages.
async fn get_rest(
    addr: std::net::SocketAddr,
    path: &str,
    mut cursor: Option<String>,
) -> Vec<Vec<Value>> {
    let mut pages = Vec::new();
    while let Some(c) = cursor {
        let (items, next) = get_page(addr, &format!("{path}cursor={c}")).await;
        pages.push(items);
        cursor = next;
    }
    pages
}

fn start(store: &dyn WorkflowStore, id: &str) {
    store
        .start_workflow(StartWorkflowRequest {
            workflow_id: WorkflowId::from(id),
            workflow_type: "t".into(),
            task_queue: TaskQueue::from("q"),
            input: json!({}),
            retry_policy: RetryPolicy::default(),
            id_reuse_policy: WorkflowIdReusePolicy::TerminateExisting,
            search_attributes: BTreeMap::new(),
            seed: None,
        })
        .unwrap();
}

fn ids(items: &[Value], field: &str) -> Vec<String> {
    items
        .iter()
        .map(|i| i[field].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn pages_stay_stable_while_the_data_changes() {
    let dir = tempfile::tempdir().unwrap();
    let stores: [Arc<dyn WorkflowStore>; 2] = [
        Arc::new(MemoryStore::with_system_clock()),
        Arc::new(WalStore::open_with_system_clock(dir.path()).unwrap()),
    ];
    for store in stores {
        let addr = spawn_server(&store).await;
        for id in ["b", "d é/\"?&", "f", "h", "j"] {
            start(&*store, id);
        }
        let list = "/api/v1/workflows";
        let (all, next) = get_page(addr, list).await;
        assert_eq!((all.len(), next), (5, None), "the unpaged list changed");

        let (first, next) = get_page(addr, &format!("{list}?limit=2")).await;
        assert_eq!(ids(&first, "workflow_id"), ["b", "d é/\"?&"]);
        start(&*store, "a");
        start(&*store, "g");
        let rest = get_rest(addr, &format!("{list}?limit=2&"), next).await;
        assert_eq!(rest.len(), 2, "an empty last page");
        assert_eq!(ids(&rest.concat(), "workflow_id"), ["f", "g", "h", "j"]);

        // The history of a run can be read to its end after another run has replaced it.
        let history = "/api/v1/workflows/b/history";
        for n in 0..5 {
            store
                .signal_workflow(&WorkflowId::from("b"), "s".into(), json!(n))
                .unwrap();
        }
        let (before, _) = get_page(addr, history).await;
        let (mut paged, next) = get_page(addr, &format!("{history}?limit=3")).await;
        assert_eq!(paged.len(), 3);
        start(&*store, "b");
        paged.extend(
            get_rest(addr, &format!("{history}?limit=3&"), next)
                .await
                .concat(),
        );
        assert_eq!(paged[..before.len()], before);
        let (new_run, _) = get_page(addr, &format!("{history}?limit=1")).await;
        assert_ne!(new_run[0], before[0]);
    }
}

#[tokio::test]
async fn outbox_and_dlq_are_paged_too() {
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
    let addr = spawn_server(&store).await;
    let lease = Duration::from_secs(60);
    start(&*store, "wf");
    let (task, _) = store
        .poll_workflow_task(&TaskQueue::from("q"), "w", lease)
        .unwrap()
        .unwrap();
    let commands = (0..105)
        .map(|n| Command::EnqueueOutbox {
            seq: CommandSeq(n + 1),
            outbox_id: OutboxId::from(format!("m{n:03}")),
            topic: "t".into(),
            partition_key: "k".into(),
            payload: json!(n),
            headers: BTreeMap::new(),
        })
        .collect();
    store
        .complete_workflow_task(&task.token, "w", commands)
        .unwrap();
    for msg in store.claim_outbox_batch(105, lease).unwrap() {
        store
            .fail_outbox_message(&msg.id, "down".into(), &RetryPolicy::no_retry())
            .unwrap();
    }

    for path in ["/api/v1/outbox", "/api/v1/dlq"] {
        let (all, _) = get_page(addr, path).await;
        let (mut paged, next) = get_page(addr, &format!("{path}?limit=3")).await;
        // Without a limit of its own, a cursor request gets a page of 100.
        let rest = get_rest(addr, &format!("{path}?"), next).await;
        assert_eq!(rest.iter().map(Vec::len).collect::<Vec<_>>(), [100, 2]);
        paged.extend(rest.concat());
        assert_eq!(paged, all, "{path}");
    }

    // The entry that a cursor names may be gone, and others may have been replayed.
    let entries = store.list_dlq(false).unwrap();
    let (_, next) = get_page(addr, "/api/v1/dlq?limit=2").await;
    store.purge_dlq_entry(&entries[1].id).unwrap();
    store.redrive_dlq_entry(&entries[2].id).unwrap();
    let path = format!("/api/v1/dlq?limit=1&cursor={}", next.unwrap());
    let (page, _) = get_page(addr, &path).await;
    assert_eq!(ids(&page, "id"), [entries[3].id.as_str()]);
    let (page, _) = get_page(addr, &format!("{path}&include_replayed=true")).await;
    assert_eq!(ids(&page, "id"), [entries[2].id.as_str()]);
}

#[tokio::test]
async fn a_message_that_is_not_dead_lettered_cannot_be_redriven() {
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
    let addr = spawn_server(&store).await;
    let lease = Duration::from_secs(60);
    start(&*store, "wf");
    let (task, _) = store
        .poll_workflow_task(&TaskQueue::from("q"), "w", lease)
        .unwrap()
        .unwrap();
    let outbox = Command::EnqueueOutbox {
        seq: CommandSeq(1),
        outbox_id: OutboxId::from("m"),
        topic: "t".into(),
        partition_key: "k".into(),
        payload: json!(1),
        headers: BTreeMap::new(),
    };
    store
        .complete_workflow_task(&task.token, "w", vec![outbox])
        .unwrap();
    store.claim_outbox_batch(1, lease).unwrap();
    store
        .fail_outbox_message(
            &OutboxId::from("m"),
            "down".into(),
            &RetryPolicy::no_retry(),
        )
        .unwrap();

    let path = format!(
        "/api/v1/dlq/{}/redrive",
        store.list_dlq(false).unwrap()[0].id
    );
    assert_eq!(send_http(addr, "POST", &path, None).await.0, 200);
    assert_eq!(store.claim_outbox_batch(1, lease).unwrap().len(), 1);
    store.mark_outbox_dispatched(&OutboxId::from("m")).unwrap();
    let (status, body) = send_http(addr, "POST", &path, None).await;
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("not dead-lettered"), "{body}");
    assert!(store.claim_outbox_batch(1, lease).unwrap().is_empty());

    // It can only be removed.
    let path = path.trim_end_matches("/redrive");
    assert_eq!(send_http(addr, "DELETE", path, None).await.0, 204);
    assert!(store.list_dlq(true).unwrap().is_empty());
    assert_eq!(send_http(addr, "DELETE", path, None).await.0, 404);
    assert_eq!(store.list_outbox().unwrap().len(), 1);
}

#[tokio::test]
async fn an_activity_failure_cannot_be_redriven_twice() {
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
    let addr = spawn_server(&store).await;
    let (queue, lease) = (TaskQueue::from("q"), Duration::from_secs(60));
    start(&*store, "wf");
    let (task, _) = store
        .poll_workflow_task(&queue, "w", lease)
        .unwrap()
        .unwrap();
    let activity = Command::ScheduleActivity {
        seq: CommandSeq(1),
        activity_id: "a".into(),
        activity_type: "a".into(),
        task_queue: queue.clone(),
        input: json!({}),
        retry_policy: RetryPolicy::no_retry(),
        schedule_to_close_timeout_ms: None,
        start_to_close_timeout_ms: None,
        heartbeat_timeout_ms: None,
    };
    store
        .complete_workflow_task(&task.token, "w", vec![activity])
        .unwrap();
    let task = store
        .poll_activity_task(&queue, "w", lease)
        .unwrap()
        .unwrap();
    store
        .fail_activity_task(&task.token, "w", "E".into(), "m".into(), true)
        .unwrap();

    let path = format!(
        "/api/v1/dlq/{}/redrive",
        store.list_dlq(false).unwrap()[0].id
    );
    assert_eq!(send_http(addr, "POST", &path, None).await.0, 200);
    let (status, body) = send_http(addr, "POST", &path, None).await;
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("already redriven"), "{body}");
}

#[tokio::test]
async fn bad_page_requests_are_refused() {
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
    let addr = spawn_server(&store).await;
    start(&*store, "a");
    start(&*store, "b");
    let (_, workflows) = get_page(addr, "/api/v1/workflows?limit=1").await;
    let (_, history) = get_page(addr, "/api/v1/workflows/a/history?limit=1").await;
    let (workflows, history) = (workflows.unwrap(), history.unwrap());
    for path in ["workflows", "workflows/a/history", "outbox", "dlq"] {
        let path = format!("/api/v1/{path}");
        get_page(addr, &format!("{path}?limit=1000")).await;
        let wrong = if path.ends_with("workflows") {
            &history
        } else {
            &workflows
        };
        for query in [
            "limit=0",
            "limit=1001",
            "limit=x",
            "cursor=",
            "cursor=zz",
            "cursor=7b7",
        ]
        .map(str::to_owned)
        .into_iter()
        .chain([format!("cursor={wrong}")])
        {
            let (status, _) = send_http(addr, "GET", &format!("{path}?{query}"), None).await;
            assert_eq!(status, 400, "{path}?{query}");
        }
    }
    let other = format!("/api/v1/workflows/b/history?cursor={history}");
    assert_eq!(send_http(addr, "GET", &other, None).await.0, 400);
    let missing = "/api/v1/workflows/none/history?limit=1";
    assert_eq!(send_http(addr, "GET", missing, None).await.0, 404);
}

#[tokio::test]
async fn payloads_nested_too_deeply_are_bad_requests() {
    let client = WorkflowClient::new(Arc::new(MemoryStore::with_system_clock()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, build_router(client)).await.unwrap();
    });

    let nested = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
    let start = |input: String| {
        format!(r#"{{"workflow_id":"wf","workflow_type":"t","task_queue":"q","input":{input}}}"#)
    };
    let signal = "/api/v1/workflows/wf/signal/s";
    for (path, body, expected) in [
        ("/api/v1/workflows", start(nested(101)), 400),
        ("/api/v1/workflows", start(nested(100)), 201),
        (signal, nested(101), 400),
        (signal, nested(126), 400),
        (signal, nested(100), 202),
    ] {
        let (status, answer) = send_http(addr, "POST", path, Some(&body)).await;
        assert_eq!(status, expected, "{answer}");
        assert_eq!(answer.contains("levels deep"), expected == 400, "{answer}");
    }
    server.abort();
}
