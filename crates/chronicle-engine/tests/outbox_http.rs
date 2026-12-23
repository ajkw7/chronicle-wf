#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use chronicle_core::{
    Command, CommandSeq, ManualClock, OutboxId, OutboxMessage, OutboxStatus, RetryPolicy,
    StartWorkflowRequest, TaskQueue, WorkflowId, WorkflowIdReusePolicy,
};
use chronicle_engine::{HttpOutboxConfig, HttpOutboxSink, OutboxRelay, OutboxRelayConfig};
use chronicle_storage::{MemoryStore, WalStore, WorkflowStore};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, watch};

const LONG: Duration = Duration::from_secs(60);

struct Received {
    path: String,
    headers: HeaderMap,
    body: Bytes,
}

impl Received {
    fn key(&self) -> String {
        self.headers["idempotency-key"].to_str().unwrap().to_owned()
    }
}

/// Answers `/status/<code>` with that code, `/redirect` with a redirect to `/status/200`, and
/// `/hold` with 200 once `release` is notified.
#[derive(Clone, Default)]
struct Receiver {
    received: Arc<Mutex<Vec<Received>>>,
    release: Arc<Notify>,
}

impl Receiver {
    async fn start() -> (Self, String) {
        let receiver = Self::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().fallback(handle).with_state(receiver.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (receiver, format!("http://{addr}"))
    }

    fn count(&self, path: &str) -> usize {
        self.received
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.path == path)
            .count()
    }
}

async fn handle(
    State(receiver): State<Receiver>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = uri.path().to_owned();
    receiver.received.lock().unwrap().push(Received {
        path: path.clone(),
        headers,
        body,
    });
    match path.as_str() {
        "/redirect" => (
            StatusCode::TEMPORARY_REDIRECT,
            [(header::LOCATION, "/status/200")],
        )
            .into_response(),
        "/hold" => {
            receiver.release.notified().await;
            StatusCode::OK.into_response()
        }
        _ => path
            .trim_start_matches("/status/")
            .parse::<u16>()
            .map(|code| StatusCode::from_u16(code).unwrap())
            .unwrap()
            .into_response(),
    }
}

/// Commits one outbox message per `(id, topic)`.
fn enqueue(store: &dyn WorkflowStore, messages: &[(String, &str)]) {
    let queue = TaskQueue::from("q");
    store
        .start_workflow(StartWorkflowRequest {
            workflow_id: WorkflowId::from("wf"),
            workflow_type: "t".into(),
            task_queue: queue.clone(),
            input: json!({}),
            retry_policy: RetryPolicy::default(),
            id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
            search_attributes: BTreeMap::new(),
            seed: None,
        })
        .unwrap();
    let (task, _) = store
        .poll_workflow_task(&queue, "w", LONG)
        .unwrap()
        .unwrap();
    let commands = messages
        .iter()
        .zip(1..)
        .map(|((id, topic), seq)| Command::EnqueueOutbox {
            seq: CommandSeq(seq),
            outbox_id: OutboxId::from(id.as_str()),
            topic: (*topic).into(),
            partition_key: "k".into(),
            payload: json!({ "n": seq }),
            headers: BTreeMap::from([("trace".into(), "t1".into())]),
        })
        .collect();
    store
        .complete_workflow_task(&task.token, "w", commands)
        .unwrap();
}

fn sink(
    default_url: Option<String>,
    topics: &[(&str, String)],
    timeout: Duration,
) -> HttpOutboxSink {
    HttpOutboxSink::new(HttpOutboxConfig {
        default_url,
        topic_urls: topics
            .iter()
            .map(|(t, u)| ((*t).to_owned(), u.clone()))
            .collect(),
        timeout,
    })
    .unwrap()
}

/// A relay for `sink` that retries after one second and gives up after the third attempt.
fn relay(store: &Arc<dyn WorkflowStore>, sink: HttpOutboxSink) -> OutboxRelay {
    let config = OutboxRelayConfig {
        retry_policy: RetryPolicy {
            initial_interval_ms: 1_000,
            backoff_coefficient: 1.0,
            ..RetryPolicy::default()
        },
        ..sink.relay_config()
    };
    OutboxRelay::new(Arc::clone(store), Arc::new(sink), config)
}

fn message(store: &Arc<dyn WorkflowStore>, id: &str) -> OutboxMessage {
    let all = store.list_outbox().unwrap();
    all.into_iter().find(|m| m.id.as_str() == id).unwrap()
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..1_000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

#[tokio::test]
async fn message_is_dispatched_only_after_a_2xx() {
    let (receiver, base) = Receiver::start().await;
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
    enqueue(&*store, &[("m1".into(), "events")]);
    let url = base.replace("http://", "http://user:secret@") + "/hold";
    let relay = relay(&store, sink(Some(url), &[], LONG));
    let tick = tokio::spawn(async move { relay.tick_once().await.unwrap() });

    wait_until("the request arrives", || receiver.count("/hold") == 1).await;
    assert_eq!(message(&store, "m1").status, OutboxStatus::Pending);
    receiver.release.notify_one();
    assert_eq!(tick.await.unwrap().dispatched, 1);
    let msg = message(&store, "m1");
    assert_eq!(msg.status, OutboxStatus::Dispatched);

    let received = receiver.received.lock().unwrap();
    assert_eq!(received[0].key(), format!("{}:m1", msg.run_id));
    assert!(
        received[0].headers["authorization"]
            .to_str()
            .unwrap()
            .starts_with("Basic ")
    );
    let body: Value = serde_json::from_slice(&received[0].body).unwrap();
    assert_eq!(
        body,
        json!({
            "id": "m1",
            "topic": "events",
            "partition_key": "k",
            "workflow_id": "wf",
            "run_id": msg.run_id,
            "created_at": msg.created_at.to_rfc3339(),
            "headers": { "trace": "t1" },
            "payload": { "n": 1 },
        })
    );
}

#[tokio::test]
async fn failures_and_redirects_are_retried_and_then_dead_lettered() {
    let (receiver, base) = Receiver::start().await;
    for path in ["/status/500", "/status/404", "/redirect"] {
        let clock = ManualClock::epoch();
        let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
        enqueue(&*store, &[("m1".into(), "events")]);
        let relay = relay(&store, sink(Some(format!("{base}{path}")), &[], LONG));

        for attempt in 1..=3 {
            assert_eq!(message(&store, "m1").status, OutboxStatus::Pending);
            assert_eq!(relay.tick_once().await.unwrap().failed, 1);
            assert_eq!(relay.tick_once().await.unwrap().claimed, 0, "no backoff");
            assert_eq!(receiver.count(path), attempt);
            clock.advance(Duration::from_secs(1));
        }
        assert_eq!(message(&store, "m1").status, OutboxStatus::DeadLettered);
        assert_eq!(store.list_dlq(false).unwrap().len(), 1);

        let received = receiver.received.lock().unwrap();
        let attempts: Vec<_> = received.iter().filter(|r| r.path == path).collect();
        assert!(attempts.iter().all(|r| r.key() == attempts[0].key()));
        assert!(attempts.iter().all(|r| r.body == attempts[0].body));
    }
    assert_eq!(receiver.count("/status/200"), 0, "a redirect was followed");
}

#[tokio::test]
async fn timeouts_and_refused_connections_fail_without_leaking_the_url() {
    let (_receiver, base) = Receiver::start().await;
    let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let refused = format!("http://{}", unused.local_addr().unwrap());
    drop(unused);
    for base in [base, refused] {
        let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
        enqueue(&*store, &[("m1".into(), "events")]);
        let url = base.replace("http://", "http://user:secret@") + "/hold?token=secret";
        let relay = relay(&store, sink(Some(url), &[], Duration::from_millis(300)));
        let tick = tokio::time::timeout(Duration::from_secs(20), relay.tick_once()).await;
        assert_eq!(tick.expect("no timeout").unwrap().failed, 1);
        let msg = message(&store, "m1");
        assert_eq!(msg.status, OutboxStatus::Pending);
        let error = msg.last_error.unwrap();
        assert!(error.starts_with(&base), "{error}");
        assert!(!error.contains("secret"), "{error}");
    }
}

#[tokio::test]
async fn a_hanging_destination_does_not_hold_up_the_others() {
    let (receiver, base) = Receiver::start().await;
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
    // More than a batch for the hanging destination, all ahead of the others in claim order.
    let mut messages: Vec<_> = (0..40).map(|n| (format!("a{n:02}"), "slow")).collect();
    messages.push(("z1".into(), "good"));
    messages.push(("z2".into(), "logged"));
    enqueue(&*store, &messages);
    let routes = [
        ("slow", format!("{base}/hold")),
        ("good", format!("{base}/status/204")),
    ];
    let relay = relay(&store, sink(None, &routes, LONG));
    let (_shutdown, rx) = watch::channel(false);
    let running = tokio::spawn(async move { relay.run(rx).await });

    wait_until("the others are dispatched", || {
        ["z1", "z2"]
            .iter()
            .all(|id| message(&store, id).status == OutboxStatus::Dispatched)
    })
    .await;
    wait_until("the slow batch arrives", || receiver.count("/hold") == 16).await;
    assert_eq!(receiver.count("/status/204"), 1);
    let slow = store
        .list_outbox()
        .unwrap()
        .into_iter()
        .filter(|m| m.topic == "slow");
    // What was not sent has not used up an attempt.
    assert_eq!(slow.map(|m| m.attempts).sum::<u32>(), 16);
    running.abort();
}

#[tokio::test]
async fn stopping_finishes_the_batch_under_way_and_starts_no_other() {
    let (receiver, base) = Receiver::start().await;
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
    let messages: Vec<_> = (0..40).map(|n| (format!("m{n:02}"), "slow")).collect();
    enqueue(&*store, &messages);
    let relay = relay(&store, sink(Some(format!("{base}/hold")), &[], LONG));
    let (shutdown, rx) = watch::channel(false);
    let running = tokio::spawn(async move { relay.run(rx).await });
    wait_until("the first batch arrives", || receiver.count("/hold") == 16).await;

    shutdown.send(true).unwrap();
    wait_until("the relay has stopped", || {
        receiver.release.notify_waiters();
        running.is_finished()
    })
    .await;
    let messages = store.list_outbox().unwrap();
    let dispatched = messages
        .iter()
        .filter(|m| m.status == OutboxStatus::Dispatched);
    assert_eq!(dispatched.count(), 16);
    assert_eq!(messages.iter().map(|m| m.attempts).sum::<u32>(), 16);
}

#[tokio::test]
async fn a_restart_during_delivery_sends_the_message_again_with_the_same_key() {
    let (receiver, base) = Receiver::start().await;
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::epoch();
    let open =
        || -> Arc<dyn WorkflowStore> { Arc::new(WalStore::open(dir.path(), clock.arc()).unwrap()) };
    let target = || sink(Some(format!("{base}/hold")), &[], LONG);

    let store = open();
    enqueue(&*store, &[("m1".into(), "events")]);
    let first = relay(&store, target());
    let tick = tokio::spawn(async move { first.tick_once().await });
    wait_until("the first request arrives", || receiver.count("/hold") == 1).await;
    tick.abort();
    assert!(tick.await.unwrap_err().is_cancelled());
    drop(store);

    let store = open();
    assert_eq!(message(&store, "m1").status, OutboxStatus::Pending);
    let second = relay(&store, target());
    assert_eq!(
        second.tick_once().await.unwrap().claimed,
        0,
        "the lease was ignored"
    );
    clock.advance(second_lease());
    let tick = tokio::spawn(async move { second.tick_once().await.unwrap() });
    wait_until("the second request arrives", || {
        receiver.count("/hold") == 2
    })
    .await;
    // The abandoned first request may still be waiting as well.
    receiver.release.notify_waiters();
    receiver.release.notify_one();
    assert_eq!(tick.await.unwrap().dispatched, 1);
    drop(store);

    assert_eq!(message(&open(), "m1").status, OutboxStatus::Dispatched);
    let received = receiver.received.lock().unwrap();
    assert_eq!(received[0].key(), received[1].key());
    assert_eq!(received[0].body, received[1].body);
}

fn second_lease() -> Duration {
    sink(None, &[], LONG).relay_config().lease_duration
}

#[tokio::test]
async fn an_attempt_may_take_forever() {
    let (_receiver, base) = Receiver::start().await;
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::with_system_clock());
    enqueue(&*store, &[("m1".into(), "events")]);
    let sink = sink(Some(format!("{base}/status/200")), &[], Duration::MAX);
    assert_eq!(sink.relay_config().lease_duration, Duration::MAX);
    let report = relay(&store, sink).tick_once().await.unwrap();
    assert_eq!(report.dispatched, 1);
}

#[test]
fn unusable_urls_are_refused_without_repeating_them() {
    for url in [
        "",
        "example.com/hook",
        "ftp://user:secret@example.com",
        "http://user:secret@",
    ] {
        let config = HttpOutboxConfig {
            default_url: Some(url.into()),
            ..HttpOutboxConfig::default()
        };
        let error = HttpOutboxSink::new(config).err().expect(url).to_string();
        assert!(!error.contains("secret"), "{error}");
    }
}
