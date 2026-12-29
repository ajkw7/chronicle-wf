//! How workers cope with slow, stuck and broken code, and what becomes of related work when a
//! workflow closes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chronicle_core::{
    EventPayload, HistoryEvent, ManualClock, RetryPolicy, StartWorkflowRequest, SystemClock,
    TimeoutType, WorkflowError, WorkflowExecutionRecord, WorkflowIdReusePolicy, WorkflowStatus,
};
use chronicle_engine::{ActivityRegistry, Engine, Worker, WorkerConfig, WorkflowRegistry};
use chronicle_sdk::{ActivityContext, ActivityOptions, ChildWorkflowOptions, WorkflowContext};
use chronicle_storage::{MemoryStore, WalStore, WorkflowStore};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

const LEASE: Duration = Duration::from_millis(200);

fn start(store: &Arc<dyn WorkflowStore>, id: &str, workflow_type: &str) {
    store
        .start_workflow(StartWorkflowRequest {
            workflow_id: id.into(),
            workflow_type: workflow_type.into(),
            task_queue: "q".into(),
            input: json!({}),
            retry_policy: RetryPolicy::default(),
            id_reuse_policy: WorkflowIdReusePolicy::TerminateExisting,
            search_attributes: Default::default(),
            seed: Some(1),
        })
        .unwrap();
}

fn describe(store: &Arc<dyn WorkflowStore>, id: &str) -> WorkflowExecutionRecord {
    store.get_workflow(&id.into()).unwrap().unwrap()
}

fn history(store: &Arc<dyn WorkflowStore>, id: &str) -> Vec<HistoryEvent> {
    store.get_history(&id.into()).unwrap().unwrap()
}

fn count(events: &[HistoryEvent], matches: impl Fn(&EventPayload) -> bool) -> usize {
    events.iter().filter(|e| matches(&e.payload)).count()
}

fn worker(
    store: &Arc<dyn WorkflowStore>,
    workflows: WorkflowRegistry,
    activities: ActivityRegistry,
) -> Worker {
    let mut config = WorkerConfig::new("w", "q");
    config.lease_duration = LEASE;
    Worker::new(
        store.clone(),
        Arc::new(workflows),
        Arc::new(activities),
        config,
    )
}

fn manual_store() -> (ManualClock, Arc<dyn WorkflowStore>) {
    let clock = ManualClock::epoch();
    let store = Arc::new(MemoryStore::new(clock.arc()));
    (clock, store)
}

/// Runs a workflow made of one activity on a live engine until the workflow has closed.
async fn run_activity(
    options: ActivityOptions,
    activities: ActivityRegistry,
) -> (WorkflowExecutionRecord, Vec<HistoryEvent>) {
    let clock = SystemClock::new();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.clone()));
    let mut workflows = WorkflowRegistry::new();
    workflows.register("t", move |ctx: WorkflowContext, _: Value| {
        let options = options.clone();
        async move { ctx.activity_with_options(options).await }
    });
    let mut engine = Engine::new(store.clone(), clock);
    engine.spawn_scheduler();
    engine.spawn_worker(worker(&store, workflows, activities));
    start(&store, "wf", "t");
    wait_until(|| describe(&store, "wf").status.is_terminal()).await;
    engine.shutdown().await;
    (describe(&store, "wf"), history(&store, "wf"))
}

async fn wait_until(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition not met in time");
}

fn timeouts(events: &[HistoryEvent]) -> Vec<TimeoutType> {
    let timeout = |e: &HistoryEvent| match e.payload {
        EventPayload::ActivityTaskTimedOut { timeout_type, .. } => Some(timeout_type),
        _ => None,
    };
    events.iter().filter_map(timeout).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_activity_may_run_for_longer_than_its_lease() {
    let runs = Arc::new(AtomicUsize::new(0));
    let mut activities = ActivityRegistry::new();
    let counter = runs.clone();
    activities.register("slow", move |_: ActivityContext, _: Value| {
        counter.fetch_add(1, Ordering::SeqCst);
        async {
            tokio::time::sleep(LEASE * 4).await;
            Ok(json!("done"))
        }
    });
    let options =
        ActivityOptions::new("slow", json!({})).start_to_close_timeout(Duration::from_secs(60));
    let (exec, events) = run_activity(options, activities).await;
    assert_eq!(exec.output, Some(json!("done")), "{events:#?}");
    assert_eq!(timeouts(&events), []);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn start_to_close_ends_an_activity_that_keeps_heartbeating() {
    let last_beat = Arc::new(AtomicUsize::new(0));
    let beats = last_beat.clone();
    let mut activities = ActivityRegistry::new();
    activities.register("endless", move |ctx: ActivityContext, _: Value| {
        let beats = beats.clone();
        async move {
            loop {
                ctx.heartbeat(None).await;
                beats.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    });
    let options = ActivityOptions::new("endless", json!({}))
        .start_to_close_timeout(LEASE * 2)
        .retry_policy(RetryPolicy::no_retry());
    let (exec, events) = run_activity(options, activities).await;
    assert_eq!(exec.status, WorkflowStatus::Failed);
    assert_eq!(timeouts(&events), [TimeoutType::StartToClose]);
    // The engine has shut down, so the activity was stopped rather than waited for.
    let beats = last_beat.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(last_beat.load(Ordering::SeqCst), beats);
}

#[tokio::test(flavor = "multi_thread")]
async fn renewing_the_lease_does_not_count_as_a_heartbeat() {
    let mut activities = ActivityRegistry::new();
    activities.register("silent", |_: ActivityContext, _: Value| {
        std::future::pending()
    });
    let options = ActivityOptions::new("silent", json!({}))
        .heartbeat_timeout(LEASE * 2)
        .retry_policy(RetryPolicy::no_retry());
    let (_, events) = run_activity(options, activities).await;
    assert_eq!(timeouts(&events), [TimeoutType::Heartbeat]);
}

#[test]
fn a_dead_worker_is_noticed_when_its_lease_ends() {
    let (clock, store) = manual_store();
    let mut workflows = WorkflowRegistry::new();
    workflows.register("t", |ctx: WorkflowContext, _: Value| async move {
        let options =
            ActivityOptions::new("a", json!({})).start_to_close_timeout(Duration::from_secs(3600));
        ctx.activity_with_options(options).await
    });
    start(&store, "wf", "t");
    worker(&store, workflows, ActivityRegistry::new())
        .poll_and_process_one_workflow_task()
        .unwrap();
    let lease = Duration::from_secs(30);
    let task = store
        .poll_activity_task(&"q".into(), "dead", lease)
        .unwrap()
        .unwrap();
    clock.advance(Duration::from_secs(29));
    store
        .renew_activity_lease(&task.token, "dead", lease)
        .unwrap();
    clock.advance(Duration::from_secs(29));
    assert_eq!(
        store
            .reclaim_expired_leases()
            .unwrap()
            .activity_tasks_retried,
        0
    );
    clock.advance(Duration::from_secs(1));
    assert!(
        store
            .renew_activity_lease(&task.token, "dead", lease)
            .is_err()
    );
    assert_eq!(
        store
            .reclaim_expired_leases()
            .unwrap()
            .activity_tasks_retried,
        1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_activity_is_retried() {
    let mut activities = ActivityRegistry::new();
    activities.register("flaky", |ctx: ActivityContext, _: Value| async move {
        assert!(ctx.attempt > 1, "first attempt");
        Ok(json!(ctx.attempt))
    });
    let (exec, events) = run_activity(ActivityOptions::new("flaky", json!({})), activities).await;
    assert_eq!(exec.output, Some(json!(2)));
    let recorded = |e: &EventPayload| {
        matches!(e, EventPayload::ActivityTaskFailed { error_type, message, .. }
            if error_type == "ActivityPanicked" && message == "first attempt")
    };
    assert_eq!(count(&events, recorded), 1, "{events:#?}");
}

/// Workflow "t" runs activity "new" with a single attempt.
fn runs_new(schedule_to_close: Option<Duration>) -> WorkflowRegistry {
    let mut workflows = WorkflowRegistry::new();
    workflows.register("t", move |ctx: WorkflowContext, _: Value| async move {
        let mut options =
            ActivityOptions::new("new", json!({})).retry_policy(RetryPolicy::no_retry());
        if let Some(timeout) = schedule_to_close {
            options = options.schedule_to_close_timeout(timeout);
        }
        ctx.activity_with_options(options).await
    });
    workflows
}

#[tokio::test]
async fn an_activity_waits_for_a_worker_that_knows_it() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::epoch();
    let stores: [Arc<dyn WorkflowStore>; 2] = [
        Arc::new(MemoryStore::new(clock.arc())),
        Arc::new(WalStore::open(dir.path(), clock.arc()).unwrap()),
    ];
    for store in stores {
        let mut workflows = runs_new(None);
        workflows.register("old", |ctx: WorkflowContext, _: Value| async move {
            ctx.activity("old", json!({})).await
        });
        let mut activities = ActivityRegistry::new();
        activities.register("old", |_: ActivityContext, _: Value| async {
            Ok(json!("old"))
        });
        let old = worker(&store, workflows, activities);
        start(&store, "new", "t");
        drain(&old);
        clock.advance(Duration::from_secs(1));
        start(&store, "old", "old");
        drain(&old);

        // The activity ahead in the queue neither stops the old worker nor suffers from it.
        let before = history(&store, "new");
        assert!(old.poll_and_process_one_activity_task().await.unwrap());
        for _ in 0..5 {
            assert!(!old.poll_and_process_one_activity_task().await.unwrap());
            clock.advance(Duration::from_secs(60));
            store.reclaim_expired_leases().unwrap();
        }
        drain(&old);
        assert_eq!(describe(&store, "old").output, Some(json!("old")));
        assert_eq!(history(&store, "new"), before);
        assert!(store.list_dlq(true).unwrap().is_empty());
        assert_eq!(store.queue_stats().unwrap().activity_tasks_pending, 1);

        let mut activities = ActivityRegistry::new();
        activities.register("new", |ctx: ActivityContext, _: Value| async move {
            Ok(json!(ctx.attempt))
        });
        let new = worker(&store, runs_new(None), activities);
        assert!(new.poll_and_process_one_activity_task().await.unwrap());
        drain(&new);
        assert_eq!(describe(&store, "new").output, Some(json!(1)));
    }
}

#[tokio::test]
async fn an_activity_that_no_worker_knows_fails_at_its_deadline() {
    let (clock, store) = manual_store();
    let worker = worker(
        &store,
        runs_new(Some(Duration::from_secs(60))),
        ActivityRegistry::new(),
    );
    start(&store, "wf", "t");
    drain(&worker);
    clock.advance(Duration::from_secs(59));
    assert!(!worker.poll_and_process_one_activity_task().await.unwrap());
    store.reclaim_expired_leases().unwrap();
    assert_eq!(describe(&store, "wf").status, WorkflowStatus::Running);
    clock.advance(Duration::from_secs(1));
    store.reclaim_expired_leases().unwrap();
    drain(&worker);
    assert_eq!(
        timeouts(&history(&store, "wf")),
        [TimeoutType::ScheduleToClose]
    );
    assert_eq!(describe(&store, "wf").status, WorkflowStatus::Failed);
    let dlq = store.list_dlq(false).unwrap();
    let mut subjects: Vec<_> = dlq.iter().map(|e| e.subject.as_str()).collect();
    subjects.sort();
    assert_eq!(subjects, ["new", "t"]);
}

#[test]
fn a_panicking_workflow_is_retried_ever_more_slowly_until_it_is_fixed() {
    let (clock, store) = manual_store();
    let broken = Arc::new(AtomicBool::new(true));
    let mut workflows = WorkflowRegistry::new();
    let is_broken = broken.clone();
    workflows.register("t", move |_: WorkflowContext, _: Value| {
        let is_broken = is_broken.clone();
        async move {
            assert!(!is_broken.load(Ordering::SeqCst), "bug");
            Ok(json!("fixed"))
        }
    });
    let worker = worker(&store, workflows, ActivityRegistry::new());
    start(&store, "wf", "t");

    let mut delays = Vec::new();
    for _ in 0..14 {
        assert!(worker.poll_and_process_one_workflow_task().unwrap());
        let mut waited = 0;
        while store
            .poll_workflow_task(&"q".into(), "probe", Duration::ZERO)
            .unwrap()
            .is_none()
        {
            clock.advance(Duration::from_millis(50));
            waited += 50;
        }
        // Hand the task back without a further delay.
        store.reclaim_expired_leases().unwrap();
        delays.push(waited);
    }
    // The probe counts as an attempt as well, hence the factor of four.
    assert_eq!(delays[..6], [50, 200, 800, 3200, 12_800, 51_200]);
    assert!(delays[6..].iter().all(|d| *d == 60_000), "{delays:?}");
    let failed = |e: &EventPayload| {
        matches!(e, EventPayload::WorkflowTaskFailed { message, .. }
            if message == "workflow panicked: bug")
    };
    assert_eq!(count(&history(&store, "wf"), failed), 14);

    broken.store(false, Ordering::SeqCst);
    assert!(worker.poll_and_process_one_workflow_task().unwrap());
    assert_eq!(describe(&store, "wf").output, Some(json!("fixed")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_activity_does_not_hold_up_workflow_tasks() {
    let clock = SystemClock::new();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.clone()));
    let mut workflows = WorkflowRegistry::new();
    workflows.register("long", |ctx: WorkflowContext, _: Value| async move {
        ctx.activity("long", json!({})).await
    });
    workflows.register("quick", |_: WorkflowContext, _: Value| async {
        Ok(json!(1))
    });
    let release = Arc::new(AtomicBool::new(false));
    let running = Arc::new(AtomicBool::new(false));
    let mut activities = ActivityRegistry::new();
    let (released, is_running) = (release.clone(), running.clone());
    activities.register("long", move |_: ActivityContext, _: Value| {
        let (released, is_running) = (released.clone(), is_running.clone());
        async move {
            is_running.store(true, Ordering::SeqCst);
            // Blocks its thread, as careless activities do.
            while !released.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(json!(1))
        }
    });
    let mut engine = Engine::new(store.clone(), clock);
    engine.spawn_worker(worker(&store, workflows, activities));
    start(&store, "long", "long");
    wait_until(|| running.load(Ordering::SeqCst)).await;
    start(&store, "quick", "quick");
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !describe(&store, "quick").status.is_terminal() && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let status = describe(&store, "quick").status;
    release.store(true, Ordering::SeqCst);
    engine.shutdown().await;
    assert_eq!(status, WorkflowStatus::Completed);
    // Shutting down waited for the activity.
    assert_eq!(
        count(&history(&store, "long"), |e| {
            matches!(e, EventPayload::ActivityTaskCompleted { .. })
        }),
        1
    );
}

/// A parent that returns the error of its child, "child", which waits until it is cancelled.
fn family() -> WorkflowRegistry {
    let mut workflows = WorkflowRegistry::new();
    workflows.register("parent", |ctx: WorkflowContext, _: Value| async move {
        let child = ChildWorkflowOptions::new("child", "child", json!({}));
        match ctx.child_workflow(child).await {
            Ok(_) => Err(WorkflowError::new("Unexpected", "child completed")),
            Err(err) => Ok(json!(err.error_type)),
        }
    });
    workflows.register("child", |ctx: WorkflowContext, _: Value| async move {
        ctx.cancel_requested().await;
        Err(WorkflowError::new("WorkflowCanceled", "as requested"))
    });
    workflows
}

fn drain(worker: &Worker) {
    while worker.poll_and_process_one_workflow_task().unwrap() {}
}

#[test]
fn a_parent_learns_that_its_child_was_cancelled() {
    let (_, store) = manual_store();
    let worker = worker(&store, family(), ActivityRegistry::new());
    start(&store, "parent", "parent");
    drain(&worker);
    assert_eq!(describe(&store, "parent").status, WorkflowStatus::Running);
    store
        .request_cancel_workflow(&"child".into(), "stop".into())
        .unwrap();
    drain(&worker);
    assert_eq!(describe(&store, "child").status, WorkflowStatus::Canceled);
    assert_eq!(
        describe(&store, "parent").output,
        Some(json!("ChildWorkflowCanceled"))
    );
}

#[test]
fn a_parent_learns_that_its_child_was_terminated() {
    let (_, store) = manual_store();
    let worker = worker(&store, family(), ActivityRegistry::new());
    start(&store, "parent", "parent");
    drain(&worker);
    start(&store, "child", "child");
    drain(&worker);
    assert_eq!(
        describe(&store, "parent").output,
        Some(json!("ChildWorkflowTerminated"))
    );

    // A parent that has closed is left alone.
    let closed = history(&store, "parent");
    start(&store, "child", "child");
    assert_eq!(history(&store, "parent").len(), closed.len());
}

#[tokio::test]
async fn activities_of_a_closed_run_are_dropped() {
    let (_, store) = manual_store();
    let mut workflows = WorkflowRegistry::new();
    workflows.register("t", |ctx: WorkflowContext, _: Value| async move {
        let activity = Box::pin(ctx.activity("a", json!({})));
        let signal = Box::pin(ctx.next_signal("done"));
        chronicle_sdk::select_first(activity, signal).await;
        Ok(json!(1))
    });
    let mut activities = ActivityRegistry::new();
    activities.register("a", |_: ActivityContext, _: Value| async { Ok(json!(1)) });
    let worker = worker(&store, workflows, activities);

    start(&store, "waiting", "t");
    drain(&worker);
    store
        .signal_workflow(&"waiting".into(), "done".into(), json!(1))
        .unwrap();
    drain(&worker);
    assert_eq!(
        describe(&store, "waiting").status,
        WorkflowStatus::Completed
    );
    assert!(!worker.poll_and_process_one_activity_task().await.unwrap());
}

#[tokio::test]
async fn a_lease_may_be_endless() {
    for lease in [
        Duration::MAX,
        Duration::MAX - Duration::from_secs(1),
        Duration::MAX / 2,
    ] {
        let (_, store) = manual_store();
        let mut workflows = WorkflowRegistry::new();
        workflows.register("t", |ctx: WorkflowContext, _: Value| async move {
            let options =
                ActivityOptions::new("a", json!({})).start_to_close_timeout(Duration::MAX);
            ctx.activity_with_options(options).await
        });
        let mut activities = ActivityRegistry::new();
        activities.register("a", |_: ActivityContext, _: Value| async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(json!("done"))
        });
        let mut config = WorkerConfig::new("w", "q");
        config.lease_duration = lease;
        let worker = Worker::new(
            store.clone(),
            Arc::new(workflows),
            Arc::new(activities),
            config,
        );
        start(&store, "wf", "t");
        assert!(worker.poll_and_process_one_workflow_task().unwrap());
        assert!(worker.poll_and_process_one_activity_task().await.unwrap());
        assert!(worker.poll_and_process_one_workflow_task().unwrap());
        assert_eq!(
            describe(&store, "wf").output,
            Some(json!("done")),
            "{lease:?}"
        );
    }
}

fn too_deep() -> Value {
    (0..200).fold(json!(1), |inner, _| json!([inner]))
}

#[test]
fn a_turn_with_a_payload_that_is_nested_too_deeply_is_recorded_as_failed() {
    let (clock, store) = manual_store();
    let mut workflows = WorkflowRegistry::new();
    workflows.register(
        "t",
        |_: WorkflowContext, _: Value| async move { Ok(too_deep()) },
    );
    let broken = worker(&store, workflows, ActivityRegistry::new());
    start(&store, "wf", "t");
    assert!(broken.poll_and_process_one_workflow_task().unwrap());
    let refused = |e: &EventPayload| {
        matches!(e, EventPayload::WorkflowTaskFailed { message, .. }
            if message.contains("levels deep"))
    };
    assert_eq!(count(&history(&store, "wf"), refused), 1);

    // It is not repeated at once, and goes on when the workflow has been corrected.
    assert!(!broken.poll_and_process_one_workflow_task().unwrap());
    clock.advance(Duration::from_secs(1));
    let mut workflows = WorkflowRegistry::new();
    workflows.register(
        "t",
        |_: WorkflowContext, _: Value| async move { Ok(json!(1)) },
    );
    drain(&worker(&store, workflows, ActivityRegistry::new()));
    assert_eq!(describe(&store, "wf").output, Some(json!(1)));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_activity_output_that_is_nested_too_deeply_fails_the_activity() {
    let mut activities = ActivityRegistry::new();
    activities.register("deep", |ctx: ActivityContext, _: Value| async move {
        ctx.heartbeat(Some(too_deep())).await;
        Ok(too_deep())
    });
    let (exec, events) = run_activity(ActivityOptions::new("deep", json!({})), activities).await;
    assert_eq!(exec.status, WorkflowStatus::Failed);
    let failed = |e: &EventPayload| {
        matches!(e, EventPayload::ActivityTaskFailed { error_type, .. }
            if error_type == "InvalidOutput")
    };
    assert_eq!(count(&events, failed), 1, "{events:#?}");
}
