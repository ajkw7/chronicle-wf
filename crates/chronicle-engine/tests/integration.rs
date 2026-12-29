#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chronicle_core::{
    ActivityError, EventPayload, ManualClock, OutboxStatus, RetryPolicy, StartWorkflowRequest,
    TaskQueue, WorkflowError, WorkflowId, WorkflowIdReusePolicy, WorkflowStatus,
};
use chronicle_engine::{
    ActivityRegistry, InMemoryOutboxSink, OutboxRelay, OutboxRelayConfig, TimerAndLeaseService,
    Worker, WorkerConfig, WorkflowClient, WorkflowRegistry,
};
use chronicle_sdk::{
    ActivityContext, ActivityOptions, ChildWorkflowOptions, HistoryReplayer, Saga, WorkflowContext,
    select_first,
};
use chronicle_storage::{MemoryStore, WalStore, WorkflowStore};
use futures_util::future::Either;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn start_req(wf_id: &str, wf_type: &str, queue: &str, input: Value) -> StartWorkflowRequest {
    StartWorkflowRequest {
        workflow_id: WorkflowId::from(wf_id),
        workflow_type: wf_type.into(),
        task_queue: TaskQueue::from(queue),
        input,
        retry_policy: RetryPolicy::default(),
        id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
        search_attributes: BTreeMap::new(),
        seed: Some(12345),
    }
}

async fn pump(
    workers: &[Worker],
    sched: &TimerAndLeaseService,
    clock: &ManualClock,
    max_steps: usize,
) {
    for _ in 0..max_steps {
        let mut progressed = false;
        let report = sched.tick_once().unwrap();
        if report.timers_fired > 0
            || report.leases.workflow_tasks_reclaimed > 0
            || report.leases.activity_tasks_retried > 0
            || report.leases.activity_tasks_timed_out_terminal > 0
        {
            progressed = true;
        }
        for w in workers {
            if w.poll_and_process_one_workflow_task().unwrap() {
                progressed = true;
            }
            if w.poll_and_process_one_activity_task().await.unwrap() {
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
        let _ = clock;
    }
}

#[tokio::test]
async fn deterministic_replay_side_effects_uuid_and_version_markers() {
    let clock = ManualClock::epoch();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
    let side_effect_calls = Arc::new(AtomicUsize::new(0));
    let se_clone = Arc::clone(&side_effect_calls);

    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register("det_wf", move |ctx: WorkflowContext, _input: Value| {
        let se = Arc::clone(&se_clone);
        async move {
            let ver = ctx.get_version("feature_x", 1, 2)?;
            let id = ctx.new_uuid().to_string();
            let val = ctx.side_effect(|| {
                se.fetch_add(1, Ordering::SeqCst);
                42u64
            })?;
            let res = ctx.activity("echo", json!({ "v": val })).await?;
            Ok(json!({ "ver": ver, "uuid": id, "echo": res }))
        }
    });
    let wf_reg = Arc::new(wf_reg);

    let mut act_reg = ActivityRegistry::new();
    act_reg.register("echo", |_ctx: ActivityContext, input: Value| async move {
        Ok(input)
    });
    let act_reg = Arc::new(act_reg);

    let worker = Worker::new(
        Arc::clone(&store),
        Arc::clone(&wf_reg),
        Arc::clone(&act_reg),
        WorkerConfig::new("w1", "main"),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    let client = WorkflowClient::new(Arc::clone(&store));
    let wf_id = WorkflowId::from("wf-det");
    client
        .start_workflow(start_req("wf-det", "det_wf", "main", json!({})))
        .unwrap();

    pump(&[worker], &sched, &clock, 16).await;

    let exec = store.get_workflow(&wf_id).unwrap().unwrap();
    assert_eq!(exec.status, WorkflowStatus::Completed);
    // Side effect ran only ONCE even though workflow replayed after echo activity completed.
    assert_eq!(side_effect_calls.load(Ordering::SeqCst), 1);

    let history = store.get_history(&wf_id).unwrap().unwrap();
    let def = wf_reg.get("det_wf").unwrap();
    HistoryReplayer::verify_history(&def, wf_id.clone(), exec.run_id.clone(), &history).unwrap();

    // A modified workflow that swaps the first command must fail determinism verification.
    let mut bad_reg = WorkflowRegistry::new();
    bad_reg.register("det_wf", |ctx: WorkflowContext, _input: Value| async move {
        let _ = ctx.activity("different_activity", json!({})).await?;
        Ok(json!({}))
    });
    let bad_def = bad_reg.get("det_wf").unwrap();
    assert!(HistoryReplayer::verify_history(&bad_def, wf_id, exec.run_id, &history).is_err());
}

#[tokio::test]
async fn durable_timer_and_signal_race_both_branches() {
    let clock = ManualClock::epoch();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register("race", |ctx: WorkflowContext, _input: Value| async move {
        let sig = Box::pin(ctx.next_signal("approve"));
        let timer = Box::pin(ctx.sleep_named("deadline", Duration::from_secs(86_400)));
        match select_first(sig, timer).await {
            Either::Left(payload) => {
                ctx.cancel_timer("deadline")?;
                Ok(json!({ "winner": "signal", "payload": payload }))
            }
            Either::Right(_) => Ok(json!({ "winner": "timer" })),
        }
    });
    let wf_reg = Arc::new(wf_reg);
    let act_reg = Arc::new(ActivityRegistry::new());
    let worker = Worker::new(
        Arc::clone(&store),
        wf_reg,
        act_reg,
        WorkerConfig::new("w1", "main"),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    let client = WorkflowClient::new(Arc::clone(&store));

    // Branch 1: signal wins and cancels the timer.
    client
        .start_workflow(start_req("race-sig", "race", "main", json!({})))
        .unwrap();
    worker.poll_and_process_one_workflow_task().unwrap();
    client
        .signal_workflow(
            &WorkflowId::from("race-sig"),
            "approve",
            json!({"by": "bob"}),
        )
        .unwrap();
    pump(std::slice::from_ref(&worker), &sched, &clock, 8).await;
    let exec1 = store
        .get_workflow(&WorkflowId::from("race-sig"))
        .unwrap()
        .unwrap();
    assert_eq!(exec1.status, WorkflowStatus::Completed);
    assert_eq!(exec1.output.unwrap()["winner"], "signal");
    let h1 = store
        .get_history(&WorkflowId::from("race-sig"))
        .unwrap()
        .unwrap();
    assert!(
        h1.iter()
            .any(|e| matches!(e.payload, EventPayload::TimerCanceled { .. }))
    );

    // Branch 2: 24-hour timer fires instantaneously when clock advances.
    client
        .start_workflow(start_req("race-tmr", "race", "main", json!({})))
        .unwrap();
    worker.poll_and_process_one_workflow_task().unwrap();
    clock.advance(Duration::from_secs(86_400));
    pump(&[worker], &sched, &clock, 8).await;
    let exec2 = store
        .get_workflow(&WorkflowId::from("race-tmr"))
        .unwrap()
        .unwrap();
    assert_eq!(exec2.status, WorkflowStatus::Completed);
    assert_eq!(exec2.output.unwrap()["winner"], "timer");
}

#[tokio::test]
async fn wal_crash_recovery_resumes_without_rerunning_completed_activity() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::epoch();
    let step1_runs = Arc::new(AtomicUsize::new(0));
    let step2_runs = Arc::new(AtomicUsize::new(0));
    let s1 = Arc::clone(&step1_runs);
    let s2 = Arc::clone(&step2_runs);

    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register(
        "two_step",
        |ctx: WorkflowContext, _input: Value| async move {
            let a = ctx.activity("step1", json!({})).await?;
            let b = ctx.activity("step2", json!({ "from_a": a })).await?;
            Ok(b)
        },
    );
    let wf_reg = Arc::new(wf_reg);

    let mut act_reg = ActivityRegistry::new();
    act_reg.register("step1", move |_ctx: ActivityContext, _input: Value| {
        let s1 = Arc::clone(&s1);
        async move {
            s1.fetch_add(1, Ordering::SeqCst);
            Ok(json!({ "s1": "done" }))
        }
    });
    act_reg.register("step2", move |_ctx: ActivityContext, input: Value| {
        let s2 = Arc::clone(&s2);
        async move {
            s2.fetch_add(1, Ordering::SeqCst);
            Ok(json!({ "s2": "done", "prev": input }))
        }
    });
    let act_reg = Arc::new(act_reg);

    let wf_id = WorkflowId::from("crash-wf");
    {
        let store: Arc<dyn WorkflowStore> =
            Arc::new(WalStore::open(dir.path(), clock.arc()).unwrap());
        store
            .start_workflow(start_req("crash-wf", "two_step", "main", json!({})))
            .unwrap();
        let worker = Worker::new(
            Arc::clone(&store),
            Arc::clone(&wf_reg),
            Arc::clone(&act_reg),
            WorkerConfig::new("w1", "main"),
        );
        worker.poll_and_process_one_workflow_task().unwrap();
        assert!(worker.poll_and_process_one_activity_task().await.unwrap());
        // Drop worker and WAL store to simulate process crash right after step1 completes.
    }

    let store: Arc<dyn WorkflowStore> = Arc::new(WalStore::open(dir.path(), clock.arc()).unwrap());
    let worker = Worker::new(
        Arc::clone(&store),
        wf_reg,
        act_reg,
        WorkerConfig::new("w2", "main"),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    pump(&[worker], &sched, &clock, 16).await;

    let exec = store.get_workflow(&wf_id).unwrap().unwrap();
    assert_eq!(exec.status, WorkflowStatus::Completed);
    assert_eq!(step1_runs.load(Ordering::SeqCst), 1);
    assert_eq!(step2_runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn saga_lifo_compensations_and_dlq_on_terminal_failure() {
    let clock = ManualClock::epoch();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
    let comp_order = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let co1 = Arc::clone(&comp_order);
    let co2 = Arc::clone(&comp_order);

    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register(
        "saga_wf",
        |ctx: WorkflowContext, _input: Value| async move {
            let mut saga = Saga::new(ctx.clone());
            ctx.activity("op_a", json!({})).await?;
            saga.add_compensation("undo_a", "undo_a", json!({}))?;
            ctx.activity("op_b", json!({})).await?;
            saga.add_compensation("undo_b", "undo_b", json!({}))?;
            let no_retry = RetryPolicy::no_retry();
            let opts = ActivityOptions::new("op_c_fail", json!({})).retry_policy(no_retry);
            if ctx.activity_with_options(opts).await.is_err() {
                let report = saga.compensate().await;
                return Err(WorkflowError::new(
                    "SagaRolledBack",
                    format!("compensated={}", report.executed.len()),
                ));
            }
            Ok(json!({ "ok": true }))
        },
    );
    let mut act_reg = ActivityRegistry::new();
    act_reg.register("op_a", |_c, _| async { Ok(json!(1)) });
    act_reg.register("op_b", |_c, _| async { Ok(json!(2)) });
    act_reg.register("op_c_fail", |_c, _| async {
        Err(ActivityError::non_retryable("Boom", "permanent failure"))
    });
    act_reg.register("undo_a", move |_c, _| {
        let co = Arc::clone(&co1);
        async move {
            co.lock().unwrap().push("undo_a".into());
            Ok(json!("undone_a"))
        }
    });
    act_reg.register("undo_b", move |_c, _| {
        let co = Arc::clone(&co2);
        async move {
            co.lock().unwrap().push("undo_b".into());
            Ok(json!("undone_b"))
        }
    });

    let worker = Worker::new(
        Arc::clone(&store),
        Arc::new(wf_reg),
        Arc::new(act_reg),
        WorkerConfig::new("w1", "main"),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    store
        .start_workflow(start_req("saga-1", "saga_wf", "main", json!({})))
        .unwrap();

    pump(&[worker], &sched, &clock, 32).await;

    let exec = store
        .get_workflow(&WorkflowId::from("saga-1"))
        .unwrap()
        .unwrap();
    assert_eq!(exec.status, WorkflowStatus::Failed);
    // Strict LIFO order: undo_b runs before undo_a.
    assert_eq!(*comp_order.lock().unwrap(), vec!["undo_b", "undo_a"]);
    // Both op_c_fail activity and saga_wf failure are recorded in the DLQ.
    let dlq = store.list_dlq(true).unwrap();
    assert!(dlq.iter().any(|e| e.subject == "op_c_fail"));
    assert!(dlq.iter().any(|e| e.subject == "saga_wf"));
}

#[tokio::test]
async fn transactional_outbox_retry_dlq_and_redrive() {
    let clock = ManualClock::epoch();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register(
        "outbox_wf",
        |ctx: WorkflowContext, _input: Value| async move {
            ctx.emit_outbox("events", "k1", json!({ "hello": "world" }))?;
            Ok(json!({ "done": true }))
        },
    );
    let worker = Worker::new(
        Arc::clone(&store),
        Arc::new(wf_reg),
        Arc::new(ActivityRegistry::new()),
        WorkerConfig::new("w1", "main"),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    store
        .start_workflow(start_req("ob-wf", "outbox_wf", "main", json!({})))
        .unwrap();
    pump(&[worker], &sched, &clock, 8).await;

    let sink = Arc::new(InMemoryOutboxSink::new());
    sink.set_failures(2);
    let relay = OutboxRelay::new(
        Arc::clone(&store),
        sink.clone(),
        OutboxRelayConfig {
            batch_size: 10,
            lease_duration: Duration::from_secs(5),
            poll_interval: Duration::from_millis(10),
            retry_policy: RetryPolicy {
                initial_interval_ms: 100,
                backoff_coefficient: 2.0,
                maximum_interval_ms: 500,
                maximum_attempts: 2,
                non_retryable_errors: Vec::new(),
                jitter_ratio: 0.0,
            },
        },
    );

    // Attempt 1 fails -> retried after backoff.
    let r1 = relay.tick_once().await.unwrap();
    assert_eq!(r1.failed, 1);
    assert_eq!(
        store.list_outbox().unwrap()[0].status,
        OutboxStatus::Pending
    );

    // Attempt 2 fails -> dead-lettered into DLQ.
    clock.advance(Duration::from_millis(200));
    let r2 = relay.tick_once().await.unwrap();
    assert_eq!(r2.failed, 1);
    assert_eq!(
        store.list_outbox().unwrap()[0].status,
        OutboxStatus::DeadLettered
    );
    let dlq = store.list_dlq(false).unwrap();
    assert_eq!(dlq.len(), 1);

    // Redrive from DLQ once downstream sink recovers.
    store.redrive_dlq_entry(&dlq[0].id).unwrap();
    let r3 = relay.tick_once().await.unwrap();
    assert_eq!(r3.dispatched, 1);
    assert_eq!(sink.delivered().len(), 1);
    assert_eq!(
        store.list_outbox().unwrap()[0].status,
        OutboxStatus::Dispatched
    );
}

#[tokio::test]
async fn activity_lease_timeout_reclamation_and_child_workflow() {
    let clock = ManualClock::epoch();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register("parent", |ctx: WorkflowContext, _input: Value| async move {
        let res = ctx
            .child_workflow(ChildWorkflowOptions::new(
                "child-1",
                "child",
                json!({ "n": 21 }),
            ))
            .await?;
        Ok(json!({ "child_result": res }))
    });
    wf_reg.register("child", |_ctx: WorkflowContext, input: Value| async move {
        let n = input.get("n").and_then(Value::as_u64).unwrap_or(0);
        Ok(json!(n * 2))
    });
    let worker = Worker::new(
        Arc::clone(&store),
        Arc::new(wf_reg),
        Arc::new(ActivityRegistry::new()),
        WorkerConfig::new("w1", "main"),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    store
        .start_workflow(start_req("parent-1", "parent", "main", json!({})))
        .unwrap();
    pump(&[worker], &sched, &clock, 16).await;
    let exec = store
        .get_workflow(&WorkflowId::from("parent-1"))
        .unwrap()
        .unwrap();
    assert_eq!(exec.status, WorkflowStatus::Completed);
    assert_eq!(exec.output.unwrap()["child_result"], 42);

    // Verify expired activity lease gets reclaimed and retried.
    let mut wf_reg2 = WorkflowRegistry::new();
    wf_reg2.register(
        "slow_wf",
        |ctx: WorkflowContext, _input: Value| async move {
            ctx.activity_with_options(
                ActivityOptions::new("slow", json!({}))
                    .start_to_close_timeout(Duration::from_secs(5))
                    .retry_policy(RetryPolicy {
                        initial_interval_ms: 0,
                        backoff_coefficient: 1.0,
                        maximum_interval_ms: 0,
                        maximum_attempts: 2,
                        non_retryable_errors: Vec::new(),
                        jitter_ratio: 0.0,
                    }),
            )
            .await
        },
    );
    let worker2 = Worker::new(
        Arc::clone(&store),
        Arc::new(wf_reg2),
        Arc::new(ActivityRegistry::new()),
        WorkerConfig::new("w2", "slow_q"),
    );
    store
        .start_workflow(start_req("slow-1", "slow_wf", "slow_q", json!({})))
        .unwrap();
    worker2.poll_and_process_one_workflow_task().unwrap();
    let polled = store
        .poll_activity_task(
            &TaskQueue::from("slow_q"),
            "dead-worker",
            Duration::from_secs(5),
        )
        .unwrap()
        .unwrap();
    assert_eq!(polled.attempt, 1);

    clock.advance(Duration::from_secs(6));
    let reclaimed = store.reclaim_expired_leases().unwrap();
    assert_eq!(reclaimed.activity_tasks_retried, 1);

    let retried = store
        .poll_activity_task(
            &TaskQueue::from("slow_q"),
            "alive-worker",
            Duration::from_secs(5),
        )
        .unwrap()
        .unwrap();
    assert_eq!(retried.attempt, 2);
}

#[tokio::test]
async fn continue_as_new_chains_fresh_run() {
    let clock = ManualClock::epoch();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register("counter", |ctx: WorkflowContext, input: Value| async move {
        let count = input.get("count").and_then(Value::as_u64).unwrap_or(0);
        if count < 2 {
            ctx.continue_as_new(json!({ "count": count + 1 }))?;
            return Ok(json!(null));
        }
        Ok(json!({ "final_count": count }))
    });
    let worker = Worker::new(
        Arc::clone(&store),
        Arc::new(wf_reg),
        Arc::new(ActivityRegistry::new()),
        WorkerConfig::new("w1", "main"),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    store
        .start_workflow(start_req("cnt-1", "counter", "main", json!({ "count": 0 })))
        .unwrap();
    pump(&[worker], &sched, &clock, 16).await;

    let exec = store
        .get_workflow(&WorkflowId::from("cnt-1"))
        .unwrap()
        .unwrap();
    assert_eq!(exec.status, WorkflowStatus::Completed);
    assert_eq!(exec.output.unwrap()["final_count"], 2);
}

#[tokio::test]
async fn a_result_can_be_awaited_without_a_deadline() {
    let clock = ManualClock::epoch();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register("t", |_: WorkflowContext, _: Value| async move {
        Ok(json!("done"))
    });
    let worker = Worker::new(
        Arc::clone(&store),
        Arc::new(wf_reg),
        Arc::new(ActivityRegistry::new()),
        WorkerConfig::new("w1", "main"),
    );
    let client = WorkflowClient::new(Arc::clone(&store));
    let id = WorkflowId::from("wf");
    store
        .start_workflow(start_req("wf", "t", "main", json!({})))
        .unwrap();

    // Polled in this order, so the workflow is still running when the wait begins.
    let (result, worked) = tokio::join!(
        client.await_workflow_result(&id, Duration::ZERO, Duration::MAX),
        async { worker.poll_and_process_one_workflow_task().unwrap() },
    );
    assert!(worked);
    assert_eq!(result.unwrap().output, Some(json!("done")));
}

#[tokio::test]
async fn a_failed_compensation_is_run_again_when_its_dlq_entry_is_redriven() {
    let clock = ManualClock::epoch();
    let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
    let undo_runs = Arc::new(AtomicUsize::new(0));
    let runs = Arc::clone(&undo_runs);

    let mut wf_reg = WorkflowRegistry::new();
    wf_reg.register("saga_wf", |ctx: WorkflowContext, input: Value| async move {
        let mut saga = Saga::new(ctx.clone());
        saga.add_compensation("undo_a", "undo_a", json!({ "order": 7 }))?;
        let report = saga.compensate().await;
        if !report.all_succeeded && input["wait"] == json!(true) {
            let redrive = ctx.next_signal("dlq_redrive").await;
            let subject = redrive["subject"].as_str().unwrap_or_default().to_owned();
            ctx.activity(subject, redrive["payload"].clone()).await?;
        }
        Ok(json!({ "compensated_at_once": report.all_succeeded }))
    });
    let mut act_reg = ActivityRegistry::new();
    act_reg.register("undo_a", move |_c, input: Value| {
        // Fails for both workflows, and works once the cause is fixed.
        let run = runs.fetch_add(1, Ordering::SeqCst);
        async move {
            assert_eq!(input, json!({ "order": 7 }));
            if run < 2 {
                return Err(ActivityError::non_retryable("Down", "refund service down"));
            }
            Ok(json!("undone"))
        }
    });
    let worker = [Worker::new(
        Arc::clone(&store),
        Arc::new(wf_reg),
        Arc::new(act_reg),
        WorkerConfig::new("w1", "main"),
    )];
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    for (id, wait) in [("waits", true), ("ends", false)] {
        store
            .start_workflow(start_req(id, "saga_wf", "main", json!({ "wait": wait })))
            .unwrap();
        pump(&worker, &sched, &clock, 32).await;
    }

    let status = |id: &str| {
        store
            .get_workflow(&WorkflowId::from(id))
            .unwrap()
            .unwrap()
            .status
    };
    assert_eq!(status("waits"), WorkflowStatus::Running);
    assert_eq!(status("ends"), WorkflowStatus::Completed);
    let entries = store.list_dlq(false).unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().all(|e| e.subject == "undo_a"));

    for entry in &entries {
        store.redrive_dlq_entry(&entry.id).unwrap();
        // A second click must not compensate twice.
        assert!(store.redrive_dlq_entry(&entry.id).is_err());
    }
    pump(&worker, &sched, &clock, 32).await;

    // Only the saga that was still waiting ran its compensation again.
    assert_eq!(undo_runs.load(Ordering::SeqCst), 3);
    assert_eq!(status("waits"), WorkflowStatus::Completed);
    assert_eq!(status("ends"), WorkflowStatus::Completed);
    assert!(store.list_dlq(false).unwrap().is_empty());
}
