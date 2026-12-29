//! Every replay of a history has to make the decisions the original execution made, whatever has
//! happened since.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chronicle_core::{
    ActivityError, Command, CommandSeq, EventPayload, HistoryEvent, ManualClock,
    NonDeterminismError, RetryPolicy, StartWorkflowRequest, WorkflowError, WorkflowId,
    WorkflowIdReusePolicy, WorkflowStatus,
};
use chronicle_engine::{
    ActivityRegistry, TimerAndLeaseService, Worker, WorkerConfig, WorkflowRegistry,
};
use chronicle_sdk::{
    ActivityContext, ChildWorkflowOptions, HistoryReplayer, ReplayDriver, TurnOutcome,
    WorkflowContext, WorkflowDefinition, join_all_deterministic, select_first,
};
use chronicle_storage::{MemoryStore, WorkflowStore};
use futures_util::future::{Either, FutureExt};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

/// One workflow, "wf", whose activities echo their type and are executed one at a time.
struct Harness {
    clock: ManualClock,
    store: Arc<dyn WorkflowStore>,
    worker: Worker,
    definition: Arc<dyn WorkflowDefinition>,
}

impl Harness {
    fn new(workflow: impl WorkflowDefinition + 'static) -> Self {
        let clock = ManualClock::epoch();
        let store: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
        store
            .start_workflow(StartWorkflowRequest {
                workflow_id: "wf".into(),
                workflow_type: "t".into(),
                task_queue: "q".into(),
                input: json!({}),
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: Default::default(),
                search_attributes: Default::default(),
                seed: Some(1),
            })
            .unwrap();
        let (worker, definition) = Self::deploy(&store, workflow);
        Self {
            clock,
            store,
            worker,
            definition,
        }
    }

    fn deploy(
        store: &Arc<dyn WorkflowStore>,
        workflow: impl WorkflowDefinition + 'static,
    ) -> (Worker, Arc<dyn WorkflowDefinition>) {
        let mut workflows = WorkflowRegistry::new();
        workflows.register("t", workflow);
        let mut activities = ActivityRegistry::new();
        for name in ["a", "b", "c", "d"] {
            activities.register(name, move |_: ActivityContext, _: Value| async move {
                Ok(json!(name))
            });
        }
        let definition = workflows.get("t").unwrap();
        let config = WorkerConfig::new("w", "q");
        let worker = Worker::new(
            store.clone(),
            Arc::new(workflows),
            Arc::new(activities),
            config,
        );
        (worker, definition)
    }

    /// Replaces the workflow code, like a deployment does.
    fn redeploy(&mut self, workflow: impl WorkflowDefinition + 'static) {
        (self.worker, self.definition) = Self::deploy(&self.store, workflow);
    }

    fn turn(&self) {
        assert!(self.worker.poll_and_process_one_workflow_task().unwrap());
    }

    async fn activity(&self) {
        assert!(
            self.worker
                .poll_and_process_one_activity_task()
                .await
                .unwrap()
        );
    }

    fn advance(&self, secs: u64) {
        self.clock.advance(Duration::from_secs(secs));
        TimerAndLeaseService::new(self.store.clone(), Duration::ZERO)
            .tick_once()
            .unwrap();
    }

    fn signal(&self, name: &str) {
        self.store
            .signal_workflow(&"wf".into(), name.into(), json!(name))
            .unwrap();
    }

    fn history(&self) -> Vec<HistoryEvent> {
        self.store.get_history(&"wf".into()).unwrap().unwrap()
    }

    fn count(&self, matches: impl Fn(&EventPayload) -> bool) -> usize {
        self.history()
            .iter()
            .filter(|e| matches(&e.payload))
            .count()
    }

    /// Checks that no task failed and the history replays, then returns the output.
    fn finish(&self) -> Value {
        let exec = self.store.get_workflow(&"wf".into()).unwrap().unwrap();
        assert_eq!(
            exec.status,
            WorkflowStatus::Completed,
            "{:#?}",
            self.history()
        );
        assert_eq!(
            self.count(|e| matches!(e, EventPayload::WorkflowTaskFailed { .. })),
            0
        );
        self.verify().unwrap();
        exec.output.unwrap()
    }

    fn verify(&self) -> Result<(), NonDeterminismError> {
        let run_id = self
            .store
            .get_workflow(&"wf".into())
            .unwrap()
            .unwrap()
            .run_id;
        let wf_id = WorkflowId::from("wf");
        HistoryReplayer::verify_history(&self.definition, wf_id, run_id, &self.history())
    }
}

#[tokio::test]
async fn a_signal_arriving_after_the_timer_won_does_not_change_the_winner() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let signal = ctx.next_signal("approve");
        let timer = ctx.sleep_named("deadline", Duration::from_secs(60));
        let (winner, activity) = match select_first(signal, timer).await {
            Either::Left(_) => ("signal", "a"),
            Either::Right(_) => ("timer", "b"),
        };
        let res = ctx.activity(activity, json!({})).await?;
        // The late signal was not consumed by the race it lost.
        let late = ctx.next_signal("approve").await;
        Ok(json!([winner, res, late]))
    });
    h.turn();
    h.advance(60);
    h.turn();
    h.signal("approve");
    h.turn();
    h.activity().await;
    h.turn();
    assert_eq!(h.finish(), json!(["timer", "b", "approve"]));
}

#[tokio::test]
async fn a_signal_arriving_during_a_turn_is_first_seen_by_the_next_one() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let signal = ctx.next_signal("s");
        let timer = ctx.sleep_named("deadline", Duration::from_secs(60));
        let winner = match select_first(signal, timer).await {
            Either::Left(_) => "signal",
            Either::Right(_) => "timer",
        };
        ctx.activity("a", json!({})).await?;
        Ok(json!(winner))
    });
    h.turn();
    h.advance(60);
    // Leased to a worker that decides on the timer, while the signal is recorded.
    let (task, history) = h
        .store
        .poll_workflow_task(&"q".into(), "other", Duration::from_secs(30))
        .unwrap()
        .unwrap();
    h.signal("s");
    let outcome = chronicle_sdk::ReplayDriver::execute_turn(
        &h.definition,
        task.workflow_id,
        task.run_id,
        &history,
    );
    let chronicle_sdk::TurnOutcome::Commands(commands) = outcome else {
        panic!("{outcome:?}");
    };
    h.store
        .complete_workflow_task(&task.token, "other", commands)
        .unwrap();
    h.turn();
    h.activity().await;
    h.turn();
    assert_eq!(h.finish(), json!("timer"));
}

#[tokio::test]
async fn time_and_cancellation_read_the_same_on_every_replay() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let before = (ctx.now().timestamp(), ctx.is_cancel_requested());
        ctx.activity("a", json!({})).await?;
        let between = (ctx.now().timestamp(), ctx.is_cancel_requested());
        ctx.activity("b", json!({})).await?;
        let after = (ctx.now().timestamp(), ctx.is_cancel_requested());
        assert!(!ctx.is_replaying());
        Ok(json!([before, between, after]))
    });
    let t0 = chronicle_core::Clock::now(&h.clock).timestamp();
    h.turn();
    h.advance(10);
    h.activity().await;
    h.turn();
    h.advance(10);
    h.store
        .request_cancel_workflow(&"wf".into(), "stop".into())
        .unwrap();
    h.activity().await;
    h.turn();
    assert_eq!(
        h.finish(),
        json!([[t0, false], [t0 + 10, false], [t0 + 20, true]])
    );
}

#[tokio::test]
async fn waiting_code_can_react_to_cancellation() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let sleep = ctx.sleep_named("long", Duration::from_secs(1_000));
        match select_first(ctx.cancel_requested(), sleep).await {
            Either::Left(()) => Err(WorkflowError::new("WorkflowCanceled", "stopped")),
            Either::Right(_) => Ok(json!("slept")),
        }
    });
    h.turn();
    h.store
        .request_cancel_workflow(&"wf".into(), "stop".into())
        .unwrap();
    h.turn();
    let exec = h.store.get_workflow(&"wf".into()).unwrap().unwrap();
    assert_eq!(exec.status, WorkflowStatus::Canceled);
}

#[tokio::test]
async fn parallel_branches_keep_their_commands_when_they_progress_unevenly() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let branch = |first: &'static str, second: &'static str| {
            let ctx = ctx.clone();
            async move {
                let x = ctx.activity(first, json!({})).await?;
                let y = ctx.activity(second, json!({})).await?;
                Ok::<_, WorkflowError>(json!([x, y]))
            }
        };
        // Beyond 30 futures `join_all` polls only those that were woken.
        let sleeps = (0..40).map(|_| ctx.sleep(Duration::from_secs(5))).collect();
        let (left, right, _) = futures_util::join!(
            branch("a", "b"),
            branch("c", "d"),
            join_all_deterministic(sleeps),
        );
        Ok(json!([left?, right?]))
    });
    h.turn();
    for _ in 0..4 {
        h.activity().await;
        h.turn();
    }
    h.advance(5);
    h.turn();
    assert_eq!(h.finish(), json!([["a", "b"], ["c", "d"]]));
}

#[tokio::test]
async fn a_timer_cancellation_is_not_repeated_by_later_turns() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let timer = ctx.sleep_named("deadline", Duration::from_secs(60));
        let _ = select_first(ctx.next_signal("s"), timer).await;
        ctx.cancel_timer("deadline")?;
        let again = ctx.sleep_named("deadline", Duration::from_secs(60));
        ctx.activity("a", json!({})).await?;
        ctx.activity("b", json!({})).await?;
        again.await?;
        Ok(json!("ok"))
    });
    h.turn();
    h.signal("s");
    for _ in 0..2 {
        h.turn();
        h.activity().await;
    }
    h.turn();
    h.advance(60);
    h.turn();
    assert_eq!(h.finish(), json!("ok"));
    assert_eq!(
        h.count(|e| matches!(e, EventPayload::TimerCanceled { .. })),
        1
    );
}

#[tokio::test]
async fn awaiting_a_canceled_timer_fails_without_waiting_for_anything_else() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let timer = ctx.sleep_named("deadline", Duration::from_secs(60));
        ctx.next_signal("s").await;
        ctx.cancel_timer("deadline")?;
        let err = timer.await.unwrap_err();
        ctx.activity("a", json!({})).await?;
        Ok(json!(err.error_type))
    });
    h.turn();
    h.signal("s");
    h.turn();
    h.turn();
    h.activity().await;
    h.turn();
    assert_eq!(h.finish(), json!("TimerCanceled"));
}

#[tokio::test]
async fn get_version_can_be_added_to_running_workflows() {
    let v2 = |ctx: WorkflowContext, _: Value| async move {
        let mut seen = Vec::new();
        for step in ["a", "b"] {
            seen.push(json!(ctx.get_version("change", 0, 2)?));
            ctx.activity(step, json!({})).await?;
        }
        seen.push(json!(ctx.get_version("later", 0, 3)?));
        ctx.activity("c", json!({})).await?;
        Ok(json!(seen))
    };
    let run_to_end = async |h: &Harness, activities: usize| {
        for _ in 0..activities {
            h.activity().await;
            h.turn();
        }
        h.finish()
    };

    // Started before the calls existed: passed "change" already, but not "later".
    let mut old = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        for step in ["a", "b", "c"] {
            ctx.activity(step, json!({})).await?;
        }
        Ok(json!(null))
    });
    old.turn();
    old.redeploy(v2);
    assert_eq!(run_to_end(&old, 3).await, json!([0, 0, 3]));

    let fresh = Harness::new(v2);
    fresh.turn();
    assert_eq!(run_to_end(&fresh, 3).await, json!([2, 2, 3]));
    assert_eq!(
        fresh.count(|e| matches!(e, EventPayload::MarkerRecorded { .. })),
        2
    );

    // Without support for the original code the task fails, but the workflow can go on later.
    let mut unsupported =
        Harness::new(
            |ctx: WorkflowContext, _: Value| async move { ctx.activity("a", json!({})).await },
        );
    unsupported.turn();
    unsupported.redeploy(|ctx: WorkflowContext, _: Value| async move {
        ctx.get_version("change", 1, 2)?;
        ctx.activity("a", json!({})).await
    });
    unsupported.activity().await;
    unsupported.turn();
    assert_eq!(
        unsupported.count(|e| matches!(e, EventPayload::WorkflowTaskFailed { .. })),
        1
    );
    let exec = unsupported
        .store
        .get_workflow(&"wf".into())
        .unwrap()
        .unwrap();
    assert_eq!(exec.status, WorkflowStatus::Running);
}

#[tokio::test]
async fn version_markers_that_took_a_sequence_number_still_replay() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let ver = ctx.get_version("change", 1, 2)?;
        let res = ctx.activity("a", json!({})).await?;
        Ok(json!([ver, res]))
    });
    h.turn();
    h.activity().await;
    h.turn();
    assert_eq!(h.finish(), json!([2, "a"]));

    // Renumber the history the way it used to be recorded: marker first, activity second.
    let mut old = h.history();
    for ev in &mut old {
        match &mut ev.payload {
            EventPayload::MarkerRecorded { seq, details, .. } => {
                *seq = CommandSeq(1);
                *details = json!({ "version": 1 });
            }
            EventPayload::ActivityTaskScheduled { seq, .. } => *seq = CommandSeq(2),
            _ => {}
        }
    }
    let last_start = old
        .iter()
        .rposition(|e| matches!(e.payload, EventPayload::WorkflowTaskStarted { .. }))
        .unwrap();
    let outcome = chronicle_sdk::ReplayDriver::execute_turn(
        &h.definition,
        "wf".into(),
        "run".into(),
        &old[..=last_start],
    );
    let chronicle_sdk::TurnOutcome::Commands(commands) = outcome else {
        panic!("{outcome:?}");
    };
    let expected = chronicle_core::Command::CompleteWorkflow {
        output: json!([1, "a"]),
    };
    assert_eq!(commands, [expected]);
}

#[tokio::test]
async fn a_timer_id_can_be_cancelled_again_after_it_was_reused() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        // Ends by firing, by being cancelled, and by being cancelled in the turn that started it.
        ctx.sleep_named("t", Duration::from_secs(5)).await?;
        for _ in 0..2 {
            let timer = ctx.sleep_named("t", Duration::from_secs(60));
            let _ = select_first(ctx.next_signal("s"), timer).await;
            ctx.cancel_timer("t")?;
        }
        let _unused = ctx.sleep_named("t", Duration::from_secs(60));
        ctx.cancel_timer("t")?;
        // Nothing is left to cancel.
        ctx.cancel_timer("t")?;
        ctx.activity("a", json!({})).await
    });
    let canceled = || h.count(|e| matches!(e, EventPayload::TimerCanceled { .. }));
    h.turn();
    h.advance(5);
    h.turn();
    assert_eq!(canceled(), 0);
    h.signal("s");
    h.turn();
    assert_eq!(canceled(), 1);
    h.signal("s");
    h.turn();
    assert_eq!(canceled(), 3);
    assert_eq!(h.store.queue_stats().unwrap().timers_active, 0);
    h.activity().await;
    h.turn();
    assert_eq!(h.finish(), json!("a"));
}

#[tokio::test]
async fn a_history_without_the_cancellation_of_a_reused_timer_still_replays() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        ctx.sleep_named("t", Duration::from_secs(5)).await?;
        let timer = ctx.sleep_named("t", Duration::from_secs(60));
        let _ = select_first(ctx.next_signal("s"), timer).await;
        ctx.cancel_timer("t")?;
        ctx.activity("a", json!({})).await
    });
    h.turn();
    h.advance(5);
    h.turn();
    h.signal("s");
    // `cancel_timer` used to do nothing here, and the timer went on to fire.
    let (task, _) = h
        .store
        .poll_workflow_task(&"q".into(), "old", Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let activity = chronicle_core::Command::ScheduleActivity {
        seq: CommandSeq(3),
        activity_id: "act-3".into(),
        activity_type: "a".into(),
        task_queue: "q".into(),
        input: json!({}),
        retry_policy: RetryPolicy::default(),
        schedule_to_close_timeout_ms: None,
        start_to_close_timeout_ms: None,
        heartbeat_timeout_ms: None,
    };
    h.store
        .complete_workflow_task(&task.token, "old", vec![activity])
        .unwrap();
    h.verify().unwrap();
    h.advance(60);
    h.turn();
    h.activity().await;
    h.turn();
    assert_eq!(h.finish(), json!("a"));
    assert_eq!(
        h.count(|e| matches!(e, EventPayload::TimerCanceled { .. })),
        0
    );
}

#[tokio::test]
async fn verification_covers_the_commands_of_the_last_turn() {
    let mut h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        ctx.activity("a", json!({})).await?;
        drop(ctx.activity("b", json!({})));
        ctx.activity("c", json!({})).await
    });
    h.turn();
    h.activity().await;
    h.turn();
    h.verify().unwrap();

    async fn started(ctx: &WorkflowContext, activities: &[&str]) {
        for name in activities {
            drop(ctx.activity(*name, json!({})));
        }
    }
    // Different, additional, missing and no further commands.
    for last in [&["b", "d"][..], &["b", "c", "d"], &["b"], &[]] {
        h.redeploy(move |ctx: WorkflowContext, _: Value| async move {
            ctx.activity("a", json!({})).await?;
            started(&ctx, last).await;
            ctx.next_signal("never").await;
            Ok(json!(null))
        });
        h.verify().expect_err(&format!("{last:?}"));
    }
    // Returning although the run is still open.
    h.redeploy(|ctx: WorkflowContext, _: Value| async move {
        ctx.activity("a", json!({})).await?;
        started(&ctx, &["b", "c"]).await;
        Ok(json!(null))
    });
    h.verify().unwrap_err();
}

#[tokio::test]
async fn verification_covers_the_way_a_run_was_closed() {
    fn closing(how: &'static str) -> impl WorkflowDefinition + 'static {
        move |ctx: WorkflowContext, _: Value| async move {
            if how == "early" {
                return Ok(json!(1));
            }
            ctx.next_signal("s").await;
            match how {
                "complete" => Ok(json!(1)),
                "fail" => Err(WorkflowError::new("E", "m")),
                "cancel" => Err(WorkflowError::new("WorkflowCanceled", "m")),
                "continue" => {
                    ctx.continue_as_new(json!(1))?;
                    // Never recorded, since the run is over.
                    drop(ctx.activity("a", json!({})));
                    Ok(json!(1))
                }
                _ => {
                    ctx.next_signal("never").await;
                    Ok(json!(1))
                }
            }
        }
    }
    let ways = ["complete", "fail", "cancel", "continue", "wait"];
    for recorded in ways {
        let mut h = Harness::new(closing(recorded));
        h.turn();
        let before = h.history();
        let run_id = h.store.get_workflow(&"wf".into()).unwrap().unwrap().run_id;
        h.signal("s");
        let (task, history) = h
            .store
            .poll_workflow_task(&"q".into(), "w", Duration::from_secs(30))
            .unwrap()
            .unwrap();
        let outcome = chronicle_sdk::ReplayDriver::execute_turn(
            &h.definition,
            "wf".into(),
            run_id.clone(),
            &history,
        );
        let chronicle_sdk::TurnOutcome::Commands(commands) = outcome else {
            panic!("{outcome:?}");
        };
        h.store
            .complete_workflow_task(&task.token, "w", commands)
            .unwrap();
        assert!(before.len() < history.len());
        // Continuing as new makes another run the latest one, so its history is put together here.
        let mut events = history.clone();
        let mut add = |payload| {
            let event_id = events.last().unwrap().event_id.next();
            events.push(HistoryEvent {
                event_id,
                timestamp: history[0].timestamp,
                payload,
            });
        };
        if recorded == "continue" {
            add(EventPayload::WorkflowTaskCompleted {
                scheduled_event_id: task.scheduled_event_id,
                started_event_id: task.started_event_id.unwrap(),
                worker_id: "w".into(),
            });
            add(EventPayload::WorkflowExecutionContinuedAsNew {
                new_run_id: "next".into(),
                input: json!(1),
            });
        } else {
            events = h.history();
        }
        for replayed in ways.into_iter().chain(["early"]) {
            h.redeploy(closing(replayed));
            let result = HistoryReplayer::verify_history(
                &h.definition,
                "wf".into(),
                run_id.clone(),
                &events,
            );
            assert_eq!(
                result.is_ok(),
                replayed == recorded,
                "{recorded}, {replayed}: {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn verification_accepts_a_history_taken_at_any_moment() {
    let workflow = |ctx: WorkflowContext, _: Value| async move {
        ctx.get_version("v", 0, 1)?;
        ctx.side_effect(|| 1)?;
        let first = ctx.activity("a", json!({})).await?;
        let timer = ctx.sleep_named("t", Duration::from_secs(60));
        let _ = select_first(ctx.next_signal("s"), timer).await;
        ctx.cancel_timer("t")?;
        ctx.emit_outbox("topic", "key", json!(1))?;
        let second = ctx.activity("b", json!({})).await?;
        Ok(json!([first, second]))
    };
    let h = Harness::new(workflow);
    let lease = Duration::from_secs(30);
    let poll = || {
        h.store
            .poll_workflow_task(&"q".into(), "other", lease)
            .unwrap()
            .unwrap()
            .0
    };
    h.verify().unwrap();
    h.turn();
    h.verify().unwrap();
    h.activity().await;
    h.verify().unwrap();
    // A turn that is under way, then given up, then failed.
    poll();
    h.verify().unwrap();
    h.advance(30);
    h.verify().unwrap();
    let task = poll();
    let cause = chronicle_core::WorkflowTaskFailureCause::UnhandledError;
    h.store
        .fail_workflow_task(&task.token, "other", cause, "x".into(), Duration::ZERO)
        .unwrap();
    h.verify().unwrap();
    h.turn();
    h.verify().unwrap();
    // A turn without any commands.
    h.signal("irrelevant");
    h.turn();
    h.verify().unwrap();
    h.signal("s");
    h.verify().unwrap();
    // The timer fires while a worker decides to cancel it, so no cancellation is recorded.
    let (task, history) = h
        .store
        .poll_workflow_task(&"q".into(), "other", Duration::from_secs(90))
        .unwrap()
        .unwrap();
    h.advance(60);
    let outcome = chronicle_sdk::ReplayDriver::execute_turn(
        &h.definition,
        task.workflow_id,
        task.run_id,
        &history,
    );
    let chronicle_sdk::TurnOutcome::Commands(commands) = outcome else {
        panic!("{outcome:?}");
    };
    h.store
        .complete_workflow_task(&task.token, "other", commands)
        .unwrap();
    assert_eq!(
        h.count(|e| matches!(e, EventPayload::TimerCanceled { .. })),
        0
    );
    h.verify().unwrap();
    h.activity().await;
    h.turn();
    h.verify().unwrap();
    let exec = h.store.get_workflow(&"wf".into()).unwrap().unwrap();
    assert_eq!(exec.output, Some(json!(["a", "b"])));
}

#[tokio::test]
async fn verification_accepts_versioned_changes_to_past_turns() {
    let mut h =
        Harness::new(
            |ctx: WorkflowContext, _: Value| async move { ctx.activity("a", json!({})).await },
        );
    h.turn();
    h.redeploy(|ctx: WorkflowContext, _: Value| async move {
        let activity = if ctx.get_version("change", 0, 1)? == 0 {
            "a"
        } else {
            "b"
        };
        ctx.activity(activity, json!({})).await
    });
    h.verify().unwrap();
}

#[tokio::test]
async fn a_workflow_that_failed_for_long_continues_with_the_current_time() {
    let mut h = Harness::new(|_: WorkflowContext, _: Value| async move { panic!("bug") });
    for _ in 0..100 {
        h.turn();
        h.advance(60);
    }
    let failed = |e: &EventPayload| matches!(e, EventPayload::WorkflowTaskFailed { .. });
    assert_eq!(h.count(failed), 30);
    h.redeploy(|ctx: WorkflowContext, _: Value| async move {
        let before = ctx.now().timestamp();
        ctx.activity("a", json!({})).await?;
        Ok(json!(before))
    });
    let now = chronicle_core::Clock::now(&h.clock).timestamp();
    h.turn();
    h.verify().unwrap();
    h.advance(10);
    h.activity().await;
    h.turn();
    h.verify().unwrap();
    let exec = h.store.get_workflow(&"wf".into()).unwrap().unwrap();
    assert_eq!(exec.output, Some(json!(now)));
}

fn emit(ctx: &WorkflowContext) -> Result<Value, WorkflowError> {
    Ok(json!(ctx.emit_outbox(
        "topic",
        "key",
        json!(ctx.workflow_id().as_str())
    )?))
}

#[test]
fn runs_with_the_same_seed_do_not_overwrite_each_others_outbox_messages() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move { emit(&ctx) });
    let start = |id: &str| {
        let started = h.store.start_workflow(StartWorkflowRequest {
            workflow_id: id.into(),
            workflow_type: "t".into(),
            task_queue: "q".into(),
            input: json!({}),
            retry_policy: RetryPolicy::default(),
            id_reuse_policy: WorkflowIdReusePolicy::TerminateExisting,
            search_attributes: Default::default(),
            seed: Some(1),
        });
        started.unwrap().run_id
    };
    let mut runs = vec![h.store.get_workflow(&"wf".into()).unwrap().unwrap().run_id];
    h.turn();
    // Another workflow, and another run of the same one.
    for id in ["other", "wf"] {
        runs.push(start(id));
        h.turn();
    }

    let messages = h.store.list_outbox().unwrap();
    let mut senders: Vec<_> = messages.into_iter().map(|m| m.run_id).collect();
    senders.sort();
    runs.sort();
    assert_eq!(senders, runs);
}

#[test]
fn a_repeated_turn_gives_its_outbox_messages_the_same_ids() {
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        Ok(json!([emit(&ctx)?, emit(&ctx)?]))
    });
    let run_id = h.store.get_workflow(&"wf".into()).unwrap().unwrap().run_id;
    let started = h.history();
    let TurnOutcome::Commands(lost_attempt) =
        ReplayDriver::execute_turn(&h.definition, "wf".into(), run_id, &started)
    else {
        panic!("the turn failed");
    };
    let lost_ids: Vec<Value> = lost_attempt
        .iter()
        .filter_map(|c| match c {
            Command::EnqueueOutbox { outbox_id, .. } => Some(json!(outbox_id)),
            _ => None,
        })
        .collect();

    h.turn();
    let ids = h.finish();
    assert_eq!(ids, json!(lost_ids));
    assert_ne!(ids[0], ids[1]);
}

/// Ids used to be derived from the seed alone. Such a run keeps those it has recorded.
#[test]
fn recorded_outbox_ids_survive_a_change_of_the_id_scheme() {
    // What seed 1 gave to the first command.
    const OLD_ID: &str = "e99ff867-dbf6-42c9-848a-139037105040";
    let h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let first = emit(&ctx)?;
        ctx.next_signal("go").await;
        Ok(json!([first, emit(&ctx)?]))
    });
    h.turn();
    h.signal("go");
    let mut history = h.history();
    for event in &mut history {
        if let EventPayload::OutboxEnqueued { outbox_id, .. } = &mut event.payload {
            *outbox_id = OLD_ID.into();
        }
    }

    let run_id = h.store.get_workflow(&"wf".into()).unwrap().unwrap().run_id;
    let turn = ReplayDriver::execute_turn(&h.definition, "wf".into(), run_id, &history);
    let TurnOutcome::Commands(commands) = turn else {
        panic!("the history does not replay: {turn:?}");
    };
    let [
        Command::EnqueueOutbox { outbox_id, .. },
        Command::CompleteWorkflow { output },
    ] = commands.as_slice()
    else {
        panic!("unexpected commands: {commands:?}");
    };
    assert_eq!(*output, json!([OLD_ID, outbox_id]));
}

/// Asks for keys on two concurrent branches, of which the second gets ahead of the first.
async fn keys_on_branches(ctx: WorkflowContext, _: Value) -> Result<Value, WorkflowError> {
    let branch = |signal: &'static str| {
        let ctx = ctx.clone();
        async move {
            let before = ctx.idempotency_key()?;
            ctx.next_signal(signal).await;
            let after = ctx.idempotency_key()?;
            ctx.activity("a", json!(after)).await?;
            Ok::<_, WorkflowError>(json!([before, after]))
        }
    };
    let keys = join_all_deterministic(vec![branch("first"), branch("second")]).await;
    let keys: Result<Vec<_>, _> = keys.into_iter().collect();
    Ok(json!([keys?, ctx.emit_outbox("t", "k", json!({}))?]))
}

#[tokio::test]
async fn idempotency_keys_are_unique_and_the_same_on_every_replay() {
    let run = || async {
        let mut h = Harness::new(keys_on_branches);
        h.turn();
        h.signal("second");
        h.turn();
        // The worker restarts.
        h.redeploy(keys_on_branches);
        h.activity().await;
        h.signal("first");
        h.turn();
        h.activity().await;
        h.turn();
        let output = h.finish();
        // Each activity was sent the key its branch still sees at the end.
        let mut sent: Vec<Value> = h
            .history()
            .into_iter()
            .filter_map(|e| match e.payload {
                EventPayload::ActivityTaskScheduled { input, .. } => Some(input),
                _ => None,
            })
            .collect();
        sent.reverse();
        assert_eq!(json!(sent), json!([output[0][0][1], output[0][1][1]]));
        output
    };
    // Two runs of the same workflow ID with the same seed.
    let outputs = [run().await, run().await];
    let mut all = std::collections::BTreeSet::new();
    for output in &outputs {
        for id in [
            &output[0][0][0],
            &output[0][0][1],
            &output[0][1][0],
            &output[0][1][1],
            &output[1],
        ] {
            all.insert(id.as_str().unwrap().to_owned());
        }
    }
    assert_eq!(all.len(), 10, "{outputs:?}");
}

#[tokio::test]
async fn an_activity_keeps_its_idempotency_key_when_it_is_retried() {
    let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = attempts.clone();
    let workflow = |ctx: WorkflowContext, _: Value| async move {
        ctx.activity("flaky", json!(ctx.idempotency_key()?)).await
    };
    let mut h = Harness::new(workflow);
    let mut workflows = WorkflowRegistry::new();
    workflows.register("t", workflow);
    let mut activities = ActivityRegistry::new();
    activities.register("flaky", move |_: ActivityContext, key: Value| {
        let mut seen = seen.lock().unwrap();
        seen.push(key.clone());
        let first = seen.len() == 1;
        async move {
            if first {
                return Err(ActivityError::retryable("Flaky", "try again"));
            }
            Ok(key)
        }
    });
    let config = WorkerConfig::new("w", "q");
    h.worker = Worker::new(
        h.store.clone(),
        Arc::new(workflows),
        Arc::new(activities),
        config,
    );
    h.turn();
    h.activity().await;
    h.advance(60);
    h.activity().await;
    h.turn();
    let key = h.finish();
    assert_eq!(*attempts.lock().unwrap(), [key.clone(), key]);
}

#[test]
fn continued_runs_and_child_workflows_get_other_idempotency_keys() {
    let h = Harness::new(|ctx: WorkflowContext, input: Value| async move {
        let key = json!(ctx.idempotency_key()?);
        ctx.emit_outbox("keys", "k", key)?;
        if ctx.workflow_id().as_str() == "wf" && input != json!("continued") {
            drop(ctx.child_workflow(ChildWorkflowOptions::new("child", "t", json!({}))));
            ctx.continue_as_new(json!("continued"))?;
        }
        Ok(json!(null))
    });
    while h.worker.poll_and_process_one_workflow_task().unwrap() {}
    let sent = h.store.list_outbox().unwrap();
    let keys: std::collections::BTreeSet<_> = sent.iter().map(|m| m.payload.to_string()).collect();
    assert_eq!((sent.len(), keys.len()), (3, 3), "{sent:?}");
}

/// Replays of old histories depend on these values.
#[test]
fn seeded_values_and_idempotency_keys_never_change() {
    const SEEDED: (u64, &str, u64) = (
        10_451_216_379_200_822_465,
        "beeb8da1-658e-4c67-b893-a2eefb32555e",
        8_196_980_753_821_780_235,
    );
    let mut h = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        let values = json!([ctx.random_u64(), ctx.new_uuid(), ctx.random_u64()]);
        ctx.side_effect(|| 1)?;
        ctx.next_signal("go").await;
        Ok(values)
    });
    h.turn();
    // The new function takes nothing from the random numbers, nor from the numbering of commands.
    h.redeploy(|ctx: WorkflowContext, _: Value| async move {
        ctx.idempotency_key()?;
        let mut values = vec![json!(ctx.random_u64())];
        ctx.idempotency_key()?;
        values.extend([json!(ctx.new_uuid()), json!(ctx.random_u64())]);
        ctx.side_effect(|| 2)?;
        ctx.next_signal("go").await;
        Ok(json!(values))
    });
    h.signal("go");
    h.turn();
    assert_eq!(h.finish(), json!(SEEDED));

    let workflow = Harness::new(|ctx: WorkflowContext, _: Value| async move {
        Ok(json!([ctx.idempotency_key()?, ctx.idempotency_key()?]))
    });
    let (id, history) = (WorkflowId::from("wf"), workflow.history());
    let turn = ReplayDriver::execute_turn(&workflow.definition, id, "run-1".into(), &history);
    let TurnOutcome::Commands(commands) = turn else {
        panic!("the turn failed: {turn:?}");
    };
    let output = json!([
        "7e329fcd-3277-4733-a66a-9e3e6d47320a",
        "5e8ab4fc-9b6a-4efd-8c5c-514b6da7b78e"
    ]);
    assert_eq!(commands, [Command::CompleteWorkflow { output }]);
}

#[test]
fn a_continued_run_acts_on_what_arrived_during_the_last_turn() {
    let h = Harness::new(|ctx: WorkflowContext, input: Value| async move {
        if input != json!("continued") {
            ctx.continue_as_new(json!("continued"))?;
            return Ok(json!(null));
        }
        let canceled = ctx.is_cancel_requested();
        let first = ctx.next_signal("s").await;
        let second = ctx.next_signal("s").await;
        let third = ctx.next_signal("s");
        let timer = ctx.sleep_named("t", Duration::from_secs(1));
        let extra = matches!(select_first(third, timer).await, Either::Left(_));
        Ok(json!([canceled, first, second, extra]))
    });
    let lease = Duration::from_secs(30);
    let (task, history) = h
        .store
        .poll_workflow_task(&"q".into(), "w", lease)
        .unwrap()
        .unwrap();
    let signal = |n: u64| {
        h.store
            .signal_workflow(&"wf".into(), "s".into(), json!(n))
            .unwrap()
    };
    signal(1);
    h.store
        .request_cancel_workflow(&"wf".into(), "stop".into())
        .unwrap();
    signal(2);
    let turn = ReplayDriver::execute_turn(&h.definition, "wf".into(), task.run_id, &history);
    let TurnOutcome::Commands(commands) = turn else {
        panic!("the turn failed: {turn:?}");
    };
    h.store
        .complete_workflow_task(&task.token, "w", commands)
        .unwrap();

    h.turn();
    h.advance(1);
    h.turn();
    assert_eq!(h.finish(), json!([true, 1, 2, false]));
}

/// Reports the signals and cancellation it finds, without waiting for any.
async fn takes_what_is_there(ctx: WorkflowContext, _: Value) -> Result<Value, WorkflowError> {
    let key = ctx.idempotency_key()?;
    ctx.emit_outbox("closing", "p", json!(key))?;
    let mut signals = Vec::new();
    while let Some(signal) = ctx.next_signal("s").now_or_never() {
        signals.push(signal);
    }
    Ok(json!([ctx.is_cancel_requested(), signals]))
}

#[test]
fn a_closing_workflow_acts_on_what_arrived_during_the_last_turn() {
    let h = Harness::new(takes_what_is_there);
    // Executes a turn, during which `arrive` happens.
    let turn = |arrive: &dyn Fn()| {
        let (task, history) = h
            .store
            .poll_workflow_task(&"q".into(), "w", Duration::from_secs(30))
            .unwrap()
            .unwrap();
        arrive();
        let turn = ReplayDriver::execute_turn(&h.definition, "wf".into(), task.run_id, &history);
        let TurnOutcome::Commands(commands) = turn else {
            panic!("the turn failed: {turn:?}");
        };
        h.store
            .complete_workflow_task(&task.token, "w", commands)
            .unwrap();
        h.verify().unwrap();
    };
    turn(&|| h.signal("s"));
    turn(&|| {
        h.signal("unknown");
        h.store
            .request_cancel_workflow(&"wf".into(), "stop".into())
            .unwrap();
    });
    assert_eq!(h.store.list_outbox().unwrap(), []);
    turn(&|| ());

    let exec = h.store.get_workflow(&"wf".into()).unwrap().unwrap();
    assert_eq!(exec.status, WorkflowStatus::Completed);
    assert_eq!(exec.output, Some(json!([true, ["s"]])));
    assert_eq!(h.store.list_outbox().unwrap().len(), 1);
    assert_eq!(
        h.count(|e| matches!(e, EventPayload::WorkflowTaskFailed { .. })),
        2
    );
}

#[test]
fn a_parent_can_handle_a_child_whose_id_is_taken() {
    let h = Harness::new(|ctx: WorkflowContext, input: Value| async move {
        if input == json!("child") {
            return Ok(json!("done"));
        }
        let start =
            |id: &str| ctx.child_workflow(ChildWorkflowOptions::new(id, "t", json!("child")));
        let children = ["child", "child", "wf"].map(start);
        let results = join_all_deterministic(children.into()).await;
        let describe =
            |res: Result<Value, WorkflowError>| res.unwrap_or_else(|e| json!(e.error_type));
        Ok(results.into_iter().map(describe).collect())
    });
    while h.worker.poll_and_process_one_workflow_task().unwrap() {}
    let taken = "ChildWorkflowAlreadyExists";
    assert_eq!(h.finish(), json!(["done", taken, taken]));
}

#[test]
fn a_parent_can_run_the_same_child_again_and_again() {
    let h = Harness::new(|ctx: WorkflowContext, input: Value| async move {
        if ctx.workflow_id().as_str() == "child" {
            return Ok(input);
        }
        let mut results = Vec::new();
        for n in 1..=2 {
            let child = ChildWorkflowOptions::new("child", "t", json!(n));
            results.push(ctx.child_workflow(child).await?);
        }
        if input != json!("continued") {
            ctx.continue_as_new(json!("continued"))?;
        }
        Ok(json!(results))
    });
    let id = WorkflowId::from("wf");
    let first_run = h.store.get_workflow(&id).unwrap().unwrap().run_id;
    while h.worker.poll_and_process_one_workflow_task().unwrap() {}
    assert_eq!(h.finish(), json!([1, 2]));
    assert_eq!(h.store.queue_stats().unwrap().workflows_completed, 5);

    // `finish` has replayed the second run.
    let page = h.store.get_history_page(&id, Some(&first_run), None, 1000);
    let (_, history) = page.unwrap().unwrap();
    HistoryReplayer::verify_history(&h.definition, id, first_run, &history).unwrap();
}

#[test]
fn a_timer_longer_than_any_number_of_milliseconds_does_not_fire() {
    // As milliseconds, the second one is a multiple of 2^64.
    for duration in [Duration::MAX, Duration::from_secs(1 << 61)] {
        let h = Harness::new(move |ctx: WorkflowContext, _: Value| async move {
            ctx.sleep(duration).await?;
            Ok(json!(null))
        });
        h.turn();
        h.advance(100 * 365 * 24 * 3600);
        assert_eq!(
            h.count(|e| matches!(e, EventPayload::TimerStarted { .. })),
            1
        );
        assert_eq!(
            h.count(|e| matches!(e, EventPayload::TimerFired { .. })),
            0,
            "{duration:?}"
        );
    }
}
