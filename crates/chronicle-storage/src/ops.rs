use crate::state::StoreState;
use chrono::{DateTime, TimeDelta, Utc};
use chronicle_core::{
    ActivityTask, ChronicleError, Command, DlqEntry, DlqEntryId, DlqSource, EventId, EventPayload,
    FailureInfo, HistoryEvent, OutboxId, OutboxMessage, OutboxStatus, ParentRef, ReclaimReport,
    RetryPolicy, RunId, StartWorkflowRequest, TaskQueue, TaskToken, TimeoutType, TimerRecord,
    WorkflowExecutionRecord, WorkflowId, WorkflowIdReusePolicy, WorkflowStatus, WorkflowTask,
    WorkflowTaskFailureCause, splitmix64,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

fn to_delta(duration: Duration) -> TimeDelta {
    TimeDelta::from_std(duration).unwrap_or_else(|_| TimeDelta::seconds(0))
}

fn append_event(
    state: &mut StoreState,
    wf_id: &WorkflowId,
    run_id: &RunId,
    timestamp: DateTime<Utc>,
    payload: EventPayload,
) -> Result<EventId, ChronicleError> {
    let key = (wf_id.clone(), run_id.clone());
    let exec = state
        .executions
        .get_mut(&key)
        .ok_or_else(|| ChronicleError::WorkflowNotFound(wf_id.clone()))?;
    let event_id = exec.next_event_id;
    exec.next_event_id = event_id.next();
    exec.updated_at = timestamp;
    state.histories.entry(key).or_default().push(HistoryEvent {
        event_id,
        timestamp,
        payload,
    });
    Ok(event_id)
}

fn schedule_workflow_task(
    state: &mut StoreState,
    wf_id: &WorkflowId,
    run_id: &RunId,
    token: TaskToken,
    now: DateTime<Utc>,
) -> Result<(), ChronicleError> {
    let key = (wf_id.clone(), run_id.clone());
    let (status, task_queue) = match state.executions.get(&key) {
        Some(exec) => (exec.status, exec.task_queue.clone()),
        None => return Ok(()),
    };
    if status.is_terminal() {
        return Ok(());
    }
    if state.pending_workflow_tasks.contains(&key) {
        state.needs_reschedule.insert(key);
        return Ok(());
    }
    let scheduled_event_id = append_event(
        state,
        wf_id,
        run_id,
        now,
        EventPayload::WorkflowTaskScheduled {
            task_queue: task_queue.clone(),
        },
    )?;
    state.workflow_tasks.insert(
        token.clone(),
        WorkflowTask {
            token,
            workflow_id: wf_id.clone(),
            run_id: run_id.clone(),
            task_queue,
            scheduled_event_id,
            started_event_id: None,
            attempt: 1,
            created_at: now,
            visible_at: now,
            leased_by: None,
            lease_expires_at: None,
        },
    );
    state.pending_workflow_tasks.insert(key);
    Ok(())
}

fn remove_run_timers(state: &mut StoreState, wf_id: &WorkflowId, run_id: &RunId) {
    state
        .timers
        .retain(|(w, r, _), _| !(w == wf_id && r == run_id));
}

fn remove_run_pending_tasks(state: &mut StoreState, wf_id: &WorkflowId, run_id: &RunId) {
    let key = (wf_id.clone(), run_id.clone());
    state.pending_workflow_tasks.remove(&key);
    state.needs_reschedule.remove(&key);
    state
        .workflow_tasks
        .retain(|_, t| !(t.workflow_id == *wf_id && t.run_id == *run_id));
    state
        .activity_tasks
        .retain(|_, t| !(t.workflow_id == *wf_id && t.run_id == *run_id));
}

fn deterministic_seed_from_ids(wf_id: &WorkflowId, run_id: &RunId) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for b in wf_id.as_str().bytes().chain(run_id.as_str().bytes()) {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    splitmix64(hash)
}

#[allow(clippy::too_many_arguments)]
fn insert_new_run(
    state: &mut StoreState,
    wf_id: WorkflowId,
    run_id: RunId,
    workflow_type: String,
    task_queue: TaskQueue,
    input: Value,
    retry_policy: RetryPolicy,
    seed: u64,
    parent: Option<ParentRef>,
    continued_from_run_id: Option<RunId>,
    search_attributes: BTreeMap<String, String>,
    wf_task_token: TaskToken,
    now: DateTime<Utc>,
) -> Result<WorkflowExecutionRecord, ChronicleError> {
    let record = WorkflowExecutionRecord {
        workflow_id: wf_id.clone(),
        run_id: run_id.clone(),
        workflow_type: workflow_type.clone(),
        task_queue: task_queue.clone(),
        status: WorkflowStatus::Running,
        created_at: now,
        updated_at: now,
        completed_at: None,
        next_event_id: EventId::FIRST,
        output: None,
        failure: None,
        parent: parent.clone(),
        search_attributes: search_attributes.clone(),
    };
    let key = (wf_id.clone(), run_id.clone());
    state.executions.insert(key.clone(), record.clone());
    state.latest_runs.insert(wf_id.clone(), run_id.clone());
    state.histories.insert(key, Vec::new());

    append_event(
        state,
        &wf_id,
        &run_id,
        now,
        EventPayload::WorkflowExecutionStarted {
            workflow_type,
            task_queue,
            input,
            retry_policy,
            seed,
            parent_workflow: parent,
            continued_from_run_id,
            search_attributes,
        },
    )?;

    schedule_workflow_task(state, &wf_id, &run_id, wf_task_token, now)?;
    Ok(record)
}

/// Deterministic, concrete, WAL-serializable state mutation.
///
/// Every ID, token, and timestamp is resolved before creating a `WalMutation`, so replaying the WAL
/// reproduces the exact same `StoreState` bit-for-bit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum WalMutation {
    StartWorkflow {
        req: StartWorkflowRequest,
        run_id: RunId,
        seed: u64,
        wf_task_token: TaskToken,
        now: DateTime<Utc>,
    },
    PollWorkflowTask {
        token: TaskToken,
        worker_id: String,
        lease_duration_ms: u64,
        now: DateTime<Utc>,
    },
    CompleteWorkflowTask {
        token: TaskToken,
        worker_id: String,
        commands: Vec<Command>,
        /// Pre-generated tokens/IDs for commands so WAL replay is deterministic.
        generated_tokens: Vec<TaskToken>,
        generated_run_ids: Vec<RunId>,
        generated_dlq_ids: Vec<DlqEntryId>,
        now: DateTime<Utc>,
    },
    FailWorkflowTask {
        token: TaskToken,
        worker_id: String,
        cause: WorkflowTaskFailureCause,
        message: String,
        backoff_ms: u64,
        now: DateTime<Utc>,
    },
    PollActivityTask {
        token: TaskToken,
        worker_id: String,
        lease_duration_ms: u64,
        now: DateTime<Utc>,
    },
    HeartbeatActivityTask {
        token: TaskToken,
        worker_id: String,
        details: Option<Value>,
        lease_duration_ms: u64,
        now: DateTime<Utc>,
    },
    CompleteActivityTask {
        token: TaskToken,
        worker_id: String,
        output: Value,
        wf_task_token: TaskToken,
        now: DateTime<Utc>,
    },
    FailActivityTask {
        token: TaskToken,
        worker_id: String,
        error_type: String,
        message: String,
        retryable: bool,
        wf_task_token: TaskToken,
        dlq_id: DlqEntryId,
        now: DateTime<Utc>,
    },
    SignalWorkflow {
        workflow_id: WorkflowId,
        signal_name: String,
        payload: Value,
        wf_task_token: TaskToken,
        now: DateTime<Utc>,
    },
    RequestCancelWorkflow {
        workflow_id: WorkflowId,
        reason: String,
        wf_task_token: TaskToken,
        now: DateTime<Utc>,
    },
    FireDueTimers {
        now: DateTime<Utc>,
        wf_task_tokens: Vec<TaskToken>,
    },
    ReclaimExpiredLeases {
        now: DateTime<Utc>,
        wf_task_tokens: Vec<TaskToken>,
        dlq_ids: Vec<DlqEntryId>,
    },
    ClaimOutboxBatch {
        ids: Vec<OutboxId>,
        lease_duration_ms: u64,
        now: DateTime<Utc>,
    },
    MarkOutboxDispatched {
        outbox_id: OutboxId,
        now: DateTime<Utc>,
    },
    FailOutboxMessage {
        outbox_id: OutboxId,
        error: String,
        retry_policy: RetryPolicy,
        dlq_id: DlqEntryId,
        now: DateTime<Utc>,
    },
    RedriveDlqEntry {
        dlq_id: DlqEntryId,
        wf_task_token: TaskToken,
        now: DateTime<Utc>,
    },
    PurgeDlqEntry {
        dlq_id: DlqEntryId,
    },
}

pub fn apply_mutation(state: &mut StoreState, mutation: &WalMutation) -> Result<(), ChronicleError> {
    match mutation {
        WalMutation::StartWorkflow {
            req,
            run_id,
            seed,
            wf_task_token,
            now,
        } => {
            if let Some(existing_run_id) = state.latest_runs.get(&req.workflow_id).cloned() {
                let existing_status = state
                    .executions
                    .get(&(req.workflow_id.clone(), existing_run_id.clone()))
                    .map(|e| e.status);

                match req.id_reuse_policy {
                    WorkflowIdReusePolicy::RejectDuplicate => {
                        return Err(ChronicleError::WorkflowAlreadyExists(
                            req.workflow_id.clone(),
                        ));
                    }
                    WorkflowIdReusePolicy::AllowDuplicateFailedOnly => {
                        if let Some(status) = existing_status
                            && !matches!(
                                status,
                                WorkflowStatus::Failed
                                    | WorkflowStatus::Canceled
                                    | WorkflowStatus::Terminated
                            )
                        {
                            return Err(ChronicleError::WorkflowAlreadyExists(
                                req.workflow_id.clone(),
                            ));
                        }
                    }
                    WorkflowIdReusePolicy::TerminateExisting => {
                        if let Some(exec) = state
                            .executions
                            .get_mut(&(req.workflow_id.clone(), existing_run_id.clone()))
                            && exec.status == WorkflowStatus::Running
                        {
                            exec.status = WorkflowStatus::Terminated;
                            exec.completed_at = Some(*now);
                            exec.updated_at = *now;
                            remove_run_timers(state, &req.workflow_id, &existing_run_id);
                            remove_run_pending_tasks(state, &req.workflow_id, &existing_run_id);
                        }
                    }
                }
            }

            insert_new_run(
                state,
                req.workflow_id.clone(),
                run_id.clone(),
                req.workflow_type.clone(),
                req.task_queue.clone(),
                req.input.clone(),
                req.retry_policy.clone(),
                *seed,
                None,
                None,
                req.search_attributes.clone(),
                wf_task_token.clone(),
                *now,
            )?;
            Ok(())
        }
        WalMutation::PollWorkflowTask {
            token,
            worker_id,
            lease_duration_ms,
            now,
        } => {
            let task = state
                .workflow_tasks
                .get_mut(token)
                .ok_or_else(|| ChronicleError::TaskNotFound(token.clone()))?;
            let wf_id = task.workflow_id.clone();
            let run_id = task.run_id.clone();
            let scheduled_event_id = task.scheduled_event_id;
            let attempt = task.attempt;
            task.leased_by = Some(worker_id.clone());
            task.lease_expires_at = Some(*now + to_delta(Duration::from_millis(*lease_duration_ms)));

            let started_event_id = append_event(
                state,
                &wf_id,
                &run_id,
                *now,
                EventPayload::WorkflowTaskStarted {
                    scheduled_event_id,
                    worker_id: worker_id.clone(),
                    attempt,
                },
            )?;
            if let Some(task) = state.workflow_tasks.get_mut(token) {
                task.started_event_id = Some(started_event_id);
            }
            Ok(())
        }
        WalMutation::CompleteWorkflowTask {
            token,
            worker_id,
            commands,
            generated_tokens,
            generated_run_ids,
            generated_dlq_ids,
            now,
        } => {
            let task = state
                .workflow_tasks
                .get(token)
                .cloned()
                .ok_or_else(|| ChronicleError::TaskNotFound(token.clone()))?;
            if task.leased_by.as_deref() != Some(worker_id.as_str()) {
                return Err(ChronicleError::LeaseOwnershipMismatch);
            }

            let wf_id = task.workflow_id.clone();
            let run_id = task.run_id.clone();
            let key = (wf_id.clone(), run_id.clone());
            let (wf_status, wf_task_queue, wf_type, parent_ref) = match state.executions.get(&key) {
                Some(exec) => (
                    exec.status,
                    exec.task_queue.clone(),
                    exec.workflow_type.clone(),
                    exec.parent.clone(),
                ),
                None => return Err(ChronicleError::WorkflowNotFound(wf_id)),
            };
            if wf_status.is_terminal() {
                return Err(ChronicleError::WorkflowNotRunning(wf_id));
            }

            let started_event_id = task.started_event_id.unwrap_or(task.scheduled_event_id);
            append_event(
                state,
                &wf_id,
                &run_id,
                *now,
                EventPayload::WorkflowTaskCompleted {
                    scheduled_event_id: task.scheduled_event_id,
                    started_event_id,
                    worker_id: worker_id.clone(),
                },
            )?;

            let mut tok_idx = 0usize;
            let mut next_token = || -> TaskToken {
                let t = generated_tokens
                    .get(tok_idx)
                    .cloned()
                    .unwrap_or_else(TaskToken::generate);
                tok_idx += 1;
                t
            };
            let mut run_idx = 0usize;
            let mut next_run_id = || -> RunId {
                let r = generated_run_ids
                    .get(run_idx)
                    .cloned()
                    .unwrap_or_else(RunId::generate);
                run_idx += 1;
                r
            };
            let mut dlq_idx = 0usize;
            let mut next_dlq_id = || -> DlqEntryId {
                let d = generated_dlq_ids
                    .get(dlq_idx)
                    .cloned()
                    .unwrap_or_else(DlqEntryId::generate);
                dlq_idx += 1;
                d
            };

            let mut terminal_reached = false;

            for cmd in commands {
                match cmd {
                    Command::ScheduleActivity {
                        seq,
                        activity_id,
                        activity_type,
                        task_queue,
                        input,
                        retry_policy,
                        schedule_to_close_timeout_ms,
                        start_to_close_timeout_ms,
                        heartbeat_timeout_ms,
                    } => {
                        let scheduled_event_id = append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::ActivityTaskScheduled {
                                seq: *seq,
                                activity_id: activity_id.clone(),
                                activity_type: activity_type.clone(),
                                task_queue: task_queue.clone(),
                                input: input.clone(),
                                retry_policy: retry_policy.clone(),
                                schedule_to_close_timeout_ms: *schedule_to_close_timeout_ms,
                                start_to_close_timeout_ms: *start_to_close_timeout_ms,
                                heartbeat_timeout_ms: *heartbeat_timeout_ms,
                            },
                        )?;
                        let schedule_to_close_deadline = schedule_to_close_timeout_ms
                            .map(|ms| *now + to_delta(Duration::from_millis(ms)));
                        let act_token = next_token();
                        state.activity_tasks.insert(
                            act_token.clone(),
                            ActivityTask {
                                token: act_token,
                                workflow_id: wf_id.clone(),
                                run_id: run_id.clone(),
                                scheduled_event_id,
                                activity_id: activity_id.clone(),
                                activity_type: activity_type.clone(),
                                task_queue: task_queue.clone(),
                                input: input.clone(),
                                retry_policy: retry_policy.clone(),
                                attempt: 1,
                                visible_at: *now,
                                created_at: *now,
                                leased_by: None,
                                lease_expires_at: None,
                                schedule_to_close_deadline,
                                start_to_close_timeout_ms: *start_to_close_timeout_ms,
                                heartbeat_timeout_ms: *heartbeat_timeout_ms,
                                last_heartbeat_at: None,
                                heartbeat_details: None,
                            },
                        );
                    }
                    Command::StartTimer {
                        seq,
                        timer_id,
                        duration_ms,
                    } => {
                        let fire_at = *now + to_delta(Duration::from_millis(*duration_ms));
                        let started_event_id = append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::TimerStarted {
                                seq: *seq,
                                timer_id: timer_id.clone(),
                                duration_ms: *duration_ms,
                                fire_at,
                            },
                        )?;
                        state.timers.insert(
                            (wf_id.clone(), run_id.clone(), started_event_id),
                            TimerRecord {
                                workflow_id: wf_id.clone(),
                                run_id: run_id.clone(),
                                started_event_id,
                                timer_id: timer_id.clone(),
                                fire_at,
                            },
                        );
                    }
                    Command::CancelTimer { timer_id } => {
                        let matched_key = state
                            .timers
                            .iter()
                            .find(|((w, r, _), rec)| {
                                w == &wf_id && r == &run_id && rec.timer_id == *timer_id
                            })
                            .map(|(k, _)| k.clone());
                        if let Some(tkey) = matched_key
                            && let Some(removed) = state.timers.remove(&tkey)
                        {
                            append_event(
                                state,
                                &wf_id,
                                &run_id,
                                *now,
                                EventPayload::TimerCanceled {
                                    started_event_id: removed.started_event_id,
                                    timer_id: removed.timer_id,
                                },
                            )?;
                        }
                    }
                    Command::RecordSideEffect { seq, payload } => {
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::SideEffectRecorded {
                                seq: *seq,
                                payload: payload.clone(),
                            },
                        )?;
                    }
                    Command::RecordMarker {
                        seq,
                        marker_name,
                        details,
                    } => {
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::MarkerRecorded {
                                seq: *seq,
                                marker_name: marker_name.clone(),
                                details: details.clone(),
                            },
                        )?;
                    }
                    Command::EnqueueOutbox {
                        seq,
                        outbox_id,
                        topic,
                        partition_key,
                        payload,
                        headers,
                    } => {
                        // Transactional outbox: appended atomically with history event.
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::OutboxEnqueued {
                                seq: *seq,
                                outbox_id: outbox_id.clone(),
                                topic: topic.clone(),
                                partition_key: partition_key.clone(),
                                payload: payload.clone(),
                                headers: headers.clone(),
                            },
                        )?;
                        state.outbox.insert(
                            outbox_id.clone(),
                            OutboxMessage {
                                id: outbox_id.clone(),
                                workflow_id: wf_id.clone(),
                                run_id: run_id.clone(),
                                topic: topic.clone(),
                                partition_key: partition_key.clone(),
                                payload: payload.clone(),
                                headers: headers.clone(),
                                status: OutboxStatus::Pending,
                                attempts: 0,
                                next_attempt_at: *now,
                                leased_until: None,
                                last_error: None,
                                created_at: *now,
                                dispatched_at: None,
                            },
                        );
                    }
                    Command::RegisterCompensation {
                        seq,
                        name,
                        activity_type,
                        task_queue,
                        input,
                        retry_policy,
                    } => {
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::SagaCompensationRegistered {
                                seq: *seq,
                                name: name.clone(),
                                activity_type: activity_type.clone(),
                                task_queue: task_queue.clone(),
                                input: input.clone(),
                                retry_policy: retry_policy.clone(),
                            },
                        )?;
                    }
                    Command::StartChildWorkflow {
                        seq,
                        child_workflow_id,
                        workflow_type,
                        task_queue,
                        input,
                        retry_policy,
                    } => {
                        let child_run_id = next_run_id();
                        let started_event_id = append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::ChildWorkflowStarted {
                                seq: *seq,
                                child_workflow_id: child_workflow_id.clone(),
                                child_run_id: child_run_id.clone(),
                                workflow_type: workflow_type.clone(),
                                task_queue: task_queue.clone(),
                                input: input.clone(),
                            },
                        )?;
                        let child_seed =
                            deterministic_seed_from_ids(child_workflow_id, &child_run_id);
                        insert_new_run(
                            state,
                            child_workflow_id.clone(),
                            child_run_id,
                            workflow_type.clone(),
                            task_queue.clone(),
                            input.clone(),
                            retry_policy.clone(),
                            child_seed,
                            Some(ParentRef {
                                workflow_id: wf_id.clone(),
                                run_id: run_id.clone(),
                                started_event_id,
                            }),
                            None,
                            BTreeMap::new(),
                            next_token(),
                            *now,
                        )?;
                    }
                    Command::CompleteWorkflow { output } => {
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::WorkflowExecutionCompleted {
                                output: output.clone(),
                            },
                        )?;
                        if let Some(exec) = state.executions.get_mut(&key) {
                            exec.status = WorkflowStatus::Completed;
                            exec.completed_at = Some(*now);
                            exec.output = Some(output.clone());
                        }
                        remove_run_timers(state, &wf_id, &run_id);
                        if let Some(parent) = &parent_ref {
                            append_event(
                                state,
                                &parent.workflow_id,
                                &parent.run_id,
                                *now,
                                EventPayload::ChildWorkflowCompleted {
                                    started_event_id: parent.started_event_id,
                                    child_workflow_id: wf_id.clone(),
                                    child_run_id: run_id.clone(),
                                    output: output.clone(),
                                },
                            )?;
                            schedule_workflow_task(
                                state,
                                &parent.workflow_id,
                                &parent.run_id,
                                next_token(),
                                *now,
                            )?;
                        }
                        terminal_reached = true;
                        break;
                    }
                    Command::FailWorkflow {
                        error_type,
                        message,
                    } => {
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::WorkflowExecutionFailed {
                                error_type: error_type.clone(),
                                message: message.clone(),
                            },
                        )?;
                        if let Some(exec) = state.executions.get_mut(&key) {
                            exec.status = WorkflowStatus::Failed;
                            exec.completed_at = Some(*now);
                            exec.failure = Some(FailureInfo {
                                error_type: error_type.clone(),
                                message: message.clone(),
                            });
                        }
                        let dlq_id = next_dlq_id();
                        state.dlq.insert(
                            dlq_id.clone(),
                            DlqEntry {
                                id: dlq_id,
                                source: DlqSource::Workflow,
                                workflow_id: wf_id.clone(),
                                run_id: run_id.clone(),
                                task_queue: wf_task_queue.clone(),
                                subject: wf_type.clone(),
                                payload: Value::Null,
                                error_type: error_type.clone(),
                                error_message: message.clone(),
                                attempts: task.attempt,
                                created_at: *now,
                                replayed_at: None,
                                outbox_id: None,
                            },
                        );
                        remove_run_timers(state, &wf_id, &run_id);
                        if let Some(parent) = &parent_ref {
                            append_event(
                                state,
                                &parent.workflow_id,
                                &parent.run_id,
                                *now,
                                EventPayload::ChildWorkflowFailed {
                                    started_event_id: parent.started_event_id,
                                    child_workflow_id: wf_id.clone(),
                                    child_run_id: run_id.clone(),
                                    error_type: error_type.clone(),
                                    message: message.clone(),
                                },
                            )?;
                            schedule_workflow_task(
                                state,
                                &parent.workflow_id,
                                &parent.run_id,
                                next_token(),
                                *now,
                            )?;
                        }
                        terminal_reached = true;
                        break;
                    }
                    Command::CancelWorkflow { details } => {
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::WorkflowExecutionCanceled {
                                details: details.clone(),
                            },
                        )?;
                        if let Some(exec) = state.executions.get_mut(&key) {
                            exec.status = WorkflowStatus::Canceled;
                            exec.completed_at = Some(*now);
                        }
                        remove_run_timers(state, &wf_id, &run_id);
                        terminal_reached = true;
                        break;
                    }
                    Command::ContinueAsNew { input } => {
                        let new_run_id = next_run_id();
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::WorkflowExecutionContinuedAsNew {
                                new_run_id: new_run_id.clone(),
                                input: input.clone(),
                            },
                        )?;
                        if let Some(exec) = state.executions.get_mut(&key) {
                            exec.status = WorkflowStatus::ContinuedAsNew;
                            exec.completed_at = Some(*now);
                        }
                        remove_run_timers(state, &wf_id, &run_id);
                        let new_seed = deterministic_seed_from_ids(&wf_id, &new_run_id);
                        let search_attrs = state
                            .executions
                            .get(&key)
                            .map(|e| e.search_attributes.clone())
                            .unwrap_or_default();
                        insert_new_run(
                            state,
                            wf_id.clone(),
                            new_run_id,
                            wf_type.clone(),
                            wf_task_queue.clone(),
                            input.clone(),
                            RetryPolicy::default(),
                            new_seed,
                            parent_ref.clone(),
                            Some(run_id.clone()),
                            search_attrs,
                            next_token(),
                            *now,
                        )?;
                        terminal_reached = true;
                        break;
                    }
                }
            }

            state.workflow_tasks.remove(token);
            state.pending_workflow_tasks.remove(&key);
            let reschedule = state.needs_reschedule.remove(&key);
            if reschedule && !terminal_reached {
                schedule_workflow_task(state, &wf_id, &run_id, next_token(), *now)?;
            }
            Ok(())
        }
        WalMutation::FailWorkflowTask {
            token,
            worker_id,
            cause,
            message,
            backoff_ms,
            now,
        } => {
            let task = state
                .workflow_tasks
                .get(token)
                .cloned()
                .ok_or_else(|| ChronicleError::TaskNotFound(token.clone()))?;
            if task.leased_by.as_deref() != Some(worker_id.as_str()) {
                return Err(ChronicleError::LeaseOwnershipMismatch);
            }
            let started_event_id = task.started_event_id.unwrap_or(task.scheduled_event_id);
            append_event(
                state,
                &task.workflow_id,
                &task.run_id,
                *now,
                EventPayload::WorkflowTaskFailed {
                    scheduled_event_id: task.scheduled_event_id,
                    started_event_id,
                    cause: *cause,
                    message: message.clone(),
                },
            )?;
            if let Some(t) = state.workflow_tasks.get_mut(token) {
                t.attempt = t.attempt.saturating_add(1);
                t.leased_by = None;
                t.lease_expires_at = None;
                t.visible_at = *now + to_delta(Duration::from_millis(*backoff_ms));
            }
            Ok(())
        }
        WalMutation::PollActivityTask {
            token,
            worker_id,
            lease_duration_ms,
            now,
        } => {
            let task = state
                .activity_tasks
                .get_mut(token)
                .ok_or_else(|| ChronicleError::TaskNotFound(token.clone()))?;
            let wf_id = task.workflow_id.clone();
            let run_id = task.run_id.clone();
            let scheduled_event_id = task.scheduled_event_id;
            let attempt = task.attempt;
            let effective_lease_ms = task
                .start_to_close_timeout_ms
                .unwrap_or(*lease_duration_ms)
                .min(*lease_duration_ms);
            task.leased_by = Some(worker_id.clone());
            task.lease_expires_at =
                Some(*now + to_delta(Duration::from_millis(effective_lease_ms)));
            task.last_heartbeat_at = Some(*now);

            append_event(
                state,
                &wf_id,
                &run_id,
                *now,
                EventPayload::ActivityTaskStarted {
                    scheduled_event_id,
                    attempt,
                    worker_id: worker_id.clone(),
                },
            )?;
            Ok(())
        }
        WalMutation::HeartbeatActivityTask {
            token,
            worker_id,
            details,
            lease_duration_ms,
            now,
        } => {
            let task = state
                .activity_tasks
                .get_mut(token)
                .ok_or_else(|| ChronicleError::TaskNotFound(token.clone()))?;
            if task.leased_by.as_deref() != Some(worker_id.as_str()) {
                return Err(ChronicleError::LeaseOwnershipMismatch);
            }
            task.last_heartbeat_at = Some(*now);
            task.lease_expires_at =
                Some(*now + to_delta(Duration::from_millis(*lease_duration_ms)));
            if details.is_some() {
                task.heartbeat_details = details.clone();
            }
            Ok(())
        }
        WalMutation::CompleteActivityTask {
            token,
            worker_id,
            output,
            wf_task_token,
            now,
        } => {
            let task = state
                .activity_tasks
                .get(token)
                .cloned()
                .ok_or_else(|| ChronicleError::TaskNotFound(token.clone()))?;
            if task.leased_by.as_deref() != Some(worker_id.as_str()) {
                return Err(ChronicleError::LeaseOwnershipMismatch);
            }
            state.activity_tasks.remove(token);
            append_event(
                state,
                &task.workflow_id,
                &task.run_id,
                *now,
                EventPayload::ActivityTaskCompleted {
                    scheduled_event_id: task.scheduled_event_id,
                    output: output.clone(),
                },
            )?;
            schedule_workflow_task(
                state,
                &task.workflow_id,
                &task.run_id,
                wf_task_token.clone(),
                *now,
            )?;
            Ok(())
        }
        WalMutation::FailActivityTask {
            token,
            worker_id,
            error_type,
            message,
            retryable,
            wf_task_token,
            dlq_id,
            now,
        } => {
            let task = state
                .activity_tasks
                .get(token)
                .cloned()
                .ok_or_else(|| ChronicleError::TaskNotFound(token.clone()))?;
            if task.leased_by.as_deref() != Some(worker_id.as_str()) {
                return Err(ChronicleError::LeaseOwnershipMismatch);
            }
            let seed = deterministic_seed_from_ids(&task.workflow_id, &task.run_id)
                ^ task.scheduled_event_id.get();
            let backoff = if *retryable && task.retry_policy.is_retryable(error_type) {
                task.retry_policy.next_backoff(task.attempt, seed)
            } else {
                None
            };
            let next_retry_at = backoff.map(|d| *now + to_delta(d));
            let exceeds_schedule_to_close = next_retry_at
                .zip(task.schedule_to_close_deadline)
                .is_some_and(|(next, deadline)| next >= deadline);

            if let Some(next_at) = next_retry_at
                && !exceeds_schedule_to_close
            {
                append_event(
                    state,
                    &task.workflow_id,
                    &task.run_id,
                    *now,
                    EventPayload::ActivityTaskFailed {
                        scheduled_event_id: task.scheduled_event_id,
                        error_type: error_type.clone(),
                        message: message.clone(),
                        attempt: task.attempt,
                        retryable: true,
                        next_retry_at: Some(next_at),
                        terminal: false,
                    },
                )?;
                if let Some(t) = state.activity_tasks.get_mut(token) {
                    t.attempt = t.attempt.saturating_add(1);
                    t.leased_by = None;
                    t.lease_expires_at = None;
                    t.visible_at = next_at;
                }
            } else {
                state.activity_tasks.remove(token);
                append_event(
                    state,
                    &task.workflow_id,
                    &task.run_id,
                    *now,
                    EventPayload::ActivityTaskFailed {
                        scheduled_event_id: task.scheduled_event_id,
                        error_type: error_type.clone(),
                        message: message.clone(),
                        attempt: task.attempt,
                        retryable: *retryable,
                        next_retry_at: None,
                        terminal: true,
                    },
                )?;
                state.dlq.insert(
                    dlq_id.clone(),
                    DlqEntry {
                        id: dlq_id.clone(),
                        source: DlqSource::Activity,
                        workflow_id: task.workflow_id.clone(),
                        run_id: task.run_id.clone(),
                        task_queue: task.task_queue.clone(),
                        subject: task.activity_type.clone(),
                        payload: task.input.clone(),
                        error_type: error_type.clone(),
                        error_message: message.clone(),
                        attempts: task.attempt,
                        created_at: *now,
                        replayed_at: None,
                        outbox_id: None,
                    },
                );
                schedule_workflow_task(
                    state,
                    &task.workflow_id,
                    &task.run_id,
                    wf_task_token.clone(),
                    *now,
                )?;
            }
            Ok(())
        }
        WalMutation::SignalWorkflow {
            workflow_id,
            signal_name,
            payload,
            wf_task_token,
            now,
        } => {
            let run_id = state
                .latest_runs
                .get(workflow_id)
                .cloned()
                .ok_or_else(|| ChronicleError::WorkflowNotFound(workflow_id.clone()))?;
            let status = state
                .executions
                .get(&(workflow_id.clone(), run_id.clone()))
                .map(|e| e.status);
            if status != Some(WorkflowStatus::Running) {
                return Err(ChronicleError::WorkflowNotRunning(workflow_id.clone()));
            }
            append_event(
                state,
                workflow_id,
                &run_id,
                *now,
                EventPayload::SignalReceived {
                    signal_name: signal_name.clone(),
                    payload: payload.clone(),
                },
            )?;
            schedule_workflow_task(state, workflow_id, &run_id, wf_task_token.clone(), *now)?;
            Ok(())
        }
        WalMutation::RequestCancelWorkflow {
            workflow_id,
            reason,
            wf_task_token,
            now,
        } => {
            let run_id = state
                .latest_runs
                .get(workflow_id)
                .cloned()
                .ok_or_else(|| ChronicleError::WorkflowNotFound(workflow_id.clone()))?;
            let status = state
                .executions
                .get(&(workflow_id.clone(), run_id.clone()))
                .map(|e| e.status);
            if status != Some(WorkflowStatus::Running) {
                return Err(ChronicleError::WorkflowNotRunning(workflow_id.clone()));
            }
            append_event(
                state,
                workflow_id,
                &run_id,
                *now,
                EventPayload::WorkflowExecutionCancelRequested {
                    reason: reason.clone(),
                },
            )?;
            schedule_workflow_task(state, workflow_id, &run_id, wf_task_token.clone(), *now)?;
            Ok(())
        }
        WalMutation::FireDueTimers {
            now,
            wf_task_tokens,
        } => {
            let due_keys: Vec<(WorkflowId, RunId, EventId)> = state
                .timers
                .iter()
                .filter(|(_, rec)| rec.fire_at <= *now)
                .map(|(k, _)| k.clone())
                .collect();
            let mut tok_idx = 0usize;
            for key in due_keys {
                if let Some(rec) = state.timers.remove(&key) {
                    append_event(
                        state,
                        &rec.workflow_id,
                        &rec.run_id,
                        *now,
                        EventPayload::TimerFired {
                            started_event_id: rec.started_event_id,
                            timer_id: rec.timer_id,
                        },
                    )?;
                    let token = wf_task_tokens
                        .get(tok_idx)
                        .cloned()
                        .unwrap_or_else(TaskToken::generate);
                    tok_idx += 1;
                    schedule_workflow_task(state, &rec.workflow_id, &rec.run_id, token, *now)?;
                }
            }
            Ok(())
        }
        WalMutation::ReclaimExpiredLeases {
            now,
            wf_task_tokens,
            dlq_ids,
        } => {
            // Reclaim expired workflow task leases.
            for task in state.workflow_tasks.values_mut() {
                if task.leased_by.is_some()
                    && task.lease_expires_at.is_some_and(|exp| exp <= *now)
                {
                    task.leased_by = None;
                    task.lease_expires_at = None;
                    task.attempt = task.attempt.saturating_add(1);
                    task.visible_at = *now;
                }
            }

            // Detect timed-out activity tasks.
            let mut timed_out: Vec<(TaskToken, TimeoutType)> = Vec::new();
            for (tok, task) in &state.activity_tasks {
                if task
                    .schedule_to_close_deadline
                    .is_some_and(|deadline| deadline <= *now)
                {
                    timed_out.push((tok.clone(), TimeoutType::ScheduleToClose));
                } else if task.leased_by.is_some()
                    && task.lease_expires_at.is_some_and(|exp| exp <= *now)
                {
                    timed_out.push((tok.clone(), TimeoutType::StartToClose));
                } else if task.leased_by.is_some()
                    && let Some(hb_ms) = task.heartbeat_timeout_ms
                    && let Some(last_hb) = task.last_heartbeat_at
                    && last_hb + to_delta(Duration::from_millis(hb_ms)) <= *now
                {
                    timed_out.push((tok.clone(), TimeoutType::Heartbeat));
                }
            }

            let mut tok_idx = 0usize;
            let mut dlq_idx = 0usize;
            for (act_tok, timeout_type) in timed_out {
                let Some(task) = state.activity_tasks.get(&act_tok).cloned() else {
                    continue;
                };
                let seed = deterministic_seed_from_ids(&task.workflow_id, &task.run_id)
                    ^ task.scheduled_event_id.get();
                let allow_retry = !matches!(timeout_type, TimeoutType::ScheduleToClose);
                let backoff = if allow_retry {
                    task.retry_policy.next_backoff(task.attempt, seed)
                } else {
                    None
                };
                let next_retry_at = backoff.map(|d| *now + to_delta(d));
                let exceeds_stc = next_retry_at
                    .zip(task.schedule_to_close_deadline)
                    .is_some_and(|(next, deadline)| next >= deadline);

                if let Some(next_at) = next_retry_at
                    && !exceeds_stc
                {
                    append_event(
                        state,
                        &task.workflow_id,
                        &task.run_id,
                        *now,
                        EventPayload::ActivityTaskTimedOut {
                            scheduled_event_id: task.scheduled_event_id,
                            timeout_type,
                            attempt: task.attempt,
                            terminal: false,
                        },
                    )?;
                    if let Some(t) = state.activity_tasks.get_mut(&act_tok) {
                        t.attempt = t.attempt.saturating_add(1);
                        t.leased_by = None;
                        t.lease_expires_at = None;
                        t.last_heartbeat_at = None;
                        t.visible_at = next_at;
                    }
                } else {
                    state.activity_tasks.remove(&act_tok);
                    append_event(
                        state,
                        &task.workflow_id,
                        &task.run_id,
                        *now,
                        EventPayload::ActivityTaskTimedOut {
                            scheduled_event_id: task.scheduled_event_id,
                            timeout_type,
                            attempt: task.attempt,
                            terminal: true,
                        },
                    )?;
                    let dlq_id = dlq_ids
                        .get(dlq_idx)
                        .cloned()
                        .unwrap_or_else(DlqEntryId::generate);
                    dlq_idx += 1;
                    state.dlq.insert(
                        dlq_id.clone(),
                        DlqEntry {
                            id: dlq_id,
                            source: DlqSource::Activity,
                            workflow_id: task.workflow_id.clone(),
                            run_id: task.run_id.clone(),
                            task_queue: task.task_queue.clone(),
                            subject: task.activity_type.clone(),
                            payload: task.input.clone(),
                            error_type: format!("{timeout_type:?}Timeout"),
                            error_message: format!("activity {} timed out", task.activity_type),
                            attempts: task.attempt,
                            created_at: *now,
                            replayed_at: None,
                            outbox_id: None,
                        },
                    );
                    let wf_tok = wf_task_tokens
                        .get(tok_idx)
                        .cloned()
                        .unwrap_or_else(TaskToken::generate);
                    tok_idx += 1;
                    schedule_workflow_task(state, &task.workflow_id, &task.run_id, wf_tok, *now)?;
                }
            }
            Ok(())
        }
        WalMutation::ClaimOutboxBatch {
            ids,
            lease_duration_ms,
            now,
        } => {
            let lease_until = *now + to_delta(Duration::from_millis(*lease_duration_ms));
            for id in ids {
                if let Some(msg) = state.outbox.get_mut(id) {
                    msg.leased_until = Some(lease_until);
                    msg.attempts = msg.attempts.saturating_add(1);
                }
            }
            Ok(())
        }
        WalMutation::MarkOutboxDispatched { outbox_id, now } => {
            let msg = state
                .outbox
                .get_mut(outbox_id)
                .ok_or_else(|| ChronicleError::OutboxNotFound(outbox_id.clone()))?;
            msg.status = OutboxStatus::Dispatched;
            msg.dispatched_at = Some(*now);
            msg.leased_until = None;
            msg.last_error = None;
            Ok(())
        }
        WalMutation::FailOutboxMessage {
            outbox_id,
            error,
            retry_policy,
            dlq_id,
            now,
        } => {
            let msg = state
                .outbox
                .get_mut(outbox_id)
                .ok_or_else(|| ChronicleError::OutboxNotFound(outbox_id.clone()))?;
            msg.leased_until = None;
            msg.last_error = Some(error.clone());
            let seed = deterministic_seed_from_ids(&msg.workflow_id, &msg.run_id);
            if let Some(backoff) = retry_policy.next_backoff(msg.attempts, seed) {
                msg.next_attempt_at = *now + to_delta(backoff);
            } else {
                msg.status = OutboxStatus::DeadLettered;
                let entry = DlqEntry {
                    id: dlq_id.clone(),
                    source: DlqSource::Outbox,
                    workflow_id: msg.workflow_id.clone(),
                    run_id: msg.run_id.clone(),
                    task_queue: TaskQueue::from("outbox"),
                    subject: msg.topic.clone(),
                    payload: msg.payload.clone(),
                    error_type: "OutboxDeliveryFailed".into(),
                    error_message: error.clone(),
                    attempts: msg.attempts,
                    created_at: *now,
                    replayed_at: None,
                    outbox_id: Some(msg.id.clone()),
                };
                state.dlq.insert(dlq_id.clone(), entry);
            }
            Ok(())
        }
        WalMutation::RedriveDlqEntry {
            dlq_id,
            wf_task_token,
            now,
        } => {
            let entry = state
                .dlq
                .get_mut(dlq_id)
                .ok_or_else(|| ChronicleError::DlqEntryNotFound(dlq_id.clone()))?;
            entry.replayed_at = Some(*now);
            let source = entry.source;
            let outbox_id = entry.outbox_id.clone();
            let wf_id = entry.workflow_id.clone();
            let run_id = entry.run_id.clone();
            let subject = entry.subject.clone();
            let payload = entry.payload.clone();

            match source {
                DlqSource::Outbox => {
                    if let Some(oid) = outbox_id
                        && let Some(msg) = state.outbox.get_mut(&oid)
                    {
                        msg.status = OutboxStatus::Pending;
                        msg.attempts = 0;
                        msg.next_attempt_at = *now;
                        msg.leased_until = None;
                        msg.last_error = None;
                    }
                }
                DlqSource::Activity | DlqSource::SagaCompensation => {
                    if let Some(exec) = state.executions.get(&(wf_id.clone(), run_id.clone()))
                        && exec.status == WorkflowStatus::Running
                    {
                        append_event(
                            state,
                            &wf_id,
                            &run_id,
                            *now,
                            EventPayload::SignalReceived {
                                signal_name: "dlq_redrive".into(),
                                payload: json!({
                                    "dlq_id": dlq_id,
                                    "subject": subject,
                                    "payload": payload,
                                }),
                            },
                        )?;
                        schedule_workflow_task(state, &wf_id, &run_id, wf_task_token.clone(), *now)?;
                    }
                }
                DlqSource::Workflow => {}
            }
            Ok(())
        }
        WalMutation::PurgeDlqEntry { dlq_id } => {
            state
                .dlq
                .remove(dlq_id)
                .ok_or_else(|| ChronicleError::DlqEntryNotFound(dlq_id.clone()))?;
            Ok(())
        }
    }
}

pub fn pick_workflow_task(
    state: &StoreState,
    task_queue: &TaskQueue,
    now: DateTime<Utc>,
) -> Option<TaskToken> {
    state
        .workflow_tasks
        .values()
        .filter(|t| {
            &t.task_queue == task_queue
                && t.visible_at <= now
                && (t.leased_by.is_none() || t.lease_expires_at.is_some_and(|exp| exp <= now))
        })
        .min_by_key(|t| (t.visible_at, t.created_at, t.scheduled_event_id))
        .map(|t| t.token.clone())
}

pub fn pick_activity_task(
    state: &StoreState,
    task_queue: &TaskQueue,
    now: DateTime<Utc>,
) -> Option<TaskToken> {
    state
        .activity_tasks
        .values()
        .filter(|t| {
            &t.task_queue == task_queue
                && t.visible_at <= now
                && (t.leased_by.is_none() || t.lease_expires_at.is_some_and(|exp| exp <= now))
        })
        .min_by_key(|t| (t.visible_at, t.created_at, t.scheduled_event_id))
        .map(|t| t.token.clone())
}

pub fn count_reclaimable(state: &StoreState, now: DateTime<Utc>) -> ReclaimReport {
    let mut report = ReclaimReport {
        workflow_tasks_reclaimed: state
            .workflow_tasks
            .values()
            .filter(|t| t.leased_by.is_some() && t.lease_expires_at.is_some_and(|exp| exp <= now))
            .count(),
        ..Default::default()
    };

    for task in state.activity_tasks.values() {
        let stc_expired = task
            .schedule_to_close_deadline
            .is_some_and(|deadline| deadline <= now);
        let start_to_close_expired =
            task.leased_by.is_some() && task.lease_expires_at.is_some_and(|exp| exp <= now);
        let hb_expired = task.leased_by.is_some()
            && task
                .heartbeat_timeout_ms
                .zip(task.last_heartbeat_at)
                .is_some_and(|(ms, last)| last + to_delta(Duration::from_millis(ms)) <= now);

        if !(stc_expired || start_to_close_expired || hb_expired) {
            continue;
        }
        let seed = deterministic_seed_from_ids(&task.workflow_id, &task.run_id)
            ^ task.scheduled_event_id.get();
        let next = if stc_expired {
            None
        } else {
            task.retry_policy
                .next_backoff(task.attempt, seed)
                .map(|d| now + to_delta(d))
        };
        let exceeds_stc = next
            .zip(task.schedule_to_close_deadline)
            .is_some_and(|(n, d)| n >= d);
        if next.is_some() && !exceeds_stc {
            report.activity_tasks_retried += 1;
        } else {
            report.activity_tasks_timed_out_terminal += 1;
        }
    }
    report
}

pub fn count_due_timers(state: &StoreState, now: DateTime<Utc>) -> usize {
    state.timers.values().filter(|t| t.fire_at <= now).count()
}

pub fn resolve_seed(req: &StartWorkflowRequest, run_id: &RunId) -> u64 {
    req.seed
        .unwrap_or_else(|| deterministic_seed_from_ids(&req.workflow_id, run_id))
}
