use crate::json::check_payload;
use crate::state::StoreState;
use crate::txn::Txn;
use chronicle_core::{
    ActivityTask, ChronicleError, Command, DlqEntry, DlqEntryId, DlqSource, EventId, EventPayload,
    FailureInfo, HistoryEvent, OutboxId, OutboxMessage, OutboxStatus, ParentRef, ReclaimReport,
    RetryPolicy, RunId, StartWorkflowRequest, TaskQueue, TaskToken, TimeoutType, TimerRecord,
    WorkflowExecutionRecord, WorkflowId, WorkflowIdReusePolicy, WorkflowStatus, WorkflowTask,
    WorkflowTaskFailureCause, splitmix64,
};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

/// The end of 9999, the last year of four digits. RFC 3339 has no later ones, so clients that read
/// timestamps may not either.
const FAR_FUTURE: DateTime<Utc> = match DateTime::from_timestamp(253_402_300_799, 0) {
    Some(time) => time,
    None => DateTime::<Utc>::MAX_UTC,
};

/// The time `duration` after `start`, or [`FAR_FUTURE`] if that is earlier.
fn add(start: DateTime<Utc>, duration: Duration, rules: u32) -> DateTime<Utc> {
    let end = match TimeDelta::from_std(duration) {
        Ok(delta) => start.checked_add_signed(delta),
        // Such durations used to count as zero.
        Err(_) if rules < RULES_CAPPED => Some(start),
        Err(_) => None,
    };
    match end {
        Some(end) if rules < RULES_CAPPED => end,
        Some(end) => end.min(FAR_FUTURE),
        None => FAR_FUTURE,
    }
}

fn add_ms(start: DateTime<Utc>, ms: u64, rules: u32) -> DateTime<Utc> {
    add(start, Duration::from_millis(ms), rules)
}

fn append_event(
    state: &mut Txn<'_>,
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
    state.histories.append(
        key,
        HistoryEvent {
            event_id,
            timestamp,
            payload,
        },
    );
    Ok(event_id)
}

/// Number of attempts at one workflow task that are recorded in full. The first ones show how the
/// trouble began; a task that keeps failing after that must not make the history grow without end.
const MAX_RECORDED_ATTEMPTS: u32 = 30;

/// Overwrites the last or second to last event of a run. No completed turn has seen those that
/// belong to a workflow task still being attempted.
fn replace_event(
    state: &mut Txn<'_>,
    key: &(WorkflowId, RunId),
    index: usize,
    event: HistoryEvent,
) {
    if let Some(exec) = state.executions.get_mut(key) {
        exec.updated_at = event.timestamp;
    }
    state.histories.replace(key, index, event);
}

/// Position of the failure recorded for the attempt that started with event `started`, provided
/// nothing has happened since.
fn last_failure(state: &Txn<'_>, key: &(WorkflowId, RunId), started: EventId) -> Option<usize> {
    let events = state.histories.get(key)?;
    let last = events.len().checked_sub(1)?;
    matches!(
        events[last].payload,
        EventPayload::WorkflowTaskFailed { started_event_id, .. } if started_event_id == started
    )
    .then_some(last)
}

/// Position of event `started`, provided nothing but the failure of that attempt has happened since.
fn last_start(state: &Txn<'_>, key: &(WorkflowId, RunId), started: EventId) -> Option<usize> {
    let events = state.histories.get(key)?;
    let end = last_failure(state, key, started).unwrap_or(events.len());
    let index = end.checked_sub(1)?;
    (events[index].event_id == started).then_some(index)
}

/// The signals and cancellation requests that arrived after the workflow task attempt that started
/// with event `started`.
fn unseen_requests(
    state: &Txn<'_>,
    key: &(WorkflowId, RunId),
    started: EventId,
) -> Vec<EventPayload> {
    let events = state.histories.get(key).map_or(&[][..], Vec::as_slice);
    let unseen = events.iter().rev().take_while(|e| e.event_id > started);
    let mut requests: Vec<_> = unseen
        .map(|e| &e.payload)
        .filter(|payload| {
            matches!(
                payload,
                EventPayload::SignalReceived { .. }
                    | EventPayload::WorkflowExecutionCancelRequested { .. }
            )
        })
        .cloned()
        .collect();
    requests.reverse();
    requests
}

/// How often in a row a run may be kept from closing by new signals, so that a steady stream of them
/// cannot keep it open for good.
const MAX_REJECTED_CLOSES: u32 = 10;

/// Whether a turn closes the run for good. Later commands are ignored, and a run that continues as
/// new hands over what it has not seen.
fn ends_workflow(commands: &[Command]) -> bool {
    let closing = commands.iter().find(|command| {
        matches!(
            command,
            Command::CompleteWorkflow { .. }
                | Command::FailWorkflow { .. }
                | Command::CancelWorkflow { .. }
                | Command::ContinueAsNew { .. }
        )
    });
    closing.is_some_and(|command| !matches!(command, Command::ContinueAsNew { .. }))
}

/// Whether something the current attempt at `task` has not seen keeps the run from closing.
fn must_see_requests(state: &Txn<'_>, task: &WorkflowTask, started: EventId) -> bool {
    let is_cancellation = |payload: &EventPayload| {
        matches!(
            payload,
            EventPayload::WorkflowExecutionCancelRequested { .. }
        )
    };
    let key = (task.workflow_id.clone(), task.run_id.clone());
    let unseen = unseen_requests(state, &key, started);
    if unseen.iter().any(is_cancellation) {
        // Workflows can only tell whether there was a cancellation at all, so this holds up a run
        // once at most, and needs no limit.
        let events = state.histories.get(&key).map_or(&[][..], Vec::as_slice);
        let mut seen = events.iter().take_while(|e| e.event_id <= started);
        if !seen.any(|e| is_cancellation(&e.payload)) {
            return true;
        }
    }
    let has_signal = unseen.iter().any(|payload| !is_cancellation(payload));
    has_signal && task.rejected_closes < MAX_REJECTED_CLOSES
}

fn schedule_workflow_task(
    state: &mut Txn<'_>,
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
            rejected_closes: 0,
            created_at: now,
            visible_at: now,
            leased_by: None,
            lease_expires_at: None,
        },
    );
    state.pending_workflow_tasks.insert(key);
    Ok(())
}

fn is_open(state: &Txn<'_>, run: &ParentRef) -> bool {
    state
        .executions
        .get(&(run.workflow_id.clone(), run.run_id.clone()))
        .is_some_and(|exec| !exec.status.is_terminal())
}

/// Whether the latest run of a workflow is open.
fn is_running(state: &Txn<'_>, wf_id: &WorkflowId) -> bool {
    state
        .latest_runs
        .get(wf_id)
        .and_then(|run_id| state.executions.get(&(wf_id.clone(), run_id.clone())))
        .is_some_and(|exec| !exec.status.is_terminal())
}

#[allow(clippy::too_many_arguments)]
fn notify_parent_of_failure(
    state: &mut Txn<'_>,
    parent: &ParentRef,
    child_workflow_id: &WorkflowId,
    child_run_id: &RunId,
    error_type: &str,
    message: &str,
    token: TaskToken,
    now: DateTime<Utc>,
) -> Result<(), ChronicleError> {
    append_event(
        state,
        &parent.workflow_id,
        &parent.run_id,
        now,
        EventPayload::ChildWorkflowFailed {
            started_event_id: parent.started_event_id,
            child_workflow_id: child_workflow_id.clone(),
            child_run_id: child_run_id.clone(),
            error_type: error_type.to_owned(),
            message: message.to_owned(),
        },
    )?;
    schedule_workflow_task(state, &parent.workflow_id, &parent.run_id, token, now)
}

fn remove_run_timers(state: &mut Txn<'_>, wf_id: &WorkflowId, run_id: &RunId) {
    state
        .timers
        .retain(|(w, r, _), _| !(w == wf_id && r == run_id));
}

fn remove_run_pending_tasks(state: &mut Txn<'_>, wf_id: &WorkflowId, run_id: &RunId) {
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
    state: &mut Txn<'_>,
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
    state.histories.create(key);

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
        /// For telling the parent of a run that gets terminated.
        #[serde(default)]
        parent_task_token: Option<TaskToken>,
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
    /// Extends the lease of a running activity. Unlike a heartbeat, which only the activity itself
    /// can send, this says nothing about its progress.
    RenewActivityLease {
        token: TaskToken,
        worker_id: String,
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

// Versions of the rules in this file. Later mutations in a WAL rely on the effects that earlier ones
// had at the time, so each has to be replayed by the rules it was logged under. Raise `RULES_CURRENT`
// with every change to the effects of an existing mutation, and keep the old behaviour for lower
// versions.

/// Rules of WAL frames from before these were numbered.
pub(crate) const RULES_UNNUMBERED: u32 = 0;
/// Rules of numbered WAL frames that do not name any.
pub(crate) const RULES_NUMBERED: u32 = 1;
/// Closed parents hear nothing more from their children, and the attempts recorded for a workflow
/// task are limited.
const RULES_BOUNDED: u32 = 2;
/// Deadlines are capped at [`FAR_FUTURE`], runs that continue as new pass on their retry policy and
/// the signals and cancellations that their last turn has not seen, children cannot take the ID of a
/// running workflow, only dead-lettered outbox messages can be redriven, which settles all of their
/// DLQ entries, and failed activities can be redriven once.
const RULES_CAPPED: u32 = 3;
/// A run does not complete, fail or end as canceled in a turn that has not seen the latest signals
/// and cancellation. The turn is repeated instead.
const RULES_SEEN: u32 = 4;
/// Canceling a timer leads to another turn, in which the workflow learns that it was canceled.
const RULES_CANCELED: u32 = 5;
/// The rules that mutations are logged under, unless the store was told to use earlier ones.
pub const RULES_CURRENT: u32 = RULES_CANCELED;
/// The earliest rules that new mutations can be logged under. Versions that only know earlier ones
/// do not check which rules a frame needs, so they cannot be relied on to read any.
pub const RULES_OLDEST_WRITABLE: u32 = RULES_BOUNDED;

/// Applies a mutation, or leaves `state` as it was if that fails.
pub fn apply_mutation(
    state: &mut StoreState,
    mutation: &WalMutation,
) -> Result<(), ChronicleError> {
    check_payloads(mutation)?;
    apply_mutation_by(state, mutation, RULES_CURRENT)
}

/// Fails if a payload that `mutation` would add is nested too deeply. Not for mutations from a WAL,
/// which earlier versions may have written without this check.
pub(crate) fn check_payloads(mutation: &WalMutation) -> Result<(), ChronicleError> {
    match mutation {
        WalMutation::StartWorkflow { req, .. } => check_payload(&req.input),
        WalMutation::CompleteWorkflowTask { commands, .. } => commands
            .iter()
            .filter_map(command_payload)
            .try_for_each(check_payload),
        WalMutation::HeartbeatActivityTask { details, .. } => {
            details.as_ref().map_or(Ok(()), check_payload)
        }
        WalMutation::CompleteActivityTask { output, .. } => check_payload(output),
        WalMutation::SignalWorkflow { payload, .. } => check_payload(payload),
        WalMutation::PollWorkflowTask { .. }
        | WalMutation::FailWorkflowTask { .. }
        | WalMutation::PollActivityTask { .. }
        | WalMutation::RenewActivityLease { .. }
        | WalMutation::FailActivityTask { .. }
        | WalMutation::RequestCancelWorkflow { .. }
        | WalMutation::FireDueTimers { .. }
        | WalMutation::ReclaimExpiredLeases { .. }
        | WalMutation::ClaimOutboxBatch { .. }
        | WalMutation::MarkOutboxDispatched { .. }
        | WalMutation::FailOutboxMessage { .. }
        | WalMutation::RedriveDlqEntry { .. }
        | WalMutation::PurgeDlqEntry { .. } => Ok(()),
    }
}

fn command_payload(command: &Command) -> Option<&Value> {
    match command {
        Command::ScheduleActivity { input, .. }
        | Command::RegisterCompensation { input, .. }
        | Command::StartChildWorkflow { input, .. }
        | Command::ContinueAsNew { input } => Some(input),
        Command::RecordSideEffect { payload, .. } | Command::EnqueueOutbox { payload, .. } => {
            Some(payload)
        }
        Command::RecordMarker { details, .. } | Command::CancelWorkflow { details } => {
            Some(details)
        }
        Command::CompleteWorkflow { output } => Some(output),
        Command::StartTimer { .. } | Command::CancelTimer { .. } | Command::FailWorkflow { .. } => {
            None
        }
    }
}

/// Like [`apply_mutation`], for a mutation logged under earlier `rules`.
pub(crate) fn apply_mutation_by(
    state: &mut StoreState,
    mutation: &WalMutation,
    rules: u32,
) -> Result<(), ChronicleError> {
    let mut txn = Txn::begin(state);
    apply(&mut txn, mutation, rules)?;
    txn.commit();
    Ok(())
}

/// Applies a mutation within `state`, which must not be committed if this fails.
pub(crate) fn apply(
    state: &mut Txn<'_>,
    mutation: &WalMutation,
    rules: u32,
) -> Result<(), ChronicleError> {
    let legacy = rules == RULES_UNNUMBERED;
    match mutation {
        WalMutation::StartWorkflow {
            req,
            run_id,
            seed,
            wf_task_token,
            parent_task_token,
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
                            let parent = exec.parent.clone();
                            remove_run_timers(state, &req.workflow_id, &existing_run_id);
                            remove_run_pending_tasks(state, &req.workflow_id, &existing_run_id);
                            if let (Some(parent), Some(token)) = (parent, parent_task_token)
                                && is_open(state, &parent)
                            {
                                notify_parent_of_failure(
                                    state,
                                    &parent,
                                    &req.workflow_id,
                                    &existing_run_id,
                                    "ChildWorkflowTerminated",
                                    "child workflow was terminated",
                                    token.clone(),
                                    *now,
                                )?;
                            }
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
            let previous_start = task.started_event_id;
            task.leased_by = Some(worker_id.clone());
            task.lease_expires_at = Some(add_ms(*now, *lease_duration_ms, rules));

            let payload = EventPayload::WorkflowTaskStarted {
                scheduled_event_id,
                worker_id: worker_id.clone(),
                attempt,
            };
            let key = (wf_id, run_id);
            let limited = rules >= RULES_BOUNDED && attempt > MAX_RECORDED_ATTEMPTS;
            if limited
                && let Some(event_id) = previous_start
                && let Some(index) = last_start(state, &key, event_id)
            {
                let event = HistoryEvent {
                    event_id,
                    timestamp: *now,
                    payload,
                };
                replace_event(state, &key, index, event);
                return Ok(());
            }
            let started_event_id = append_event(state, &key.0, &key.1, *now, payload)?;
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
            if rules >= RULES_SEEN
                && ends_workflow(commands)
                && must_see_requests(state, &task, started_event_id)
            {
                // None of the commands take effect, as if the attempt had failed. The next one
                // starts from the same point, but sees everything recorded so far.
                append_event(
                    state,
                    &wf_id,
                    &run_id,
                    *now,
                    EventPayload::WorkflowTaskFailed {
                        scheduled_event_id: task.scheduled_event_id,
                        started_event_id,
                        // One of its own could not be read by earlier versions.
                        cause: WorkflowTaskFailureCause::UnhandledError,
                        message: "not closed yet: a signal or cancellation arrived during this \
                                  turn, which is repeated so that the workflow can see it"
                            .into(),
                    },
                )?;
                state.needs_reschedule.remove(&key);
                if let Some(t) = state.workflow_tasks.get_mut(token) {
                    t.attempt = t.attempt.saturating_add(1);
                    t.rejected_closes = t.rejected_closes.saturating_add(1);
                    t.leased_by = None;
                    t.lease_expires_at = None;
                    t.visible_at = *now;
                }
                return Ok(());
            }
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
                // Older WALs hold at most four IDs per turn. The rest must come out the same each
                // time the WAL is replayed.
                let r = generated_run_ids.get(run_idx).cloned().unwrap_or_else(|| {
                    RunId::new(format!("{run_id}-{}-{run_idx}", task.scheduled_event_id))
                });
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
                        let schedule_to_close_deadline =
                            schedule_to_close_timeout_ms.map(|ms| add_ms(*now, ms, rules));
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
                                started_at: None,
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
                        let fire_at = add_ms(*now, *duration_ms, rules);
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
                            // Something may be waiting for the timer.
                            if rules >= RULES_CANCELED {
                                state.needs_reschedule.insert(key.clone());
                            }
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
                        // The running workflow could no longer be reached by its ID. That of a
                        // closed one is free, so that a parent can run the same child repeatedly.
                        if rules >= RULES_CAPPED && is_running(state, child_workflow_id) {
                            let parent = ParentRef {
                                workflow_id: wf_id.clone(),
                                run_id: run_id.clone(),
                                started_event_id,
                            };
                            notify_parent_of_failure(
                                state,
                                &parent,
                                child_workflow_id,
                                &child_run_id,
                                "ChildWorkflowAlreadyExists",
                                &format!("workflow is already running: {child_workflow_id}"),
                                next_token(),
                                *now,
                            )?;
                            continue;
                        }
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
                        if let Some(parent) = &parent_ref
                            && (rules < RULES_BOUNDED || is_open(state, parent))
                        {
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
                        if let Some(parent) = &parent_ref
                            && (rules < RULES_BOUNDED || is_open(state, parent))
                        {
                            notify_parent_of_failure(
                                state,
                                parent,
                                &wf_id,
                                &run_id,
                                error_type,
                                message,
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
                        if let Some(parent) = &parent_ref
                            && !legacy
                            && is_open(state, parent)
                        {
                            let reason = details.as_str().unwrap_or("no details");
                            // Not "WorkflowCanceled": a parent passing that on would count as
                            // canceled itself.
                            notify_parent_of_failure(
                                state,
                                parent,
                                &wf_id,
                                &run_id,
                                "ChildWorkflowCanceled",
                                &format!("child workflow was canceled: {reason}"),
                                next_token(),
                                *now,
                            )?;
                        }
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
                        let first_event = state.histories.get(&key).and_then(|h| h.first());
                        let retry_policy = match first_event.map(|e| &e.payload) {
                            Some(EventPayload::WorkflowExecutionStarted {
                                retry_policy, ..
                            }) if rules >= RULES_CAPPED => retry_policy.clone(),
                            _ => RetryPolicy::default(),
                        };
                        let new_seed = deterministic_seed_from_ids(&wf_id, &new_run_id);
                        let search_attrs = state
                            .executions
                            .get(&key)
                            .map(|e| e.search_attributes.clone())
                            .unwrap_or_default();
                        insert_new_run(
                            state,
                            wf_id.clone(),
                            new_run_id.clone(),
                            wf_type.clone(),
                            wf_task_queue.clone(),
                            input.clone(),
                            retry_policy,
                            new_seed,
                            parent_ref.clone(),
                            Some(run_id.clone()),
                            search_attrs,
                            next_token(),
                            *now,
                        )?;
                        if rules >= RULES_CAPPED {
                            // The first turn of the new run sees them, as it has not started yet.
                            for payload in unseen_requests(state, &key, started_event_id) {
                                append_event(state, &wf_id, &new_run_id, *now, payload)?;
                            }
                        }
                        terminal_reached = true;
                        break;
                    }
                }
            }

            state.workflow_tasks.remove(token);
            state.pending_workflow_tasks.remove(&key);
            if terminal_reached && !legacy {
                state
                    .activity_tasks
                    .retain(|_, t| !(t.workflow_id == wf_id && t.run_id == run_id));
            }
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
            let payload = EventPayload::WorkflowTaskFailed {
                scheduled_event_id: task.scheduled_event_id,
                started_event_id,
                cause: *cause,
                message: message.clone(),
            };
            let key = (task.workflow_id, task.run_id);
            let limited = rules >= RULES_BOUNDED && task.attempt > MAX_RECORDED_ATTEMPTS;
            let replaced = last_failure(state, &key, started_event_id).filter(|_| limited);
            if let Some(index) = replaced {
                let event_id = state.histories[&key][index].event_id;
                let event = HistoryEvent {
                    event_id,
                    timestamp: *now,
                    payload,
                };
                replace_event(state, &key, index, event);
            } else {
                append_event(state, &key.0, &key.1, *now, payload)?;
            }
            if let Some(t) = state.workflow_tasks.get_mut(token) {
                t.attempt = t.attempt.saturating_add(1);
                t.leased_by = None;
                t.lease_expires_at = None;
                t.visible_at = add_ms(*now, *backoff_ms, rules);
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
            let effective_lease_ms = if legacy {
                task.start_to_close_timeout_ms
                    .unwrap_or(*lease_duration_ms)
                    .min(*lease_duration_ms)
            } else {
                task.started_at = Some(*now);
                *lease_duration_ms
            };
            task.leased_by = Some(worker_id.clone());
            task.lease_expires_at = Some(add_ms(*now, effective_lease_ms, rules));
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
            task.lease_expires_at = Some(add_ms(*now, *lease_duration_ms, rules));
            if details.is_some() {
                task.heartbeat_details = details.clone();
            }
            Ok(())
        }
        WalMutation::RenewActivityLease {
            token,
            worker_id,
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
            // The attempt is over, even if `ReclaimExpiredLeases` has not got to it yet.
            if activity_timeout(task, *now, rules).is_some() {
                return Err(ChronicleError::LeaseOwnershipMismatch);
            }
            task.lease_expires_at = Some(add_ms(*now, *lease_duration_ms, rules));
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
            let next_retry_at = backoff.map(|d| add(*now, d, rules));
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
            let expired: Vec<TaskToken> = state
                .workflow_tasks
                .values()
                .filter(|t| {
                    t.leased_by.is_some() && t.lease_expires_at.is_some_and(|exp| exp <= *now)
                })
                .map(|t| t.token.clone())
                .collect();
            for token in expired {
                if let Some(task) = state.workflow_tasks.get_mut(&token) {
                    task.leased_by = None;
                    task.lease_expires_at = None;
                    task.attempt = task.attempt.saturating_add(1);
                    task.visible_at = *now;
                }
            }

            // Detect timed-out activity tasks.
            let mut timed_out: Vec<(TaskToken, TimeoutType)> = Vec::new();
            for (tok, task) in state.activity_tasks.iter() {
                if let Some(timeout_type) = activity_timeout(task, *now, rules) {
                    timed_out.push((tok.clone(), timeout_type));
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
                let next_retry_at = backoff.map(|d| add(*now, d, rules));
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
            let lease_until = add_ms(*now, *lease_duration_ms, rules);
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
                msg.next_attempt_at = add(*now, backoff, rules);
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
            let redriven = entry.replayed_at.replace(*now).is_some();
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
                        if rules >= RULES_CAPPED && msg.status != OutboxStatus::DeadLettered {
                            return Err(ChronicleError::OutboxNotDeadLettered(oid));
                        }
                        msg.status = OutboxStatus::Pending;
                        msg.attempts = 0;
                        msg.next_attempt_at = *now;
                        msg.leased_until = None;
                        msg.last_error = None;
                        if rules >= RULES_CAPPED {
                            // They all stand for this message, which can only be sent again once.
                            let others: Vec<DlqEntryId> = state
                                .dlq
                                .values()
                                .filter(|e| {
                                    e.outbox_id.as_ref() == Some(&oid) && e.replayed_at.is_none()
                                })
                                .map(|e| e.id.clone())
                                .collect();
                            for id in others {
                                if let Some(entry) = state.dlq.get_mut(&id) {
                                    entry.replayed_at = Some(*now);
                                }
                            }
                        }
                    }
                }
                DlqSource::Activity | DlqSource::SagaCompensation => {
                    if rules >= RULES_CAPPED && redriven {
                        return Err(ChronicleError::DlqEntryAlreadyRedriven(dlq_id.clone()));
                    }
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
                        schedule_workflow_task(
                            state,
                            &wf_id,
                            &run_id,
                            wf_task_token.clone(),
                            *now,
                        )?;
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

/// Which limit, if any, an activity task has exceeded at `now`.
fn activity_timeout(task: &ActivityTask, now: DateTime<Utc>, rules: u32) -> Option<TimeoutType> {
    let elapsed = |since: Option<DateTime<Utc>>, limit_ms: Option<u64>| {
        since
            .zip(limit_ms)
            .is_some_and(|(at, ms)| add_ms(at, ms, rules) <= now)
    };
    if task.schedule_to_close_deadline.is_some_and(|d| d <= now) {
        return Some(TimeoutType::ScheduleToClose);
    }
    task.leased_by.as_ref()?;
    // A lease that ran out means that the worker is gone and the attempt cannot close any more.
    if elapsed(task.started_at, task.start_to_close_timeout_ms)
        || task.lease_expires_at.is_some_and(|exp| exp <= now)
    {
        Some(TimeoutType::StartToClose)
    } else if elapsed(task.last_heartbeat_at, task.heartbeat_timeout_ms) {
        Some(TimeoutType::Heartbeat)
    } else {
        None
    }
}

/// Tasks whose lease has expired are left to `ReclaimExpiredLeases`, which counts the lost attempt.
pub fn pick_workflow_task(
    state: &StoreState,
    task_queue: &TaskQueue,
    now: DateTime<Utc>,
) -> Option<TaskToken> {
    state
        .workflow_tasks
        .values()
        .filter(|t| &t.task_queue == task_queue && t.visible_at <= now && t.leased_by.is_none())
        .min_by_key(|t| (t.visible_at, t.created_at, t.scheduled_event_id))
        .map(|t| t.token.clone())
}

/// Tasks whose lease has expired or whose deadline has passed are left to `ReclaimExpiredLeases`,
/// which counts the lost attempt and applies the retry policy.
pub fn pick_activity_task(
    state: &StoreState,
    task_queue: &TaskQueue,
    now: DateTime<Utc>,
    wanted: &dyn Fn(&ActivityTask) -> bool,
) -> Option<TaskToken> {
    state
        .activity_tasks
        .values()
        .filter(|t| {
            &t.task_queue == task_queue
                && t.visible_at <= now
                && t.leased_by.is_none()
                && t.schedule_to_close_deadline.is_none_or(|d| d > now)
                && wanted(t)
        })
        .min_by_key(|t| (t.visible_at, t.created_at, t.scheduled_event_id))
        .map(|t| t.token.clone())
}

/// What `ReclaimExpiredLeases` would do under `rules`.
pub fn count_reclaimable(state: &StoreState, now: DateTime<Utc>, rules: u32) -> ReclaimReport {
    let mut report = ReclaimReport {
        workflow_tasks_reclaimed: state
            .workflow_tasks
            .values()
            .filter(|t| t.leased_by.is_some() && t.lease_expires_at.is_some_and(|exp| exp <= now))
            .count(),
        ..Default::default()
    };

    for task in state.activity_tasks.values() {
        let Some(timeout_type) = activity_timeout(task, now, rules) else {
            continue;
        };
        let seed = deterministic_seed_from_ids(&task.workflow_id, &task.run_id)
            ^ task.scheduled_event_id.get();
        let next = if timeout_type == TimeoutType::ScheduleToClose {
            None
        } else {
            task.retry_policy
                .next_backoff(task.attempt, seed)
                .map(|d| add(now, d, rules))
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
