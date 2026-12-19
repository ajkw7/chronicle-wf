use crate::ids::{CommandSeq, EventId, OutboxId, RunId, TaskQueue, WorkflowId};
use crate::retry::RetryPolicy;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentRef {
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub started_event_id: EventId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeoutType {
    StartToClose,
    ScheduleToClose,
    Heartbeat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowTaskFailureCause {
    NonDeterminism,
    UnhandledError,
    LeaseExpired,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistoryEvent {
    pub event_id: EventId,
    pub timestamp: DateTime<Utc>,
    pub payload: EventPayload,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventPayload {
    WorkflowExecutionStarted {
        workflow_type: String,
        task_queue: TaskQueue,
        input: Value,
        retry_policy: RetryPolicy,
        seed: u64,
        parent_workflow: Option<ParentRef>,
        continued_from_run_id: Option<RunId>,
        #[serde(default)]
        search_attributes: BTreeMap<String, String>,
    },
    WorkflowTaskScheduled {
        task_queue: TaskQueue,
    },
    WorkflowTaskStarted {
        scheduled_event_id: EventId,
        worker_id: String,
        attempt: u32,
    },
    WorkflowTaskCompleted {
        scheduled_event_id: EventId,
        started_event_id: EventId,
        worker_id: String,
    },
    WorkflowTaskFailed {
        scheduled_event_id: EventId,
        started_event_id: EventId,
        cause: WorkflowTaskFailureCause,
        message: String,
    },
    ActivityTaskScheduled {
        seq: CommandSeq,
        activity_id: String,
        activity_type: String,
        task_queue: TaskQueue,
        input: Value,
        retry_policy: RetryPolicy,
        schedule_to_close_timeout_ms: Option<u64>,
        start_to_close_timeout_ms: Option<u64>,
        heartbeat_timeout_ms: Option<u64>,
    },
    ActivityTaskStarted {
        scheduled_event_id: EventId,
        attempt: u32,
        worker_id: String,
    },
    ActivityTaskCompleted {
        scheduled_event_id: EventId,
        output: Value,
    },
    ActivityTaskFailed {
        scheduled_event_id: EventId,
        error_type: String,
        message: String,
        attempt: u32,
        retryable: bool,
        next_retry_at: Option<DateTime<Utc>>,
        terminal: bool,
    },
    ActivityTaskTimedOut {
        scheduled_event_id: EventId,
        timeout_type: TimeoutType,
        attempt: u32,
        terminal: bool,
    },
    TimerStarted {
        seq: CommandSeq,
        timer_id: String,
        duration_ms: u64,
        fire_at: DateTime<Utc>,
    },
    TimerFired {
        started_event_id: EventId,
        timer_id: String,
    },
    TimerCanceled {
        started_event_id: EventId,
        timer_id: String,
    },
    SignalReceived {
        signal_name: String,
        payload: Value,
    },
    SideEffectRecorded {
        seq: CommandSeq,
        payload: Value,
    },
    MarkerRecorded {
        seq: CommandSeq,
        marker_name: String,
        details: Value,
    },
    OutboxEnqueued {
        seq: CommandSeq,
        outbox_id: OutboxId,
        topic: String,
        partition_key: String,
        payload: Value,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
    SagaCompensationRegistered {
        seq: CommandSeq,
        name: String,
        activity_type: String,
        task_queue: Option<TaskQueue>,
        input: Value,
        retry_policy: RetryPolicy,
    },
    ChildWorkflowStarted {
        seq: CommandSeq,
        child_workflow_id: WorkflowId,
        child_run_id: RunId,
        workflow_type: String,
        task_queue: TaskQueue,
        input: Value,
    },
    ChildWorkflowCompleted {
        started_event_id: EventId,
        child_workflow_id: WorkflowId,
        child_run_id: RunId,
        output: Value,
    },
    ChildWorkflowFailed {
        started_event_id: EventId,
        child_workflow_id: WorkflowId,
        child_run_id: RunId,
        error_type: String,
        message: String,
    },
    WorkflowExecutionCancelRequested {
        reason: String,
    },
    WorkflowExecutionCanceled {
        details: Value,
    },
    WorkflowExecutionCompleted {
        output: Value,
    },
    WorkflowExecutionFailed {
        error_type: String,
        message: String,
    },
    WorkflowExecutionContinuedAsNew {
        new_run_id: RunId,
        input: Value,
    },
}
