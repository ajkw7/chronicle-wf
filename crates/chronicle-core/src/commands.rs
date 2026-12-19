use crate::ids::{CommandSeq, OutboxId, TaskQueue, WorkflowId};
use crate::retry::RetryPolicy;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Commands emitted by a single deterministic workflow replay turn and committed atomically by the store.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum Command {
    ScheduleActivity {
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
    StartTimer {
        seq: CommandSeq,
        timer_id: String,
        duration_ms: u64,
    },
    CancelTimer {
        timer_id: String,
    },
    RecordSideEffect {
        seq: CommandSeq,
        payload: Value,
    },
    RecordMarker {
        seq: CommandSeq,
        marker_name: String,
        details: Value,
    },
    EnqueueOutbox {
        seq: CommandSeq,
        outbox_id: OutboxId,
        topic: String,
        partition_key: String,
        payload: Value,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
    RegisterCompensation {
        seq: CommandSeq,
        name: String,
        activity_type: String,
        task_queue: Option<TaskQueue>,
        input: Value,
        retry_policy: RetryPolicy,
    },
    StartChildWorkflow {
        seq: CommandSeq,
        child_workflow_id: WorkflowId,
        workflow_type: String,
        task_queue: TaskQueue,
        input: Value,
        retry_policy: RetryPolicy,
    },
    CompleteWorkflow {
        output: Value,
    },
    FailWorkflow {
        error_type: String,
        message: String,
    },
    CancelWorkflow {
        details: Value,
    },
    ContinueAsNew {
        input: Value,
    },
}
