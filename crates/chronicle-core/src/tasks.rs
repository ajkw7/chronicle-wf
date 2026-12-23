use crate::events::ParentRef;
use crate::ids::{
    DlqEntryId, EventId, OutboxId, RunId, TaskQueue, TaskToken, WorkflowId, WorkflowIdReusePolicy,
};
use crate::retry::RetryPolicy;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureInfo {
    pub error_type: String,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowStatus {
    Running,
    Completed,
    Failed,
    Canceled,
    ContinuedAsNew,
    Terminated,
}

impl WorkflowStatus {
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StartWorkflowRequest {
    pub workflow_id: WorkflowId,
    pub workflow_type: String,
    pub task_queue: TaskQueue,
    pub input: Value,
    #[serde(default)]
    pub retry_policy: RetryPolicy,
    #[serde(default)]
    pub id_reuse_policy: WorkflowIdReusePolicy,
    #[serde(default)]
    pub search_attributes: BTreeMap<String, String>,
    pub seed: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowExecutionRecord {
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub workflow_type: String,
    pub task_queue: TaskQueue,
    pub status: WorkflowStatus,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub next_event_id: EventId,
    pub output: Option<Value>,
    pub failure: Option<FailureInfo>,
    pub parent: Option<ParentRef>,
    #[serde(default)]
    pub search_attributes: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowTask {
    pub token: TaskToken,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub task_queue: TaskQueue,
    pub scheduled_event_id: EventId,
    pub started_event_id: Option<EventId>,
    pub attempt: u32,
    /// Attempts that were not allowed to close the run, because a signal or cancellation had arrived
    /// meanwhile.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub rejected_closes: u32,
    pub created_at: DateTime<Utc>,
    pub visible_at: DateTime<Utc>,
    pub leased_by: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
}

/// Fields left out when zero keep snapshots the same as those of earlier versions.
fn is_zero(n: &u32) -> bool {
    *n == 0
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActivityTask {
    pub token: TaskToken,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub scheduled_event_id: EventId,
    pub activity_id: String,
    pub activity_type: String,
    pub task_queue: TaskQueue,
    pub input: Value,
    pub retry_policy: RetryPolicy,
    pub attempt: u32,
    pub visible_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub leased_by: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub schedule_to_close_deadline: Option<DateTime<Utc>>,
    /// When the current attempt was handed to a worker; `start_to_close_timeout_ms` counts from it.
    #[serde(default)]
    pub started_at: Option<DateTime<Utc>>,
    pub start_to_close_timeout_ms: Option<u64>,
    pub heartbeat_timeout_ms: Option<u64>,
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    pub heartbeat_details: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerRecord {
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub started_event_id: EventId,
    pub timer_id: String,
    pub fire_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboxStatus {
    Pending,
    Dispatched,
    DeadLettered,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutboxMessage {
    pub id: OutboxId,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub topic: String,
    pub partition_key: String,
    pub payload: Value,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub status: OutboxStatus,
    pub attempts: u32,
    pub next_attempt_at: DateTime<Utc>,
    pub leased_until: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub dispatched_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DlqSource {
    Activity,
    Workflow,
    Outbox,
    SagaCompensation,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DlqEntry {
    pub id: DlqEntryId,
    pub source: DlqSource,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub task_queue: TaskQueue,
    pub subject: String,
    pub payload: Value,
    pub error_type: String,
    pub error_message: String,
    pub attempts: u32,
    pub created_at: DateTime<Utc>,
    pub replayed_at: Option<DateTime<Utc>>,
    pub outbox_id: Option<OutboxId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReclaimReport {
    pub workflow_tasks_reclaimed: usize,
    pub activity_tasks_retried: usize,
    pub activity_tasks_timed_out_terminal: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueStats {
    pub workflows_running: usize,
    pub workflows_completed: usize,
    pub workflows_failed: usize,
    pub workflows_canceled: usize,
    pub workflows_continued_as_new: usize,
    pub workflows_terminated: usize,
    pub workflow_tasks_pending: usize,
    pub workflow_tasks_leased: usize,
    pub activity_tasks_pending: usize,
    pub activity_tasks_leased: usize,
    pub timers_active: usize,
    pub outbox_pending: usize,
    pub outbox_dispatched: usize,
    pub outbox_dead_lettered: usize,
    pub dlq_total: usize,
    pub dlq_unreplayed: usize,
}
