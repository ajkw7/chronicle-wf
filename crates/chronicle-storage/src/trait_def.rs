use chronicle_core::{
    ActivityTask, ChronicleError, Command, DlqEntry, DlqEntryId, HistoryEvent, OutboxId,
    OutboxMessage, QueueStats, ReclaimReport, RetryPolicy, StartWorkflowRequest, TaskQueue,
    TaskToken, WorkflowExecutionRecord, WorkflowId, WorkflowTask, WorkflowTaskFailureCause,
};
use serde_json::Value;
use std::time::Duration;

/// Storage backend trait implemented by `MemoryStore` and durable `WalStore`.
pub trait WorkflowStore: Send + Sync {
    fn start_workflow(
        &self,
        req: StartWorkflowRequest,
    ) -> Result<WorkflowExecutionRecord, ChronicleError>;

    fn poll_workflow_task(
        &self,
        task_queue: &TaskQueue,
        worker_id: &str,
        lease_duration: Duration,
    ) -> Result<Option<(WorkflowTask, Vec<HistoryEvent>)>, ChronicleError>;

    fn complete_workflow_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        commands: Vec<Command>,
    ) -> Result<(), ChronicleError>;

    fn fail_workflow_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        cause: WorkflowTaskFailureCause,
        message: String,
        backoff: Duration,
    ) -> Result<(), ChronicleError>;

    fn poll_activity_task(
        &self,
        task_queue: &TaskQueue,
        worker_id: &str,
        lease_duration: Duration,
    ) -> Result<Option<ActivityTask>, ChronicleError>;

    fn heartbeat_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        details: Option<Value>,
        lease_duration: Duration,
    ) -> Result<(), ChronicleError>;

    fn complete_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        output: Value,
    ) -> Result<(), ChronicleError>;

    fn fail_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        error_type: String,
        message: String,
        retryable: bool,
    ) -> Result<(), ChronicleError>;

    fn signal_workflow(
        &self,
        workflow_id: &WorkflowId,
        signal_name: String,
        payload: Value,
    ) -> Result<(), ChronicleError>;

    fn request_cancel_workflow(
        &self,
        workflow_id: &WorkflowId,
        reason: String,
    ) -> Result<(), ChronicleError>;

    fn fire_due_timers(&self) -> Result<usize, ChronicleError>;

    fn reclaim_expired_leases(&self) -> Result<ReclaimReport, ChronicleError>;

    fn claim_outbox_batch(
        &self,
        limit: usize,
        lease_duration: Duration,
    ) -> Result<Vec<OutboxMessage>, ChronicleError>;

    fn mark_outbox_dispatched(&self, outbox_id: &OutboxId) -> Result<(), ChronicleError>;

    fn fail_outbox_message(
        &self,
        outbox_id: &OutboxId,
        error: String,
        retry_policy: &RetryPolicy,
    ) -> Result<(), ChronicleError>;

    fn list_dlq(&self, include_replayed: bool) -> Result<Vec<DlqEntry>, ChronicleError>;

    fn redrive_dlq_entry(&self, dlq_id: &DlqEntryId) -> Result<DlqEntry, ChronicleError>;

    fn purge_dlq_entry(&self, dlq_id: &DlqEntryId) -> Result<(), ChronicleError>;

    fn get_workflow(
        &self,
        workflow_id: &WorkflowId,
    ) -> Result<Option<WorkflowExecutionRecord>, ChronicleError>;

    fn get_history(
        &self,
        workflow_id: &WorkflowId,
    ) -> Result<Option<Vec<HistoryEvent>>, ChronicleError>;

    fn list_workflows(&self) -> Result<Vec<WorkflowExecutionRecord>, ChronicleError>;

    fn list_outbox(&self) -> Result<Vec<OutboxMessage>, ChronicleError>;

    fn queue_stats(&self) -> Result<QueueStats, ChronicleError>;
}
