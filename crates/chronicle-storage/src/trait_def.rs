use chronicle_core::{
    ActivityTask, ChronicleError, Command, DlqEntry, DlqEntryId, EventId, HistoryEvent, OutboxId,
    OutboxMessage, QueueStats, ReclaimReport, RetryPolicy, RunId, StartWorkflowRequest, TaskQueue,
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

    /// Carries out the commands of a turn. If they close the run although the turn has not seen the
    /// latest signals or cancellation, none of them take effect, and the task is handed out again.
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
    ) -> Result<Option<ActivityTask>, ChronicleError> {
        self.poll_activity_task_where(task_queue, worker_id, lease_duration, &|_| true)
    }

    /// Like [`Self::poll_activity_task`], but only takes a task that `wanted` accepts. The others
    /// stay in the queue unchanged. `wanted` must not call the store.
    fn poll_activity_task_where(
        &self,
        task_queue: &TaskQueue,
        worker_id: &str,
        lease_duration: Duration,
        wanted: &dyn Fn(&ActivityTask) -> bool,
    ) -> Result<Option<ActivityTask>, ChronicleError>;

    fn heartbeat_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        details: Option<Value>,
        lease_duration: Duration,
    ) -> Result<(), ChronicleError>;

    /// Extends the lease of an activity that is still running, without counting as a heartbeat.
    fn renew_activity_lease(
        &self,
        token: &TaskToken,
        worker_id: &str,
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

    /// Success means that the signal was recorded. A run that tries to close in the turn already in
    /// progress repeats the turn, so that the workflow can see the signal first. If it continues as
    /// new, the next run gets it. Signals can hold up closing ten times in a row; the run then closes
    /// without having seen the latest ones.
    fn signal_workflow(
        &self,
        workflow_id: &WorkflowId,
        signal_name: String,
        payload: Value,
    ) -> Result<(), ChronicleError>;

    /// Success means that the request was recorded, as for [`Self::signal_workflow`]. A run never
    /// closes without having seen that there was one.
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

    /// Like [`Self::claim_outbox_batch`], but only takes messages that `wanted` accepts.
    /// A store without its own version ignores `wanted`, and may return any message.
    fn claim_outbox_batch_where(
        &self,
        limit: usize,
        lease_duration: Duration,
        _wanted: &dyn Fn(&OutboxMessage) -> bool,
    ) -> Result<Vec<OutboxMessage>, ChronicleError> {
        self.claim_outbox_batch(limit, lease_duration)
    }

    fn mark_outbox_dispatched(&self, outbox_id: &OutboxId) -> Result<(), ChronicleError>;

    fn fail_outbox_message(
        &self,
        outbox_id: &OutboxId,
        error: String,
        retry_policy: &RetryPolicy,
    ) -> Result<(), ChronicleError>;

    fn list_dlq(&self, include_replayed: bool) -> Result<Vec<DlqEntry>, ChronicleError>;

    /// Sends an outbox message again, or signals `dlq_redrive` to the workflow of a failed activity.
    ///
    /// Fails for a message that is not dead-lettered (any more), so that one that is on its way or
    /// has arrived is not sent again. Otherwise all DLQ entries of the message count as replayed.
    /// The entry of an activity can be redriven once; a new failure has an entry of its own.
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

    /// Up to `limit` workflows ordered by id, starting after `after`.
    fn list_workflows_page(
        &self,
        after: Option<&WorkflowId>,
        limit: usize,
    ) -> Result<Vec<WorkflowExecutionRecord>, ChronicleError> {
        let mut all = self.list_workflows()?;
        all.sort_by(|a, b| a.workflow_id.cmp(&b.workflow_id));
        all.retain(|w| after.is_none_or(|a| w.workflow_id > *a));
        all.truncate(limit);
        Ok(all)
    }

    /// Up to `limit` events of one run, starting after event `after`, and the id of that run.
    /// Without `run_id` it is the latest run. Returns `None` if there is no such run.
    fn get_history_page(
        &self,
        _workflow_id: &WorkflowId,
        _run_id: Option<&RunId>,
        _after: Option<EventId>,
        _limit: usize,
    ) -> Result<Option<(RunId, Vec<HistoryEvent>)>, ChronicleError> {
        Err(ChronicleError::Storage(
            "this store cannot read a history in pages".into(),
        ))
    }

    /// Up to `limit` DLQ entries ordered by id, starting after `after`.
    fn list_dlq_page(
        &self,
        include_replayed: bool,
        after: Option<&DlqEntryId>,
        limit: usize,
    ) -> Result<Vec<DlqEntry>, ChronicleError> {
        let mut all = self.list_dlq(include_replayed)?;
        all.sort_by(|a, b| a.id.cmp(&b.id));
        all.retain(|e| after.is_none_or(|a| e.id > *a));
        all.truncate(limit);
        Ok(all)
    }

    /// Up to `limit` outbox messages ordered by id, starting after `after`.
    fn list_outbox_page(
        &self,
        after: Option<&OutboxId>,
        limit: usize,
    ) -> Result<Vec<OutboxMessage>, ChronicleError> {
        let mut all = self.list_outbox()?;
        all.sort_by(|a, b| a.id.cmp(&b.id));
        all.retain(|m| after.is_none_or(|a| m.id > *a));
        all.truncate(limit);
        Ok(all)
    }

    fn queue_stats(&self) -> Result<QueueStats, ChronicleError>;
}
