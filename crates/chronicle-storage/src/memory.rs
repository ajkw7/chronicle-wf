use crate::ops::{
    RULES_CURRENT, WalMutation, apply_mutation, count_due_timers, count_reclaimable,
    pick_activity_task, pick_workflow_task, resolve_seed,
};
use crate::state::StoreState;
use crate::trait_def::WorkflowStore;
use chronicle_core::{
    ActivityTask, ChronicleError, Clock, Command, DlqEntry, DlqEntryId, EventId, HistoryEvent,
    OutboxId, OutboxMessage, OutboxStatus, QueueStats, ReclaimReport, RetryPolicy, RunId,
    StartWorkflowRequest, SystemClock, TaskQueue, TaskToken, WorkflowExecutionRecord, WorkflowId,
    WorkflowTask, WorkflowTaskFailureCause, duration_ms,
};
use serde_json::Value;
use std::sync::{Arc, RwLock};
use std::time::Duration;

fn generate_tokens(count: usize) -> Vec<TaskToken> {
    (0..count).map(|_| TaskToken::generate()).collect()
}

fn generate_runs(count: usize) -> Vec<RunId> {
    (0..count).map(|_| RunId::generate()).collect()
}

fn generate_dlqs(count: usize) -> Vec<DlqEntryId> {
    (0..count).map(|_| DlqEntryId::generate()).collect()
}

/// Fast in-memory transactional store backed by `RwLock<StoreState>`.
pub struct MemoryStore {
    state: RwLock<StoreState>,
    clock: Arc<dyn Clock>,
}

impl MemoryStore {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            state: RwLock::new(StoreState::default()),
            clock,
        }
    }

    pub fn with_system_clock() -> Self {
        Self::new(SystemClock::new())
    }

    pub fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }
}

impl WorkflowStore for MemoryStore {
    fn start_workflow(
        &self,
        req: StartWorkflowRequest,
    ) -> Result<WorkflowExecutionRecord, ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let wf_id = req.workflow_id.clone();
        let run_id = RunId::generate();
        let seed = resolve_seed(&req, &run_id);
        let mutation = WalMutation::StartWorkflow {
            req,
            run_id: run_id.clone(),
            seed,
            wf_task_token: TaskToken::generate(),
            parent_task_token: Some(TaskToken::generate()),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)?;
        guard
            .executions
            .get(&(wf_id.clone(), run_id))
            .cloned()
            .ok_or(ChronicleError::WorkflowNotFound(wf_id))
    }

    fn poll_workflow_task(
        &self,
        task_queue: &TaskQueue,
        worker_id: &str,
        lease_duration: Duration,
    ) -> Result<Option<(WorkflowTask, Vec<HistoryEvent>)>, ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let now = self.clock.now();
        let Some(token) = pick_workflow_task(&guard, task_queue, now) else {
            return Ok(None);
        };
        let mutation = WalMutation::PollWorkflowTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            lease_duration_ms: duration_ms(lease_duration),
            now,
        };
        apply_mutation(&mut guard, &mutation)?;
        let Some(task) = guard.workflow_tasks.get(&token).cloned() else {
            return Ok(None);
        };
        let history = guard
            .histories
            .get(&(task.workflow_id.clone(), task.run_id.clone()))
            .cloned()
            .unwrap_or_default();
        Ok(Some((task, history)))
    }

    fn complete_workflow_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        commands: Vec<Command>,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let token_budget = commands.len().saturating_add(4);
        let run_budget = commands.len();
        let mutation = WalMutation::CompleteWorkflowTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            commands,
            generated_tokens: generate_tokens(token_budget),
            generated_run_ids: generate_runs(run_budget),
            generated_dlq_ids: generate_dlqs(2),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn fail_workflow_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        cause: WorkflowTaskFailureCause,
        message: String,
        backoff: Duration,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::FailWorkflowTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            cause,
            message,
            backoff_ms: duration_ms(backoff),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn poll_activity_task_where(
        &self,
        task_queue: &TaskQueue,
        worker_id: &str,
        lease_duration: Duration,
        wanted: &dyn Fn(&ActivityTask) -> bool,
    ) -> Result<Option<ActivityTask>, ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let now = self.clock.now();
        let Some(token) = pick_activity_task(&guard, task_queue, now, wanted) else {
            return Ok(None);
        };
        let mutation = WalMutation::PollActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            lease_duration_ms: duration_ms(lease_duration),
            now,
        };
        apply_mutation(&mut guard, &mutation)?;
        Ok(guard.activity_tasks.get(&token).cloned())
    }

    fn heartbeat_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        details: Option<Value>,
        lease_duration: Duration,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::HeartbeatActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            details,
            lease_duration_ms: duration_ms(lease_duration),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn renew_activity_lease(
        &self,
        token: &TaskToken,
        worker_id: &str,
        lease_duration: Duration,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::RenewActivityLease {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            lease_duration_ms: duration_ms(lease_duration),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn complete_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        output: Value,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::CompleteActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            output,
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn fail_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        error_type: String,
        message: String,
        retryable: bool,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::FailActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            error_type,
            message,
            retryable,
            wf_task_token: TaskToken::generate(),
            dlq_id: DlqEntryId::generate(),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn signal_workflow(
        &self,
        workflow_id: &WorkflowId,
        signal_name: String,
        payload: Value,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::SignalWorkflow {
            workflow_id: workflow_id.clone(),
            signal_name,
            payload,
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn request_cancel_workflow(
        &self,
        workflow_id: &WorkflowId,
        reason: String,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::RequestCancelWorkflow {
            workflow_id: workflow_id.clone(),
            reason,
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn fire_due_timers(&self) -> Result<usize, ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let now = self.clock.now();
        let due = count_due_timers(&guard, now);
        if due == 0 {
            return Ok(0);
        }
        let mutation = WalMutation::FireDueTimers {
            now,
            wf_task_tokens: generate_tokens(due),
        };
        apply_mutation(&mut guard, &mutation)?;
        Ok(due)
    }

    fn reclaim_expired_leases(&self) -> Result<ReclaimReport, ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let now = self.clock.now();
        let report = count_reclaimable(&guard, now, RULES_CURRENT);
        if report.workflow_tasks_reclaimed == 0
            && report.activity_tasks_retried == 0
            && report.activity_tasks_timed_out_terminal == 0
        {
            return Ok(report);
        }
        let mutation = WalMutation::ReclaimExpiredLeases {
            now,
            wf_task_tokens: generate_tokens(report.activity_tasks_timed_out_terminal),
            dlq_ids: generate_dlqs(report.activity_tasks_timed_out_terminal),
        };
        apply_mutation(&mut guard, &mutation)?;
        Ok(report)
    }

    fn claim_outbox_batch(
        &self,
        limit: usize,
        lease_duration: Duration,
    ) -> Result<Vec<OutboxMessage>, ChronicleError> {
        self.claim_outbox_batch_where(limit, lease_duration, &|_| true)
    }

    fn claim_outbox_batch_where(
        &self,
        limit: usize,
        lease_duration: Duration,
        wanted: &dyn Fn(&OutboxMessage) -> bool,
    ) -> Result<Vec<OutboxMessage>, ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let now = self.clock.now();
        let ids: Vec<OutboxId> = guard
            .outbox
            .values()
            .filter(|m| {
                m.status == OutboxStatus::Pending
                    && m.next_attempt_at <= now
                    && m.leased_until.is_none_or(|l| l <= now)
                    && wanted(m)
            })
            .take(limit)
            .map(|m| m.id.clone())
            .collect();
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mutation = WalMutation::ClaimOutboxBatch {
            ids: ids.clone(),
            lease_duration_ms: duration_ms(lease_duration),
            now,
        };
        apply_mutation(&mut guard, &mutation)?;
        Ok(ids
            .iter()
            .filter_map(|id| guard.outbox.get(id).cloned())
            .collect())
    }

    fn mark_outbox_dispatched(&self, outbox_id: &OutboxId) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::MarkOutboxDispatched {
            outbox_id: outbox_id.clone(),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn fail_outbox_message(
        &self,
        outbox_id: &OutboxId,
        error: String,
        retry_policy: &RetryPolicy,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::FailOutboxMessage {
            outbox_id: outbox_id.clone(),
            error,
            retry_policy: retry_policy.clone(),
            dlq_id: DlqEntryId::generate(),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn list_dlq(&self, include_replayed: bool) -> Result<Vec<DlqEntry>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        Ok(guard
            .dlq
            .values()
            .filter(|e| include_replayed || e.replayed_at.is_none())
            .cloned()
            .collect())
    }

    fn redrive_dlq_entry(&self, dlq_id: &DlqEntryId) -> Result<DlqEntry, ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::RedriveDlqEntry {
            dlq_id: dlq_id.clone(),
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        apply_mutation(&mut guard, &mutation)?;
        guard
            .dlq
            .get(dlq_id)
            .cloned()
            .ok_or_else(|| ChronicleError::DlqEntryNotFound(dlq_id.clone()))
    }

    fn purge_dlq_entry(&self, dlq_id: &DlqEntryId) -> Result<(), ChronicleError> {
        let mut guard = self
            .state
            .write()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let mutation = WalMutation::PurgeDlqEntry {
            dlq_id: dlq_id.clone(),
        };
        apply_mutation(&mut guard, &mutation)
    }

    fn get_workflow(
        &self,
        workflow_id: &WorkflowId,
    ) -> Result<Option<WorkflowExecutionRecord>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let Some(run_id) = guard.latest_runs.get(workflow_id) else {
            return Ok(None);
        };
        Ok(guard
            .executions
            .get(&(workflow_id.clone(), run_id.clone()))
            .cloned())
    }

    fn get_history(
        &self,
        workflow_id: &WorkflowId,
    ) -> Result<Option<Vec<HistoryEvent>>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        let Some(run_id) = guard.latest_runs.get(workflow_id) else {
            return Ok(None);
        };
        Ok(guard
            .histories
            .get(&(workflow_id.clone(), run_id.clone()))
            .cloned())
    }

    fn list_workflows(&self) -> Result<Vec<WorkflowExecutionRecord>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        Ok(guard
            .latest_runs
            .iter()
            .filter_map(|(wf_id, run_id)| {
                guard
                    .executions
                    .get(&(wf_id.clone(), run_id.clone()))
                    .cloned()
            })
            .collect())
    }

    fn list_outbox(&self) -> Result<Vec<OutboxMessage>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        Ok(guard.outbox.values().cloned().collect())
    }

    fn list_workflows_page(
        &self,
        after: Option<&WorkflowId>,
        limit: usize,
    ) -> Result<Vec<WorkflowExecutionRecord>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        Ok(guard.workflows_page(after, limit))
    }

    fn get_history_page(
        &self,
        workflow_id: &WorkflowId,
        run_id: Option<&RunId>,
        after: Option<EventId>,
        limit: usize,
    ) -> Result<Option<(RunId, Vec<HistoryEvent>)>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        Ok(guard.history_page(workflow_id, run_id, after, limit))
    }

    fn list_dlq_page(
        &self,
        include_replayed: bool,
        after: Option<&DlqEntryId>,
        limit: usize,
    ) -> Result<Vec<DlqEntry>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        Ok(guard.dlq_page(include_replayed, after, limit))
    }

    fn list_outbox_page(
        &self,
        after: Option<&OutboxId>,
        limit: usize,
    ) -> Result<Vec<OutboxMessage>, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        Ok(guard.outbox_page(after, limit))
    }

    fn queue_stats(&self) -> Result<QueueStats, ChronicleError> {
        let guard = self
            .state
            .read()
            .map_err(|_| ChronicleError::Internal("store lock poisoned".into()))?;
        Ok(guard.queue_stats())
    }
}
