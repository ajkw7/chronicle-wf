use chronicle_core::{
    ChronicleError, DlqEntry, DlqEntryId, EventId, HistoryEvent, OutboxId, OutboxMessage,
    QueueStats, RunId, StartWorkflowRequest, WorkflowExecutionRecord, WorkflowId,
};
use chronicle_storage::WorkflowStore;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone)]
pub struct WorkflowClient {
    store: Arc<dyn WorkflowStore>,
}

impl WorkflowClient {
    pub fn new(store: Arc<dyn WorkflowStore>) -> Self {
        Self { store }
    }

    pub fn store(&self) -> Arc<dyn WorkflowStore> {
        Arc::clone(&self.store)
    }

    pub fn start_workflow(
        &self,
        req: StartWorkflowRequest,
    ) -> Result<WorkflowExecutionRecord, ChronicleError> {
        self.store.start_workflow(req)
    }

    /// See [`WorkflowStore::signal_workflow`].
    pub fn signal_workflow(
        &self,
        workflow_id: &WorkflowId,
        signal_name: impl Into<String>,
        payload: Value,
    ) -> Result<(), ChronicleError> {
        self.store
            .signal_workflow(workflow_id, signal_name.into(), payload)
    }

    /// See [`WorkflowStore::request_cancel_workflow`].
    pub fn cancel_workflow(
        &self,
        workflow_id: &WorkflowId,
        reason: impl Into<String>,
    ) -> Result<(), ChronicleError> {
        self.store
            .request_cancel_workflow(workflow_id, reason.into())
    }

    pub fn describe_workflow(
        &self,
        workflow_id: &WorkflowId,
    ) -> Result<Option<WorkflowExecutionRecord>, ChronicleError> {
        self.store.get_workflow(workflow_id)
    }

    pub fn get_history(
        &self,
        workflow_id: &WorkflowId,
    ) -> Result<Option<Vec<HistoryEvent>>, ChronicleError> {
        self.store.get_history(workflow_id)
    }

    pub fn list_workflows(&self) -> Result<Vec<WorkflowExecutionRecord>, ChronicleError> {
        self.store.list_workflows()
    }

    /// See [`WorkflowStore::get_history_page`].
    pub fn get_history_page(
        &self,
        workflow_id: &WorkflowId,
        run_id: Option<&RunId>,
        after: Option<EventId>,
        limit: usize,
    ) -> Result<Option<(RunId, Vec<HistoryEvent>)>, ChronicleError> {
        self.store
            .get_history_page(workflow_id, run_id, after, limit)
    }

    /// See [`WorkflowStore::list_workflows_page`].
    pub fn list_workflows_page(
        &self,
        after: Option<&WorkflowId>,
        limit: usize,
    ) -> Result<Vec<WorkflowExecutionRecord>, ChronicleError> {
        self.store.list_workflows_page(after, limit)
    }

    pub async fn await_workflow_result(
        &self,
        workflow_id: &WorkflowId,
        poll_interval: Duration,
        timeout: Duration,
    ) -> Result<WorkflowExecutionRecord, ChronicleError> {
        // None if it is too far away to represent.
        let deadline = tokio::time::Instant::now().checked_add(timeout);
        loop {
            if let Some(rec) = self.store.get_workflow(workflow_id)?
                && rec.status.is_terminal()
            {
                return Ok(rec);
            }
            if deadline.is_some_and(|at| tokio::time::Instant::now() >= at) {
                return Err(ChronicleError::Timeout(format!(
                    "timed out waiting for workflow {workflow_id}"
                )));
            }
            tokio::time::sleep(poll_interval).await;
        }
    }

    pub fn list_dlq(&self, include_replayed: bool) -> Result<Vec<DlqEntry>, ChronicleError> {
        self.store.list_dlq(include_replayed)
    }

    /// See [`WorkflowStore::list_dlq_page`].
    pub fn list_dlq_page(
        &self,
        include_replayed: bool,
        after: Option<&DlqEntryId>,
        limit: usize,
    ) -> Result<Vec<DlqEntry>, ChronicleError> {
        self.store.list_dlq_page(include_replayed, after, limit)
    }

    /// See [`WorkflowStore::redrive_dlq_entry`].
    pub fn redrive_dlq(&self, dlq_id: &DlqEntryId) -> Result<DlqEntry, ChronicleError> {
        self.store.redrive_dlq_entry(dlq_id)
    }

    pub fn purge_dlq(&self, dlq_id: &DlqEntryId) -> Result<(), ChronicleError> {
        self.store.purge_dlq_entry(dlq_id)
    }

    pub fn list_outbox(&self) -> Result<Vec<OutboxMessage>, ChronicleError> {
        self.store.list_outbox()
    }

    /// See [`WorkflowStore::list_outbox_page`].
    pub fn list_outbox_page(
        &self,
        after: Option<&OutboxId>,
        limit: usize,
    ) -> Result<Vec<OutboxMessage>, ChronicleError> {
        self.store.list_outbox_page(after, limit)
    }

    pub fn queue_stats(&self) -> Result<QueueStats, ChronicleError> {
        self.store.queue_stats()
    }
}
