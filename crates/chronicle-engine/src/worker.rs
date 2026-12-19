use crate::registry::{ActivityRegistry, WorkflowRegistry};
use chronicle_core::{
    ActivityError, ChronicleError, EventPayload, TaskQueue, WorkflowTaskFailureCause,
};
use chronicle_sdk::{ActivityContext, HeartbeatFn, ReplayDriver, TurnOutcome};
use chronicle_storage::WorkflowStore;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tracing::{debug, warn};

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub task_queue: TaskQueue,
    pub poll_interval: Duration,
    pub lease_duration: Duration,
    pub workflow_task_backoff: Duration,
}

impl WorkerConfig {
    pub fn new(worker_id: impl Into<String>, task_queue: impl Into<TaskQueue>) -> Self {
        Self {
            worker_id: worker_id.into(),
            task_queue: task_queue.into(),
            poll_interval: Duration::from_millis(15),
            lease_duration: Duration::from_secs(30),
            workflow_task_backoff: Duration::from_millis(50),
        }
    }
}

#[derive(Clone)]
pub struct Worker {
    store: Arc<dyn WorkflowStore>,
    workflows: Arc<WorkflowRegistry>,
    activities: Arc<ActivityRegistry>,
    config: WorkerConfig,
}

impl Worker {
    pub fn new(
        store: Arc<dyn WorkflowStore>,
        workflows: Arc<WorkflowRegistry>,
        activities: Arc<ActivityRegistry>,
        config: WorkerConfig,
    ) -> Self {
        Self {
            store,
            workflows,
            activities,
            config,
        }
    }

    pub fn config(&self) -> &WorkerConfig {
        &self.config
    }

    /// Polls and processes a single workflow task, returning `true` if a task was processed.
    pub fn poll_and_process_one_workflow_task(&self) -> Result<bool, ChronicleError> {
        let Some((task, history)) = self.store.poll_workflow_task(
            &self.config.task_queue,
            &self.config.worker_id,
            self.config.lease_duration,
        )?
        else {
            return Ok(false);
        };

        let workflow_type = history
            .iter()
            .find_map(|ev| match &ev.payload {
                EventPayload::WorkflowExecutionStarted { workflow_type, .. } => {
                    Some(workflow_type.clone())
                }
                _ => None,
            })
            .unwrap_or_default();

        let Some(definition) = self.workflows.get(&workflow_type) else {
            self.store.fail_workflow_task(
                &task.token,
                &self.config.worker_id,
                WorkflowTaskFailureCause::UnhandledError,
                format!("workflow type not registered: {workflow_type}"),
                self.config.workflow_task_backoff,
            )?;
            return Ok(true);
        };

        debug!(
            worker_id = %self.config.worker_id,
            workflow_id = %task.workflow_id,
            workflow_type = %workflow_type,
            history_len = history.len(),
            "executing workflow replay turn"
        );

        match ReplayDriver::execute_turn(&definition, task.workflow_id, task.run_id, &history) {
            TurnOutcome::Commands(commands) => {
                self.store.complete_workflow_task(
                    &task.token,
                    &self.config.worker_id,
                    commands,
                )?;
            }
            TurnOutcome::NonDeterminism(err) => {
                warn!(
                    worker_id = %self.config.worker_id,
                    error = %err,
                    "workflow non-determinism detected"
                );
                self.store.fail_workflow_task(
                    &task.token,
                    &self.config.worker_id,
                    WorkflowTaskFailureCause::NonDeterminism,
                    err.to_string(),
                    self.config.workflow_task_backoff,
                )?;
            }
        }
        Ok(true)
    }

    /// Polls and processes a single activity task, returning `true` if a task was processed.
    pub async fn poll_and_process_one_activity_task(&self) -> Result<bool, ChronicleError> {
        let Some(task) = self.store.poll_activity_task(
            &self.config.task_queue,
            &self.config.worker_id,
            self.config.lease_duration,
        )?
        else {
            return Ok(false);
        };

        let Some(handler) = self.activities.get(&task.activity_type) else {
            let err = ActivityError::non_retryable(
                "UnregisteredActivity",
                format!("activity type not registered: {}", task.activity_type),
            );
            self.store.fail_activity_task(
                &task.token,
                &self.config.worker_id,
                err.error_type,
                err.message,
                err.retryable,
            )?;
            return Ok(true);
        };

        let store_hb = Arc::clone(&self.store);
        let token_hb = task.token.clone();
        let worker_hb = self.config.worker_id.clone();
        let lease_hb = self.config.lease_duration;
        let heartbeat_fn: HeartbeatFn = Arc::new(move |details| {
            let store = Arc::clone(&store_hb);
            let token = token_hb.clone();
            let worker_id = worker_hb.clone();
            Box::pin(async move {
                let _ = store.heartbeat_activity_task(&token, &worker_id, details, lease_hb);
            })
        });

        let act_ctx = ActivityContext::new(
            task.workflow_id,
            task.run_id,
            task.activity_id,
            task.attempt,
            heartbeat_fn,
        );

        match handler.execute(act_ctx, task.input).await {
            Ok(output) => {
                self.store
                    .complete_activity_task(&task.token, &self.config.worker_id, output)?;
            }
            Err(err) => {
                self.store.fail_activity_task(
                    &task.token,
                    &self.config.worker_id,
                    err.error_type,
                    err.message,
                    err.retryable,
                )?;
            }
        }
        Ok(true)
    }

    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) {
        loop {
            let wf_did_work = match self.poll_and_process_one_workflow_task() {
                Ok(worked) => worked,
                Err(err) => {
                    warn!(worker_id = %self.config.worker_id, %err, "workflow task error");
                    false
                }
            };
            let act_did_work = match self.poll_and_process_one_activity_task().await {
                Ok(worked) => worked,
                Err(err) => {
                    warn!(worker_id = %self.config.worker_id, %err, "activity task error");
                    false
                }
            };

            if *shutdown.borrow() {
                break;
            }
            if !(wf_did_work || act_did_work) {
                tokio::select! {
                    _ = tokio::time::sleep(self.config.poll_interval) => {}
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                }
            }
        }
    }
}
