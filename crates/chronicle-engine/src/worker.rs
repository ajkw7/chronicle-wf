use crate::engine::stop_requested;
use crate::registry::{ActivityRegistry, WorkflowRegistry};
use chronicle_core::{
    ActivityError, ActivityTask, ChronicleError, EventPayload, TaskQueue, WorkflowTask,
    WorkflowTaskFailureCause,
};
use chronicle_sdk::{ActivityContext, HeartbeatFn, ReplayDriver, TurnOutcome};
use chronicle_storage::WorkflowStore;
use serde_json::Value;
use std::any::Any;
use std::collections::HashSet;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tracing::{debug, warn};

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub task_queue: TaskQueue,
    pub poll_interval: Duration,
    pub lease_duration: Duration,
    /// Delay before a failed workflow task is retried. It doubles with every further failure.
    pub workflow_task_backoff: Duration,
    /// Upper limit for that delay. The task is retried until it succeeds, so that a corrected
    /// workflow picks up where the broken one got stuck.
    pub workflow_task_max_backoff: Duration,
}

impl WorkerConfig {
    pub fn new(worker_id: impl Into<String>, task_queue: impl Into<TaskQueue>) -> Self {
        Self {
            worker_id: worker_id.into(),
            task_queue: task_queue.into(),
            poll_interval: Duration::from_millis(15),
            lease_duration: Duration::from_secs(30),
            workflow_task_backoff: Duration::from_millis(50),
            workflow_task_max_backoff: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum TaskKind {
    Workflow,
    Activity,
}

#[derive(Clone)]
pub struct Worker {
    store: Arc<dyn WorkflowStore>,
    workflows: Arc<WorkflowRegistry>,
    activities: Arc<ActivityRegistry>,
    config: WorkerConfig,
    /// Activity types left to other workers, each of which has been logged.
    unknown_activities: Arc<Mutex<HashSet<String>>>,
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
            unknown_activities: Arc::default(),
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
            self.fail_workflow_task(
                &task,
                WorkflowTaskFailureCause::UnhandledError,
                format!("workflow type not registered: {workflow_type}"),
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

        let turn = catch_unwind(AssertUnwindSafe(|| {
            let (workflow_id, run_id) = (task.workflow_id.clone(), task.run_id.clone());
            ReplayDriver::execute_turn(&definition, workflow_id, run_id, &history)
        }));
        match turn {
            Err(panic) => {
                let message = format!("workflow panicked: {}", panic_message(&*panic));
                warn!(worker_id = %self.config.worker_id, %workflow_type, "{message}");
                self.fail_workflow_task(&task, WorkflowTaskFailureCause::UnhandledError, message)?;
            }
            Ok(TurnOutcome::Commands(commands)) => {
                let worker_id = &self.config.worker_id;
                let completed = self
                    .store
                    .complete_workflow_task(&task.token, worker_id, commands);
                // Recorded as a failure, so that the history tells why the workflow is stuck.
                if let Err(ChronicleError::InvalidArgument(message)) = completed {
                    warn!(%worker_id, %workflow_type, "workflow turn refused: {message}");
                    self.fail_workflow_task(
                        &task,
                        WorkflowTaskFailureCause::UnhandledError,
                        message,
                    )?;
                } else {
                    completed?;
                }
            }
            Ok(TurnOutcome::NonDeterminism(err)) => {
                warn!(
                    worker_id = %self.config.worker_id,
                    error = %err,
                    "workflow non-determinism detected"
                );
                self.fail_workflow_task(
                    &task,
                    WorkflowTaskFailureCause::NonDeterminism,
                    err.to_string(),
                )?;
            }
        }
        Ok(true)
    }

    fn fail_workflow_task(
        &self,
        task: &WorkflowTask,
        cause: WorkflowTaskFailureCause,
        message: String,
    ) -> Result<(), ChronicleError> {
        // Attempts that only missed a signal did not fail.
        let failures = task.attempt.saturating_sub(task.rejected_closes);
        let factor = 2u32.saturating_pow(failures.saturating_sub(1));
        let backoff = self
            .config
            .workflow_task_backoff
            .saturating_mul(factor)
            .min(self.config.workflow_task_max_backoff);
        let worker_id = &self.config.worker_id;
        self.store
            .fail_workflow_task(&task.token, worker_id, cause, message, backoff)
    }

    fn knows_activity(&self, task: &ActivityTask) -> bool {
        let activity_type = &task.activity_type;
        if self.activities.get(activity_type).is_some() {
            return true;
        }
        let mut unknown = self
            .unknown_activities
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !unknown.contains(activity_type) {
            unknown.insert(activity_type.clone());
            warn!(
                worker_id = %self.config.worker_id,
                %activity_type,
                "activity type not registered; leaving its tasks to other workers"
            );
        }
        false
    }

    /// Polls and processes a single activity task, returning `true` if a task was processed.
    /// Tasks of types that this worker does not know stay in the queue for one that does.
    pub async fn poll_and_process_one_activity_task(&self) -> Result<bool, ChronicleError> {
        let Some(task) = self.store.poll_activity_task_where(
            &self.config.task_queue,
            &self.config.worker_id,
            self.config.lease_duration,
            &|task| self.knows_activity(task),
        )?
        else {
            return Ok(false);
        };

        let Some(handler) = self.activities.get(&task.activity_type) else {
            return Err(ChronicleError::Internal(format!(
                "store handed out an activity of the unwanted type {}",
                task.activity_type
            )));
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
                let beat =
                    |details| store.heartbeat_activity_task(&token, &worker_id, details, lease_hb);
                if let Err(ChronicleError::InvalidArgument(message)) = beat(details) {
                    warn!(%worker_id, "heartbeat details dropped: {message}");
                    let _ = beat(None);
                }
            })
        });

        let act_ctx = ActivityContext::new(
            task.workflow_id.clone(),
            task.run_id.clone(),
            task.activity_id.clone(),
            task.attempt,
            heartbeat_fn,
        );

        let input = task.input.clone();
        let execution = async move { handler.execute(act_ctx, input).await };
        let reported = match self.execute_leased(&task, execution).await {
            Some(Ok(output)) => {
                let worker_id = &self.config.worker_id;
                match self
                    .store
                    .complete_activity_task(&task.token, worker_id, output)
                {
                    // Another attempt would most likely return the same.
                    Err(ChronicleError::InvalidArgument(message)) => self.store.fail_activity_task(
                        &task.token,
                        worker_id,
                        "InvalidOutput".into(),
                        message,
                        false,
                    ),
                    completed => completed,
                }
            }
            Some(Err(err)) => self.store.fail_activity_task(
                &task.token,
                &self.config.worker_id,
                err.error_type,
                err.message,
                err.retryable,
            ),
            None => return Ok(true),
        };
        match reported {
            Err(err) if is_lease_lost(&err) => {
                warn!(
                    worker_id = %self.config.worker_id,
                    activity_type = %task.activity_type,
                    "activity finished after it had timed out or its workflow had closed"
                );
                Ok(true)
            }
            other => other.map(|()| true),
        }
    }

    /// Runs an activity and keeps its lease alive meanwhile. Returns `None` if the lease is lost
    /// because the attempt timed out or the workflow closed, in which case the activity is stopped.
    async fn execute_leased(
        &self,
        task: &ActivityTask,
        execution: impl Future<Output = Result<Value, ActivityError>> + Send + 'static,
    ) -> Option<Result<Value, ActivityError>> {
        // A task of its own, so that an activity that blocks its thread does not hold up the worker.
        // Dropping the set aborts it.
        let mut running = JoinSet::new();
        running.spawn(execution);
        let started = Instant::now();
        let renew_every = (self.config.lease_duration / 3).max(Duration::from_millis(1));
        let deadline = task
            .start_to_close_timeout_ms
            .and_then(|ms| started.checked_add(Duration::from_millis(ms)));
        loop {
            let now = Instant::now();
            let renew_at = match deadline {
                Some(at) if at > now => at.min(now + renew_every),
                _ => now + renew_every,
            };
            tokio::select! {
                biased;
                joined = running.join_next() => {
                    return joined.map(|result| result.unwrap_or_else(|err| {
                        let message = match err.try_into_panic() {
                            Ok(panic) => panic_message(&*panic).to_owned(),
                            Err(err) => err.to_string(),
                        };
                        Err(ActivityError::retryable("ActivityPanicked", message))
                    }));
                }
                _ = tokio::time::sleep_until(renew_at) => {}
            }
            let renewed = self.store.renew_activity_lease(
                &task.token,
                &self.config.worker_id,
                self.config.lease_duration,
            );
            if let Err(err) = renewed {
                warn!(
                    worker_id = %self.config.worker_id,
                    activity_type = %task.activity_type,
                    %err,
                    "could not renew activity lease"
                );
                if is_lease_lost(&err) {
                    return None;
                }
            }
        }
    }

    pub async fn run(&self, shutdown: watch::Receiver<bool>) {
        // Side by side, so that a long activity does not hold up workflow tasks.
        tokio::join!(
            self.run_loop(TaskKind::Workflow, shutdown.clone()),
            self.run_loop(TaskKind::Activity, shutdown),
        );
    }

    async fn run_loop(&self, kind: TaskKind, mut shutdown: watch::Receiver<bool>) {
        loop {
            let polled = match kind {
                TaskKind::Workflow => self.poll_and_process_one_workflow_task(),
                TaskKind::Activity => self.poll_and_process_one_activity_task().await,
            };
            let did_work = match polled {
                Ok(worked) => worked,
                Err(err) => {
                    warn!(worker_id = %self.config.worker_id, ?kind, %err, "task error");
                    false
                }
            };

            if *shutdown.borrow() {
                break;
            }
            if did_work {
                // Processing a workflow task never waits, so let the other loop have its turn.
                tokio::task::yield_now().await;
            } else if stop_requested(&mut shutdown, self.config.poll_interval).await {
                break;
            }
        }
    }
}

/// Whether the task no longer belongs to this worker, as opposed to the store having failed.
fn is_lease_lost(err: &ChronicleError) -> bool {
    matches!(
        err,
        ChronicleError::TaskNotFound(_) | ChronicleError::LeaseOwnershipMismatch
    )
}

fn panic_message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic")
}
