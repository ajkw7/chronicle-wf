use crate::replay::{
    ActivityOutcome, ChildOutcome, ReplayIndex, ReplayState, RecordedCommand, TimerOutcome,
};
use chrono::{DateTime, Utc};
use chronicle_core::{
    Command, CommandSeq, NonDeterminismError, OutboxId, RetryPolicy, TaskQueue, WorkflowError,
    WorkflowId,
};
use futures_util::future::{Either, select};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ActivityOptions {
    pub activity_type: String,
    pub task_queue: Option<TaskQueue>,
    pub input: Value,
    pub retry_policy: RetryPolicy,
    pub schedule_to_close_timeout: Option<Duration>,
    pub start_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
}

impl ActivityOptions {
    pub fn new(activity_type: impl Into<String>, input: Value) -> Self {
        Self {
            activity_type: activity_type.into(),
            task_queue: None,
            input,
            retry_policy: RetryPolicy::default(),
            schedule_to_close_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
        }
    }

    pub fn task_queue(mut self, queue: impl Into<TaskQueue>) -> Self {
        self.task_queue = Some(queue.into());
        self
    }

    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    pub fn schedule_to_close_timeout(mut self, d: Duration) -> Self {
        self.schedule_to_close_timeout = Some(d);
        self
    }

    pub fn start_to_close_timeout(mut self, d: Duration) -> Self {
        self.start_to_close_timeout = Some(d);
        self
    }

    pub fn heartbeat_timeout(mut self, d: Duration) -> Self {
        self.heartbeat_timeout = Some(d);
        self
    }
}

#[derive(Debug, Clone)]
pub struct ChildWorkflowOptions {
    pub child_workflow_id: WorkflowId,
    pub workflow_type: String,
    pub task_queue: Option<TaskQueue>,
    pub input: Value,
    pub retry_policy: RetryPolicy,
}

impl ChildWorkflowOptions {
    pub fn new(
        child_workflow_id: impl Into<WorkflowId>,
        workflow_type: impl Into<String>,
        input: Value,
    ) -> Self {
        Self {
            child_workflow_id: child_workflow_id.into(),
            workflow_type: workflow_type.into(),
            task_queue: None,
            input,
            retry_policy: RetryPolicy::default(),
        }
    }

    pub fn task_queue(mut self, queue: impl Into<TaskQueue>) -> Self {
        self.task_queue = Some(queue.into());
        self
    }
}

/// Deterministic workflow execution handle passed to every workflow function.
#[derive(Debug, Clone)]
pub struct WorkflowContext {
    pub(crate) state: Arc<Mutex<ReplayState>>,
}

impl WorkflowContext {
    pub(crate) fn from_index(index: ReplayIndex) -> Self {
        Self {
            state: Arc::new(Mutex::new(ReplayState::new(index))),
        }
    }

    pub(crate) fn with_state<R>(&self, f: impl FnOnce(&mut ReplayState) -> R) -> Result<R, WorkflowError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| WorkflowError::new("InternalError", "replay state lock poisoned"))?;
        Ok(f(&mut guard))
    }

    pub fn workflow_id(&self) -> WorkflowId {
        self.state
            .lock()
            .map(|g| g.index.workflow_id.clone())
            .unwrap_or_else(|_| WorkflowId::from("unknown"))
    }

    pub fn run_id(&self) -> chronicle_core::RunId {
        self.state
            .lock()
            .map(|g| g.index.run_id.clone())
            .unwrap_or_else(|_| chronicle_core::RunId::from("unknown"))
    }

    pub fn default_task_queue(&self) -> TaskQueue {
        self.state
            .lock()
            .map(|g| g.index.task_queue.clone())
            .unwrap_or_else(|_| TaskQueue::from("default"))
    }

    /// Deterministic workflow timestamp sourced strictly from history events.
    pub fn now(&self) -> DateTime<Utc> {
        self.state
            .lock()
            .map(|g| g.index.workflow_time)
            .unwrap_or_else(|_| DateTime::<Utc>::from_timestamp(0, 0).unwrap_or_else(Utc::now))
    }

    pub fn is_replaying(&self) -> bool {
        self.state.lock().is_ok_and(|g| g.is_replaying())
    }

    pub fn is_cancel_requested(&self) -> bool {
        self.state.lock().is_ok_and(|g| g.index.cancel_requested)
    }

    pub fn random_u64(&self) -> u64 {
        self.state.lock().map(|mut g| g.prng.next_u64()).unwrap_or(0)
    }

    pub fn new_uuid(&self) -> Uuid {
        self.state
            .lock()
            .map(|mut g| g.prng.next_uuid())
            .unwrap_or_else(|_| Uuid::nil())
    }

    pub fn activity(&self, activity_type: impl Into<String>, input: Value) -> ActivityFuture {
        self.activity_with_options(ActivityOptions::new(activity_type, input))
    }

    pub fn activity_with_options(&self, opts: ActivityOptions) -> ActivityFuture {
        let seq_result = self.with_state(|st| {
            let seq = st.alloc_seq();
            let actual = format!("activity:{}", opts.activity_type);
            if let Some(rec) = st.index.commands_by_seq.get(&seq).cloned() {
                match rec {
                    RecordedCommand::Activity { activity_type, .. }
                        if activity_type == opts.activity_type => {}
                    other => {
                        return Err(WorkflowError::from(st.record_non_determinism(
                            seq,
                            other.kind_label(),
                            actual,
                        )));
                    }
                }
            } else {
                let task_queue = opts
                    .task_queue
                    .clone()
                    .unwrap_or_else(|| st.index.task_queue.clone());
                st.push_command(Command::ScheduleActivity {
                    seq,
                    activity_id: format!("act-{seq}"),
                    activity_type: opts.activity_type.clone(),
                    task_queue,
                    input: opts.input.clone(),
                    retry_policy: opts.retry_policy.clone(),
                    schedule_to_close_timeout_ms: opts
                        .schedule_to_close_timeout
                        .map(|d| d.as_millis() as u64),
                    start_to_close_timeout_ms: opts
                        .start_to_close_timeout
                        .map(|d| d.as_millis() as u64),
                    heartbeat_timeout_ms: opts.heartbeat_timeout.map(|d| d.as_millis() as u64),
                });
            }
            Ok(seq)
        });
        ActivityFuture {
            ctx: self.clone(),
            seq: seq_result.and_then(|r| r),
        }
    }

    pub fn sleep(&self, duration: Duration) -> TimerFuture {
        let timer_id = self
            .state
            .lock()
            .map(|g| format!("timer-{}", g.next_seq))
            .unwrap_or_else(|_| "timer-0".into());
        self.sleep_named(timer_id, duration)
    }

    pub fn sleep_named(&self, timer_id: impl Into<String>, duration: Duration) -> TimerFuture {
        let timer_id = timer_id.into();
        let seq_result = self.with_state(|st| {
            let seq = st.alloc_seq();
            let actual = format!("timer:{timer_id}");
            if let Some(rec) = st.index.commands_by_seq.get(&seq).cloned() {
                match rec {
                    RecordedCommand::Timer { timer_id: rec_id, .. } if rec_id == timer_id => {}
                    other => {
                        return Err(WorkflowError::from(st.record_non_determinism(
                            seq,
                            other.kind_label(),
                            actual,
                        )));
                    }
                }
            } else {
                st.push_command(Command::StartTimer {
                    seq,
                    timer_id,
                    duration_ms: duration.as_millis() as u64,
                });
            }
            Ok(seq)
        });
        TimerFuture {
            ctx: self.clone(),
            seq: seq_result.and_then(|r| r),
        }
    }

    pub fn cancel_timer(&self, timer_id: impl Into<String>) -> Result<(), WorkflowError> {
        let timer_id = timer_id.into();
        self.with_state(|st| {
            let already_resolved = st.index.commands_by_seq.values().any(|rec| {
                matches!(
                    rec,
                    RecordedCommand::Timer { timer_id: id, outcome: TimerOutcome::Fired | TimerOutcome::Canceled, .. }
                        if id == &timer_id
                )
            });
            if !already_resolved {
                st.push_command(Command::CancelTimer { timer_id });
            }
        })
    }

    pub fn next_signal(&self, signal_name: impl Into<String>) -> SignalFuture {
        SignalFuture {
            ctx: self.clone(),
            signal_name: signal_name.into(),
        }
    }

    /// Executes `f` once on the initial run and replays its recorded JSON result thereafter.
    pub fn side_effect<T, F>(&self, f: F) -> Result<T, WorkflowError>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> T,
    {
        let value = self.with_state(|st| {
            let seq = st.alloc_seq();
            if let Some(rec) = st.index.commands_by_seq.get(&seq).cloned() {
                match rec {
                    RecordedCommand::SideEffect { payload } => Ok(payload),
                    other => Err(WorkflowError::from(st.record_non_determinism(
                        seq,
                        other.kind_label(),
                        "side_effect".into(),
                    ))),
                }
            } else {
                let val = serde_json::to_value(f())?;
                st.push_command(Command::RecordSideEffect {
                    seq,
                    payload: val.clone(),
                });
                Ok(val)
            }
        })??;
        Ok(serde_json::from_value(value)?)
    }

    /// Records or reads a deterministic version marker for safe workflow code evolution.
    pub fn get_version(
        &self,
        change_id: impl Into<String>,
        min_supported: u32,
        max_supported: u32,
    ) -> Result<u32, WorkflowError> {
        let change_id = change_id.into();
        let marker_name = format!("version:{change_id}");
        self.with_state(|st| {
            let seq = st.alloc_seq();
            if let Some(rec) = st.index.commands_by_seq.get(&seq).cloned() {
                match rec {
                    RecordedCommand::Marker {
                        marker_name: rec_name,
                        details,
                    } if rec_name == marker_name => {
                        let ver = details
                            .get("version")
                            .and_then(Value::as_u64)
                            .unwrap_or(max_supported as u64) as u32;
                        if ver < min_supported || ver > max_supported {
                            return Err(WorkflowError::new(
                                "UnsupportedVersionError",
                                format!(
                                    "recorded version {ver} for {change_id} outside [{min_supported}, {max_supported}]"
                                ),
                            ));
                        }
                        Ok(ver)
                    }
                    other => Err(WorkflowError::from(st.record_non_determinism(
                        seq,
                        other.kind_label(),
                        format!("marker:{marker_name}"),
                    ))),
                }
            } else {
                st.push_command(Command::RecordMarker {
                    seq,
                    marker_name,
                    details: json!({ "version": max_supported }),
                });
                Ok(max_supported)
            }
        })?
    }

    pub fn emit_outbox(
        &self,
        topic: impl Into<String>,
        partition_key: impl Into<String>,
        payload: Value,
    ) -> Result<OutboxId, WorkflowError> {
        self.emit_outbox_with_headers(topic, partition_key, payload, BTreeMap::new())
    }

    /// Atomically enqueues a transactional outbox message in the same commit as the workflow turn.
    pub fn emit_outbox_with_headers(
        &self,
        topic: impl Into<String>,
        partition_key: impl Into<String>,
        payload: Value,
        headers: BTreeMap<String, String>,
    ) -> Result<OutboxId, WorkflowError> {
        let topic = topic.into();
        let partition_key = partition_key.into();
        self.with_state(|st| {
            let seq = st.alloc_seq();
            if let Some(rec) = st.index.commands_by_seq.get(&seq).cloned() {
                match rec {
                    RecordedCommand::Outbox {
                        outbox_id,
                        topic: rec_topic,
                    } if rec_topic == topic => Ok(outbox_id),
                    other => Err(WorkflowError::from(st.record_non_determinism(
                        seq,
                        other.kind_label(),
                        format!("outbox:{topic}"),
                    ))),
                }
            } else {
                let hi = chronicle_core::splitmix64(st.index.seed ^ seq.get().wrapping_mul(0x9E37_79B9_7F4A_7C15));
                let lo = chronicle_core::splitmix64(hi ^ seq.get().wrapping_add(1));
                let mut bytes = [0u8; 16];
                bytes[..8].copy_from_slice(&hi.to_be_bytes());
                bytes[8..].copy_from_slice(&lo.to_be_bytes());
                bytes[6] = (bytes[6] & 0x0f) | 0x40;
                bytes[8] = (bytes[8] & 0x3f) | 0x80;
                let outbox_id = OutboxId::new(Uuid::from_bytes(bytes).to_string());
                st.push_command(Command::EnqueueOutbox {
                    seq,
                    outbox_id: outbox_id.clone(),
                    topic,
                    partition_key,
                    payload,
                    headers,
                });
                Ok(outbox_id)
            }
        })?
    }

    pub(crate) fn record_compensation_registration(
        &self,
        name: String,
        activity_type: String,
        task_queue: Option<TaskQueue>,
        input: Value,
        retry_policy: RetryPolicy,
    ) -> Result<(), WorkflowError> {
        self.with_state(|st| {
            let seq = st.alloc_seq();
            if let Some(rec) = st.index.commands_by_seq.get(&seq).cloned() {
                match rec {
                    RecordedCommand::Compensation { name: rec_name, .. } if rec_name == name => {
                        Ok(())
                    }
                    other => Err(WorkflowError::from(st.record_non_determinism(
                        seq,
                        other.kind_label(),
                        format!("compensation:{name}"),
                    ))),
                }
            } else {
                st.push_command(Command::RegisterCompensation {
                    seq,
                    name,
                    activity_type,
                    task_queue,
                    input,
                    retry_policy,
                });
                Ok(())
            }
        })?
    }

    pub fn child_workflow(&self, opts: ChildWorkflowOptions) -> ChildWorkflowFuture {
        let seq_result = self.with_state(|st| {
            let seq = st.alloc_seq();
            if let Some(rec) = st.index.commands_by_seq.get(&seq).cloned() {
                match rec {
                    RecordedCommand::ChildWorkflow { workflow_type, .. }
                        if workflow_type == opts.workflow_type => {}
                    other => {
                        return Err(WorkflowError::from(st.record_non_determinism(
                            seq,
                            other.kind_label(),
                            format!("child:{}", opts.workflow_type),
                        )));
                    }
                }
            } else {
                let task_queue = opts
                    .task_queue
                    .clone()
                    .unwrap_or_else(|| st.index.task_queue.clone());
                st.push_command(Command::StartChildWorkflow {
                    seq,
                    child_workflow_id: opts.child_workflow_id.clone(),
                    workflow_type: opts.workflow_type.clone(),
                    task_queue,
                    input: opts.input.clone(),
                    retry_policy: opts.retry_policy.clone(),
                });
            }
            Ok(seq)
        });
        ChildWorkflowFuture {
            ctx: self.clone(),
            seq: seq_result.and_then(|r| r),
        }
    }

    pub fn continue_as_new(&self, next_input: Value) -> Result<(), WorkflowError> {
        self.with_state(|st| {
            st.continued_as_new = true;
            st.push_command(Command::ContinueAsNew { input: next_input });
        })
    }

    pub(crate) fn non_determinism_error(&self) -> Option<NonDeterminismError> {
        self.state
            .lock()
            .ok()
            .and_then(|g| g.non_determinism_error.clone())
    }
}

pub struct ActivityFuture {
    ctx: WorkflowContext,
    seq: Result<CommandSeq, WorkflowError>,
}

impl Future for ActivityFuture {
    type Output = Result<Value, WorkflowError>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let seq = match &self.seq {
            Ok(seq) => *seq,
            Err(err) => return Poll::Ready(Err(err.clone())),
        };
        let Ok(guard) = self.ctx.state.lock() else {
            return Poll::Ready(Err(WorkflowError::new(
                "InternalError",
                "replay state lock poisoned",
            )));
        };
        match guard.index.commands_by_seq.get(&seq) {
            Some(RecordedCommand::Activity { outcome, .. }) => match outcome {
                ActivityOutcome::Pending => Poll::Pending,
                ActivityOutcome::Completed(val) => Poll::Ready(Ok(val.clone())),
                ActivityOutcome::Failed {
                    error_type,
                    message,
                } => Poll::Ready(Err(WorkflowError::new(error_type.clone(), message.clone()))),
                ActivityOutcome::TimedOut { timeout_type } => Poll::Ready(Err(WorkflowError::new(
                    format!("{timeout_type}Timeout"),
                    "activity timed out",
                ))),
            },
            _ => Poll::Pending,
        }
    }
}

pub struct TimerFuture {
    ctx: WorkflowContext,
    seq: Result<CommandSeq, WorkflowError>,
}

impl Future for TimerFuture {
    type Output = Result<(), WorkflowError>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let seq = match &self.seq {
            Ok(seq) => *seq,
            Err(err) => return Poll::Ready(Err(err.clone())),
        };
        let Ok(guard) = self.ctx.state.lock() else {
            return Poll::Ready(Err(WorkflowError::new(
                "InternalError",
                "replay state lock poisoned",
            )));
        };
        match guard.index.commands_by_seq.get(&seq) {
            Some(RecordedCommand::Timer { outcome, .. }) => match outcome {
                TimerOutcome::Pending => Poll::Pending,
                TimerOutcome::Fired => Poll::Ready(Ok(())),
                TimerOutcome::Canceled => Poll::Ready(Err(WorkflowError::new(
                    "TimerCanceled",
                    "timer was canceled",
                ))),
            },
            _ => Poll::Pending,
        }
    }
}

pub struct SignalFuture {
    ctx: WorkflowContext,
    signal_name: String,
}

impl Future for SignalFuture {
    type Output = Value;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Ok(mut guard) = self.ctx.state.lock() else {
            return Poll::Pending;
        };
        match guard.take_signal(&self.signal_name) {
            Some(val) => Poll::Ready(val),
            None => Poll::Pending,
        }
    }
}

pub struct ChildWorkflowFuture {
    ctx: WorkflowContext,
    seq: Result<CommandSeq, WorkflowError>,
}

impl Future for ChildWorkflowFuture {
    type Output = Result<Value, WorkflowError>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let seq = match &self.seq {
            Ok(seq) => *seq,
            Err(err) => return Poll::Ready(Err(err.clone())),
        };
        let Ok(guard) = self.ctx.state.lock() else {
            return Poll::Ready(Err(WorkflowError::new(
                "InternalError",
                "replay state lock poisoned",
            )));
        };
        match guard.index.commands_by_seq.get(&seq) {
            Some(RecordedCommand::ChildWorkflow { outcome, .. }) => match outcome {
                ChildOutcome::Pending => Poll::Pending,
                ChildOutcome::Completed(val) => Poll::Ready(Ok(val.clone())),
                ChildOutcome::Failed {
                    error_type,
                    message,
                } => Poll::Ready(Err(WorkflowError::new(error_type.clone(), message.clone()))),
            },
            _ => Poll::Pending,
        }
    }
}

/// Deterministic two-way race combinator (always polls `a` before `b`, never randomized).
pub async fn select_first<A, B>(a: A, b: B) -> Either<A::Output, B::Output>
where
    A: Future + Unpin,
    B: Future + Unpin,
{
    match select(a, b).await {
        Either::Left((val, _)) => Either::Left(val),
        Either::Right((val, _)) => Either::Right(val),
    }
}

/// Deterministic parallel fan-out combinator that waits for all futures to complete in index order.
pub async fn join_all_deterministic<F>(futs: Vec<F>) -> Vec<F::Output>
where
    F: Future,
{
    futures_util::future::join_all(futs).await
}
