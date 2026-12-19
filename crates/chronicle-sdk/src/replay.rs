use crate::prng::DeterministicPrng;
use chrono::{DateTime, Utc};
use chronicle_core::{
    Command, CommandSeq, EventId, EventPayload, HistoryEvent, NonDeterminismError, OutboxId,
    RetryPolicy, RunId, TaskQueue, WorkflowId,
};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Clone)]
pub enum ActivityOutcome {
    Pending,
    Completed(Value),
    Failed { error_type: String, message: String },
    TimedOut { timeout_type: String },
}

#[derive(Debug, Clone)]
pub enum TimerOutcome {
    Pending,
    Fired,
    Canceled,
}

#[derive(Debug, Clone)]
pub enum ChildOutcome {
    Pending,
    Completed(Value),
    Failed { error_type: String, message: String },
}

#[derive(Debug, Clone)]
pub enum RecordedCommand {
    Activity {
        event_id: EventId,
        activity_type: String,
        outcome: ActivityOutcome,
    },
    Timer {
        event_id: EventId,
        timer_id: String,
        outcome: TimerOutcome,
    },
    SideEffect {
        payload: Value,
    },
    Marker {
        marker_name: String,
        details: Value,
    },
    Outbox {
        outbox_id: OutboxId,
        topic: String,
    },
    Compensation {
        name: String,
        activity_type: String,
    },
    ChildWorkflow {
        event_id: EventId,
        workflow_type: String,
        outcome: ChildOutcome,
    },
}

impl RecordedCommand {
    pub fn kind_label(&self) -> String {
        match self {
            Self::Activity { activity_type, .. } => format!("activity:{activity_type}"),
            Self::Timer { timer_id, .. } => format!("timer:{timer_id}"),
            Self::SideEffect { .. } => "side_effect".into(),
            Self::Marker { marker_name, .. } => format!("marker:{marker_name}"),
            Self::Outbox { topic, .. } => format!("outbox:{topic}"),
            Self::Compensation { name, .. } => format!("compensation:{name}"),
            Self::ChildWorkflow { workflow_type, .. } => format!("child:{workflow_type}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompensationSpec {
    pub name: String,
    pub activity_type: String,
    pub task_queue: Option<TaskQueue>,
    pub input: Value,
    pub retry_policy: RetryPolicy,
}

#[derive(Debug, Clone)]
pub struct ReplayIndex {
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub workflow_type: String,
    pub task_queue: TaskQueue,
    pub input: Value,
    pub seed: u64,
    pub workflow_time: DateTime<Utc>,
    pub commands_by_seq: BTreeMap<CommandSeq, RecordedCommand>,
    pub event_id_to_seq: BTreeMap<EventId, CommandSeq>,
    pub signals: VecDeque<(EventId, String, Value)>,
    pub cancel_requested: bool,
    pub max_recorded_seq: u64,
}

impl ReplayIndex {
    pub fn build(
        workflow_id: WorkflowId,
        run_id: RunId,
        history: &[HistoryEvent],
    ) -> Self {
        let mut index = Self {
            workflow_id,
            run_id,
            workflow_type: String::new(),
            task_queue: TaskQueue::from("default"),
            input: Value::Null,
            seed: 0,
            workflow_time: DateTime::<Utc>::from_timestamp(0, 0).unwrap_or_else(Utc::now),
            commands_by_seq: BTreeMap::new(),
            event_id_to_seq: BTreeMap::new(),
            signals: VecDeque::new(),
            cancel_requested: false,
            max_recorded_seq: 0,
        };

        for ev in history {
            match &ev.payload {
                EventPayload::WorkflowExecutionStarted {
                    workflow_type,
                    task_queue,
                    input,
                    seed,
                    ..
                } => {
                    index.workflow_type = workflow_type.clone();
                    index.task_queue = task_queue.clone();
                    index.input = input.clone();
                    index.seed = *seed;
                    index.workflow_time = ev.timestamp;
                }
                EventPayload::WorkflowTaskStarted { .. } => {
                    index.workflow_time = ev.timestamp;
                }
                EventPayload::ActivityTaskScheduled {
                    seq, activity_type, ..
                } => {
                    index.max_recorded_seq = index.max_recorded_seq.max(seq.get());
                    index.event_id_to_seq.insert(ev.event_id, *seq);
                    index.commands_by_seq.insert(
                        *seq,
                        RecordedCommand::Activity {
                            event_id: ev.event_id,
                            activity_type: activity_type.clone(),
                            outcome: ActivityOutcome::Pending,
                        },
                    );
                }
                EventPayload::ActivityTaskCompleted {
                    scheduled_event_id,
                    output,
                } => {
                    if let Some(seq) = index.event_id_to_seq.get(scheduled_event_id).copied()
                        && let Some(RecordedCommand::Activity { outcome, .. }) =
                            index.commands_by_seq.get_mut(&seq)
                    {
                        *outcome = ActivityOutcome::Completed(output.clone());
                    }
                }
                EventPayload::ActivityTaskFailed {
                    scheduled_event_id,
                    error_type,
                    message,
                    terminal: true,
                    ..
                } => {
                    if let Some(seq) = index.event_id_to_seq.get(scheduled_event_id).copied()
                        && let Some(RecordedCommand::Activity { outcome, .. }) =
                            index.commands_by_seq.get_mut(&seq)
                    {
                        *outcome = ActivityOutcome::Failed {
                            error_type: error_type.clone(),
                            message: message.clone(),
                        };
                    }
                }
                EventPayload::ActivityTaskTimedOut {
                    scheduled_event_id,
                    timeout_type,
                    terminal: true,
                    ..
                } => {
                    if let Some(seq) = index.event_id_to_seq.get(scheduled_event_id).copied()
                        && let Some(RecordedCommand::Activity { outcome, .. }) =
                            index.commands_by_seq.get_mut(&seq)
                    {
                        *outcome = ActivityOutcome::TimedOut {
                            timeout_type: format!("{timeout_type:?}"),
                        };
                    }
                }
                EventPayload::TimerStarted { seq, timer_id, .. } => {
                    index.max_recorded_seq = index.max_recorded_seq.max(seq.get());
                    index.event_id_to_seq.insert(ev.event_id, *seq);
                    index.commands_by_seq.insert(
                        *seq,
                        RecordedCommand::Timer {
                            event_id: ev.event_id,
                            timer_id: timer_id.clone(),
                            outcome: TimerOutcome::Pending,
                        },
                    );
                }
                EventPayload::TimerFired {
                    started_event_id, ..
                } => {
                    if let Some(seq) = index.event_id_to_seq.get(started_event_id).copied()
                        && let Some(RecordedCommand::Timer { outcome, .. }) =
                            index.commands_by_seq.get_mut(&seq)
                    {
                        *outcome = TimerOutcome::Fired;
                    }
                }
                EventPayload::TimerCanceled {
                    started_event_id, ..
                } => {
                    if let Some(seq) = index.event_id_to_seq.get(started_event_id).copied()
                        && let Some(RecordedCommand::Timer { outcome, .. }) =
                            index.commands_by_seq.get_mut(&seq)
                    {
                        *outcome = TimerOutcome::Canceled;
                    }
                }
                EventPayload::SignalReceived {
                    signal_name,
                    payload,
                } => {
                    index
                        .signals
                        .push_back((ev.event_id, signal_name.clone(), payload.clone()));
                }
                EventPayload::SideEffectRecorded { seq, payload } => {
                    index.max_recorded_seq = index.max_recorded_seq.max(seq.get());
                    index.commands_by_seq.insert(
                        *seq,
                        RecordedCommand::SideEffect {
                            payload: payload.clone(),
                        },
                    );
                }
                EventPayload::MarkerRecorded {
                    seq,
                    marker_name,
                    details,
                } => {
                    index.max_recorded_seq = index.max_recorded_seq.max(seq.get());
                    index.commands_by_seq.insert(
                        *seq,
                        RecordedCommand::Marker {
                            marker_name: marker_name.clone(),
                            details: details.clone(),
                        },
                    );
                }
                EventPayload::OutboxEnqueued {
                    seq,
                    outbox_id,
                    topic,
                    ..
                } => {
                    index.max_recorded_seq = index.max_recorded_seq.max(seq.get());
                    index.commands_by_seq.insert(
                        *seq,
                        RecordedCommand::Outbox {
                            outbox_id: outbox_id.clone(),
                            topic: topic.clone(),
                        },
                    );
                }
                EventPayload::SagaCompensationRegistered {
                    seq,
                    name,
                    activity_type,
                    ..
                } => {
                    index.max_recorded_seq = index.max_recorded_seq.max(seq.get());
                    index.commands_by_seq.insert(
                        *seq,
                        RecordedCommand::Compensation {
                            name: name.clone(),
                            activity_type: activity_type.clone(),
                        },
                    );
                }
                EventPayload::ChildWorkflowStarted {
                    seq, workflow_type, ..
                } => {
                    index.max_recorded_seq = index.max_recorded_seq.max(seq.get());
                    index.event_id_to_seq.insert(ev.event_id, *seq);
                    index.commands_by_seq.insert(
                        *seq,
                        RecordedCommand::ChildWorkflow {
                            event_id: ev.event_id,
                            workflow_type: workflow_type.clone(),
                            outcome: ChildOutcome::Pending,
                        },
                    );
                }
                EventPayload::ChildWorkflowCompleted {
                    started_event_id,
                    output,
                    ..
                } => {
                    if let Some(seq) = index.event_id_to_seq.get(started_event_id).copied()
                        && let Some(RecordedCommand::ChildWorkflow { outcome, .. }) =
                            index.commands_by_seq.get_mut(&seq)
                    {
                        *outcome = ChildOutcome::Completed(output.clone());
                    }
                }
                EventPayload::ChildWorkflowFailed {
                    started_event_id,
                    error_type,
                    message,
                    ..
                } => {
                    if let Some(seq) = index.event_id_to_seq.get(started_event_id).copied()
                        && let Some(RecordedCommand::ChildWorkflow { outcome, .. }) =
                            index.commands_by_seq.get_mut(&seq)
                    {
                        *outcome = ChildOutcome::Failed {
                            error_type: error_type.clone(),
                            message: message.clone(),
                        };
                    }
                }
                EventPayload::WorkflowExecutionCancelRequested { .. } => {
                    index.cancel_requested = true;
                }
                _ => {}
            }
        }

        index
    }
}

#[derive(Debug)]
pub struct ReplayState {
    pub index: ReplayIndex,
    pub next_seq: u64,
    pub pending_commands: Vec<Command>,
    pub non_determinism_error: Option<NonDeterminismError>,
    pub prng: DeterministicPrng,
    pub consumed_signal_ids: Vec<EventId>,
    pub continued_as_new: bool,
}

impl ReplayState {
    pub fn new(index: ReplayIndex) -> Self {
        let seed = index.seed;
        Self {
            index,
            next_seq: 1,
            pending_commands: Vec::new(),
            non_determinism_error: None,
            prng: DeterministicPrng::new(seed),
            consumed_signal_ids: Vec::new(),
            continued_as_new: false,
        }
    }

    pub fn alloc_seq(&mut self) -> CommandSeq {
        let seq = CommandSeq(self.next_seq);
        self.next_seq = self.next_seq.saturating_add(1);
        seq
    }

    pub fn is_replaying(&self) -> bool {
        self.next_seq <= self.index.max_recorded_seq
    }

    pub fn record_non_determinism(
        &mut self,
        seq: CommandSeq,
        expected: String,
        actual: String,
    ) -> NonDeterminismError {
        let err = NonDeterminismError {
            seq,
            expected,
            actual,
        };
        if self.non_determinism_error.is_none() {
            self.non_determinism_error = Some(err.clone());
        }
        err
    }

    pub fn take_signal(&mut self, signal_name: &str) -> Option<Value> {
        let found = self
            .index
            .signals
            .iter()
            .find(|(ev_id, name, _)| name == signal_name && !self.consumed_signal_ids.contains(ev_id))
            .map(|(ev_id, _, payload)| (*ev_id, payload.clone()));
        if let Some((ev_id, payload)) = found {
            self.consumed_signal_ids.push(ev_id);
            Some(payload)
        } else {
            None
        }
    }

    pub fn push_command(&mut self, command: Command) {
        self.pending_commands.push(command);
    }
}
