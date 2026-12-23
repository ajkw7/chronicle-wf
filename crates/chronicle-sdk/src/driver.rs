use crate::context::WorkflowContext;
use crate::replay::{ReplayIndex, UNSEQUENCED};
use chronicle_core::{
    Command, CommandSeq, EventId, EventPayload, HistoryEvent, NonDeterminismError, RunId,
    WorkflowError, WorkflowId,
};
use futures_util::future::BoxFuture;
use serde_json::Value;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

pub trait WorkflowDefinition: Send + Sync {
    fn execute(
        &self,
        ctx: WorkflowContext,
        input: Value,
    ) -> BoxFuture<'static, Result<Value, WorkflowError>>;
}

impl<F, Fut> WorkflowDefinition for F
where
    F: Fn(WorkflowContext, Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, WorkflowError>> + Send + 'static,
{
    fn execute(
        &self,
        ctx: WorkflowContext,
        input: Value,
    ) -> BoxFuture<'static, Result<Value, WorkflowError>> {
        Box::pin(self(ctx, input))
    }
}

#[derive(Debug)]
pub enum TurnOutcome {
    Commands(Vec<Command>),
    NonDeterminism(NonDeterminismError),
}

/// Splits a history into what each completed turn got to see, as end indices: up to and including its
/// `WorkflowTaskStarted` event. Attempts that failed or expired left no commands behind and are not
/// turns.
fn completed_turn_ends(history: &[HistoryEvent]) -> Vec<usize> {
    let completed: BTreeSet<EventId> = history
        .iter()
        .filter_map(|ev| match &ev.payload {
            EventPayload::WorkflowTaskCompleted {
                started_event_id, ..
            } => Some(*started_event_id),
            _ => None,
        })
        .collect();
    history
        .iter()
        .enumerate()
        .filter(|(_, ev)| completed.contains(&ev.event_id))
        .map(|(idx, _)| idx + 1)
        .collect()
}

struct Execution {
    ctx: WorkflowContext,
    result: Poll<Result<Value, WorkflowError>>,
    /// The turn in which the workflow returned or continued as new, if it did.
    closed_in: Option<usize>,
}

/// Runs a workflow through the turns that end at `ends`, of which the first `past` were completed
/// when `history` was recorded, or until it returns.
fn run_turns(
    workflow: &Arc<dyn WorkflowDefinition>,
    workflow_id: WorkflowId,
    run_id: RunId,
    history: &[HistoryEvent],
    ends: &[usize],
    past: usize,
) -> Result<Execution, NonDeterminismError> {
    let mut index = ReplayIndex::build(workflow_id.clone(), run_id.clone(), history);
    if let Some(&last) = ends.last()
        && last < history.len()
    {
        // The last turn has to find `is_replaying` as it was at the time, before its own commands
        // were recorded.
        let seen = ReplayIndex::build(workflow_id, run_id, &history[..last]);
        index.max_recorded_seq = seen.max_recorded_seq;
    }
    let input = index.input.clone();
    let ctx = WorkflowContext::from_index(index);

    let mut fut = None;
    let mut task_cx = Context::from_waker(Waker::noop());
    let mut result = Poll::Pending;
    let mut closed_in = None;
    let mut start = 0;
    for (turn, &end) in ends.iter().enumerate() {
        let wakers = ctx
            .state
            .lock()
            .map(|mut st| {
                st.before_last_turn = turn + 1 < ends.len();
                st.begin_turn(&history[start..end], turn < past)
            })
            .unwrap_or_default();
        wakers.into_iter().for_each(Waker::wake);
        start = end;

        // Created only now, since a workflow function may use `ctx` before its first await.
        let fut = fut.get_or_insert_with(|| workflow.execute(ctx.clone(), input.clone()));
        result = fut.as_mut().poll(&mut task_cx);
        if let Some(err) = ctx.non_determinism_error() {
            return Err(err);
        }
        let continued_as_new = ctx.state.lock().is_ok_and(|st| st.continued_as_new);
        if closed_in.is_none() && (result.is_ready() || continued_as_new) {
            closed_in = Some(turn);
        }
        if result.is_ready() {
            break;
        }
    }
    Ok(Execution {
        ctx,
        result,
        closed_in,
    })
}

impl Execution {
    /// The commands issued that `history` does not contain, including the one that closes the run.
    fn into_commands(self) -> Vec<Command> {
        let mut commands = Vec::new();
        let mut continued_as_new = false;
        if let Ok(mut guard) = self.ctx.state.lock() {
            commands = std::mem::take(&mut guard.pending_commands);
            continued_as_new = guard.continued_as_new;
        }
        if let Poll::Ready(res) = self.result
            && !continued_as_new
        {
            commands.push(match res {
                Ok(output) => Command::CompleteWorkflow { output },
                Err(err) if err.error_type == "WorkflowCanceled" => Command::CancelWorkflow {
                    details: Value::String(err.message),
                },
                Err(err) => Command::FailWorkflow {
                    error_type: err.error_type,
                    message: err.message,
                },
            });
        }
        commands
    }
}

/// Describes a command the way `RecordedCommand::kind_label` does.
fn command_label(command: &Command) -> String {
    match command {
        Command::ScheduleActivity { activity_type, .. } => format!("activity:{activity_type}"),
        Command::StartTimer { timer_id, .. } => format!("timer:{timer_id}"),
        Command::CancelTimer { timer_id } => format!("cancel_timer:{timer_id}"),
        Command::RecordSideEffect { .. } => "side_effect".into(),
        Command::RecordMarker { marker_name, .. } => format!("marker:{marker_name}"),
        Command::EnqueueOutbox { topic, .. } => format!("outbox:{topic}"),
        Command::RegisterCompensation { name, .. } => format!("compensation:{name}"),
        Command::StartChildWorkflow { workflow_type, .. } => format!("child:{workflow_type}"),
        Command::CompleteWorkflow { .. } => "complete_workflow".into(),
        Command::FailWorkflow { .. } => "fail_workflow".into(),
        Command::CancelWorkflow { .. } => "cancel_workflow".into(),
        Command::ContinueAsNew { .. } => "continue_as_new".into(),
    }
}

/// Drives a single deterministic workflow replay turn against the recorded history.
///
/// The workflow is polled once per recorded turn with only the events that turn had seen, so every
/// decision it made in the past comes out the same, whatever has happened since.
pub struct ReplayDriver;

impl ReplayDriver {
    pub fn execute_turn(
        workflow: &Arc<dyn WorkflowDefinition>,
        workflow_id: WorkflowId,
        run_id: RunId,
        history: &[HistoryEvent],
    ) -> TurnOutcome {
        let mut ends = completed_turn_ends(history);
        let past = ends.len();
        ends.push(history.len());
        match run_turns(workflow, workflow_id, run_id, history, &ends, past) {
            Ok(execution) => TurnOutcome::Commands(execution.into_commands()),
            Err(err) => TurnOutcome::NonDeterminism(err),
        }
    }
}

/// Standalone replay verifier for CI/CD and the `chronicle replay` CLI command.
pub struct HistoryReplayer;

impl HistoryReplayer {
    /// Checks that `workflow` makes the decisions recorded in `history`: the same kinds of commands in
    /// the same order, up to and including the last completed turn, and the same way of closing.
    ///
    /// A turn without a `WorkflowTaskCompleted` event is not compared, because its commands are not
    /// in the history. Timer cancellations are not compared either: they leave no trace if the timer
    /// has already fired, and replaying does not depend on them.
    pub fn verify_history(
        workflow: &Arc<dyn WorkflowDefinition>,
        workflow_id: WorkflowId,
        run_id: RunId,
        history: &[HistoryEvent],
    ) -> Result<(), NonDeterminismError> {
        let mut turn_boundaries = Vec::new();
        for (idx, ev) in history.iter().enumerate() {
            if matches!(ev.payload, EventPayload::WorkflowTaskStarted { .. }) {
                turn_boundaries.push(idx + 1);
            }
        }
        if turn_boundaries.is_empty() {
            turn_boundaries.push(history.len());
        }

        for end in turn_boundaries {
            let slice = &history[..end];
            if let TurnOutcome::NonDeterminism(err) =
                ReplayDriver::execute_turn(workflow, workflow_id.clone(), run_id.clone(), slice)
            {
                return Err(err);
            }
        }
        Self::verify_completed_turns(workflow, workflow_id, run_id, history)
    }

    /// Compares what the completed turns do with everything that was recorded for them.
    fn verify_completed_turns(
        workflow: &Arc<dyn WorkflowDefinition>,
        workflow_id: WorkflowId,
        run_id: RunId,
        history: &[HistoryEvent],
    ) -> Result<(), NonDeterminismError> {
        let ends = completed_turn_ends(history);
        let Some(last_turn) = ends.len().checked_sub(1) else {
            return Ok(());
        };
        let execution = run_turns(workflow, workflow_id, run_id, history, &ends, ends.len())?;
        let closed_in = execution.closed_in;
        let (next_seq, not_issued) = execution
            .ctx
            .with_state(|st| {
                let next_seq = CommandSeq(st.next_seq);
                let mut rest = st.index.commands_by_seq.range(next_seq..);
                let not_issued = rest.next().map(|(seq, rec)| (*seq, rec.kind_label()));
                (next_seq, not_issued)
            })
            .unwrap_or((UNSEQUENCED, None));

        // Whatever follows the command that closes the run is ignored by the store.
        let closing = match execution.into_commands().first() {
            Some(command) if !is_closing(command) => {
                return Err(NonDeterminismError {
                    seq: next_seq,
                    expected: "no further command".into(),
                    actual: command_label(command),
                });
            }
            closing => closing.map(command_label),
        };
        if let Some((seq, expected)) = not_issued {
            let actual = closing.unwrap_or_else(|| "no further command".into());
            return Err(NonDeterminismError {
                seq,
                expected,
                actual,
            });
        }
        let recorded_closing = history.iter().find_map(|ev| recorded_closing(&ev.payload));
        let too_early = closed_in.is_some_and(|turn| turn < last_turn);
        if closing.as_deref() != recorded_closing || too_early {
            let describe = |closing: Option<&str>| closing.unwrap_or("still running").to_owned();
            return Err(NonDeterminismError {
                seq: next_seq,
                expected: format!(
                    "{} after turn {}",
                    describe(recorded_closing),
                    last_turn + 1
                ),
                actual: format!(
                    "{} after turn {}",
                    describe(closing.as_deref()),
                    closed_in.unwrap_or(last_turn) + 1
                ),
            });
        }
        Ok(())
    }
}

fn is_closing(command: &Command) -> bool {
    matches!(
        command,
        Command::CompleteWorkflow { .. }
            | Command::FailWorkflow { .. }
            | Command::CancelWorkflow { .. }
            | Command::ContinueAsNew { .. }
    )
}

/// The [`command_label`] of the command that closed the run with this event.
fn recorded_closing(payload: &EventPayload) -> Option<&'static str> {
    match payload {
        EventPayload::WorkflowExecutionCompleted { .. } => Some("complete_workflow"),
        EventPayload::WorkflowExecutionFailed { .. } => Some("fail_workflow"),
        EventPayload::WorkflowExecutionCanceled { .. } => Some("cancel_workflow"),
        EventPayload::WorkflowExecutionContinuedAsNew { .. } => Some("continue_as_new"),
        _ => None,
    }
}
