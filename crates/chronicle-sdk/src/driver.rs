use crate::context::WorkflowContext;
use crate::replay::ReplayIndex;
use chronicle_core::{
    Command, EventPayload, HistoryEvent, NonDeterminismError, RunId, WorkflowError, WorkflowId,
};
use futures_util::future::BoxFuture;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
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

fn noop_waker() -> Waker {
    Waker::noop().clone()
}

/// Drives a single deterministic workflow replay turn against the recorded history.
pub struct ReplayDriver;

impl ReplayDriver {
    pub fn execute_turn(
        workflow: &Arc<dyn WorkflowDefinition>,
        workflow_id: WorkflowId,
        run_id: RunId,
        history: &[HistoryEvent],
    ) -> TurnOutcome {
        let index = ReplayIndex::build(workflow_id, run_id, history);
        let input = index.input.clone();
        let ctx = WorkflowContext::from_index(index);

        let mut fut = workflow.execute(ctx.clone(), input);
        let waker = noop_waker();
        let mut task_cx = Context::from_waker(&waker);

        let poll_result = Pin::new(&mut fut).poll(&mut task_cx);

        if let Some(err) = ctx.non_determinism_error() {
            return TurnOutcome::NonDeterminism(err);
        }

        let mut commands = Vec::new();
        let mut continued_as_new = false;
        if let Ok(mut guard) = ctx.state.lock() {
            commands = std::mem::take(&mut guard.pending_commands);
            continued_as_new = guard.continued_as_new;
        }

        match poll_result {
            Poll::Pending => TurnOutcome::Commands(commands),
            Poll::Ready(res) => {
                if !continued_as_new {
                    match res {
                        Ok(output) => commands.push(Command::CompleteWorkflow { output }),
                        Err(err) => {
                            if err.error_type == "WorkflowCanceled" {
                                commands.push(Command::CancelWorkflow {
                                    details: Value::String(err.message),
                                });
                            } else {
                                commands.push(Command::FailWorkflow {
                                    error_type: err.error_type,
                                    message: err.message,
                                });
                            }
                        }
                    }
                }
                TurnOutcome::Commands(commands)
            }
        }
    }
}

/// Standalone replay verifier for CI/CD and the `chronicle replay` CLI command.
pub struct HistoryReplayer;

impl HistoryReplayer {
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
        Ok(())
    }
}
