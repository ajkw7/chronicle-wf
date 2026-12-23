use crate::context::{ActivityOptions, WorkflowContext, join_all_deterministic};
use crate::replay::CompensationSpec;
use chronicle_core::{RetryPolicy, TaskQueue, WorkflowError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SagaOptions {
    pub parallel: bool,
    pub continue_on_error: bool,
}

impl Default for SagaOptions {
    fn default() -> Self {
        Self {
            parallel: false,
            continue_on_error: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompensationOutcome {
    pub name: String,
    pub activity_type: String,
    pub succeeded: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SagaCompensationReport {
    pub executed: Vec<CompensationOutcome>,
    pub all_succeeded: bool,
}

/// First-class durable Saga coordinator.
///
/// Compensations are registered in history and executed as durable activities (strict LIFO order by default),
/// so compensations inherit retries, task-queue routing, DLQ handling, and crash recovery.
pub struct Saga {
    ctx: WorkflowContext,
    options: SagaOptions,
    compensations: Vec<CompensationSpec>,
}

impl Saga {
    pub fn new(ctx: WorkflowContext) -> Self {
        Self::with_options(ctx, SagaOptions::default())
    }

    pub fn with_options(ctx: WorkflowContext, options: SagaOptions) -> Self {
        Self {
            ctx,
            options,
            compensations: Vec::new(),
        }
    }

    pub fn add_compensation(
        &mut self,
        name: impl Into<String>,
        activity_type: impl Into<String>,
        input: Value,
    ) -> Result<(), WorkflowError> {
        self.add_compensation_with_options(name, activity_type, None, input, RetryPolicy::default())
    }

    pub fn add_compensation_with_options(
        &mut self,
        name: impl Into<String>,
        activity_type: impl Into<String>,
        task_queue: Option<TaskQueue>,
        input: Value,
        retry_policy: RetryPolicy,
    ) -> Result<(), WorkflowError> {
        let name = name.into();
        let activity_type = activity_type.into();
        self.ctx.record_compensation_registration(
            name.clone(),
            activity_type.clone(),
            task_queue.clone(),
            input.clone(),
            retry_policy.clone(),
        )?;
        self.compensations.push(CompensationSpec {
            name,
            activity_type,
            task_queue,
            input,
            retry_policy,
        });
        Ok(())
    }

    pub fn registered_count(&self) -> usize {
        self.compensations.len()
    }

    pub async fn compensate(&mut self) -> SagaCompensationReport {
        let specs: Vec<CompensationSpec> = self.compensations.drain(..).rev().collect();
        let mut executed = Vec::with_capacity(specs.len());
        let mut all_succeeded = true;

        if self.options.parallel {
            let futs: Vec<_> = specs
                .iter()
                .map(|spec| {
                    let mut opts =
                        ActivityOptions::new(spec.activity_type.clone(), spec.input.clone())
                            .retry_policy(spec.retry_policy.clone());
                    if let Some(q) = &spec.task_queue {
                        opts = opts.task_queue(q.clone());
                    }
                    self.ctx.activity_with_options(opts)
                })
                .collect();
            let results = join_all_deterministic(futs).await;
            for (spec, res) in specs.into_iter().zip(results) {
                match res {
                    Ok(_) => executed.push(CompensationOutcome {
                        name: spec.name,
                        activity_type: spec.activity_type,
                        succeeded: true,
                        error: None,
                    }),
                    Err(err) => {
                        all_succeeded = false;
                        executed.push(CompensationOutcome {
                            name: spec.name,
                            activity_type: spec.activity_type,
                            succeeded: false,
                            error: Some(err.to_string()),
                        });
                    }
                }
            }
        } else {
            for spec in specs {
                let mut opts = ActivityOptions::new(spec.activity_type.clone(), spec.input.clone())
                    .retry_policy(spec.retry_policy.clone());
                if let Some(q) = &spec.task_queue {
                    opts = opts.task_queue(q.clone());
                }
                match self.ctx.activity_with_options(opts).await {
                    Ok(_) => executed.push(CompensationOutcome {
                        name: spec.name,
                        activity_type: spec.activity_type,
                        succeeded: true,
                        error: None,
                    }),
                    Err(err) => {
                        all_succeeded = false;
                        executed.push(CompensationOutcome {
                            name: spec.name,
                            activity_type: spec.activity_type,
                            succeeded: false,
                            error: Some(err.to_string()),
                        });
                        if !self.options.continue_on_error {
                            break;
                        }
                    }
                }
            }
        }

        SagaCompensationReport {
            executed,
            all_succeeded,
        }
    }
}
