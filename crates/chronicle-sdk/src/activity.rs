use chronicle_core::{ActivityError, RunId, WorkflowId};
use futures_util::future::BoxFuture;
use serde_json::Value;
use std::sync::Arc;

pub type HeartbeatFn = Arc<dyn Fn(Option<Value>) -> BoxFuture<'static, ()> + Send + Sync>;

/// Context provided to activity handlers during execution.
#[derive(Clone)]
pub struct ActivityContext {
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub activity_id: String,
    pub attempt: u32,
    heartbeat_fn: HeartbeatFn,
}

impl ActivityContext {
    pub fn new(
        workflow_id: WorkflowId,
        run_id: RunId,
        activity_id: String,
        attempt: u32,
        heartbeat_fn: HeartbeatFn,
    ) -> Self {
        Self {
            workflow_id,
            run_id,
            activity_id,
            attempt,
            heartbeat_fn,
        }
    }

    pub async fn heartbeat(&self, details: Option<Value>) {
        (self.heartbeat_fn)(details).await;
    }
}

pub trait ActivityHandler: Send + Sync {
    fn execute(
        &self,
        ctx: ActivityContext,
        input: Value,
    ) -> BoxFuture<'static, Result<Value, ActivityError>>;
}

impl<F, Fut> ActivityHandler for F
where
    F: Fn(ActivityContext, Value) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Value, ActivityError>> + Send + 'static,
{
    fn execute(
        &self,
        ctx: ActivityContext,
        input: Value,
    ) -> BoxFuture<'static, Result<Value, ActivityError>> {
        Box::pin(self(ctx, input))
    }
}
