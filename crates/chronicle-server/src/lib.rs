use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chronicle_core::{
    ChronicleError, DlqEntryId, StartWorkflowRequest, WorkflowId,
};
use chronicle_engine::WorkflowClient;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::net::SocketAddr;

#[derive(Clone)]
struct AppState {
    client: WorkflowClient,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

fn map_error(err: ChronicleError) -> Response {
    let status = match &err {
        ChronicleError::WorkflowNotFound(_)
        | ChronicleError::OutboxNotFound(_)
        | ChronicleError::DlqEntryNotFound(_)
        | ChronicleError::TaskNotFound(_) => StatusCode::NOT_FOUND,
        ChronicleError::WorkflowAlreadyExists(_) | ChronicleError::WorkflowNotRunning(_) => {
            StatusCode::CONFLICT
        }
        ChronicleError::InvalidArgument(_) | ChronicleError::Serialization(_) => {
            StatusCode::BAD_REQUEST
        }
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(ErrorBody {
            error: err.to_string(),
        }),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct DlqQuery {
    #[serde(default)]
    include_replayed: bool,
}

#[derive(Debug, Deserialize)]
struct CancelRequest {
    #[serde(default = "default_cancel_reason")]
    reason: String,
}

fn default_cancel_reason() -> String {
    "canceled via API".into()
}

async fn healthz() -> impl IntoResponse {
    Json(json!({ "status": "ok" }))
}

async fn stats(State(state): State<AppState>) -> Response {
    match state.client.queue_stats() {
        Ok(s) => Json(s).into_response(),
        Err(err) => map_error(err),
    }
}

async fn start_workflow(
    State(state): State<AppState>,
    Json(req): Json<StartWorkflowRequest>,
) -> Response {
    match state.client.start_workflow(req) {
        Ok(rec) => (StatusCode::CREATED, Json(rec)).into_response(),
        Err(err) => map_error(err),
    }
}

async fn list_workflows(State(state): State<AppState>) -> Response {
    match state.client.list_workflows() {
        Ok(list) => Json(list).into_response(),
        Err(err) => map_error(err),
    }
}

async fn get_workflow(
    State(state): State<AppState>,
    Path(workflow_id): Path<String>,
) -> Response {
    let wf_id = WorkflowId::from(workflow_id);
    match state.client.describe_workflow(&wf_id) {
        Ok(Some(rec)) => Json(rec).into_response(),
        Ok(None) => map_error(ChronicleError::WorkflowNotFound(wf_id)),
        Err(err) => map_error(err),
    }
}

async fn get_history(
    State(state): State<AppState>,
    Path(workflow_id): Path<String>,
) -> Response {
    let wf_id = WorkflowId::from(workflow_id);
    match state.client.get_history(&wf_id) {
        Ok(Some(events)) => Json(events).into_response(),
        Ok(None) => map_error(ChronicleError::WorkflowNotFound(wf_id)),
        Err(err) => map_error(err),
    }
}

async fn signal_workflow(
    State(state): State<AppState>,
    Path((workflow_id, signal_name)): Path<(String, String)>,
    Json(payload): Json<Value>,
) -> Response {
    let wf_id = WorkflowId::from(workflow_id);
    match state.client.signal_workflow(&wf_id, signal_name, payload) {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({ "ok": true }))).into_response(),
        Err(err) => map_error(err),
    }
}

async fn cancel_workflow(
    State(state): State<AppState>,
    Path(workflow_id): Path<String>,
    body: Option<Json<CancelRequest>>,
) -> Response {
    let wf_id = WorkflowId::from(workflow_id);
    let reason = body
        .map(|Json(b)| b.reason)
        .unwrap_or_else(default_cancel_reason);
    match state.client.cancel_workflow(&wf_id, reason) {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({ "ok": true }))).into_response(),
        Err(err) => map_error(err),
    }
}

async fn list_dlq(State(state): State<AppState>, Query(query): Query<DlqQuery>) -> Response {
    match state.client.list_dlq(query.include_replayed) {
        Ok(entries) => Json(entries).into_response(),
        Err(err) => map_error(err),
    }
}

async fn redrive_dlq(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let dlq_id = DlqEntryId::from(id);
    match state.client.redrive_dlq(&dlq_id) {
        Ok(entry) => Json(entry).into_response(),
        Err(err) => map_error(err),
    }
}

async fn list_outbox(State(state): State<AppState>) -> Response {
    match state.client.list_outbox() {
        Ok(messages) => Json(messages).into_response(),
        Err(err) => map_error(err),
    }
}

pub fn build_router(client: WorkflowClient) -> Router {
    let state = AppState { client };
    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/v1/stats", get(stats))
        .route("/api/v1/workflows", post(start_workflow).get(list_workflows))
        .route("/api/v1/workflows/{workflow_id}", get(get_workflow))
        .route("/api/v1/workflows/{workflow_id}/history", get(get_history))
        .route(
            "/api/v1/workflows/{workflow_id}/signal/{signal_name}",
            post(signal_workflow),
        )
        .route(
            "/api/v1/workflows/{workflow_id}/cancel",
            post(cancel_workflow),
        )
        .route("/api/v1/dlq", get(list_dlq))
        .route("/api/v1/dlq/{id}/redrive", post(redrive_dlq))
        .route("/api/v1/outbox", get(list_outbox))
        .with_state(state)
}

pub async fn serve(addr: SocketAddr, client: WorkflowClient) -> Result<(), ChronicleError> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "chronicle HTTP control plane listening");
    axum::serve(listener, build_router(client)).await?;
    Ok(())
}
