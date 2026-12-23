use axum::{
    Json, Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use chronicle_core::{
    ChronicleError, DlqEntryId, EventId, OutboxId, RunId, StartWorkflowRequest, WorkflowId,
};
use chronicle_engine::WorkflowClient;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;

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
        ChronicleError::WorkflowAlreadyExists(_)
        | ChronicleError::WorkflowNotRunning(_)
        | ChronicleError::OutboxNotDeadLettered(_)
        | ChronicleError::DlqEntryAlreadyRedriven(_) => StatusCode::CONFLICT,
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

struct ApiError(ChronicleError);

impl From<ChronicleError> for ApiError {
    fn from(err: ChronicleError) -> Self {
        Self(err)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        map_error(self.0)
    }
}

/// Page size when a request has a cursor but no `limit`.
const DEFAULT_PAGE_SIZE: usize = 100;
/// Largest `limit` a request may ask for.
pub const MAX_PAGE_SIZE: usize = 1_000;
/// Response header with the `cursor` of the next page. It is missing on the last page.
pub const NEXT_CURSOR_HEADER: &str = "x-next-cursor";

/// Without `limit` and `cursor`, a list endpoint returns everything, as it did before it had pages.
#[derive(Debug, Deserialize)]
struct PageQuery {
    limit: Option<usize>,
    cursor: Option<String>,
}

/// Names the last item of a page rather than a position, so items that come or go elsewhere in the
/// list neither repeat nor hide the ones that stay. A history cursor keeps to the run it began with.
#[derive(Debug, Serialize, Deserialize)]
enum Cursor {
    Workflows(WorkflowId),
    History(WorkflowId, RunId, EventId),
    Dlq(DlqEntryId),
    Outbox(OutboxId),
}

impl Cursor {
    /// Hex, because ids may hold characters that a header or a URL may not.
    fn encode(&self) -> Result<String, ChronicleError> {
        let json = serde_json::to_vec(self)?;
        Ok(json.iter().map(|b| format!("{b:02x}")).collect())
    }

    fn decode(text: &str) -> Option<Self> {
        let bytes = text
            .as_bytes()
            .chunks(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
            .collect::<Option<Vec<u8>>>()?;
        serde_json::from_slice(&bytes).ok()
    }
}

fn invalid_cursor() -> ChronicleError {
    ChronicleError::InvalidArgument("invalid cursor for this list".into())
}

struct PageRequest {
    limit: usize,
    cursor: Option<Cursor>,
}

impl PageQuery {
    /// `None` if the request does not ask for pages.
    fn parse(self) -> Result<Option<PageRequest>, ChronicleError> {
        if self.limit.is_none() && self.cursor.is_none() {
            return Ok(None);
        }
        let limit = self.limit.unwrap_or(DEFAULT_PAGE_SIZE);
        if !(1..=MAX_PAGE_SIZE).contains(&limit) {
            return Err(ChronicleError::InvalidArgument(format!(
                "limit must be between 1 and {MAX_PAGE_SIZE}"
            )));
        }
        let cursor = self
            .cursor
            .map(|text| Cursor::decode(&text).ok_or_else(invalid_cursor))
            .transpose()?;
        Ok(Some(PageRequest { limit, cursor }))
    }
}

impl PageRequest {
    /// One more than the page holds, to learn whether another page follows.
    fn fetch(&self) -> usize {
        self.limit + 1
    }

    fn respond<T: Serialize>(
        &self,
        mut items: Vec<T>,
        cursor_of: impl Fn(&T) -> Cursor,
    ) -> Result<Response, ApiError> {
        let more = items.len() > self.limit;
        items.truncate(self.limit);
        match items.last().filter(|_| more) {
            Some(last) => {
                let next = cursor_of(last).encode()?;
                Ok(([(NEXT_CURSOR_HEADER, next)], Json(items)).into_response())
            }
            None => Ok(Json(items).into_response()),
        }
    }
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

async fn list_workflows(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Response, ApiError> {
    let Some(page) = query.parse()? else {
        return Ok(Json(state.client.list_workflows()?).into_response());
    };
    let after = match &page.cursor {
        None => None,
        Some(Cursor::Workflows(id)) => Some(id),
        Some(_) => return Err(invalid_cursor().into()),
    };
    let items = state.client.list_workflows_page(after, page.fetch())?;
    page.respond(items, |w| Cursor::Workflows(w.workflow_id.clone()))
}

async fn get_workflow(State(state): State<AppState>, Path(workflow_id): Path<String>) -> Response {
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
    Query(query): Query<PageQuery>,
) -> Result<Response, ApiError> {
    let wf_id = WorkflowId::from(workflow_id);
    let Some(page) = query.parse()? else {
        return match state.client.get_history(&wf_id)? {
            Some(events) => Ok(Json(events).into_response()),
            None => Err(ChronicleError::WorkflowNotFound(wf_id).into()),
        };
    };
    let (run_id, after) = match &page.cursor {
        None => (None, None),
        Some(Cursor::History(id, run_id, after)) if *id == wf_id => (Some(run_id), Some(*after)),
        Some(_) => return Err(invalid_cursor().into()),
    };
    let found = state
        .client
        .get_history_page(&wf_id, run_id, after, page.fetch())?;
    let Some((run_id, events)) = found else {
        return Err(ChronicleError::WorkflowNotFound(wf_id).into());
    };
    page.respond(events, |e| {
        Cursor::History(wf_id.clone(), run_id.clone(), e.event_id)
    })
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

async fn list_dlq(
    State(state): State<AppState>,
    Query(filter): Query<DlqQuery>,
    Query(query): Query<PageQuery>,
) -> Result<Response, ApiError> {
    let Some(page) = query.parse()? else {
        return Ok(Json(state.client.list_dlq(filter.include_replayed)?).into_response());
    };
    let after = match &page.cursor {
        None => None,
        Some(Cursor::Dlq(id)) => Some(id),
        Some(_) => return Err(invalid_cursor().into()),
    };
    let items = state
        .client
        .list_dlq_page(filter.include_replayed, after, page.fetch())?;
    page.respond(items, |e| Cursor::Dlq(e.id.clone()))
}

async fn redrive_dlq(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let dlq_id = DlqEntryId::from(id);
    match state.client.redrive_dlq(&dlq_id) {
        Ok(entry) => Json(entry).into_response(),
        Err(err) => map_error(err),
    }
}

/// Removes an entry for good. What it stands for is not sent or tried again.
async fn purge_dlq(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    match state.client.purge_dlq(&DlqEntryId::from(id)) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => map_error(err),
    }
}

async fn list_outbox(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Response, ApiError> {
    let Some(page) = query.parse()? else {
        return Ok(Json(state.client.list_outbox()?).into_response());
    };
    let after = match &page.cursor {
        None => None,
        Some(Cursor::Outbox(id)) => Some(id),
        Some(_) => return Err(invalid_cursor().into()),
    };
    let items = state.client.list_outbox_page(after, page.fetch())?;
    page.respond(items, |m| Cursor::Outbox(m.id.clone()))
}

async fn require_bearer_token(State(token): State<Arc<str>>, req: Request, next: Next) -> Response {
    let authorized = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split_once(' '))
        .is_some_and(|(scheme, given)| {
            scheme.eq_ignore_ascii_case("bearer")
                && constant_time_eq(given.trim().as_bytes(), token.as_bytes())
        });
    if authorized {
        return next.run(req).await;
    }
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
        Json(ErrorBody {
            error: "missing or invalid bearer token".into(),
        }),
    )
        .into_response()
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Refuses to serve without a token on anything but loopback.
pub fn check_bind(addr: SocketAddr, auth_token: Option<&str>) -> Result<(), ChronicleError> {
    if addr.ip().is_loopback() || auth_token.is_some_and(|t| !t.is_empty()) {
        return Ok(());
    }
    Err(ChronicleError::InvalidArgument(format!(
        "binding to non-loopback address {addr} requires an auth token"
    )))
}

pub fn build_router(client: WorkflowClient) -> Router {
    build_router_with_auth(client, None)
}

/// Like [`build_router`]. With a token, every `/api/v1` request must carry
/// `Authorization: Bearer <token>`.
pub fn build_router_with_auth(client: WorkflowClient, auth_token: Option<String>) -> Router {
    let state = AppState { client };
    let api = Router::new()
        .route("/api/v1/stats", get(stats))
        .route(
            "/api/v1/workflows",
            post(start_workflow).get(list_workflows),
        )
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
        .route("/api/v1/dlq/{id}", delete(purge_dlq))
        .route("/api/v1/dlq/{id}/redrive", post(redrive_dlq))
        .route("/api/v1/outbox", get(list_outbox))
        .with_state(state);
    let api = match auth_token {
        Some(token) => api.route_layer(middleware::from_fn_with_state(
            Arc::<str>::from(token),
            require_bearer_token,
        )),
        None => api,
    };
    api.route("/healthz", get(healthz))
}

pub async fn serve(
    addr: SocketAddr,
    client: WorkflowClient,
    auth_token: Option<String>,
) -> Result<(), ChronicleError> {
    check_bind(addr, auth_token.as_deref())?;
    let listener = TcpListener::bind(addr).await?;
    serve_with_shutdown(listener, client, auth_token, std::future::pending()).await
}

/// Like [`serve`], on a listener that is already bound. When `shutdown` completes, it stops accepting
/// connections and returns once the requests under way are answered.
pub async fn serve_with_shutdown(
    listener: TcpListener,
    client: WorkflowClient,
    auth_token: Option<String>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ChronicleError> {
    let addr = listener.local_addr()?;
    check_bind(addr, auth_token.as_deref())?;
    tracing::info!(%addr, "chronicle HTTP control plane listening");
    axum::serve(listener, build_router_with_auth(client, auth_token))
        .with_graceful_shutdown(shutdown)
        .await?;
    Ok(())
}
