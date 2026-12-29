mod demos;

use chronicle_core::{
    ChronicleError, EventPayload, HistoryEvent, ManualClock, RetryPolicy, RunId,
    StartWorkflowRequest, SystemClock, TaskQueue, WorkflowId, WorkflowIdReusePolicy,
};
use chronicle_engine::{
    ActivityRegistry, Engine, HttpOutboxConfig, HttpOutboxSink, InMemoryOutboxSink, LogOutboxSink,
    OutboxRelay, OutboxRelayConfig, TimerAndLeaseService, Worker, WorkerConfig, WorkflowClient,
    WorkflowRegistry,
};
use chronicle_sdk::HistoryReplayer;
use chronicle_storage::{
    RULES_CURRENT, RULES_OLDEST_WRITABLE, WalStore, WorkflowStore, from_json_slice,
};
use clap::{Args, Parser, Subcommand};
use demos::{DemoTrace, register_demo_activities, register_demo_workflows};
use serde_json::json;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

#[derive(Debug, Parser)]
#[command(
    name = "chronicle",
    about = "Temporal-lite Durable Workflow Engine in Rust"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run built-in end-to-end demonstrations.
    Demo {
        #[command(subcommand)]
        demo: DemoCommands,
    },
    /// Start the HTTP control plane with background workers, timer/lease sweeper, and outbox relay.
    ///
    /// Set CHRONICLE_AUTH_TOKEN to require `Authorization: Bearer <token>`. A token is mandatory
    /// when binding to a non-loopback address.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
        #[arg(long, default_value = "./chronicle-data")]
        data_dir: PathBuf,
        #[command(flatten)]
        outbox: OutboxArgs,
        /// How long running requests, activities and outbox deliveries may take to finish after
        /// Ctrl+C or SIGTERM, in seconds. A second signal ends the wait.
        #[arg(
            long,
            value_name = "SECONDS",
            env = "CHRONICLE_SHUTDOWN_TIMEOUT_SECS",
            default_value_t = 20,
            value_parser = clap::value_parser!(u64).range(1..=3600)
        )]
        shutdown_timeout_secs: u64,
        /// Keep to the storage rules of an earlier version, so that it can take over the data
        /// directory again. Leave it out once there is no need to go back.
        #[arg(
            long,
            value_name = "VERSION",
            env = "CHRONICLE_STORAGE_RULES",
            default_value_t = RULES_CURRENT,
            value_parser = clap::value_parser!(u32)
                .range(i64::from(RULES_OLDEST_WRITABLE)..=i64::from(RULES_CURRENT))
        )]
        storage_rules: u32,
    },
    /// Verify deterministic replay compatibility of a workflow against an exported JSON history file.
    Replay {
        #[arg(long)]
        history: PathBuf,
        #[arg(long)]
        workflow: String,
    },
    /// Inspect persisted workflows, outbox messages, and DLQ entries in a WAL data directory.
    Inspect {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        workflow: Option<String>,
    },
    /// Replace the log in a WAL data directory by a snapshot, which earlier versions of chronicle
    /// can read too. Stop the server first.
    Compact {
        #[arg(long)]
        data_dir: PathBuf,
    },
}

/// Where `serve` sends outbox messages. They are only logged unless a URL is set.
#[derive(Args)]
struct OutboxArgs {
    /// POST outbox messages to this URL.
    #[arg(
        long,
        value_name = "URL",
        env = "CHRONICLE_OUTBOX_URL",
        hide_env_values = true
    )]
    outbox_url: Option<String>,
    /// POST the messages of one topic to a URL of their own. Repeat the option for more topics, or
    /// separate them with spaces.
    #[arg(
        long = "outbox-route",
        value_name = "TOPIC=URL",
        env = "CHRONICLE_OUTBOX_ROUTES",
        hide_env_values = true,
        value_delimiter = ' '
    )]
    outbox_routes: Vec<String>,
    /// Limit for one delivery attempt, in seconds.
    #[arg(
        long,
        value_name = "SECONDS",
        env = "CHRONICLE_OUTBOX_TIMEOUT_SECS",
        default_value_t = 10,
        value_parser = clap::value_parser!(u64).range(1..=300)
    )]
    outbox_timeout_secs: u64,
    /// Attempts before a message goes to the dead-letter queue.
    #[arg(
        long,
        value_name = "COUNT",
        env = "CHRONICLE_OUTBOX_MAX_ATTEMPTS",
        default_value_t = 10,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    outbox_max_attempts: u32,
}

/// Leaves out the URLs, which may hold credentials.
impl std::fmt::Debug for OutboxArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutboxArgs").finish_non_exhaustive()
    }
}

#[derive(Debug, Subcommand)]
enum DemoCommands {
    /// Multi-queue Order Saga with retries, durable timer, crash recovery, outbox, and DLQ.
    OrderSaga {
        #[arg(long)]
        data_dir: Option<PathBuf>,
        #[arg(long)]
        simulate_crash: bool,
        #[arg(long)]
        fail_shipment: bool,
    },
    /// Deterministic race between an external approval signal and a durable deadline timer.
    ApprovalTimer {
        #[arg(long)]
        approve: bool,
    },
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(run());
    // Dropping the runtime would wait for activities that block their thread.
    runtime.shutdown_background();
    result
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Demo { demo } => match demo {
            DemoCommands::OrderSaga {
                data_dir,
                simulate_crash,
                fail_shipment,
            } => run_order_saga_demo(data_dir, simulate_crash, fail_shipment).await?,
            DemoCommands::ApprovalTimer { approve } => run_approval_timer_demo(approve).await?,
        },
        Commands::Serve {
            bind,
            data_dir,
            outbox,
            shutdown_timeout_secs,
            storage_rules,
        } => {
            let shutdown_timeout = Duration::from_secs(shutdown_timeout_secs);
            run_serve(bind, data_dir, storage_rules, outbox, shutdown_timeout).await?
        }
        Commands::Replay { history, workflow } => run_replay(history, workflow)?,
        Commands::Inspect { data_dir, workflow } => run_inspect(data_dir, workflow)?,
        Commands::Compact { data_dir } => run_compact(&data_dir)?,
    }
    Ok(())
}

async fn pump_until_idle(
    workers: &[Worker],
    scheduler: &TimerAndLeaseService,
    clock: &ManualClock,
    max_steps: usize,
) -> Result<(), ChronicleError> {
    for _ in 0..max_steps {
        let mut progressed = false;
        let sched = scheduler.tick_once()?;
        if sched.timers_fired > 0
            || sched.leases.workflow_tasks_reclaimed > 0
            || sched.leases.activity_tasks_retried > 0
            || sched.leases.activity_tasks_timed_out_terminal > 0
        {
            progressed = true;
        }
        for w in workers {
            if w.poll_and_process_one_workflow_task()? {
                progressed = true;
            }
            if w.poll_and_process_one_activity_task().await? {
                progressed = true;
            }
        }
        if !progressed {
            // Advance clock slightly to release any retry backoff or short timer.
            clock.advance(Duration::from_millis(200));
            let after = scheduler.tick_once()?;
            let mut resumed = after.timers_fired > 0;
            for w in workers {
                if w.poll_and_process_one_workflow_task()? {
                    resumed = true;
                }
                if w.poll_and_process_one_activity_task().await? {
                    resumed = true;
                }
            }
            if !resumed {
                break;
            }
        }
    }
    Ok(())
}

fn build_demo_workers(
    store: Arc<dyn WorkflowStore>,
    workflows: Arc<WorkflowRegistry>,
    activities: Arc<ActivityRegistry>,
) -> Vec<Worker> {
    ["orders", "inventory", "payments", "shipping"]
        .into_iter()
        .map(|q| {
            Worker::new(
                Arc::clone(&store),
                Arc::clone(&workflows),
                Arc::clone(&activities),
                WorkerConfig::new(format!("worker-{q}"), TaskQueue::from(q)),
            )
        })
        .collect()
}

async fn run_order_saga_demo(
    data_dir: Option<PathBuf>,
    simulate_crash: bool,
    fail_shipment: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let temp = if data_dir.is_none() {
        Some(tempfile::tempdir()?)
    } else {
        None
    };
    let dir = match (&data_dir, &temp) {
        (Some(p), _) => p.clone(),
        (None, Some(t)) => t.path().to_path_buf(),
        (None, None) => PathBuf::from("./chronicle-demo"),
    };

    let clock = ManualClock::epoch();
    let trace = DemoTrace::default();
    let mut wf_reg = WorkflowRegistry::new();
    register_demo_workflows(&mut wf_reg);
    let wf_reg = Arc::new(wf_reg);
    let mut act_reg = ActivityRegistry::new();
    register_demo_activities(&mut act_reg, trace.clone());
    let act_reg = Arc::new(act_reg);

    let wf_id = WorkflowId::from("order-1001");
    let sink = Arc::new(InMemoryOutboxSink::new());

    println!("=== Chronicle Order Saga Demo ===");
    println!("WAL dir: {}", dir.display());
    println!("simulate_crash={simulate_crash}, fail_shipment={fail_shipment}");

    // Phase 1: Start workflow and run initial steps (potentially crashing mid-flight).
    {
        let store: Arc<dyn WorkflowStore> = Arc::new(WalStore::open(&dir, clock.arc())?);
        let client = WorkflowClient::new(Arc::clone(&store));
        client.start_workflow(StartWorkflowRequest {
            workflow_id: wf_id.clone(),
            workflow_type: "order_saga".into(),
            task_queue: TaskQueue::from("orders"),
            input: json!({
                "order_id": "order-1001",
                "amount": 250,
                "fail_shipment": fail_shipment,
                "hold_ms": 5_000
            }),
            retry_policy: RetryPolicy::default(),
            id_reuse_policy: WorkflowIdReusePolicy::TerminateExisting,
            search_attributes: BTreeMap::new(),
            seed: Some(2026),
        })?;

        let workers = build_demo_workers(
            Arc::clone(&store),
            Arc::clone(&wf_reg),
            Arc::clone(&act_reg),
        );
        if simulate_crash {
            // Execute workflow start turn + reserve_inventory, then drop store/workers to simulate crash.
            workers[0].poll_and_process_one_workflow_task()?; // orders: schedules reserve_inventory + outbox
            let _ = workers[1].poll_and_process_one_activity_task().await?; // inventory: completes
            println!("-- Simulated worker & process crash after reserve_inventory --");
        } else {
            let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
            pump_until_idle(&workers, &sched, &clock, 64).await?;
        }
    }

    // Phase 2: Reopen WAL store from disk and finish remaining steps.
    let store: Arc<dyn WorkflowStore> = Arc::new(WalStore::open(&dir, clock.arc())?);
    let workers = build_demo_workers(
        Arc::clone(&store),
        Arc::clone(&wf_reg),
        Arc::clone(&act_reg),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));
    pump_until_idle(&workers, &sched, &clock, 64).await?;

    // Advance past the durable 5-second settlement hold timer and finish.
    clock.advance(Duration::from_secs(10));
    pump_until_idle(&workers, &sched, &clock, 64).await?;

    // Drain transactional outbox relay.
    let relay = OutboxRelay::new(
        Arc::clone(&store),
        sink.clone(),
        OutboxRelayConfig::default(),
    );
    let relay_report = relay.tick_once().await?;

    let exec = store
        .get_workflow(&wf_id)?
        .ok_or_else(|| ChronicleError::WorkflowNotFound(wf_id.clone()))?;
    let history = store.get_history(&wf_id)?.unwrap_or_default();
    let dlq = store.list_dlq(true)?;

    println!("\nExecution Trace (note: reserve_inventory ran ONCE even across crash recovery):");
    for line in trace.snapshot() {
        println!("  - {line}");
    }
    println!("\nFinal Status: {:?}", exec.status);
    if let Some(output) = exec.output {
        println!("Output: {output}");
    }
    if let Some(failure) = exec.failure {
        println!("Failure: {}: {}", failure.error_type, failure.message);
    }
    println!("\nHistory Events: {}", history.len());
    for ev in &history {
        println!("  #{:<2} {}", ev.event_id, event_summary(&ev.payload));
    }
    println!(
        "\nOutbox Relay: claimed={}, dispatched={}, failed={}",
        relay_report.claimed, relay_report.dispatched, relay_report.failed
    );
    for msg in sink.delivered() {
        println!("  -> [{}] {}", msg.topic, msg.payload);
    }
    println!("\nDLQ Entries: {}", dlq.len());
    for entry in &dlq {
        println!(
            "  * [{:?}] {} ({}): {} (attempts={})",
            entry.source, entry.subject, entry.error_type, entry.error_message, entry.attempts
        );
    }
    Ok(())
}

async fn run_approval_timer_demo(approve: bool) -> Result<(), Box<dyn std::error::Error>> {
    let clock = ManualClock::epoch();
    let trace = DemoTrace::default();
    let mut wf_reg = WorkflowRegistry::new();
    register_demo_workflows(&mut wf_reg);
    let wf_reg = Arc::new(wf_reg);
    let mut act_reg = ActivityRegistry::new();
    register_demo_activities(&mut act_reg, trace.clone());
    let act_reg = Arc::new(act_reg);

    let store: Arc<dyn WorkflowStore> = Arc::new(chronicle_storage::MemoryStore::new(clock.arc()));
    let client = WorkflowClient::new(Arc::clone(&store));
    let wf_id = WorkflowId::from("approval-42");

    client.start_workflow(StartWorkflowRequest {
        workflow_id: wf_id.clone(),
        workflow_type: "approval_timer".into(),
        task_queue: TaskQueue::from("orders"),
        input: json!({ "request_id": "approval-42", "timeout_ms": 86_400_000 }),
        retry_policy: RetryPolicy::default(),
        id_reuse_policy: WorkflowIdReusePolicy::TerminateExisting,
        search_attributes: BTreeMap::new(),
        seed: Some(99),
    })?;

    let worker = Worker::new(
        Arc::clone(&store),
        Arc::clone(&wf_reg),
        Arc::clone(&act_reg),
        WorkerConfig::new("worker-approval", TaskQueue::from("orders")),
    );
    let sched = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(10));

    // Start workflow so it registers the 24-hour durable deadline timer and awaits the signal.
    worker.poll_and_process_one_workflow_task()?;

    if approve {
        client.signal_workflow(&wf_id, "approve", json!({ "approver": "alice" }))?;
    } else {
        // Time-travel forward 24 hours instantaneously!
        clock.advance(Duration::from_secs(86_401));
    }
    pump_until_idle(&[worker], &sched, &clock, 16).await?;

    let exec = store
        .get_workflow(&wf_id)?
        .ok_or_else(|| ChronicleError::WorkflowNotFound(wf_id.clone()))?;
    println!("=== Chronicle Approval Timer Demo (approve={approve}) ===");
    println!("Final Status: {:?}", exec.status);
    println!("Output: {}", exec.output.unwrap_or(json!(null)));
    println!("Trace: {:?}", trace.snapshot());
    Ok(())
}

fn build_outbox_relay(
    store: Arc<dyn WorkflowStore>,
    args: OutboxArgs,
) -> Result<OutboxRelay, Box<dyn std::error::Error>> {
    let default_url = args.outbox_url.filter(|url| !url.trim().is_empty());
    let mut topic_urls = BTreeMap::new();
    for route in args.outbox_routes.iter().filter(|r| !r.trim().is_empty()) {
        // The value may hold credentials, so the errors do not repeat it.
        let (topic, url) = route
            .split_once('=')
            .filter(|(topic, _)| !topic.is_empty())
            .ok_or("an outbox route must look like TOPIC=URL")?;
        if topic_urls
            .insert(topic.to_owned(), url.to_owned())
            .is_some()
        {
            return Err(format!("outbox topic {topic} has more than one route").into());
        }
    }
    if default_url.is_none() && topic_urls.is_empty() {
        return Ok(OutboxRelay::new(
            store,
            Arc::new(LogOutboxSink),
            OutboxRelayConfig::default(),
        ));
    }
    let sink = HttpOutboxSink::new(HttpOutboxConfig {
        default_url,
        topic_urls,
        timeout: Duration::from_secs(args.outbox_timeout_secs),
    })?;
    let mut config = sink.relay_config();
    config.retry_policy.maximum_attempts = args.outbox_max_attempts;
    Ok(OutboxRelay::new(store, Arc::new(sink), config))
}

/// Yields once for every request to stop: Ctrl+C, and SIGTERM or Ctrl+Break.
fn stop_signals() -> std::io::Result<mpsc::Receiver<()>> {
    #[cfg(unix)]
    let (mut interrupt, mut terminate) = {
        use tokio::signal::unix::{SignalKind, signal};
        (
            signal(SignalKind::interrupt())?,
            signal(SignalKind::terminate())?,
        )
    };
    #[cfg(windows)]
    let (mut interrupt, mut terminate) = (
        tokio::signal::windows::ctrl_c()?,
        tokio::signal::windows::ctrl_break()?,
    );

    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
            if tx.send(()).await.is_err() {
                break;
            }
        }
    });
    Ok(rx)
}

/// Serves until `stop` yields, then lets everything under way finish, for as long as `limit` allows
/// and `stop` does not yield again. The store needs no flush: it syncs every change as it is made.
async fn serve_until_stopped(
    listener: TcpListener,
    mut engine: Engine,
    auth_token: Option<String>,
    limit: Duration,
    mut stop: mpsc::Receiver<()>,
) -> Result<(), ChronicleError> {
    let (stop_server, server_stop) = oneshot::channel::<()>();
    let server =
        chronicle_server::serve_with_shutdown(listener, engine.client(), auth_token, async {
            let _ = server_stop.await;
        });
    let mut server = std::pin::pin!(server);
    tokio::select! {
        result = &mut server => {
            engine.abort().await;
            return result;
        }
        _ = stop.recv() => {}
    }

    println!(
        "Shutting down: waiting up to {}s for running work; repeat the signal to stop now",
        limit.as_secs()
    );
    let _ = stop_server.send(());
    let reason = tokio::select! {
        (result, ()) = async { tokio::join!(server, engine.stop()) } => return result,
        _ = tokio::time::sleep(limit) => "the time limit was reached",
        _ = stop.recv() => "a second signal arrived",
    };
    warn!("stopping before all work has finished: {reason}");
    engine.abort().await;
    Ok(())
}

async fn run_serve(
    bind: SocketAddr,
    data_dir: PathBuf,
    storage_rules: u32,
    outbox: OutboxArgs,
    shutdown_timeout: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    let auth_token = std::env::var("CHRONICLE_AUTH_TOKEN")
        .ok()
        .map(|t| t.trim().to_owned())
        .filter(|t| !t.is_empty());
    chronicle_server::check_bind(bind, auth_token.as_deref())
        .map_err(|e| format!("{e}; set CHRONICLE_AUTH_TOKEN"))?;

    let clock = SystemClock::new();
    let store: Arc<dyn WorkflowStore> = Arc::new(WalStore::open_with_rules(
        &data_dir,
        clock.clone(),
        storage_rules,
    )?);
    let trace = DemoTrace::default();
    let mut wf_reg = WorkflowRegistry::new();
    register_demo_workflows(&mut wf_reg);
    let wf_reg = Arc::new(wf_reg);
    let mut act_reg = ActivityRegistry::new();
    register_demo_activities(&mut act_reg, trace);
    let act_reg = Arc::new(act_reg);

    let relay = build_outbox_relay(Arc::clone(&store), outbox)?;
    let listener = TcpListener::bind(bind).await?;
    let stop = stop_signals()?;
    let mut engine = Engine::new(Arc::clone(&store), clock).with_outbox_relay(relay);
    engine.spawn_scheduler();
    engine.spawn_outbox_relay();
    for q in ["orders", "inventory", "payments", "shipping"] {
        engine.spawn_worker(Worker::new(
            Arc::clone(&store),
            Arc::clone(&wf_reg),
            Arc::clone(&act_reg),
            WorkerConfig::new(format!("worker-{q}"), TaskQueue::from(q)),
        ));
    }

    println!(
        "Chronicle server listening on http://{bind} (data_dir={})",
        data_dir.display()
    );
    serve_until_stopped(listener, engine, auth_token, shutdown_timeout, stop).await?;
    Ok(())
}

fn run_replay(
    history_path: PathBuf,
    workflow_name: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let raw = std::fs::read(&history_path)?;
    let history: Vec<HistoryEvent> = from_json_slice(&raw)?;
    let mut wf_reg = WorkflowRegistry::new();
    register_demo_workflows(&mut wf_reg);
    let def = wf_reg
        .get(&workflow_name)
        .ok_or_else(|| format!("unknown workflow type: {workflow_name}"))?;

    HistoryReplayer::verify_history(
        &def,
        WorkflowId::from("replay"),
        RunId::from("replay"),
        &history,
    )?;
    println!(
        "Replay OK: {} events verified deterministically for workflow '{workflow_name}'",
        history.len()
    );
    Ok(())
}

fn run_inspect(
    data_dir: PathBuf,
    workflow: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let store = WalStore::open_read_only(&data_dir, SystemClock::new())?;
    if let Some(id) = workflow {
        let wf_id = WorkflowId::from(id);
        let exec = store
            .get_workflow(&wf_id)?
            .ok_or_else(|| ChronicleError::WorkflowNotFound(wf_id.clone()))?;
        println!(
            "Workflow: {} (run {}) status={:?}",
            exec.workflow_id, exec.run_id, exec.status
        );
        if let Some(history) = store.get_history(&wf_id)? {
            for ev in history {
                println!("  #{:<2} {}", ev.event_id, event_summary(&ev.payload));
            }
        }
    } else {
        let stats = store.queue_stats()?;
        println!("{}", serde_json::to_string_pretty(&stats)?);
        for wf in store.list_workflows()? {
            println!(
                "  - {} [{}] {:?}",
                wf.workflow_id, wf.workflow_type, wf.status
            );
        }
    }
    Ok(())
}

fn run_compact(data_dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    // Opening would create the directory.
    if !["chronicle.wal", "chronicle.snap"]
        .iter()
        .any(|name| data_dir.join(name).exists())
    {
        return Err(format!("no chronicle data in {}", data_dir.display()).into());
    }
    WalStore::open(data_dir, SystemClock::new())?.compact()?;
    println!("Compacted {}", data_dir.display());
    Ok(())
}

fn event_summary(payload: &EventPayload) -> String {
    match payload {
        EventPayload::WorkflowExecutionStarted {
            workflow_type,
            task_queue,
            ..
        } => {
            format!("WorkflowExecutionStarted({workflow_type} on {task_queue})")
        }
        EventPayload::WorkflowTaskScheduled { task_queue } => {
            format!("WorkflowTaskScheduled({task_queue})")
        }
        EventPayload::WorkflowTaskStarted {
            worker_id, attempt, ..
        } => {
            format!("WorkflowTaskStarted({worker_id}, attempt={attempt})")
        }
        EventPayload::WorkflowTaskCompleted { worker_id, .. } => {
            format!("WorkflowTaskCompleted({worker_id})")
        }
        EventPayload::WorkflowTaskFailed { cause, message, .. } => {
            format!("WorkflowTaskFailed({cause:?}: {message})")
        }
        EventPayload::ActivityTaskScheduled {
            seq,
            activity_type,
            task_queue,
            ..
        } => {
            format!("ActivityTaskScheduled(seq={seq}, {activity_type} on {task_queue})")
        }
        EventPayload::ActivityTaskStarted {
            attempt, worker_id, ..
        } => {
            format!("ActivityTaskStarted({worker_id}, attempt={attempt})")
        }
        EventPayload::ActivityTaskCompleted {
            scheduled_event_id, ..
        } => {
            format!("ActivityTaskCompleted(sched=#{scheduled_event_id})")
        }
        EventPayload::ActivityTaskFailed {
            error_type,
            attempt,
            terminal,
            ..
        } => {
            format!("ActivityTaskFailed({error_type}, attempt={attempt}, terminal={terminal})")
        }
        EventPayload::ActivityTaskTimedOut {
            timeout_type,
            terminal,
            ..
        } => {
            format!("ActivityTaskTimedOut({timeout_type:?}, terminal={terminal})")
        }
        EventPayload::TimerStarted {
            timer_id,
            duration_ms,
            ..
        } => {
            format!("TimerStarted({timer_id}, {duration_ms}ms)")
        }
        EventPayload::TimerFired { timer_id, .. } => format!("TimerFired({timer_id})"),
        EventPayload::TimerCanceled { timer_id, .. } => format!("TimerCanceled({timer_id})"),
        EventPayload::SignalReceived { signal_name, .. } => {
            format!("SignalReceived({signal_name})")
        }
        EventPayload::SideEffectRecorded { seq, .. } => format!("SideEffectRecorded(seq={seq})"),
        EventPayload::MarkerRecorded { marker_name, .. } => {
            format!("MarkerRecorded({marker_name})")
        }
        EventPayload::OutboxEnqueued {
            topic, outbox_id, ..
        } => {
            format!("OutboxEnqueued({topic}, id={outbox_id})")
        }
        EventPayload::SagaCompensationRegistered { name, .. } => {
            format!("SagaCompensationRegistered({name})")
        }
        EventPayload::ChildWorkflowStarted {
            child_workflow_id,
            workflow_type,
            ..
        } => {
            format!("ChildWorkflowStarted({child_workflow_id}: {workflow_type})")
        }
        EventPayload::ChildWorkflowCompleted {
            child_workflow_id, ..
        } => {
            format!("ChildWorkflowCompleted({child_workflow_id})")
        }
        EventPayload::ChildWorkflowFailed {
            child_workflow_id,
            error_type,
            ..
        } => {
            format!("ChildWorkflowFailed({child_workflow_id}: {error_type})")
        }
        EventPayload::WorkflowExecutionCancelRequested { reason } => {
            format!("WorkflowExecutionCancelRequested({reason})")
        }
        EventPayload::WorkflowExecutionCanceled { .. } => "WorkflowExecutionCanceled".into(),
        EventPayload::WorkflowExecutionCompleted { .. } => "WorkflowExecutionCompleted".into(),
        EventPayload::WorkflowExecutionFailed {
            error_type,
            message,
        } => {
            format!("WorkflowExecutionFailed({error_type}: {message})")
        }
        EventPayload::WorkflowExecutionContinuedAsNew { new_run_id, .. } => {
            format!("WorkflowExecutionContinuedAsNew({new_run_id})")
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use chronicle_core::{Command, CommandSeq, OutboxId, OutboxStatus};
    use chronicle_sdk::{ActivityContext, ReplayDriver, TurnOutcome, WorkflowContext};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn outbox_args(args: &[&str]) -> Result<OutboxArgs, clap::Error> {
        let cli = Cli::try_parse_from(["chronicle", "serve"].iter().chain(args))?;
        match cli.command {
            Commands::Serve { outbox, .. } => Ok(outbox),
            other => panic!("parsed as {other:?}"),
        }
    }

    /// Runs one relay tick over a message of topic `events` and returns its status afterwards.
    async fn deliver(args: &[&str]) -> OutboxStatus {
        let store: Arc<dyn WorkflowStore> =
            Arc::new(chronicle_storage::MemoryStore::with_system_clock());
        let queue = TaskQueue::from("q");
        store
            .start_workflow(StartWorkflowRequest {
                workflow_id: WorkflowId::from("wf"),
                workflow_type: "t".into(),
                task_queue: queue.clone(),
                input: json!({}),
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
                search_attributes: BTreeMap::new(),
                seed: None,
            })
            .unwrap();
        let lease = Duration::from_secs(60);
        let (task, _) = store
            .poll_workflow_task(&queue, "w", lease)
            .unwrap()
            .unwrap();
        let message = Command::EnqueueOutbox {
            seq: CommandSeq(1),
            outbox_id: OutboxId::from("m1"),
            topic: "events".into(),
            partition_key: "k".into(),
            payload: json!({}),
            headers: BTreeMap::new(),
        };
        store
            .complete_workflow_task(&task.token, "w", vec![message])
            .unwrap();
        let relay = build_outbox_relay(Arc::clone(&store), outbox_args(args).unwrap()).unwrap();
        relay.tick_once().await.unwrap();
        store.list_outbox().unwrap()[0].status
    }

    #[tokio::test]
    async fn serve_posts_outbox_messages_only_if_a_url_is_set() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::Mutex::new(0));
        let seen = Arc::clone(&requests);
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                *seen.lock().unwrap() += 1;
                let _ = stream.read(&mut [0; 4096]).await;
                let reply = b"HTTP/1.1 503 Down\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(reply).await;
            }
        });
        let route = format!("events={url}");
        let other = format!("other={url}");

        assert_eq!(deliver(&[]).await, OutboxStatus::Dispatched);
        assert_eq!(
            deliver(&["--outbox-url", ""]).await,
            OutboxStatus::Dispatched
        );
        assert_eq!(
            deliver(&["--outbox-route", &other]).await,
            OutboxStatus::Dispatched
        );
        assert_eq!(*requests.lock().unwrap(), 0);

        assert_eq!(
            deliver(&["--outbox-url", &url]).await,
            OutboxStatus::Pending
        );
        assert_eq!(
            deliver(&["--outbox-route", &route]).await,
            OutboxStatus::Pending
        );
        let once = ["--outbox-url", &url, "--outbox-max-attempts", "1"];
        assert_eq!(deliver(&once).await, OutboxStatus::DeadLettered);
        assert_eq!(*requests.lock().unwrap(), 3);
    }

    /// Serves an activity that takes `activity_millis` and stops while it runs. Returns the store,
    /// and how long the shutdown took.
    async fn stop_during_activity(
        activity_millis: u64,
        limit: Duration,
        signals: usize,
    ) -> (Arc<dyn WorkflowStore>, Duration) {
        let store: Arc<dyn WorkflowStore> =
            Arc::new(chronicle_storage::MemoryStore::with_system_clock());
        let (started_tx, mut started) = mpsc::unbounded_channel();
        let mut workflows = WorkflowRegistry::new();
        workflows.register("t", |ctx: WorkflowContext, _| async move {
            ctx.activity("slow", json!({})).await
        });
        let mut activities = ActivityRegistry::new();
        activities.register("slow", move |_: ActivityContext, _| {
            let started_tx = started_tx.clone();
            async move {
                let _ = started_tx.send(());
                tokio::time::sleep(Duration::from_millis(activity_millis)).await;
                Ok(json!("done"))
            }
        });
        let mut engine = Engine::new(Arc::clone(&store), SystemClock::new());
        engine.spawn_scheduler();
        engine.spawn_worker(Worker::new(
            Arc::clone(&store),
            Arc::new(workflows),
            Arc::new(activities),
            WorkerConfig::new("w", "q"),
        ));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (signal, stop) = mpsc::channel(2);
        let server = tokio::spawn(serve_until_stopped(listener, engine, None, limit, stop));
        // Clients that keep their connection open must not hold up the shutdown.
        let _silent = TcpStream::connect(addr).await.unwrap();
        let mut idle = TcpStream::connect(addr).await.unwrap();
        idle.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        assert!(idle.read(&mut [0; 4096]).await.unwrap() > 0);

        store
            .start_workflow(StartWorkflowRequest {
                workflow_id: WorkflowId::from("wf"),
                workflow_type: "t".into(),
                task_queue: TaskQueue::from("q"),
                input: json!({}),
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
                search_attributes: BTreeMap::new(),
                seed: None,
            })
            .unwrap();
        started.recv().await.unwrap();
        let stopping = std::time::Instant::now();
        for _ in 0..signals {
            signal.send(()).await.unwrap();
        }
        server.await.unwrap().unwrap();
        assert!(TcpStream::connect(addr).await.is_err());
        (store, stopping.elapsed())
    }

    fn activity_completed(store: &Arc<dyn WorkflowStore>) -> bool {
        let history = store.get_history(&WorkflowId::from("wf")).unwrap().unwrap();
        history
            .iter()
            .any(|e| matches!(e.payload, EventPayload::ActivityTaskCompleted { .. }))
    }

    #[tokio::test]
    async fn stopping_lets_a_running_activity_finish() {
        let (store, took) = stop_during_activity(500, Duration::from_secs(30), 1).await;
        assert!(activity_completed(&store));
        assert!(took < Duration::from_secs(15), "{took:?}");
    }

    #[tokio::test]
    async fn stopping_gives_up_at_the_limit_or_on_a_second_signal() {
        for (limit, signals) in [
            (Duration::from_millis(100), 1),
            (Duration::from_secs(60), 2),
        ] {
            let (store, took) = stop_during_activity(60_000, limit, signals).await;
            assert!(!activity_completed(&store));
            assert!(took < Duration::from_secs(15), "{took:?}");
            // It is still on record, to be run again.
            assert_eq!(store.queue_stats().unwrap().activity_tasks_leased, 1);
        }
    }

    /// Orders started before the ID came from `idempotency_key` have no marker for the change.
    #[tokio::test]
    async fn orders_under_way_keep_their_transaction_id() {
        let store: Arc<dyn WorkflowStore> =
            Arc::new(chronicle_storage::MemoryStore::with_system_clock());
        let (id, mut workflows) = (WorkflowId::from("wf"), WorkflowRegistry::new());
        register_demo_workflows(&mut workflows);
        let definition = workflows.get("order_saga").unwrap();
        let mut activities = ActivityRegistry::new();
        register_demo_activities(&mut activities, DemoTrace::default());
        let run_id = store
            .start_workflow(StartWorkflowRequest {
                workflow_id: id.clone(),
                workflow_type: "order_saga".into(),
                task_queue: TaskQueue::from("orders"),
                input: json!({}),
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
                search_attributes: BTreeMap::new(),
                seed: Some(1),
            })
            .unwrap()
            .run_id;
        let workers = build_demo_workers(store.clone(), Arc::new(workflows), Arc::new(activities));
        workers[0].poll_and_process_one_workflow_task().unwrap();
        workers[1]
            .poll_and_process_one_activity_task()
            .await
            .unwrap();

        let tx_id = |history: &[HistoryEvent]| match ReplayDriver::execute_turn(
            &definition,
            id.clone(),
            run_id.clone(),
            history,
        ) {
            TurnOutcome::Commands(commands) => commands.iter().find_map(|c| match c {
                Command::ScheduleActivity { input, .. } => Some(input["tx_id"].clone()),
                _ => None,
            }),
            other => panic!("{other:?}"),
        };
        let mut history = store.get_history(&id).unwrap().unwrap();
        let sent = store.list_outbox().unwrap()[0].payload["tx_id"].clone();
        assert_eq!(tx_id(&history), Some(sent));
        history.retain(|e| {
            !matches!(&e.payload, EventPayload::MarkerRecorded { marker_name, .. }
                if marker_name == "version:order_saga_tx_id")
        });
        // The first `new_uuid` of seed 1.
        assert_eq!(
            tx_id(&history),
            Some(json!("910a2dec-8902-4cc1-beeb-8da1658eec67"))
        );
    }

    #[test]
    fn storage_rules_default_to_the_current_ones() {
        let rules = |args: &[&str]| {
            let cli = Cli::try_parse_from(["chronicle", "serve"].iter().chain(args));
            cli.map(|cli| match cli.command {
                Commands::Serve { storage_rules, .. } => storage_rules,
                other => panic!("parsed as {other:?}"),
            })
        };
        assert_eq!(rules(&[]).unwrap(), RULES_CURRENT);
        assert_eq!(rules(&["--storage-rules", "3"]).unwrap(), 3);
        for unknown in [RULES_OLDEST_WRITABLE - 1, RULES_CURRENT + 1] {
            assert!(rules(&["--storage-rules", &unknown.to_string()]).is_err());
        }
    }

    #[test]
    fn compact_empties_the_log_and_creates_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        assert!(run_compact(&missing).is_err());
        assert!(!missing.exists());

        let open = || WalStore::open(dir.path(), SystemClock::new()).unwrap();
        open()
            .start_workflow(StartWorkflowRequest {
                workflow_id: WorkflowId::from("wf"),
                workflow_type: "t".into(),
                task_queue: TaskQueue::from("q"),
                input: json!({}),
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
                search_attributes: BTreeMap::new(),
                seed: None,
            })
            .unwrap();
        let wal_len = || {
            std::fs::metadata(dir.path().join("chronicle.wal"))
                .unwrap()
                .len()
        };
        assert!(wal_len() > 0);
        run_compact(dir.path()).unwrap();
        assert_eq!(wal_len(), 0);
        assert_eq!(open().list_workflows().unwrap().len(), 1);
    }

    #[test]
    fn bad_outbox_options_are_refused() {
        let store: Arc<dyn WorkflowStore> =
            Arc::new(chronicle_storage::MemoryStore::with_system_clock());
        for args in [
            &["--outbox-url", "not a url"][..],
            &["--outbox-route", "https://example.com"],
            &["--outbox-route", "=https://example.com"],
            &["--outbox-route", "a=http://x.test a=http://y.test"],
        ] {
            let built = build_outbox_relay(Arc::clone(&store), outbox_args(args).unwrap());
            assert!(built.is_err(), "{args:?}");
        }
        assert!(outbox_args(&["--outbox-timeout-secs", "0"]).is_err());
        assert!(outbox_args(&["--outbox-max-attempts", "0"]).is_err());
    }
}
