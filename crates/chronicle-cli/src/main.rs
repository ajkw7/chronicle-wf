mod demos;

use chronicle_core::{
    ChronicleError, EventPayload, HistoryEvent, ManualClock, RetryPolicy, RunId,
    StartWorkflowRequest, SystemClock, TaskQueue, WorkflowId, WorkflowIdReusePolicy,
};
use chronicle_engine::{
    ActivityRegistry, Engine, InMemoryOutboxSink, LogOutboxSink, OutboxRelay, OutboxRelayConfig,
    TimerAndLeaseService, Worker, WorkerConfig, WorkflowClient, WorkflowRegistry,
};
use chronicle_sdk::HistoryReplayer;
use chronicle_storage::{WalStore, WorkflowStore};
use clap::{Parser, Subcommand};
use demos::{DemoTrace, register_demo_activities, register_demo_workflows};
use serde_json::json;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Parser)]
#[command(name = "chronicle", about = "Temporal-lite Durable Workflow Engine in Rust")]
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
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
        #[arg(long, default_value = "./chronicle-data")]
        data_dir: PathBuf,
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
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
        Commands::Serve { bind, data_dir } => run_serve(bind, data_dir).await?,
        Commands::Replay { history, workflow } => run_replay(history, workflow)?,
        Commands::Inspect { data_dir, workflow } => run_inspect(data_dir, workflow)?,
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

        let workers = build_demo_workers(Arc::clone(&store), Arc::clone(&wf_reg), Arc::clone(&act_reg));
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
    let workers = build_demo_workers(Arc::clone(&store), Arc::clone(&wf_reg), Arc::clone(&act_reg));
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

async fn run_serve(bind: SocketAddr, data_dir: PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    let clock = SystemClock::new();
    let store: Arc<dyn WorkflowStore> = Arc::new(WalStore::open(&data_dir, clock.clone())?);
    let trace = DemoTrace::default();
    let mut wf_reg = WorkflowRegistry::new();
    register_demo_workflows(&mut wf_reg);
    let wf_reg = Arc::new(wf_reg);
    let mut act_reg = ActivityRegistry::new();
    register_demo_activities(&mut act_reg, trace);
    let act_reg = Arc::new(act_reg);

    let relay = OutboxRelay::new(
        Arc::clone(&store),
        Arc::new(LogOutboxSink),
        OutboxRelayConfig::default(),
    );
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

    let client = engine.client();
    println!("Chronicle server listening on http://{bind} (data_dir={})", data_dir.display());
    chronicle_server::serve(bind, client).await?;
    engine.shutdown().await;
    Ok(())
}

fn run_replay(history_path: PathBuf, workflow_name: String) -> Result<(), Box<dyn std::error::Error>> {
    let raw = std::fs::read_to_string(&history_path)?;
    let history: Vec<HistoryEvent> = serde_json::from_str(&raw)?;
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
    let store = WalStore::open_with_system_clock(&data_dir)?;
    if let Some(id) = workflow {
        let wf_id = WorkflowId::from(id);
        let exec = store
            .get_workflow(&wf_id)?
            .ok_or_else(|| ChronicleError::WorkflowNotFound(wf_id.clone()))?;
        println!("Workflow: {} (run {}) status={:?}", exec.workflow_id, exec.run_id, exec.status);
        if let Some(history) = store.get_history(&wf_id)? {
            for ev in history {
                println!("  #{:<2} {}", ev.event_id, event_summary(&ev.payload));
            }
        }
    } else {
        let stats = store.queue_stats()?;
        println!("{}", serde_json::to_string_pretty(&stats)?);
        for wf in store.list_workflows()? {
            println!("  - {} [{}] {:?}", wf.workflow_id, wf.workflow_type, wf.status);
        }
    }
    Ok(())
}

fn event_summary(payload: &EventPayload) -> String {
    match payload {
        EventPayload::WorkflowExecutionStarted { workflow_type, task_queue, .. } => {
            format!("WorkflowExecutionStarted({workflow_type} on {task_queue})")
        }
        EventPayload::WorkflowTaskScheduled { task_queue } => {
            format!("WorkflowTaskScheduled({task_queue})")
        }
        EventPayload::WorkflowTaskStarted { worker_id, attempt, .. } => {
            format!("WorkflowTaskStarted({worker_id}, attempt={attempt})")
        }
        EventPayload::WorkflowTaskCompleted { worker_id, .. } => {
            format!("WorkflowTaskCompleted({worker_id})")
        }
        EventPayload::WorkflowTaskFailed { cause, message, .. } => {
            format!("WorkflowTaskFailed({cause:?}: {message})")
        }
        EventPayload::ActivityTaskScheduled { seq, activity_type, task_queue, .. } => {
            format!("ActivityTaskScheduled(seq={seq}, {activity_type} on {task_queue})")
        }
        EventPayload::ActivityTaskStarted { attempt, worker_id, .. } => {
            format!("ActivityTaskStarted({worker_id}, attempt={attempt})")
        }
        EventPayload::ActivityTaskCompleted { scheduled_event_id, .. } => {
            format!("ActivityTaskCompleted(sched=#{scheduled_event_id})")
        }
        EventPayload::ActivityTaskFailed { error_type, attempt, terminal, .. } => {
            format!("ActivityTaskFailed({error_type}, attempt={attempt}, terminal={terminal})")
        }
        EventPayload::ActivityTaskTimedOut { timeout_type, terminal, .. } => {
            format!("ActivityTaskTimedOut({timeout_type:?}, terminal={terminal})")
        }
        EventPayload::TimerStarted { timer_id, duration_ms, .. } => {
            format!("TimerStarted({timer_id}, {duration_ms}ms)")
        }
        EventPayload::TimerFired { timer_id, .. } => format!("TimerFired({timer_id})"),
        EventPayload::TimerCanceled { timer_id, .. } => format!("TimerCanceled({timer_id})"),
        EventPayload::SignalReceived { signal_name, .. } => format!("SignalReceived({signal_name})"),
        EventPayload::SideEffectRecorded { seq, .. } => format!("SideEffectRecorded(seq={seq})"),
        EventPayload::MarkerRecorded { marker_name, .. } => format!("MarkerRecorded({marker_name})"),
        EventPayload::OutboxEnqueued { topic, outbox_id, .. } => {
            format!("OutboxEnqueued({topic}, id={outbox_id})")
        }
        EventPayload::SagaCompensationRegistered { name, .. } => {
            format!("SagaCompensationRegistered({name})")
        }
        EventPayload::ChildWorkflowStarted { child_workflow_id, workflow_type, .. } => {
            format!("ChildWorkflowStarted({child_workflow_id}: {workflow_type})")
        }
        EventPayload::ChildWorkflowCompleted { child_workflow_id, .. } => {
            format!("ChildWorkflowCompleted({child_workflow_id})")
        }
        EventPayload::ChildWorkflowFailed { child_workflow_id, error_type, .. } => {
            format!("ChildWorkflowFailed({child_workflow_id}: {error_type})")
        }
        EventPayload::WorkflowExecutionCancelRequested { reason } => {
            format!("WorkflowExecutionCancelRequested({reason})")
        }
        EventPayload::WorkflowExecutionCanceled { .. } => "WorkflowExecutionCanceled".into(),
        EventPayload::WorkflowExecutionCompleted { .. } => "WorkflowExecutionCompleted".into(),
        EventPayload::WorkflowExecutionFailed { error_type, message } => {
            format!("WorkflowExecutionFailed({error_type}: {message})")
        }
        EventPayload::WorkflowExecutionContinuedAsNew { new_run_id, .. } => {
            format!("WorkflowExecutionContinuedAsNew({new_run_id})")
        }
    }
}
