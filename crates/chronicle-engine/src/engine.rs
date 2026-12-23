use crate::client::WorkflowClient;
use crate::outbox::OutboxRelay;
use crate::scheduler::TimerAndLeaseService;
use crate::worker::Worker;
use chronicle_core::Clock;
use chronicle_storage::WorkflowStore;
use futures_util::future::join_all;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Waits for `interval`. Returns whether shutdown was requested by the end of it, at once if it is.
pub(crate) async fn stop_requested(
    shutdown: &mut watch::Receiver<bool>,
    interval: Duration,
) -> bool {
    let stop = async {
        if shutdown.wait_for(|stop| *stop).await.is_err() {
            // Nobody is left to request it.
            std::future::pending::<()>().await;
        }
    };
    tokio::time::timeout(interval, stop).await.is_ok()
}

/// High-level facade bundling the store, client, timer/lease scheduler, outbox relay, and workers.
pub struct Engine {
    store: Arc<dyn WorkflowStore>,
    clock: Arc<dyn Clock>,
    client: WorkflowClient,
    scheduler: TimerAndLeaseService,
    outbox_relay: Option<OutboxRelay>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    handles: Vec<JoinHandle<()>>,
}

impl Engine {
    pub fn new(store: Arc<dyn WorkflowStore>, clock: Arc<dyn Clock>) -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let client = WorkflowClient::new(Arc::clone(&store));
        let scheduler = TimerAndLeaseService::new(Arc::clone(&store), Duration::from_millis(20));
        Self {
            store,
            clock,
            client,
            scheduler,
            outbox_relay: None,
            shutdown_tx,
            shutdown_rx,
            handles: Vec::new(),
        }
    }

    pub fn with_outbox_relay(mut self, relay: OutboxRelay) -> Self {
        self.outbox_relay = Some(relay);
        self
    }

    pub fn client(&self) -> WorkflowClient {
        self.client.clone()
    }

    pub fn store(&self) -> Arc<dyn WorkflowStore> {
        Arc::clone(&self.store)
    }

    pub fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }

    pub fn scheduler(&self) -> &TimerAndLeaseService {
        &self.scheduler
    }

    pub fn spawn_scheduler(&mut self) {
        let scheduler = self.scheduler.clone();
        let rx = self.shutdown_rx.clone();
        self.handles
            .push(tokio::spawn(async move { scheduler.run(rx).await }));
    }

    pub fn spawn_outbox_relay(&mut self) {
        if let Some(relay) = &self.outbox_relay {
            let relay = relay.clone();
            let rx = self.shutdown_rx.clone();
            self.handles
                .push(tokio::spawn(async move { relay.run(rx).await }));
        }
    }

    pub fn spawn_worker(&mut self, worker: Worker) {
        let rx = self.shutdown_rx.clone();
        self.handles
            .push(tokio::spawn(async move { worker.run(rx).await }));
    }

    pub async fn shutdown(mut self) {
        self.stop().await;
    }

    /// Takes on no further work and waits until the running turns, activities and outbox deliveries
    /// have finished. May be given up on, to call [`Self::abort`] instead.
    pub async fn stop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        while let Some(handle) = self.handles.last_mut() {
            let _ = handle.await;
            self.handles.pop();
        }
    }

    /// Stops without waiting for activities and outbox deliveries. As after a crash, they run again
    /// once their leases have expired.
    pub async fn abort(self) {
        let _ = self.shutdown_tx.send(true);
        for handle in &self.handles {
            handle.abort();
        }
        // Code that blocks its thread cannot be aborted.
        let _ = tokio::time::timeout(Duration::from_secs(1), join_all(self.handles)).await;
    }
}
