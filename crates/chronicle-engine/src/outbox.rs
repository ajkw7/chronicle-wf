use crate::engine::stop_requested;
use chronicle_core::{ChronicleError, OutboxMessage, RetryPolicy};
use chronicle_storage::WorkflowStore;
use futures_util::future::{BoxFuture, join_all};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tracing::{info, warn};

/// Downstream delivery target for the transactional outbox relay.
pub trait OutboxSink: Send + Sync {
    fn deliver<'a>(&'a self, msg: &'a OutboxMessage) -> BoxFuture<'a, Result<(), String>>;

    /// Number of lanes. The relay serves each lane on its own, so that a slow or failing
    /// destination only holds up the messages of its own lane.
    fn lanes(&self) -> usize {
        1
    }

    /// The lane `msg` belongs to, below [`Self::lanes`].
    fn lane_of(&self, _msg: &OutboxMessage) -> usize {
        0
    }
}

/// In-memory sink with optional programmable failure injection for testing retries and DLQ.
#[derive(Debug, Default, Clone)]
pub struct InMemoryOutboxSink {
    delivered: Arc<Mutex<Vec<OutboxMessage>>>,
    fail_remaining: Arc<Mutex<usize>>,
}

impl InMemoryOutboxSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_failures(&self, count: usize) {
        if let Ok(mut guard) = self.fail_remaining.lock() {
            *guard = count;
        }
    }

    pub fn delivered(&self) -> Vec<OutboxMessage> {
        self.delivered.lock().map(|g| g.clone()).unwrap_or_default()
    }
}

impl OutboxSink for InMemoryOutboxSink {
    fn deliver<'a>(&'a self, msg: &'a OutboxMessage) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if let Ok(mut fail) = self.fail_remaining.lock()
                && *fail > 0
            {
                *fail -= 1;
                return Err("injected outbox sink failure".into());
            }
            if let Ok(mut guard) = self.delivered.lock() {
                guard.push(msg.clone());
            }
            Ok(())
        })
    }
}

/// Structured tracing sink for local runs and `chronicle serve`.
#[derive(Debug, Default, Clone)]
pub struct LogOutboxSink;

impl OutboxSink for LogOutboxSink {
    fn deliver<'a>(&'a self, msg: &'a OutboxMessage) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            info!(
                outbox_id = %msg.id,
                topic = %msg.topic,
                partition_key = %msg.partition_key,
                workflow_id = %msg.workflow_id,
                "outbox message delivered"
            );
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelayTickReport {
    pub claimed: usize,
    pub dispatched: usize,
    pub failed: usize,
}

#[derive(Debug, Clone)]
pub struct OutboxRelayConfig {
    pub batch_size: usize,
    pub lease_duration: Duration,
    pub poll_interval: Duration,
    pub retry_policy: RetryPolicy,
}

impl Default for OutboxRelayConfig {
    fn default() -> Self {
        Self {
            batch_size: 32,
            lease_duration: Duration::from_secs(10),
            poll_interval: Duration::from_millis(25),
            retry_policy: RetryPolicy {
                initial_interval_ms: 50,
                backoff_coefficient: 2.0,
                maximum_interval_ms: 5_000,
                maximum_attempts: 3,
                non_retryable_errors: Vec::new(),
                jitter_ratio: 0.0,
            },
        }
    }
}

/// Polls committed `OutboxMessage` rows and delivers them reliably to an `OutboxSink`.
#[derive(Clone)]
pub struct OutboxRelay {
    store: Arc<dyn WorkflowStore>,
    sink: Arc<dyn OutboxSink>,
    config: OutboxRelayConfig,
}

impl OutboxRelay {
    pub fn new(
        store: Arc<dyn WorkflowStore>,
        sink: Arc<dyn OutboxSink>,
        config: OutboxRelayConfig,
    ) -> Self {
        Self {
            store,
            sink,
            config,
        }
    }

    /// Claims and delivers one batch per lane.
    pub async fn tick_once(&self) -> Result<RelayTickReport, ChronicleError> {
        let lanes = (0..self.sink.lanes()).map(|lane| self.tick_lane(lane));
        let mut total = RelayTickReport::default();
        for report in join_all(lanes).await {
            let report = report?;
            total.claimed += report.claimed;
            total.dispatched += report.dispatched;
            total.failed += report.failed;
        }
        Ok(total)
    }

    async fn tick_lane(&self, lane: usize) -> Result<RelayTickReport, ChronicleError> {
        let batch = self.store.claim_outbox_batch_where(
            self.config.batch_size,
            self.config.lease_duration,
            &|msg| self.sink.lane_of(msg) == lane,
        )?;
        let mut report = RelayTickReport {
            claimed: batch.len(),
            ..RelayTickReport::default()
        };
        // All at once: the lease of the last message must not run out while the others are sent.
        for delivered in join_all(batch.iter().map(|msg| self.deliver_one(msg))).await {
            if delivered? {
                report.dispatched += 1;
            } else {
                report.failed += 1;
            }
        }
        Ok(report)
    }

    /// Delivers `msg` and records the outcome. Returns whether it was delivered.
    async fn deliver_one(&self, msg: &OutboxMessage) -> Result<bool, ChronicleError> {
        match self.sink.deliver(msg).await {
            Ok(()) => {
                self.store.mark_outbox_dispatched(&msg.id)?;
                Ok(true)
            }
            Err(err) => {
                warn!(outbox_id = %msg.id, error = %err, "outbox delivery failed");
                self.store
                    .fail_outbox_message(&msg.id, err, &self.config.retry_policy)?;
                Ok(false)
            }
        }
    }

    pub async fn run(&self, shutdown: watch::Receiver<bool>) {
        let lanes = (0..self.sink.lanes()).map(|lane| self.run_lane(lane, shutdown.clone()));
        join_all(lanes).await;
    }

    async fn run_lane(&self, lane: usize, mut shutdown: watch::Receiver<bool>) {
        loop {
            if let Err(err) = self.tick_lane(lane).await {
                warn!(%err, "outbox relay tick error");
            }
            if stop_requested(&mut shutdown, self.config.poll_interval).await {
                break;
            }
        }
    }
}
