use chronicle_core::{ChronicleError, ReclaimReport};
use chronicle_storage::WorkflowStore;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tracing::warn;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulerTickReport {
    pub timers_fired: usize,
    pub leases: ReclaimReport,
}

/// Background service that fires due durable timers and reclaims expired workflow/activity leases.
#[derive(Clone)]
pub struct TimerAndLeaseService {
    store: Arc<dyn WorkflowStore>,
    poll_interval: Duration,
}

impl TimerAndLeaseService {
    pub fn new(store: Arc<dyn WorkflowStore>, poll_interval: Duration) -> Self {
        Self {
            store,
            poll_interval,
        }
    }

    pub fn tick_once(&self) -> Result<SchedulerTickReport, ChronicleError> {
        let timers_fired = self.store.fire_due_timers()?;
        let leases = self.store.reclaim_expired_leases()?;
        Ok(SchedulerTickReport {
            timers_fired,
            leases,
        })
    }

    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) {
        loop {
            if let Err(err) = self.tick_once() {
                warn!(%err, "timer/lease scheduler tick error");
            }
            tokio::select! {
                _ = tokio::time::sleep(self.poll_interval) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    }
}
