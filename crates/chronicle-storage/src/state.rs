use crate::json::from_json_slice;
use chronicle_core::{
    ActivityTask, DlqEntry, DlqEntryId, EventId, HistoryEvent, OutboxId, OutboxMessage, QueueStats,
    RunId, TaskToken, TimerRecord, WorkflowExecutionRecord, WorkflowId, WorkflowStatus,
    WorkflowTask,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

/// Serializable snapshot form using entry vectors so tuple/composite keys round-trip cleanly in JSON.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StoreSnapshot {
    executions: Vec<((WorkflowId, RunId), WorkflowExecutionRecord)>,
    latest_runs: BTreeMap<WorkflowId, RunId>,
    histories: Vec<((WorkflowId, RunId), Vec<HistoryEvent>)>,
    workflow_tasks: BTreeMap<TaskToken, WorkflowTask>,
    activity_tasks: BTreeMap<TaskToken, ActivityTask>,
    timers: Vec<((WorkflowId, RunId, EventId), TimerRecord)>,
    outbox: BTreeMap<OutboxId, OutboxMessage>,
    dlq: BTreeMap<DlqEntryId, DlqEntry>,
    pending_workflow_tasks: Vec<(WorkflowId, RunId)>,
    needs_reschedule: Vec<(WorkflowId, RunId)>,
    // Absent from snapshots written before WAL frames were numbered.
    #[serde(default)]
    last_seq: u64,
    #[serde(default)]
    compacted_legacy_wal: Option<String>,
}

/// Serializable durable state snapshot holding all workflow, queue, timer, outbox, and DLQ tables.
#[derive(Debug, Clone, Default)]
pub struct StoreState {
    pub executions: BTreeMap<(WorkflowId, RunId), WorkflowExecutionRecord>,
    pub latest_runs: BTreeMap<WorkflowId, RunId>,
    pub histories: BTreeMap<(WorkflowId, RunId), Vec<HistoryEvent>>,
    pub workflow_tasks: BTreeMap<TaskToken, WorkflowTask>,
    pub activity_tasks: BTreeMap<TaskToken, ActivityTask>,
    pub timers: BTreeMap<(WorkflowId, RunId, EventId), TimerRecord>,
    pub outbox: BTreeMap<OutboxId, OutboxMessage>,
    pub dlq: BTreeMap<DlqEntryId, DlqEntry>,
    /// Tracks runs that currently have an active (pending or leased) workflow task.
    pub pending_workflow_tasks: BTreeSet<(WorkflowId, RunId)>,
    /// Tracks runs that received new events while a workflow task was already active.
    pub needs_reschedule: BTreeSet<(WorkflowId, RunId)>,
    /// Sequence number of the last WAL frame applied to this state.
    pub last_seq: u64,
    /// Digest of the first frame of the unnumbered (pre-sequence) WAL whose frames this state
    /// already contains, if any.
    pub compacted_legacy_wal: Option<String>,
}

/// All keys after `key`, or all keys. The key itself need not exist any more.
fn keys_after<K>(key: Option<&K>) -> (Bound<&K>, Bound<&K>) {
    (
        key.map_or(Bound::Unbounded, Bound::Excluded),
        Bound::Unbounded,
    )
}

impl StoreState {
    pub(crate) fn workflows_page(
        &self,
        after: Option<&WorkflowId>,
        limit: usize,
    ) -> Vec<WorkflowExecutionRecord> {
        self.latest_runs
            .range::<WorkflowId, _>(keys_after(after))
            .filter_map(|(id, run)| self.executions.get(&(id.clone(), run.clone())))
            .take(limit)
            .cloned()
            .collect()
    }

    pub(crate) fn history_page(
        &self,
        workflow_id: &WorkflowId,
        run_id: Option<&RunId>,
        after: Option<EventId>,
        limit: usize,
    ) -> Option<(RunId, Vec<HistoryEvent>)> {
        let run_id = run_id.or_else(|| self.latest_runs.get(workflow_id))?;
        let events = self.histories.get(&(workflow_id.clone(), run_id.clone()))?;
        let start = events.partition_point(|e| after.is_some_and(|a| e.event_id <= a));
        let page = events[start..].iter().take(limit).cloned().collect();
        Some((run_id.clone(), page))
    }

    pub(crate) fn dlq_page(
        &self,
        include_replayed: bool,
        after: Option<&DlqEntryId>,
        limit: usize,
    ) -> Vec<DlqEntry> {
        self.dlq
            .range::<DlqEntryId, _>(keys_after(after))
            .map(|(_, entry)| entry)
            .filter(|e| include_replayed || e.replayed_at.is_none())
            .take(limit)
            .cloned()
            .collect()
    }

    pub(crate) fn outbox_page(&self, after: Option<&OutboxId>, limit: usize) -> Vec<OutboxMessage> {
        self.outbox
            .range::<OutboxId, _>(keys_after(after))
            .map(|(_, msg)| msg)
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn to_snapshot_json(&self) -> Result<Vec<u8>, serde_json::Error> {
        let snap = StoreSnapshot {
            executions: self
                .executions
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            latest_runs: self.latest_runs.clone(),
            histories: self
                .histories
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            workflow_tasks: self.workflow_tasks.clone(),
            activity_tasks: self.activity_tasks.clone(),
            timers: self
                .timers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            outbox: self.outbox.clone(),
            dlq: self.dlq.clone(),
            pending_workflow_tasks: self.pending_workflow_tasks.iter().cloned().collect(),
            needs_reschedule: self.needs_reschedule.iter().cloned().collect(),
            last_seq: self.last_seq,
            compacted_legacy_wal: self.compacted_legacy_wal.clone(),
        };
        serde_json::to_vec(&snap)
    }

    pub fn from_snapshot_json(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        let snap: StoreSnapshot = from_json_slice(bytes)?;
        Ok(Self {
            executions: snap.executions.into_iter().collect(),
            latest_runs: snap.latest_runs,
            histories: snap.histories.into_iter().collect(),
            workflow_tasks: snap.workflow_tasks,
            activity_tasks: snap.activity_tasks,
            timers: snap.timers.into_iter().collect(),
            outbox: snap.outbox,
            dlq: snap.dlq,
            pending_workflow_tasks: snap.pending_workflow_tasks.into_iter().collect(),
            needs_reschedule: snap.needs_reschedule.into_iter().collect(),
            last_seq: snap.last_seq,
            compacted_legacy_wal: snap.compacted_legacy_wal,
        })
    }
    pub fn queue_stats(&self) -> QueueStats {
        let mut stats = QueueStats::default();
        for exec in self.executions.values() {
            match exec.status {
                WorkflowStatus::Running => stats.workflows_running += 1,
                WorkflowStatus::Completed => stats.workflows_completed += 1,
                WorkflowStatus::Failed => stats.workflows_failed += 1,
                WorkflowStatus::Canceled => stats.workflows_canceled += 1,
                WorkflowStatus::ContinuedAsNew => stats.workflows_continued_as_new += 1,
                WorkflowStatus::Terminated => stats.workflows_terminated += 1,
            }
        }
        for task in self.workflow_tasks.values() {
            if task.leased_by.is_some() {
                stats.workflow_tasks_leased += 1;
            } else {
                stats.workflow_tasks_pending += 1;
            }
        }
        for task in self.activity_tasks.values() {
            if task.leased_by.is_some() {
                stats.activity_tasks_leased += 1;
            } else {
                stats.activity_tasks_pending += 1;
            }
        }
        stats.timers_active = self.timers.len();
        for msg in self.outbox.values() {
            match msg.status {
                chronicle_core::OutboxStatus::Pending => stats.outbox_pending += 1,
                chronicle_core::OutboxStatus::Dispatched => stats.outbox_dispatched += 1,
                chronicle_core::OutboxStatus::DeadLettered => stats.outbox_dead_lettered += 1,
            }
        }
        stats.dlq_total = self.dlq.len();
        stats.dlq_unreplayed = self
            .dlq
            .values()
            .filter(|e| e.replayed_at.is_none())
            .count();
        stats
    }
}
