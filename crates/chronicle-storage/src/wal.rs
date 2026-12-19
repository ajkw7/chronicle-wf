use crate::ops::{
    WalMutation, apply_mutation, count_due_timers, count_reclaimable, pick_activity_task,
    pick_workflow_task, resolve_seed,
};
use crate::state::StoreState;
use crate::trait_def::WorkflowStore;
use chronicle_core::{
    ActivityTask, ChronicleError, Clock, Command, DlqEntry, DlqEntryId, HistoryEvent, OutboxId,
    OutboxMessage, OutboxStatus, QueueStats, ReclaimReport, RetryPolicy, RunId,
    StartWorkflowRequest, SystemClock, TaskQueue, TaskToken, WorkflowExecutionRecord, WorkflowId,
    WorkflowTask, WorkflowTaskFailureCause,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::warn;

const WAL_MAGIC: &[u8; 4] = b"CWAL";
const HEADER_LEN: usize = 4 + 4 + 32; // magic + len + sha256

fn generate_tokens(count: usize) -> Vec<TaskToken> {
    (0..count).map(|_| TaskToken::generate()).collect()
}

fn generate_runs(count: usize) -> Vec<RunId> {
    (0..count).map(|_| RunId::generate()).collect()
}

fn generate_dlqs(count: usize) -> Vec<DlqEntryId> {
    (0..count).map(|_| DlqEntryId::generate()).collect()
}

struct WalInner {
    state: StoreState,
    wal_file: File,
    wal_path: PathBuf,
    snap_path: PathBuf,
    dir: PathBuf,
}

impl WalInner {
    fn commit(&mut self, mutation: WalMutation) -> Result<(), ChronicleError> {
        // Validate against a clone first so a failed mutation never writes to the WAL or mutates state.
        let mut next_state = self.state.clone();
        apply_mutation(&mut next_state, &mutation)?;

        let payload = serde_json::to_vec(&mutation)?;
        let len_u32 = u32::try_from(payload.len())
            .map_err(|_| ChronicleError::Storage("WAL frame exceeds 4 GiB".into()))?;
        let digest = Sha256::digest(&payload);

        self.wal_file.seek(SeekFrom::End(0))?;
        self.wal_file.write_all(WAL_MAGIC)?;
        self.wal_file.write_all(&len_u32.to_le_bytes())?;
        self.wal_file.write_all(&digest)?;
        self.wal_file.write_all(&payload)?;
        self.wal_file.sync_data()?;

        self.state = next_state;
        Ok(())
    }

    fn compact(&mut self) -> Result<(), ChronicleError> {
        let tmp_path = self.dir.join("chronicle.snap.tmp");
        let bytes = self.state.to_snapshot_json()?;
        {
            let mut tmp = File::create(&tmp_path)?;
            tmp.write_all(&bytes)?;
            tmp.sync_data()?;
        }
        // Windows-safe replace: remove existing snapshot if present before rename.
        if self.snap_path.exists() {
            fs::remove_file(&self.snap_path)?;
        }
        fs::rename(&tmp_path, &self.snap_path)?;

        // Truncate WAL cleanly now that snapshot contains all committed mutations.
        self.wal_file.set_len(0)?;
        self.wal_file.seek(SeekFrom::Start(0))?;
        self.wal_file.sync_data()?;
        let _ = &self.wal_path;
        Ok(())
    }
}

/// Durable pure-Rust transactional store backed by an append-only SHA-256-checksummed WAL
/// and atomic JSON checkpoint snapshots.
pub struct WalStore {
    inner: Mutex<WalInner>,
    clock: Arc<dyn Clock>,
}

impl WalStore {
    pub fn open(dir: impl AsRef<Path>, clock: Arc<dyn Clock>) -> Result<Self, ChronicleError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let snap_path = dir.join("chronicle.snap");
        let wal_path = dir.join("chronicle.wal");

        let mut state = if snap_path.exists() {
            let snap_bytes = fs::read(&snap_path)?;
            StoreState::from_snapshot_json(&snap_bytes)?
        } else {
            StoreState::default()
        };

        let mut wal_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&wal_path)?;

        let file_len = wal_file.metadata()?.len();
        let mut valid_offset: u64 = 0;
        let mut replayed = 0usize;
        let mut header = [0u8; HEADER_LEN];

        wal_file.seek(SeekFrom::Start(0))?;
        loop {
            if valid_offset >= file_len {
                break;
            }
            if file_len - valid_offset < HEADER_LEN as u64 {
                warn!(
                    offset = valid_offset,
                    file_len, "truncating incomplete WAL frame header after crash"
                );
                break;
            }
            if wal_file.read_exact(&mut header).is_err() {
                break;
            }
            let magic = header.get(0..4);
            if magic != Some(WAL_MAGIC.as_slice()) {
                warn!(offset = valid_offset, "invalid WAL magic; truncating tail");
                break;
            }
            let len_bytes: [u8; 4] = match header.get(4..8).and_then(|s| s.try_into().ok()) {
                Some(b) => b,
                None => break,
            };
            let payload_len = u32::from_le_bytes(len_bytes) as u64;
            if file_len - valid_offset - (HEADER_LEN as u64) < payload_len {
                warn!(
                    offset = valid_offset,
                    payload_len, "truncating torn WAL frame payload after crash"
                );
                break;
            }
            let mut payload = vec![0u8; payload_len as usize];
            if wal_file.read_exact(&mut payload).is_err() {
                break;
            }
            let expected_hash = match header.get(8..40) {
                Some(h) => h,
                None => break,
            };
            let actual_hash = Sha256::digest(&payload);
            if actual_hash.as_slice() != expected_hash {
                warn!(
                    offset = valid_offset,
                    "WAL frame checksum mismatch; truncating tail"
                );
                break;
            }
            let mutation: WalMutation = match serde_json::from_slice(&payload) {
                Ok(m) => m,
                Err(err) => {
                    warn!(offset = valid_offset, %err, "WAL frame decode error; truncating tail");
                    break;
                }
            };
            apply_mutation(&mut state, &mutation)?;
            valid_offset += HEADER_LEN as u64 + payload_len;
            replayed += 1;
        }

        if valid_offset < file_len {
            wal_file.set_len(valid_offset)?;
            wal_file.sync_data()?;
        }
        wal_file.seek(SeekFrom::End(0))?;

        tracing::debug!(replayed, valid_offset, "WAL store opened");

        Ok(Self {
            inner: Mutex::new(WalInner {
                state,
                wal_file,
                wal_path,
                snap_path,
                dir,
            }),
            clock,
        })
    }

    pub fn open_with_system_clock(dir: impl AsRef<Path>) -> Result<Self, ChronicleError> {
        Self::open(dir, SystemClock::new())
    }

    pub fn compact(&self) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        guard.compact()
    }
}

impl WorkflowStore for WalStore {
    fn start_workflow(
        &self,
        req: StartWorkflowRequest,
    ) -> Result<WorkflowExecutionRecord, ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let wf_id = req.workflow_id.clone();
        let run_id = RunId::generate();
        let seed = resolve_seed(&req, &run_id);
        let mutation = WalMutation::StartWorkflow {
            req,
            run_id: run_id.clone(),
            seed,
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        guard.commit(mutation)?;
        guard
            .state
            .executions
            .get(&(wf_id.clone(), run_id))
            .cloned()
            .ok_or(ChronicleError::WorkflowNotFound(wf_id))
    }

    fn poll_workflow_task(
        &self,
        task_queue: &TaskQueue,
        worker_id: &str,
        lease_duration: Duration,
    ) -> Result<Option<(WorkflowTask, Vec<HistoryEvent>)>, ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let now = self.clock.now();
        let Some(token) = pick_workflow_task(&guard.state, task_queue, now) else {
            return Ok(None);
        };
        let mutation = WalMutation::PollWorkflowTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            lease_duration_ms: lease_duration.as_millis() as u64,
            now,
        };
        guard.commit(mutation)?;
        let Some(task) = guard.state.workflow_tasks.get(&token).cloned() else {
            return Ok(None);
        };
        let history = guard
            .state
            .histories
            .get(&(task.workflow_id.clone(), task.run_id.clone()))
            .cloned()
            .unwrap_or_default();
        Ok(Some((task, history)))
    }

    fn complete_workflow_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        commands: Vec<Command>,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let token_budget = commands.len().saturating_add(4);
        let mutation = WalMutation::CompleteWorkflowTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            commands,
            generated_tokens: generate_tokens(token_budget),
            generated_run_ids: generate_runs(4),
            generated_dlq_ids: generate_dlqs(2),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn fail_workflow_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        cause: WorkflowTaskFailureCause,
        message: String,
        backoff: Duration,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::FailWorkflowTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            cause,
            message,
            backoff_ms: backoff.as_millis() as u64,
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn poll_activity_task(
        &self,
        task_queue: &TaskQueue,
        worker_id: &str,
        lease_duration: Duration,
    ) -> Result<Option<ActivityTask>, ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let now = self.clock.now();
        let Some(token) = pick_activity_task(&guard.state, task_queue, now) else {
            return Ok(None);
        };
        let mutation = WalMutation::PollActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            lease_duration_ms: lease_duration.as_millis() as u64,
            now,
        };
        guard.commit(mutation)?;
        Ok(guard.state.activity_tasks.get(&token).cloned())
    }

    fn heartbeat_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        details: Option<Value>,
        lease_duration: Duration,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::HeartbeatActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            details,
            lease_duration_ms: lease_duration.as_millis() as u64,
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn complete_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        output: Value,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::CompleteActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            output,
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn fail_activity_task(
        &self,
        token: &TaskToken,
        worker_id: &str,
        error_type: String,
        message: String,
        retryable: bool,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::FailActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            error_type,
            message,
            retryable,
            wf_task_token: TaskToken::generate(),
            dlq_id: DlqEntryId::generate(),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn signal_workflow(
        &self,
        workflow_id: &WorkflowId,
        signal_name: String,
        payload: Value,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::SignalWorkflow {
            workflow_id: workflow_id.clone(),
            signal_name,
            payload,
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn request_cancel_workflow(
        &self,
        workflow_id: &WorkflowId,
        reason: String,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::RequestCancelWorkflow {
            workflow_id: workflow_id.clone(),
            reason,
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn fire_due_timers(&self) -> Result<usize, ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let now = self.clock.now();
        let due = count_due_timers(&guard.state, now);
        if due == 0 {
            return Ok(0);
        }
        let mutation = WalMutation::FireDueTimers {
            now,
            wf_task_tokens: generate_tokens(due),
        };
        guard.commit(mutation)?;
        Ok(due)
    }

    fn reclaim_expired_leases(&self) -> Result<ReclaimReport, ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let now = self.clock.now();
        let report = count_reclaimable(&guard.state, now);
        if report.workflow_tasks_reclaimed == 0
            && report.activity_tasks_retried == 0
            && report.activity_tasks_timed_out_terminal == 0
        {
            return Ok(report);
        }
        let mutation = WalMutation::ReclaimExpiredLeases {
            now,
            wf_task_tokens: generate_tokens(report.activity_tasks_timed_out_terminal),
            dlq_ids: generate_dlqs(report.activity_tasks_timed_out_terminal),
        };
        guard.commit(mutation)?;
        Ok(report)
    }

    fn claim_outbox_batch(
        &self,
        limit: usize,
        lease_duration: Duration,
    ) -> Result<Vec<OutboxMessage>, ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let now = self.clock.now();
        let ids: Vec<OutboxId> = guard
            .state
            .outbox
            .values()
            .filter(|m| {
                m.status == OutboxStatus::Pending
                    && m.next_attempt_at <= now
                    && m.leased_until.is_none_or(|l| l <= now)
            })
            .take(limit)
            .map(|m| m.id.clone())
            .collect();
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mutation = WalMutation::ClaimOutboxBatch {
            ids: ids.clone(),
            lease_duration_ms: lease_duration.as_millis() as u64,
            now,
        };
        guard.commit(mutation)?;
        Ok(ids
            .iter()
            .filter_map(|id| guard.state.outbox.get(id).cloned())
            .collect())
    }

    fn mark_outbox_dispatched(&self, outbox_id: &OutboxId) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::MarkOutboxDispatched {
            outbox_id: outbox_id.clone(),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn fail_outbox_message(
        &self,
        outbox_id: &OutboxId,
        error: String,
        retry_policy: &RetryPolicy,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::FailOutboxMessage {
            outbox_id: outbox_id.clone(),
            error,
            retry_policy: retry_policy.clone(),
            dlq_id: DlqEntryId::generate(),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn list_dlq(&self, include_replayed: bool) -> Result<Vec<DlqEntry>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        Ok(guard
            .state
            .dlq
            .values()
            .filter(|e| include_replayed || e.replayed_at.is_none())
            .cloned()
            .collect())
    }

    fn redrive_dlq_entry(&self, dlq_id: &DlqEntryId) -> Result<DlqEntry, ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::RedriveDlqEntry {
            dlq_id: dlq_id.clone(),
            wf_task_token: TaskToken::generate(),
            now: self.clock.now(),
        };
        guard.commit(mutation)?;
        guard
            .state
            .dlq
            .get(dlq_id)
            .cloned()
            .ok_or_else(|| ChronicleError::DlqEntryNotFound(dlq_id.clone()))
    }

    fn purge_dlq_entry(&self, dlq_id: &DlqEntryId) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::PurgeDlqEntry {
            dlq_id: dlq_id.clone(),
        };
        guard.commit(mutation)
    }

    fn get_workflow(
        &self,
        workflow_id: &WorkflowId,
    ) -> Result<Option<WorkflowExecutionRecord>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let Some(run_id) = guard.state.latest_runs.get(workflow_id) else {
            return Ok(None);
        };
        Ok(guard
            .state
            .executions
            .get(&(workflow_id.clone(), run_id.clone()))
            .cloned())
    }

    fn get_history(
        &self,
        workflow_id: &WorkflowId,
    ) -> Result<Option<Vec<HistoryEvent>>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let Some(run_id) = guard.state.latest_runs.get(workflow_id) else {
            return Ok(None);
        };
        Ok(guard
            .state
            .histories
            .get(&(workflow_id.clone(), run_id.clone()))
            .cloned())
    }

    fn list_workflows(&self) -> Result<Vec<WorkflowExecutionRecord>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        Ok(guard
            .state
            .latest_runs
            .iter()
            .filter_map(|(wf_id, run_id)| {
                guard
                    .state
                    .executions
                    .get(&(wf_id.clone(), run_id.clone()))
                    .cloned()
            })
            .collect())
    }

    fn list_outbox(&self) -> Result<Vec<OutboxMessage>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        Ok(guard.state.outbox.values().cloned().collect())
    }

    fn queue_stats(&self) -> Result<QueueStats, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        Ok(guard.state.queue_stats())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use chronicle_core::{CommandSeq, ManualClock, OutboxId};
    use serde_json::json;
    use std::collections::BTreeMap;

    #[test]
    fn wal_persists_compacts_and_recovers_from_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let clock = ManualClock::epoch();
        let wf_id = WorkflowId::from("wf-wal-1");
        let queue = TaskQueue::from("orders");

        {
            let store = WalStore::open(dir.path(), clock.arc()).unwrap();
            store
                .start_workflow(StartWorkflowRequest {
                    workflow_id: wf_id.clone(),
                    workflow_type: "order".into(),
                    task_queue: queue.clone(),
                    input: json!({"amount": 42}),
                    retry_policy: RetryPolicy::default(),
                    id_reuse_policy: chronicle_core::WorkflowIdReusePolicy::RejectDuplicate,
                    search_attributes: BTreeMap::new(),
                    seed: Some(7),
                })
                .unwrap();

            let (task, _) = store
                .poll_workflow_task(&queue, "w1", Duration::from_secs(10))
                .unwrap()
                .unwrap();
            store
                .complete_workflow_task(
                    &task.token,
                    "w1",
                    vec![Command::EnqueueOutbox {
                        seq: CommandSeq(1),
                        outbox_id: OutboxId::from("ob-1"),
                        topic: "orders.created".into(),
                        partition_key: "wf-wal-1".into(),
                        payload: json!({"ok": true}),
                        headers: BTreeMap::new(),
                    }],
                )
                .unwrap();

            store.compact().unwrap();

            // Append one more mutation after compaction.
            store
                .signal_workflow(&wf_id, "ping".into(), json!({"v": 2}))
                .unwrap();
        }

        // Simulate torn WAL tail bytes after crash.
        let wal_path = dir.path().join("chronicle.wal");
        let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(b"CWAL\xff\x00\x00\x00GARBAGE").unwrap();
        drop(f);

        // Reopen and verify all committed state survived.
        let reopened = WalStore::open(dir.path(), clock.arc()).unwrap();
        let exec = reopened.get_workflow(&wf_id).unwrap().unwrap();
        assert_eq!(exec.workflow_id, wf_id);
        let outbox = reopened.list_outbox().unwrap();
        assert_eq!(outbox.len(), 1);
        assert_eq!(outbox[0].id, OutboxId::from("ob-1"));
        let history = reopened.get_history(&wf_id).unwrap().unwrap();
        assert!(
            history
                .iter()
                .any(|e| matches!(e.payload, chronicle_core::EventPayload::SignalReceived { .. }))
        );
    }
}
