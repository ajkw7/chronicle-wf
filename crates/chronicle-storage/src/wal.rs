use crate::json::from_json_slice;
use crate::ops::{
    RULES_CURRENT, RULES_NUMBERED, RULES_OLDEST_WRITABLE, RULES_UNNUMBERED, WalMutation, apply,
    apply_mutation_by, check_payloads, count_due_timers, count_reclaimable, pick_activity_task,
    pick_workflow_task, resolve_seed,
};
use crate::state::StoreState;
use crate::trait_def::WorkflowStore;
use crate::txn::Txn;
use chronicle_core::{
    ActivityTask, ChronicleError, Clock, Command, DlqEntry, DlqEntryId, EventId, HistoryEvent,
    OutboxId, OutboxMessage, OutboxStatus, QueueStats, ReclaimReport, RetryPolicy, RunId,
    StartWorkflowRequest, SystemClock, TaskQueue, TaskToken, WorkflowExecutionRecord, WorkflowId,
    WorkflowTask, WorkflowTaskFailureCause, duration_ms,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Seek, SeekFrom, Write};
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

/// A WAL never triggers compaction below this size, nor below twice the size of the last snapshot,
/// so the cost of writing snapshots stays proportional to the data logged.
const MIN_COMPACT_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Serialize)]
struct FrameRef<'a> {
    seq: u64,
    rules: u32,
    #[serde(flatten)]
    mutation: &'a WalMutation,
}

#[derive(Deserialize)]
struct Frame {
    /// Absent in frames written before frames were numbered.
    seq: Option<u64>,
    /// What the mutation did when it was logged; see [`RULES_CURRENT`]. Absent in older frames.
    rules: Option<u32>,
    #[serde(flatten)]
    mutation: WalMutation,
}

fn encode_frame(seq: u64, rules: u32, mutation: &WalMutation) -> Result<Vec<u8>, ChronicleError> {
    let payload = serde_json::to_vec(&FrameRef {
        seq,
        rules,
        mutation,
    })?;
    let len_u32 = u32::try_from(payload.len())
        .map_err(|_| ChronicleError::Storage("WAL frame exceeds 4 GiB".into()))?;
    let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(WAL_MAGIC);
    frame.extend_from_slice(&len_u32.to_le_bytes());
    frame.extend_from_slice(&Sha256::digest(&payload));
    frame.extend_from_slice(&payload);
    Ok(frame)
}

enum RawFrame<'a> {
    Complete {
        digest: &'a [u8],
        payload: &'a [u8],
    },
    /// The bytes are the beginning of a frame whose remainder was never written.
    Incomplete,
    Damaged(&'static str),
}

fn parse_frame(bytes: &[u8]) -> RawFrame<'_> {
    // After a power loss, the file system may have extended the file without storing the frame.
    if bytes.iter().all(|&b| b == 0) {
        return RawFrame::Incomplete;
    }
    let magic_len = bytes.len().min(WAL_MAGIC.len());
    if bytes[..magic_len] != WAL_MAGIC[..magic_len] {
        return RawFrame::Damaged("bad magic");
    }
    if bytes.len() < HEADER_LEN {
        return RawFrame::Incomplete;
    }
    let (header, rest) = bytes.split_at(HEADER_LEN);
    let len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    let digest = &header[8..];
    let Some(payload) = rest.get(..len) else {
        // Either the write was cut short, or the length itself is damaged. In the latter case the
        // payload is still intact or later frames are still readable.
        let later_frame = rest
            .windows(WAL_MAGIC.len())
            .enumerate()
            .filter(|(_, w)| w == WAL_MAGIC)
            .any(|(i, _)| matches!(parse_complete(&rest[i..]), Some(true)));
        if later_frame || Sha256::digest(rest).as_slice() == digest {
            return RawFrame::Damaged("bad length");
        }
        return RawFrame::Incomplete;
    };
    if Sha256::digest(payload).as_slice() != digest {
        return RawFrame::Damaged("checksum mismatch");
    }
    RawFrame::Complete { digest, payload }
}

/// Whether `bytes` starts with a whole frame with a valid checksum; `None` if it is cut short.
fn parse_complete(bytes: &[u8]) -> Option<bool> {
    let header = bytes.get(..HEADER_LEN)?;
    let len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    let payload = bytes.get(HEADER_LEN..HEADER_LEN.checked_add(len)?)?;
    Some(Sha256::digest(payload).as_slice() == &header[8..])
}

struct Replayed {
    /// Length of the WAL up to the end of its last complete frame.
    valid_len: u64,
    /// Digest of the first frame, if it is an unnumbered one.
    legacy_wal: Option<String>,
}

/// Applies the frames in `wal` that `state` does not contain yet. Tolerates an incomplete final
/// frame and fails on any other damage.
fn replay_wal(state: &mut StoreState, wal: &[u8]) -> Result<Replayed, ChronicleError> {
    let mut offset = 0usize;
    let mut legacy_wal = None;
    while offset < wal.len() {
        let corrupt = |reason: &str| {
            ChronicleError::Storage(format!(
                "WAL is damaged at byte {offset} ({reason}); the file was left unchanged"
            ))
        };
        let (digest, payload) = match parse_frame(&wal[offset..]) {
            RawFrame::Complete { digest, payload } => (digest, payload),
            RawFrame::Incomplete => break,
            RawFrame::Damaged(reason) => return Err(corrupt(reason)),
        };
        let frame: Frame = from_json_slice(payload)
            .map_err(|err| corrupt(&format!("undecodable frame: {err}")))?;
        if offset == 0 && frame.seq.is_none() {
            legacy_wal = Some(
                digest
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
            );
        }
        let next_seq = state.last_seq + 1;
        // Compaction replaces the snapshot before it empties the WAL. A crash in between leaves
        // frames behind that the snapshot already contains.
        let already_applied = match frame.seq {
            Some(seq) if seq > next_seq => {
                return Err(corrupt(&format!(
                    "expected frame {next_seq}, found frame {seq}"
                )));
            }
            Some(seq) => seq < next_seq,
            None => legacy_wal.is_some() && legacy_wal == state.compacted_legacy_wal,
        };
        if !already_applied {
            let rules = match frame.seq {
                Some(_) => frame.rules.unwrap_or(RULES_NUMBERED),
                None => RULES_UNNUMBERED,
            };
            if rules > RULES_CURRENT {
                return Err(ChronicleError::Storage(format!(
                    "WAL frame {next_seq} was written by a newer version of chronicle; run \
                     `chronicle compact` of that version to make the data readable by this one"
                )));
            }
            apply_mutation_by(state, &frame.mutation, rules)?;
            state.last_seq = next_seq;
        }
        offset += HEADER_LEN + payload.len();
    }
    Ok(Replayed {
        valid_len: offset as u64,
        legacy_wal,
    })
}

fn read_if_exists(path: &Path) -> Result<Option<Vec<u8>>, ChronicleError> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn parse_snapshot(bytes: Option<&[u8]>) -> Result<StoreState, ChronicleError> {
    match bytes {
        Some(bytes) => Ok(StoreState::from_snapshot_json(bytes)?),
        None => Ok(StoreState::default()),
    }
}

/// Makes a created or renamed directory entry durable. Windows has no equivalent.
fn sync_dir(dir: &Path) -> Result<(), ChronicleError> {
    if cfg!(unix) {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Write access to the files of a store. Exists at most once per directory.
struct WalWriter {
    wal_file: File,
    /// End of the last committed frame.
    wal_len: u64,
    legacy_wal: Option<String>,
    compact_at: u64,
    snap_path: PathBuf,
    dir: PathBuf,
    /// Set when a failed write could not be undone, so the file's contents are unknown.
    broken: bool,
    /// Held for as long as the store is open.
    _lock: File,
    #[cfg(test)]
    fail_write_after: Option<usize>,
}

impl WalWriter {
    fn write_frame(&mut self, frame: &[u8]) -> std::io::Result<()> {
        self.wal_file.seek(SeekFrom::Start(self.wal_len))?;
        #[cfg(test)]
        if let Some(n) = self.fail_write_after.take() {
            self.wal_file.write_all(&frame[..n])?;
            return Err(std::io::Error::other("injected write failure"));
        }
        self.wal_file.write_all(frame)?;
        self.wal_file.sync_data()
    }

    fn append(&mut self, frame: &[u8]) -> Result<(), ChronicleError> {
        if self.broken {
            return Err(ChronicleError::Storage(
                "WAL is unusable after a failed write; reopen the store".into(),
            ));
        }
        if let Err(err) = self.write_frame(frame) {
            // Remove whatever part was written, or the next frame would land behind garbage.
            let undone = self
                .wal_file
                .set_len(self.wal_len)
                .and_then(|()| self.wal_file.sync_data());
            self.broken = undone.is_err();
            return Err(err.into());
        }
        self.wal_len += frame.len() as u64;
        Ok(())
    }
}

struct WalInner {
    state: StoreState,
    /// What new mutations do, and are logged under.
    rules: u32,
    /// `None` when opened read-only.
    writer: Option<WalWriter>,
}

impl WalInner {
    fn writer(&mut self) -> Result<&mut WalWriter, ChronicleError> {
        self.writer
            .as_mut()
            .ok_or_else(|| ChronicleError::Storage("store was opened read-only".into()))
    }

    fn commit(&mut self, mutation: WalMutation) -> Result<(), ChronicleError> {
        self.writer()?;
        check_payloads(&mutation)?;
        let seq = self.state.last_seq + 1;
        // Returning early takes the changes back, so a mutation that fails never reaches the WAL and
        // one that cannot be written never reaches the state.
        let mut txn = Txn::begin(&mut self.state);
        apply(&mut txn, &mutation, self.rules)?;
        let frame = encode_frame(seq, self.rules, &mutation)?;
        if let Some(writer) = &mut self.writer {
            writer.append(&frame)?;
        }
        txn.commit();
        self.state.last_seq = seq;

        let writer = self.writer()?;
        if writer.wal_len >= writer.compact_at
            && let Err(err) = self.compact()
        {
            // The mutation itself is durable, so this must not fail the commit.
            warn!(%err, "automatic WAL compaction failed; will retry later");
            let writer = self.writer()?;
            writer.compact_at = writer.wal_len.saturating_mul(2);
        }
        Ok(())
    }

    /// Replaces the snapshot with the current state, then empties the WAL. A crash at any point
    /// leaves either the old snapshot with its WAL, or the new snapshot with frames it knows to skip.
    fn compact(&mut self) -> Result<(), ChronicleError> {
        let legacy_wal = self.writer()?.legacy_wal.clone();
        if legacy_wal.is_some() {
            self.state.compacted_legacy_wal = legacy_wal;
        }
        let bytes = self.state.to_snapshot_json()?;
        let writer = self.writer()?;
        if writer.broken {
            return Err(ChronicleError::Storage(
                "WAL is unusable after a failed write; reopen the store".into(),
            ));
        }
        let tmp_path = writer.dir.join("chronicle.snap.tmp");
        {
            let mut tmp = File::create(&tmp_path)?;
            tmp.write_all(&bytes)?;
            tmp.sync_all()?;
        }
        // Replaces an existing snapshot atomically, on Windows too.
        fs::rename(&tmp_path, &writer.snap_path)?;
        sync_dir(&writer.dir)?;

        writer.wal_file.set_len(0)?;
        writer.wal_len = 0;
        writer.legacy_wal = None;
        writer.compact_at = MIN_COMPACT_BYTES.max(bytes.len() as u64 * 2);
        writer.wal_file.sync_data()?;
        Ok(())
    }
}

/// Durable pure-Rust transactional store backed by an append-only SHA-256-checksummed WAL
/// and atomic JSON checkpoint snapshots.
///
/// A directory can be open for writing only once at a time, across processes. Any number of
/// read-only stores may look at it meanwhile.
pub struct WalStore {
    inner: Mutex<WalInner>,
    clock: Arc<dyn Clock>,
}

impl WalStore {
    pub fn open(dir: impl AsRef<Path>, clock: Arc<dyn Clock>) -> Result<Self, ChronicleError> {
        Self::open_with_rules(dir, clock, RULES_CURRENT)
    }

    /// Like [`Self::open`], but keeps to earlier `rules` for new changes, from
    /// [`RULES_OLDEST_WRITABLE`] to [`RULES_CURRENT`]. An earlier version of chronicle that knows
    /// these rules can then take over the directory. Changes made under later rules before keep it
    /// from doing so until [`Self::compact`] has been called.
    ///
    /// Everything that later rules improve is as it was in the earlier version.
    pub fn open_with_rules(
        dir: impl AsRef<Path>,
        clock: Arc<dyn Clock>,
        rules: u32,
    ) -> Result<Self, ChronicleError> {
        if !(RULES_OLDEST_WRITABLE..=RULES_CURRENT).contains(&rules) {
            return Err(ChronicleError::Storage(format!(
                "cannot write under rules {rules}, only {RULES_OLDEST_WRITABLE} to {RULES_CURRENT}"
            )));
        }
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        // A file of its own: on Windows, locking the WAL itself would also lock readers out.
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("chronicle.lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(ChronicleError::Storage(format!(
                    "{} is in use by another process or store",
                    dir.display()
                )));
            }
            Err(TryLockError::Error(err)) => return Err(err.into()),
        }

        let snap_path = dir.join("chronicle.snap");
        let snap_bytes = read_if_exists(&snap_path)?;
        let mut state = parse_snapshot(snap_bytes.as_deref())?;

        let wal_path = dir.join("chronicle.wal");
        let wal = read_if_exists(&wal_path)?.unwrap_or_default();
        let replayed = replay_wal(&mut state, &wal)?;

        let wal_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&wal_path)?;
        sync_dir(&dir)?;
        if replayed.valid_len < wal.len() as u64 {
            warn!(
                offset = replayed.valid_len,
                file_len = wal.len(),
                "removing incomplete final WAL frame left by a crash"
            );
            wal_file.set_len(replayed.valid_len)?;
            wal_file.sync_data()?;
        }
        tracing::debug!(last_seq = state.last_seq, "WAL store opened");

        let snap_len = snap_bytes.map_or(0, |b| b.len() as u64);
        Ok(Self {
            inner: Mutex::new(WalInner {
                state,
                rules,
                writer: Some(WalWriter {
                    wal_file,
                    wal_len: replayed.valid_len,
                    legacy_wal: replayed.legacy_wal,
                    compact_at: MIN_COMPACT_BYTES.max(snap_len * 2),
                    snap_path,
                    dir,
                    broken: false,
                    _lock: lock,
                    #[cfg(test)]
                    fail_write_after: None,
                }),
            }),
            clock,
        })
    }

    /// Opens a point-in-time view that never creates, locks or changes any file, so it is safe on
    /// the directory of a running server. Operations that would change the store fail.
    pub fn open_read_only(
        dir: impl AsRef<Path>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ChronicleError> {
        const ATTEMPTS: u32 = 5;
        let dir = dir.as_ref();
        let mut attempt = 1;
        // A writer may append or compact between the reads below; both settle within moments.
        let state = loop {
            match Self::read_state(dir) {
                Ok(Some(state)) => break state,
                Err(err) if attempt == ATTEMPTS => return Err(err),
                Ok(None) if attempt == ATTEMPTS => {
                    return Err(ChronicleError::Storage(
                        "store kept changing while it was read; try again".into(),
                    ));
                }
                Ok(None) | Err(_) => {}
            }
            attempt += 1;
            std::thread::sleep(Duration::from_millis(50));
        };
        Ok(Self {
            inner: Mutex::new(WalInner {
                state,
                rules: RULES_CURRENT,
                writer: None,
            }),
            clock,
        })
    }

    /// Returns `None` if the snapshot was replaced while the files were being read.
    fn read_state(dir: &Path) -> Result<Option<StoreState>, ChronicleError> {
        let snap_path = dir.join("chronicle.snap");
        let snap_bytes = read_if_exists(&snap_path)?;
        let wal = read_if_exists(&dir.join("chronicle.wal"))?;
        if snap_bytes.is_none() && wal.is_none() {
            return Err(ChronicleError::Storage(format!(
                "no chronicle data in {}",
                dir.display()
            )));
        }
        if read_if_exists(&snap_path)? != snap_bytes {
            return Ok(None);
        }
        let mut state = parse_snapshot(snap_bytes.as_deref())?;
        replay_wal(&mut state, &wal.unwrap_or_default())?;
        Ok(Some(state))
    }

    pub fn open_with_system_clock(dir: impl AsRef<Path>) -> Result<Self, ChronicleError> {
        Self::open(dir, SystemClock::new())
    }

    /// Replaces the WAL by a snapshot of the current state. Snapshots do not depend on the rules, so
    /// afterwards earlier versions of chronicle can open the directory as well.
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
            parent_task_token: Some(TaskToken::generate()),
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
            lease_duration_ms: duration_ms(lease_duration),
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
        let run_budget = commands.len();
        let mutation = WalMutation::CompleteWorkflowTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            commands,
            generated_tokens: generate_tokens(token_budget),
            generated_run_ids: generate_runs(run_budget),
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
            backoff_ms: duration_ms(backoff),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn poll_activity_task_where(
        &self,
        task_queue: &TaskQueue,
        worker_id: &str,
        lease_duration: Duration,
        wanted: &dyn Fn(&ActivityTask) -> bool,
    ) -> Result<Option<ActivityTask>, ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let now = self.clock.now();
        let Some(token) = pick_activity_task(&guard.state, task_queue, now, wanted) else {
            return Ok(None);
        };
        let mutation = WalMutation::PollActivityTask {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            lease_duration_ms: duration_ms(lease_duration),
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
            lease_duration_ms: duration_ms(lease_duration),
            now: self.clock.now(),
        };
        guard.commit(mutation)
    }

    fn renew_activity_lease(
        &self,
        token: &TaskToken,
        worker_id: &str,
        lease_duration: Duration,
    ) -> Result<(), ChronicleError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        let mutation = WalMutation::RenewActivityLease {
            token: token.clone(),
            worker_id: worker_id.to_owned(),
            lease_duration_ms: duration_ms(lease_duration),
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
        let report = count_reclaimable(&guard.state, now, guard.rules);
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
        self.claim_outbox_batch_where(limit, lease_duration, &|_| true)
    }

    fn claim_outbox_batch_where(
        &self,
        limit: usize,
        lease_duration: Duration,
        wanted: &dyn Fn(&OutboxMessage) -> bool,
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
                    && wanted(m)
            })
            .take(limit)
            .map(|m| m.id.clone())
            .collect();
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mutation = WalMutation::ClaimOutboxBatch {
            ids: ids.clone(),
            lease_duration_ms: duration_ms(lease_duration),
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

    fn list_workflows_page(
        &self,
        after: Option<&WorkflowId>,
        limit: usize,
    ) -> Result<Vec<WorkflowExecutionRecord>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        Ok(guard.state.workflows_page(after, limit))
    }

    fn get_history_page(
        &self,
        workflow_id: &WorkflowId,
        run_id: Option<&RunId>,
        after: Option<EventId>,
        limit: usize,
    ) -> Result<Option<(RunId, Vec<HistoryEvent>)>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        Ok(guard.state.history_page(workflow_id, run_id, after, limit))
    }

    fn list_dlq_page(
        &self,
        include_replayed: bool,
        after: Option<&DlqEntryId>,
        limit: usize,
    ) -> Result<Vec<DlqEntry>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        Ok(guard.state.dlq_page(include_replayed, after, limit))
    }

    fn list_outbox_page(
        &self,
        after: Option<&OutboxId>,
        limit: usize,
    ) -> Result<Vec<OutboxMessage>, ChronicleError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ChronicleError::Internal("WAL lock poisoned".into()))?;
        Ok(guard.state.outbox_page(after, limit))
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
    use crate::json::{MAX_PAYLOAD_DEPTH, tests::nested};
    use crate::memory::MemoryStore;
    use chronicle_core::{CommandSeq, EventPayload, ManualClock, OutboxId};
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
        assert!(history.iter().any(|e| matches!(
            e.payload,
            chronicle_core::EventPayload::SignalReceived { .. }
        )));
    }

    fn open(dir: &Path) -> Result<WalStore, ChronicleError> {
        WalStore::open(dir, ManualClock::epoch().arc())
    }

    fn start(store: &WalStore, id: &str) -> Result<WorkflowExecutionRecord, ChronicleError> {
        store.start_workflow(StartWorkflowRequest {
            workflow_id: id.into(),
            workflow_type: "t".into(),
            task_queue: "q".into(),
            input: json!({}),
            retry_policy: RetryPolicy::default(),
            id_reuse_policy: Default::default(),
            search_attributes: BTreeMap::new(),
            seed: None,
        })
    }

    fn ids(store: &WalStore) -> Vec<String> {
        let list = store.list_workflows().unwrap();
        list.into_iter().map(|w| w.workflow_id.0).collect()
    }

    /// Encodes a frame the way it was done before frames were numbered.
    fn encode_legacy(mutation: &WalMutation) -> Vec<u8> {
        let payload = serde_json::to_vec(mutation).unwrap();
        let mut frame = WAL_MAGIC.to_vec();
        frame.extend((payload.len() as u32).to_le_bytes());
        frame.extend(Sha256::digest(&payload));
        frame.extend(payload);
        frame
    }

    fn legacy_frame(id: &str) -> Vec<u8> {
        encode_legacy(&WalMutation::StartWorkflow {
            req: StartWorkflowRequest {
                workflow_id: id.into(),
                workflow_type: "t".into(),
                task_queue: "q".into(),
                input: json!({}),
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: Default::default(),
                search_attributes: BTreeMap::new(),
                seed: None,
            },
            run_id: RunId::generate(),
            seed: 1,
            wf_task_token: TaskToken::generate(),
            parent_task_token: None,
            now: ManualClock::epoch().now(),
        })
    }

    fn child(n: u64) -> Command {
        child_called(n, &format!("child-{n}"))
    }

    fn child_called(n: u64, id: &str) -> Command {
        Command::StartChildWorkflow {
            seq: CommandSeq(n),
            child_workflow_id: id.into(),
            workflow_type: "t".into(),
            task_queue: "children".into(),
            input: json!({}),
            retry_policy: RetryPolicy::default(),
        }
    }

    fn run_ids(store: &WalStore) -> Vec<String> {
        let list = store.list_workflows().unwrap();
        list.into_iter().map(|w| w.run_id.to_string()).collect()
    }

    /// Returns a directory holding three workflows and the offsets at which their frames end.
    fn three_frames() -> (tempfile::TempDir, PathBuf, Vec<usize>) {
        let dir = tempfile::tempdir().unwrap();
        let wal = dir.path().join("chronicle.wal");
        let store = open(dir.path()).unwrap();
        let ends = ["a", "b", "c"]
            .iter()
            .map(|id| {
                start(&store, id).unwrap();
                fs::metadata(&wal).unwrap().len() as usize
            })
            .collect();
        (dir, wal, ends)
    }

    #[test]
    fn an_incomplete_final_frame_is_removed_wherever_it_was_cut() {
        let (dir, wal, ends) = three_frames();
        let bytes = fs::read(&wal).unwrap();
        for cut in [ends[1] + 1, ends[1] + 5, ends[1] + HEADER_LEN, ends[2] - 1] {
            fs::write(&wal, &bytes[..cut]).unwrap();
            assert_eq!(ids(&open(dir.path()).unwrap()), ["a", "b"], "cut at {cut}");
            assert_eq!(fs::metadata(&wal).unwrap().len() as usize, ends[1]);
        }
    }

    #[test]
    fn a_zero_filled_tail_is_removed() {
        let (dir, wal, ends) = three_frames();
        let bytes = fs::read(&wal).unwrap();
        for zeros in [1, HEADER_LEN, 4096] {
            fs::write(&wal, [bytes.as_slice(), &vec![0; zeros]].concat()).unwrap();
            assert_eq!(ids(&open(dir.path()).unwrap()), ["a", "b", "c"]);
            assert_eq!(fs::metadata(&wal).unwrap().len() as usize, ends[2]);
        }
    }

    #[test]
    fn any_other_damage_is_an_error_and_leaves_the_file_alone() {
        let (dir, wal, ends) = three_frames();
        let good = fs::read(&wal).unwrap();
        let mut cases = Vec::new();
        for frame_start in [0, ends[0], ends[1]] {
            // Magic, length (made far too large), checksum and payload.
            for at in [0, 7, 10, HEADER_LEN + 3] {
                let mut bad = good.clone();
                bad[frame_start + at] ^= 0x55;
                cases.push(bad);
            }
        }
        cases.push([good.as_slice(), b"garbage"].concat());
        cases.push([&good[..ends[0]], &good[ends[1]..]].concat()); // missing frame
        for (i, bad) in cases.into_iter().enumerate() {
            fs::write(&wal, &bad).unwrap();
            assert!(open(dir.path()).is_err(), "case {i} was accepted");
            assert_eq!(fs::read(&wal).unwrap(), bad, "case {i} was modified");
        }
    }

    #[test]
    fn a_failed_write_is_rolled_back() {
        let (dir, wal, ends) = three_frames();
        let store = open(dir.path()).unwrap();
        for written in [0, 10, 60] {
            store
                .inner
                .lock()
                .unwrap()
                .writer()
                .unwrap()
                .fail_write_after = Some(written);
            assert!(start(&store, "lost").is_err());
            assert_eq!(fs::metadata(&wal).unwrap().len() as usize, ends[2]);
        }
        start(&store, "d").unwrap();
        drop(store);
        assert_eq!(ids(&open(dir.path()).unwrap()), ["a", "b", "c", "d"]);
    }

    #[test]
    fn a_write_that_cannot_be_rolled_back_stops_all_further_writes() {
        let (dir, wal, _) = three_frames();
        let store = open(dir.path()).unwrap();
        let working = {
            let mut inner = store.inner.lock().unwrap();
            // Neither writing nor truncating works on a read-only handle.
            std::mem::replace(
                &mut inner.writer().unwrap().wal_file,
                File::open(&wal).unwrap(),
            )
        };
        assert!(start(&store, "x").is_err());
        store.inner.lock().unwrap().writer().unwrap().wal_file = working;
        let err = start(&store, "y").unwrap_err().to_string();
        assert!(err.contains("reopen"), "{err}");
        assert!(store.compact().is_err());
        assert_eq!(ids(&store), ["a", "b", "c"]);
    }

    #[test]
    fn a_directory_has_one_writer_and_readers_change_nothing() {
        let (dir, wal, _) = three_frames();
        let writer = open(dir.path()).unwrap();
        assert!(open(dir.path()).is_err(), "second writer was let in");

        // A reader sees the committed state even while a frame is half written.
        let mut torn = fs::read(&wal).unwrap();
        torn.extend_from_slice(b"CWAL\xff\x00");
        fs::write(&wal, &torn).unwrap();
        let clock = ManualClock::epoch();
        let reader = WalStore::open_read_only(dir.path(), clock.arc()).unwrap();
        assert_eq!(ids(&reader), ["a", "b", "c"]);
        assert!(start(&reader, "d").is_err());
        assert!(reader.compact().is_err());
        assert_eq!(fs::read(&wal).unwrap(), torn);

        drop(writer);
        open(dir.path()).unwrap();

        let missing = dir.path().join("typo");
        assert!(WalStore::open_read_only(&missing, clock.arc()).is_err());
        assert!(!missing.exists());
    }

    #[test]
    fn a_crash_between_snapshot_and_wal_reset_applies_nothing_twice() {
        let (dir, wal, _) = three_frames();
        let before = fs::read(&wal).unwrap();
        let store = open(dir.path()).unwrap();
        store.compact().unwrap();
        assert_eq!(fs::metadata(&wal).unwrap().len(), 0);
        drop(store);

        fs::write(&wal, &before).unwrap();
        let store = open(dir.path()).unwrap();
        assert_eq!(ids(&store), ["a", "b", "c"]);
        start(&store, "d").unwrap();
        // The snapshot can be replaced again.
        store.compact().unwrap();
        start(&store, "e").unwrap();
        drop(store);
        assert_eq!(ids(&open(dir.path()).unwrap()), ["a", "b", "c", "d", "e"]);

        // Without its snapshot the WAL starts too late, which must not go unnoticed.
        fs::remove_file(dir.path().join("chronicle.snap")).unwrap();
        assert!(open(dir.path()).is_err());
    }

    #[test]
    fn unnumbered_wals_still_open_and_survive_a_crashed_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let wal = dir.path().join("chronicle.wal");
        fs::write(&wal, [legacy_frame("a"), legacy_frame("b")].concat()).unwrap();
        let store = open(dir.path()).unwrap();
        assert_eq!(ids(&store), ["a", "b"]);
        start(&store, "c").unwrap();
        let before = fs::read(&wal).unwrap();
        store.compact().unwrap();
        drop(store);

        fs::write(&wal, &before).unwrap();
        assert_eq!(ids(&open(dir.path()).unwrap()), ["a", "b", "c"]);

        // A snapshot from before numbering has no counters and precedes its WAL.
        let snap = dir.path().join("chronicle.snap");
        let mut old: Value = serde_json::from_slice(&fs::read(&snap).unwrap()).unwrap();
        let fields = old.as_object_mut().unwrap();
        fields.remove("last_seq").unwrap();
        fields.remove("compacted_legacy_wal").unwrap();
        fs::write(&snap, serde_json::to_vec(&old).unwrap()).unwrap();
        fs::write(&wal, legacy_frame("d")).unwrap();
        assert_eq!(ids(&open(dir.path()).unwrap()), ["a", "b", "c", "d"]);
    }

    #[test]
    fn a_large_wal_is_compacted_automatically() {
        let (dir, wal, ends) = three_frames();
        let store = open(dir.path()).unwrap();
        store.inner.lock().unwrap().writer().unwrap().compact_at = ends[2] as u64 + 1;
        start(&store, "d").unwrap();
        assert_eq!(fs::metadata(&wal).unwrap().len(), 0);
        assert!(dir.path().join("chronicle.snap").exists());
        start(&store, "e").unwrap();
        assert!(fs::metadata(&wal).unwrap().len() > 0);
        drop(store);
        assert_eq!(ids(&open(dir.path()).unwrap()), ["a", "b", "c", "d", "e"]);
    }

    #[test]
    fn children_keep_their_run_ids_when_the_wal_is_reopened() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "parent").unwrap();
        let lease = Duration::from_secs(10);
        let (task, _) = store
            .poll_workflow_task(&"q".into(), "w", lease)
            .unwrap()
            .unwrap();
        store
            .complete_workflow_task(&task.token, "w", (1..=9).map(child).collect())
            .unwrap();
        let live = run_ids(&store);
        assert_eq!(
            live.iter().collect::<std::collections::BTreeSet<_>>().len(),
            10
        );
        drop(store);
        assert_eq!(run_ids(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn an_unnumbered_wal_replays_by_the_rules_it_was_written_under() {
        let dir = tempfile::tempdir().unwrap();
        let now = ManualClock::epoch().now();
        let (wf_token, act_token) = (TaskToken::generate(), TaskToken::generate());
        let mut commands = vec![Command::ScheduleActivity {
            seq: CommandSeq(1),
            activity_id: "a".into(),
            activity_type: "a".into(),
            task_queue: "q".into(),
            input: json!({}),
            retry_policy: RetryPolicy::default(),
            schedule_to_close_timeout_ms: None,
            start_to_close_timeout_ms: None,
            heartbeat_timeout_ms: None,
        }];
        commands.extend((2..=8).map(child));
        commands.push(Command::CompleteWorkflow { output: json!(1) });
        let mut tokens = vec![act_token.clone()];
        tokens.extend(generate_tokens(12));
        let mutations = [
            WalMutation::StartWorkflow {
                req: StartWorkflowRequest {
                    workflow_id: "wf".into(),
                    workflow_type: "t".into(),
                    task_queue: "q".into(),
                    input: json!({}),
                    retry_policy: RetryPolicy::default(),
                    id_reuse_policy: Default::default(),
                    search_attributes: BTreeMap::new(),
                    seed: None,
                },
                run_id: RunId::generate(),
                seed: 1,
                wf_task_token: wf_token.clone(),
                parent_task_token: None,
                now,
            },
            WalMutation::PollWorkflowTask {
                token: wf_token.clone(),
                worker_id: "w".into(),
                lease_duration_ms: 1000,
                now,
            },
            WalMutation::CompleteWorkflowTask {
                token: wf_token,
                worker_id: "w".into(),
                commands,
                generated_tokens: tokens,
                generated_run_ids: generate_runs(4),
                generated_dlq_ids: Vec::new(),
                now,
            },
            // The activity outlived its workflow, which used to be possible.
            WalMutation::PollActivityTask {
                token: act_token.clone(),
                worker_id: "w".into(),
                lease_duration_ms: 1000,
                now,
            },
            WalMutation::CompleteActivityTask {
                token: act_token,
                worker_id: "w".into(),
                output: json!(2),
                wf_task_token: TaskToken::generate(),
                now,
            },
        ];
        let bytes: Vec<u8> = mutations.iter().flat_map(encode_legacy).collect();
        fs::write(dir.path().join("chronicle.wal"), bytes).unwrap();

        let opened = run_ids(&open(dir.path()).unwrap());
        assert_eq!(opened.len(), 8);
        assert_eq!(run_ids(&open(dir.path()).unwrap()), opened);
    }

    fn state_json(store: &WalStore) -> Value {
        let state = store
            .inner
            .lock()
            .unwrap()
            .state
            .to_snapshot_json()
            .unwrap();
        serde_json::from_slice(&state).unwrap()
    }

    const LEASE: Duration = Duration::from_secs(10);

    fn turn(store: &WalStore, queue: &str, commands: Vec<Command>) -> Result<(), ChronicleError> {
        let (task, _) = store
            .poll_workflow_task(&queue.into(), "w", LEASE)?
            .unwrap();
        store.complete_workflow_task(&task.token, "w", commands)
    }

    /// Checks that a WAL written by an earlier version leads to the state it led to back then.
    fn check_old_wal(wal: &[u8], expected: &[u8]) {
        let expected: Value = serde_json::from_slice(expected).unwrap();
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("chronicle.wal"), wal).unwrap();
        let store = open(dir.path()).unwrap();
        assert_eq!(state_json(&store), expected);

        // The file can be continued under the current rules.
        start(&store, "new").unwrap();
        let live = state_json(&store);
        drop(store);
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn a_wal_from_before_rules_were_recorded_replays_unchanged() {
        // Written by the last version without them: children that report to a closed parent, and a
        // workflow task that failed 40 times.
        check_old_wal(
            include_bytes!("../tests/fixtures/numbered_frames.bin"),
            include_bytes!("../tests/fixtures/numbered_frames_state.json"),
        );
    }

    #[test]
    fn a_wal_from_before_deadlines_were_capped_replays_unchanged() {
        // Written under rules 2: timers and timeouts too long to represent that ended at once, or in
        // a year with five digits, children that took over the ID of a running workflow, a workflow
        // task that failed 35 times, and a run continued as new without the signal and cancellation
        // that arrived during its last turn.
        check_old_wal(
            include_bytes!("../tests/fixtures/rules_2.bin"),
            include_bytes!("../tests/fixtures/rules_2_state.json"),
        );
    }

    #[test]
    fn a_wal_from_before_closing_waited_for_signals_replays_unchanged() {
        // Written under rules 3: runs that completed, failed, were canceled and continued as new
        // while a signal and a cancellation arrived.
        check_old_wal(
            include_bytes!("../tests/fixtures/rules_3.bin"),
            include_bytes!("../tests/fixtures/rules_3_state.json"),
        );
    }

    /// Tries to close "wf" in a turn during which `arrive` happens. Returns whether it closed.
    fn close_during(store: &WalStore, command: Command, arrive: impl FnOnce()) -> bool {
        let (task, _) = store
            .poll_workflow_task(&"q".into(), "w", LEASE)
            .unwrap()
            .unwrap();
        arrive();
        store
            .complete_workflow_task(&task.token, "w", vec![timer(1, 1000), command])
            .unwrap();
        let exec = store.get_workflow(&"wf".into()).unwrap().unwrap();
        exec.status.is_terminal()
    }

    fn signal(store: &WalStore) {
        store
            .signal_workflow(&"wf".into(), "s".into(), json!(1))
            .unwrap();
    }

    fn cancel(store: &WalStore) {
        store
            .request_cancel_workflow(&"wf".into(), "stop".into())
            .unwrap();
    }

    #[test]
    fn a_run_does_not_close_before_it_has_seen_all_requests() {
        let closings = [
            Command::CompleteWorkflow { output: json!(1) },
            Command::FailWorkflow {
                error_type: "E".into(),
                message: "m".into(),
            },
            Command::CancelWorkflow {
                details: json!("stop"),
            },
        ];
        for command in closings {
            for request in [signal, cancel] {
                let dir = tempfile::tempdir().unwrap();
                let store = open(dir.path()).unwrap();
                start(&store, "wf").unwrap();
                assert!(!close_during(&store, command.clone(), || request(&store)));
                let stats = store.queue_stats().unwrap();
                assert_eq!(stats.timers_active, 0, "the turn left something behind");
                assert_eq!(stats.dlq_total, 0);
                assert_eq!(stats.workflow_tasks_pending, 1);

                // The request came before the turn that is repeated, so that is the last one.
                assert!(close_during(&store, command.clone(), || ()));
                let stats = store.queue_stats().unwrap();
                assert_eq!(stats.workflow_tasks_pending, 0);

                let live = state_json(&store);
                drop(store);
                assert_eq!(state_json(&open(dir.path()).unwrap()), live);
            }
        }
    }

    #[test]
    fn a_steady_stream_of_signals_cannot_keep_a_run_open() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "wf").unwrap();
        let complete = || Command::CompleteWorkflow { output: json!(1) };
        for _ in 0..10 {
            assert!(!close_during(&store, complete(), || signal(&store)));
        }
        // The first cancellation is seen even then. Further ones would tell the workflow nothing.
        assert!(!close_during(&store, complete(), || cancel(&store)));
        assert!(close_during(&store, complete(), || {
            signal(&store);
            cancel(&store);
        }));

        let live = state_json(&store);
        drop(store);
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn a_turn_that_leaves_the_run_open_starts_the_count_anew() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "wf").unwrap();
        let complete = || Command::CompleteWorkflow { output: json!(1) };
        for _ in 0..2 {
            for _ in 0..10 {
                assert!(!close_during(&store, complete(), || signal(&store)));
            }
            turn(&store, "q", Vec::new()).unwrap();
            // Everything had been seen, so nothing is left to do.
            assert_eq!(store.queue_stats().unwrap().workflow_tasks_pending, 0);
            signal(&store);
        }
    }

    /// The rules named by the frames of a WAL.
    fn logged_rules(wal: &Path) -> Vec<u32> {
        let bytes = fs::read(wal).unwrap();
        let mut rest = bytes.as_slice();
        let mut rules = Vec::new();
        while let RawFrame::Complete { payload, .. } = parse_frame(rest) {
            let frame: Frame = serde_json::from_slice(payload).unwrap();
            rules.push(frame.rules.unwrap());
            rest = &rest[HEADER_LEN + payload.len()..];
            if rest.is_empty() {
                break;
            }
        }
        rules
    }

    #[test]
    fn a_store_can_keep_to_earlier_rules() {
        let clock = ManualClock::epoch();
        for rules in RULES_OLDEST_WRITABLE..=RULES_CURRENT {
            let dir = tempfile::tempdir().unwrap();
            let store = WalStore::open_with_rules(dir.path(), clock.arc(), rules).unwrap();
            start(&store, "wf").unwrap();
            let complete = Command::CompleteWorkflow { output: json!(1) };
            let closed = close_during(&store, complete, || signal(&store));
            assert_eq!(closed, rules < 4);

            // Under rules 2, a timeout that is too long to represent has passed at once.
            start(&store, "other").unwrap();
            if !closed {
                turn(&store, "q", Vec::new()).unwrap();
            }
            let activity = Command::ScheduleActivity {
                seq: CommandSeq(1),
                activity_id: "a".into(),
                activity_type: "a".into(),
                task_queue: "q".into(),
                input: json!({}),
                retry_policy: RetryPolicy::no_retry(),
                schedule_to_close_timeout_ms: None,
                start_to_close_timeout_ms: Some(u64::MAX),
                heartbeat_timeout_ms: None,
            };
            turn(&store, "q", vec![activity]).unwrap();
            let task = store.poll_activity_task(&"q".into(), "w", LEASE).unwrap();
            assert!(task.is_some());
            let report = store.reclaim_expired_leases().unwrap();
            let timed_out = usize::from(rules < 3);
            assert_eq!(report.activity_tasks_timed_out_terminal, timed_out);
            assert_eq!(store.list_dlq(false).unwrap().len(), timed_out);

            let live = state_json(&store);
            drop(store);
            let logged = logged_rules(&dir.path().join("chronicle.wal"));
            assert!(logged.iter().all(|r| *r == rules), "{logged:?}");
            assert_eq!(state_json(&open(dir.path()).unwrap()), live);
        }
        let dir = tempfile::tempdir().unwrap();
        for rules in [RULES_OLDEST_WRITABLE - 1, RULES_CURRENT + 1] {
            assert!(WalStore::open_with_rules(dir.path(), clock.arc(), rules).is_err());
        }
    }

    #[test]
    fn frames_from_a_newer_version_are_refused() {
        let (dir, wal, ends) = three_frames();
        let bytes = fs::read(&wal).unwrap();
        let mut frame: Value = serde_json::from_slice(&bytes[ends[1] + HEADER_LEN..]).unwrap();
        frame["rules"] = json!(RULES_CURRENT + 1);
        let payload = serde_json::to_vec(&frame).unwrap();
        let mut changed = bytes[..ends[1]].to_vec();
        changed.extend(WAL_MAGIC);
        changed.extend((payload.len() as u32).to_le_bytes());
        changed.extend(Sha256::digest(&payload));
        changed.extend(payload);
        fs::write(&wal, &changed).unwrap();
        let err = open(dir.path()).err().unwrap().to_string();
        assert!(err.contains("newer version"), "{err}");
        assert_eq!(fs::read(&wal).unwrap(), changed);
    }

    #[test]
    fn a_closed_parent_hears_nothing_more_from_its_children() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "parent").unwrap();
        turn(&store, "q", (1..=3).map(child).collect()).unwrap();
        let fail = || Command::FailWorkflow {
            error_type: "E".into(),
            message: "m".into(),
        };
        let heard = |store: &WalStore| {
            let history = store.get_history(&"parent".into()).unwrap().unwrap();
            let from_child = |e: &&HistoryEvent| {
                matches!(
                    e.payload,
                    EventPayload::ChildWorkflowCompleted { .. }
                        | EventPayload::ChildWorkflowFailed { .. }
                )
            };
            history.iter().filter(from_child).count()
        };
        // As long as it is open, it does.
        turn(&store, "children", vec![fail()]).unwrap();
        assert_eq!(heard(&store), 1);

        turn(
            &store,
            "q",
            vec![Command::CompleteWorkflow { output: json!(1) }],
        )
        .unwrap();
        let closed = store.get_history(&"parent".into()).unwrap();
        let record = store.get_workflow(&"parent".into()).unwrap();
        turn(
            &store,
            "children",
            vec![Command::CompleteWorkflow { output: json!(1) }],
        )
        .unwrap();
        turn(&store, "children", vec![fail()]).unwrap();
        assert_eq!(store.get_history(&"parent".into()).unwrap(), closed);
        assert_eq!(store.get_workflow(&"parent".into()).unwrap(), record);
        assert_eq!(store.queue_stats().unwrap().workflows_running, 0);

        let live = state_json(&store);
        drop(store);
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn a_task_that_keeps_failing_adds_a_limited_number_of_events() {
        let dir = tempfile::tempdir().unwrap();
        let clock = ManualClock::epoch();
        let store = WalStore::open(dir.path(), clock.arc()).unwrap();
        start(&store, "wf").unwrap();
        let history = || store.get_history(&"wf".into()).unwrap().unwrap();
        let mut attempts = 0;
        let mut attempt = |signal: bool| {
            let (task, _) = store
                .poll_workflow_task(&"q".into(), "w", LEASE)
                .unwrap()
                .unwrap();
            attempts += 1;
            assert_eq!(task.attempt, attempts);
            if signal {
                store
                    .signal_workflow(&"wf".into(), "s".into(), json!(1))
                    .unwrap();
            }
            let cause = WorkflowTaskFailureCause::UnhandledError;
            let message = format!("bug {attempts}");
            store
                .fail_workflow_task(&task.token, "w", cause, message, Duration::ZERO)
                .unwrap();
            clock.advance(Duration::from_secs(1));
        };
        for _ in 0..30 {
            attempt(false);
        }
        let len = history().len();
        assert_eq!(len, 2 + 2 * 30);
        for _ in 0..100 {
            attempt(false);
        }
        assert_eq!(history().len(), len);

        // The latest attempt is the one to be seen.
        let events = history();
        let [.., started, failed] = events.as_slice() else {
            panic!()
        };
        assert!(matches!(
            started.payload,
            EventPayload::WorkflowTaskStarted { attempt: 130, .. }
        ));
        assert!(matches!(&failed.payload,
            EventPayload::WorkflowTaskFailed { message, started_event_id, .. }
                if message == "bug 130" && *started_event_id == started.event_id));
        assert_eq!(failed.timestamp, clock.now() - Duration::from_secs(1));

        // What an attempt has not seen must not end up before its start.
        attempt(true);
        for _ in 0..10 {
            attempt(false);
        }
        let events = history();
        assert_eq!(events.len(), len + 4);
        assert!(matches!(
            events[len].payload,
            EventPayload::SignalReceived { .. }
        ));
        assert!(events.iter().zip(1..).all(|(e, id)| e.event_id.get() == id));

        // Workers that die instead of reporting a failure are limited, too.
        for _ in 0..10 {
            store
                .poll_workflow_task(&"q".into(), "w", LEASE)
                .unwrap()
                .unwrap();
            clock.advance(LEASE);
            store.reclaim_expired_leases().unwrap();
        }
        assert_eq!(history().len(), len + 4);

        turn(
            &store,
            "q",
            vec![Command::CompleteWorkflow { output: json!(1) }],
        )
        .unwrap();
        let live = state_json(&store);
        drop(store);
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    fn timer(n: u64, duration_ms: u64) -> Command {
        Command::StartTimer {
            seq: CommandSeq(n),
            timer_id: format!("t{n}"),
            duration_ms,
        }
    }

    /// Uses `ms` for everything that takes a duration, and checks that none of it ever runs out.
    fn check_endless(ms: u64) {
        let dir = tempfile::tempdir().unwrap();
        let clock = ManualClock::epoch();
        let store = WalStore::open(dir.path(), clock.arc()).unwrap();
        let queue = TaskQueue::from("q");
        let long = Duration::from_millis(ms);
        let slow = RetryPolicy {
            initial_interval_ms: ms,
            ..Default::default()
        };
        start(&store, "wf").unwrap();
        let activity = Command::ScheduleActivity {
            seq: CommandSeq(2),
            activity_id: "a".into(),
            activity_type: "a".into(),
            task_queue: "q".into(),
            input: json!({}),
            retry_policy: slow.clone(),
            schedule_to_close_timeout_ms: None,
            start_to_close_timeout_ms: Some(ms),
            heartbeat_timeout_ms: Some(ms),
        };
        let with_deadline = match activity.clone() {
            Command::ScheduleActivity {
                input,
                retry_policy,
                ..
            } => Command::ScheduleActivity {
                seq: CommandSeq(3),
                activity_id: "b".into(),
                activity_type: "b".into(),
                task_queue: "never-polled".into(),
                input,
                retry_policy,
                schedule_to_close_timeout_ms: Some(ms),
                start_to_close_timeout_ms: None,
                heartbeat_timeout_ms: None,
            },
            _ => unreachable!(),
        };
        let outbox = Command::EnqueueOutbox {
            seq: CommandSeq(4),
            outbox_id: OutboxId::from("ob"),
            topic: "t".into(),
            partition_key: "p".into(),
            payload: json!(1),
            headers: BTreeMap::new(),
        };
        turn(
            &store,
            "q",
            vec![timer(1, ms), activity, with_deadline, outbox],
        )
        .unwrap();

        let mut decades = 0;
        let mut nothing_ends = |store: &WalStore| {
            for _ in 0..3 {
                assert_eq!(store.fire_due_timers().unwrap(), 0, "{ms} ms");
                assert_eq!(
                    store.reclaim_expired_leases().unwrap(),
                    ReclaimReport::default()
                );
                clock.advance(Duration::from_secs(10 * 365 * 24 * 3600));
                decades += 1;
            }
        };
        nothing_ends(&store);
        let token = store
            .poll_activity_task(&queue, "w", long)
            .unwrap()
            .unwrap()
            .token;
        nothing_ends(&store);
        store.renew_activity_lease(&token, "w", long).unwrap();
        nothing_ends(&store);
        store
            .heartbeat_activity_task(&token, "w", None, long)
            .unwrap();
        nothing_ends(&store);
        store
            .fail_activity_task(&token, "w", "E".into(), "m".into(), true)
            .unwrap();
        nothing_ends(&store);
        assert!(
            store
                .poll_activity_task(&queue, "w", long)
                .unwrap()
                .is_none()
        );

        assert_eq!(store.claim_outbox_batch(1, long).unwrap().len(), 1);
        assert!(store.claim_outbox_batch(1, long).unwrap().is_empty());
        store
            .fail_outbox_message(&"ob".into(), "down".into(), &slow)
            .unwrap();
        assert!(store.claim_outbox_batch(1, long).unwrap().is_empty());

        store
            .signal_workflow(&"wf".into(), "s".into(), json!(1))
            .unwrap();
        let (task, _) = store
            .poll_workflow_task(&queue, "w", long)
            .unwrap()
            .unwrap();
        assert!(
            store
                .poll_workflow_task(&queue, "w", long)
                .unwrap()
                .is_none()
        );
        nothing_ends(&store);
        let cause = WorkflowTaskFailureCause::UnhandledError;
        store
            .fail_workflow_task(&task.token, "w", cause, "bug".into(), long)
            .unwrap();
        assert!(
            store
                .poll_workflow_task(&queue, "w", long)
                .unwrap()
                .is_none()
        );

        // From the WAL, and then from a snapshot.
        let live = state_json(&store);
        drop(store);
        let store = WalStore::open(dir.path(), clock.arc()).unwrap();
        assert_eq!(state_json(&store), live);
        store.compact().unwrap();
        drop(store);
        let store = WalStore::open(dir.path(), clock.arc()).unwrap();
        assert_eq!(state_json(&store), live);
        nothing_ends(&store);
    }

    #[test]
    fn durations_too_long_to_represent_never_end() {
        check_endless(u64::MAX);
        check_endless(i64::MAX as u64 + 1);
    }

    #[test]
    fn durations_that_end_after_the_last_date_neither_panic_nor_end() {
        // The first one would end in a year that has five digits, the others after the last year
        // that can be represented.
        for ms in [300_000_000_000_000, 10_000_000_000_000_000, i64::MAX as u64] {
            check_endless(ms);
        }
    }

    #[test]
    fn a_continued_run_takes_over_what_the_last_turn_has_not_seen() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "wf").unwrap();
        let signal = |n: u64| {
            store
                .signal_workflow(&"wf".into(), "s".into(), json!(n))
                .unwrap()
        };
        let poll = || {
            store
                .poll_workflow_task(&"q".into(), "w", LEASE)
                .unwrap()
                .unwrap()
        };
        let continue_as_new = |token: &TaskToken| {
            let command = Command::ContinueAsNew { input: json!(1) };
            store
                .complete_workflow_task(token, "w", vec![command])
                .unwrap();
        };
        let kinds = || -> Vec<String> {
            let history = store.get_history(&"wf".into()).unwrap().unwrap();
            assert!(
                history
                    .iter()
                    .zip(1..)
                    .all(|(e, id)| e.event_id.get() == id)
            );
            let kind = |e: &HistoryEvent| match &e.payload {
                EventPayload::SignalReceived { payload, .. } => format!("signal {payload}"),
                EventPayload::WorkflowExecutionCancelRequested { reason } => reason.clone(),
                other => serde_json::to_value(other).unwrap()["type"]
                    .as_str()
                    .unwrap()
                    .into(),
            };
            history.iter().map(kind).collect()
        };
        let fresh = ["workflow_execution_started", "workflow_task_scheduled"];

        // The second attempt sees what arrived during the first one.
        signal(1);
        let (task, _) = poll();
        signal(2);
        let cause = WorkflowTaskFailureCause::UnhandledError;
        store
            .fail_workflow_task(&task.token, "w", cause, "bug".into(), Duration::ZERO)
            .unwrap();
        signal(3);
        let (task, _) = poll();
        signal(4);
        store
            .request_cancel_workflow(&"wf".into(), "stop".into())
            .unwrap();
        signal(5);
        continue_as_new(&task.token);
        assert_eq!(
            kinds(),
            [&fresh[..], &["signal 4", "stop", "signal 5"]].concat()
        );

        // The first turn of the new run sees them, so they do not move on again.
        let (task, history) = poll();
        assert_eq!(history.len(), 6);
        signal(6);
        continue_as_new(&task.token);
        assert_eq!(kinds(), [&fresh[..], &["signal 6"]].concat());

        let (task, _) = poll();
        continue_as_new(&task.token);
        assert_eq!(kinds(), fresh);
        assert_eq!(store.queue_stats().unwrap().workflow_tasks_pending, 1);

        let live = state_json(&store);
        drop(store);
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn a_continued_run_keeps_the_retry_policy() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        let policy = RetryPolicy {
            maximum_attempts: 7,
            ..Default::default()
        };
        store
            .start_workflow(StartWorkflowRequest {
                workflow_id: "wf".into(),
                workflow_type: "t".into(),
                task_queue: "q".into(),
                input: json!({}),
                retry_policy: policy.clone(),
                id_reuse_policy: Default::default(),
                search_attributes: BTreeMap::new(),
                seed: None,
            })
            .unwrap();
        let recorded = |history: &[HistoryEvent]| match &history[0].payload {
            EventPayload::WorkflowExecutionStarted { retry_policy, .. } => retry_policy.clone(),
            other => panic!("not a start: {other:?}"),
        };
        for _ in 0..2 {
            let command = Command::ContinueAsNew { input: json!(1) };
            turn(&store, "q", vec![command]).unwrap();
            let history = store.get_history(&"wf".into()).unwrap().unwrap();
            assert_eq!(recorded(&history), policy);
        }
        let live = state_json(&store);
        drop(store);
        let store = open(dir.path()).unwrap();
        assert_eq!(state_json(&store), live);

        // Frames of rules 2 lead to the state they led to back then.
        let (task, _) = store
            .poll_workflow_task(&"q".into(), "w", LEASE)
            .unwrap()
            .unwrap();
        let new_run = RunId::generate();
        let complete = WalMutation::CompleteWorkflowTask {
            token: task.token,
            worker_id: "w".into(),
            commands: vec![Command::ContinueAsNew { input: json!(1) }],
            generated_tokens: vec![TaskToken::generate()],
            generated_run_ids: vec![new_run.clone()],
            generated_dlq_ids: Vec::new(),
            now: ManualClock::epoch().now(),
        };
        let mut inner = store.inner.lock().unwrap();
        let mut txn = Txn::begin(&mut inner.state);
        apply(&mut txn, &complete, 2).unwrap();
        let history = &txn.histories[&("wf".into(), new_run)];
        assert_eq!(recorded(history), RetryPolicy::default());
    }

    #[test]
    fn only_dead_lettered_messages_can_be_redriven() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "wf").unwrap();
        let outbox = Command::EnqueueOutbox {
            seq: CommandSeq(1),
            outbox_id: "ob".into(),
            topic: "t".into(),
            partition_key: "p".into(),
            payload: json!(1),
            headers: BTreeMap::new(),
        };
        turn(&store, "q", vec![outbox]).unwrap();
        let claim = || store.claim_outbox_batch(1, LEASE).unwrap().len();
        let die = || {
            assert_eq!(claim(), 1);
            store
                .fail_outbox_message(&"ob".into(), "down".into(), &RetryPolicy::no_retry())
                .unwrap();
        };
        let refused = |id: &DlqEntryId| {
            let before = state_json(&store);
            let result = store.redrive_dlq_entry(id);
            assert!(result.is_err(), "{result:?}");
            assert_eq!(state_json(&store), before);
        };
        die();
        let first = store.list_dlq(false).unwrap()[0].id.clone();
        store.redrive_dlq_entry(&first).unwrap();

        // Waiting to be sent, being sent, and sent.
        refused(&first);
        die();
        let second = store.list_dlq(false).unwrap()[0].id.clone();
        assert_ne!(first, second);
        store.redrive_dlq_entry(&second).unwrap();
        assert_eq!(claim(), 1);
        refused(&second);
        assert_eq!(claim(), 0);
        store.mark_outbox_dispatched(&"ob".into()).unwrap();
        refused(&first);
        refused(&second);
        assert_eq!(claim(), 0);

        let live = state_json(&store);
        drop(store);
        let store = open(dir.path()).unwrap();
        assert_eq!(state_json(&store), live);

        // Frames of rules 2 lead to the state they led to back then.
        let redrive = WalMutation::RedriveDlqEntry {
            dlq_id: first,
            wf_task_token: TaskToken::generate(),
            now: ManualClock::epoch().now(),
        };
        let mut inner = store.inner.lock().unwrap();
        let mut txn = Txn::begin(&mut inner.state);
        apply(&mut txn, &redrive, 2).unwrap();
        assert_eq!(txn.outbox[&"ob".into()].status, OutboxStatus::Pending);
    }

    #[test]
    fn redriving_a_message_settles_all_of_its_dlq_entries() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "wf").unwrap();
        let outbox = |n: u64, id: &str| Command::EnqueueOutbox {
            seq: CommandSeq(n),
            outbox_id: id.into(),
            topic: "t".into(),
            partition_key: "p".into(),
            payload: json!(1),
            headers: BTreeMap::new(),
        };
        turn(&store, "q", vec![outbox(1, "ob"), outbox(2, "other")]).unwrap();
        let die = |count: usize| {
            let claimed = store.claim_outbox_batch(2, LEASE).unwrap();
            assert_eq!(claimed.len(), count);
            for msg in claimed {
                store
                    .fail_outbox_message(&msg.id, "down".into(), &RetryPolicy::no_retry())
                    .unwrap();
            }
        };
        let unreplayed = |id: &str| -> Vec<DlqEntryId> {
            let entries = store.list_dlq(false).unwrap().into_iter();
            entries
                .filter(|e| e.outbox_id == Some(id.into()))
                .map(|e| e.id)
                .collect()
        };
        die(2);
        let first = unreplayed("ob").remove(0);
        store.redrive_dlq_entry(&first).unwrap();
        die(1);
        let second = unreplayed("ob").remove(0);
        assert_ne!(first, second);

        // Frames of rules 2 lead to the state they led to back then.
        let redrive = WalMutation::RedriveDlqEntry {
            dlq_id: first.clone(),
            wf_task_token: TaskToken::generate(),
            now: ManualClock::epoch().now(),
        };
        {
            let mut inner = store.inner.lock().unwrap();
            let mut txn = Txn::begin(&mut inner.state);
            apply(&mut txn, &redrive, 2).unwrap();
            assert_eq!(txn.dlq[&second].replayed_at, None);
        }

        store.redrive_dlq_entry(&first).unwrap();
        assert_eq!(unreplayed("ob"), []);
        assert_eq!(unreplayed("other").len(), 1);

        let live = state_json(&store);
        drop(store);
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn an_activity_failure_can_be_redriven_once() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "wf").unwrap();
        let fail_activity = |n: u64| {
            let activity = Command::ScheduleActivity {
                seq: CommandSeq(n),
                activity_id: format!("a{n}"),
                activity_type: "a".into(),
                task_queue: "q".into(),
                input: json!({}),
                retry_policy: RetryPolicy::no_retry(),
                schedule_to_close_timeout_ms: None,
                start_to_close_timeout_ms: None,
                heartbeat_timeout_ms: None,
            };
            turn(&store, "q", vec![activity]).unwrap();
            let task = store.poll_activity_task(&"q".into(), "w", LEASE);
            let token = task.unwrap().unwrap().token;
            store
                .fail_activity_task(&token, "w", "E".into(), "m".into(), true)
                .unwrap();
            store.list_dlq(false).unwrap().remove(0).id
        };
        let signals = |events: &[HistoryEvent]| {
            let signal =
                |e: &&HistoryEvent| matches!(e.payload, EventPayload::SignalReceived { .. });
            events.iter().filter(signal).count()
        };
        let sent = || signals(&store.get_history(&"wf".into()).unwrap().unwrap());

        let first = fail_activity(1);
        store.redrive_dlq_entry(&first).unwrap();
        assert_eq!(sent(), 1);
        let before = state_json(&store);
        let again = store.redrive_dlq_entry(&first);
        assert!(again.is_err(), "{again:?}");
        assert_eq!(state_json(&store), before);

        // A new failure has an entry of its own.
        let second = fail_activity(2);
        assert_ne!(first, second);
        store.redrive_dlq_entry(&second).unwrap();
        assert_eq!(sent(), 2);

        let live = state_json(&store);
        drop(store);
        let store = open(dir.path()).unwrap();
        assert_eq!(state_json(&store), live);

        // Frames of rules 2 lead to the state they led to back then.
        let redrive = WalMutation::RedriveDlqEntry {
            dlq_id: first,
            wf_task_token: TaskToken::generate(),
            now: ManualClock::epoch().now(),
        };
        let run_id = store.get_workflow(&"wf".into()).unwrap().unwrap().run_id;
        let mut inner = store.inner.lock().unwrap();
        let mut txn = Txn::begin(&mut inner.state);
        apply(&mut txn, &redrive, 2).unwrap();
        assert_eq!(signals(&txn.histories[&("wf".into(), run_id)]), 3);
    }

    #[test]
    fn a_child_cannot_take_the_id_of_a_running_workflow() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        // Its first run is closed, but the one it continued as is not.
        start(&store, "running").unwrap();
        turn(
            &store,
            "q",
            vec![Command::ContinueAsNew { input: json!(1) }],
        )
        .unwrap();
        let running = store.get_workflow(&"running".into()).unwrap().unwrap();
        let (task, _) = store
            .poll_workflow_task(&"q".into(), "w", LEASE)
            .unwrap()
            .unwrap();

        let parent = start(&store, "parent").unwrap();
        let ids = ["running", "twice", "twice", "parent"];
        let children = ids
            .iter()
            .zip(1..)
            .map(|(id, n)| child_called(n, id))
            .collect();
        turn(&store, "q", children).unwrap();

        let run_id = |id: &str| store.get_workflow(&id.into()).unwrap().unwrap().run_id;
        assert_eq!(run_id("running"), running.run_id);
        assert_eq!(run_id("parent"), parent.run_id);
        assert_eq!(store.queue_stats().unwrap().workflows_running, 3);

        // Each start is recorded, and all but the first "twice" fail.
        let history = store.get_history(&"parent".into()).unwrap().unwrap();
        let started: Vec<EventId> = history
            .iter()
            .filter(|e| matches!(e.payload, EventPayload::ChildWorkflowStarted { .. }))
            .map(|e| e.event_id)
            .collect();
        let failed: Vec<EventId> = history
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::ChildWorkflowFailed {
                    started_event_id,
                    error_type,
                    ..
                } => {
                    assert_eq!(error_type, "ChildWorkflowAlreadyExists");
                    Some(*started_event_id)
                }
                _ => None,
            })
            .collect();
        assert_eq!(started.len(), 4);
        assert_eq!(failed, [started[0], started[2], started[3]]);

        // The parent gets a turn to deal with that, and may also close without waiting for it.
        turn(
            &store,
            "q",
            vec![
                child_called(5, "running"),
                Command::CompleteWorkflow { output: json!(1) },
            ],
        )
        .unwrap();
        assert!(
            store
                .poll_workflow_task(&"q".into(), "w", LEASE)
                .unwrap()
                .is_none()
        );

        // The workflow that had the ID goes on, and so does the child that got its own.
        store
            .signal_workflow(&"running".into(), "s".into(), json!(1))
            .unwrap();
        store
            .complete_workflow_task(&task.token, "w", Vec::new())
            .unwrap();
        turn(
            &store,
            "q",
            vec![Command::CompleteWorkflow { output: json!(1) }],
        )
        .unwrap();
        turn(
            &store,
            "children",
            vec![Command::CompleteWorkflow { output: json!(1) }],
        )
        .unwrap();
        assert_eq!(store.queue_stats().unwrap().workflows_running, 0);

        let live = state_json(&store);
        drop(store);
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn a_child_can_reuse_the_id_of_a_closed_workflow() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = open(dir.path()).unwrap();
        start(&store, "parent").unwrap();
        let ways = [
            Command::CompleteWorkflow { output: json!(1) },
            Command::FailWorkflow {
                error_type: "E".into(),
                message: "m".into(),
            },
            Command::CancelWorkflow {
                details: json!("stop"),
            },
        ];
        let mut runs = std::collections::BTreeSet::new();
        for (way, n) in ways.into_iter().zip(1..) {
            turn(&store, "q", vec![child_called(n, "child")]).unwrap();
            let child = store.get_workflow(&"child".into()).unwrap().unwrap();
            assert_eq!(child.status, chronicle_core::WorkflowStatus::Running);
            assert!(runs.insert(child.run_id));
            turn(&store, "children", vec![way]).unwrap();
        }

        // Reopened with the ID free, and again with it taken.
        for _ in 0..2 {
            let live = state_json(&store);
            drop(store);
            store = open(dir.path()).unwrap();
            assert_eq!(state_json(&store), live);
            store
                .signal_workflow(&"parent".into(), "s".into(), json!(1))
                .unwrap();
            turn(&store, "q", vec![child_called(4, "child")]).unwrap();
            let child = store.get_workflow(&"child".into()).unwrap().unwrap();
            runs.insert(child.run_id);
            assert_eq!(runs.len(), 4);
        }
    }

    #[test]
    fn a_mutation_that_cannot_be_logged_leaves_no_trace() {
        let dir = tempfile::tempdir().unwrap();
        let clock = ManualClock::epoch();
        let store = WalStore::open(dir.path(), clock.arc()).unwrap();
        // Runs `op` with a failing disk, then for real.
        fn check<T>(store: &WalStore, op: impl Fn() -> Result<T, ChronicleError>) -> T {
            let before = state_json(store);
            store
                .inner
                .lock()
                .unwrap()
                .writer()
                .unwrap()
                .fail_write_after = Some(10);
            assert!(op().is_err());
            assert_eq!(state_json(store), before);
            let done = op().unwrap();
            assert_ne!(state_json(store), before);
            done
        }
        let queue = TaskQueue::from("q");
        let poll = |queue: &str| {
            check(&store, || {
                store.poll_workflow_task(&queue.into(), "w", LEASE)
            })
            .unwrap()
            .0
            .token
        };
        let run_turn = |queue: &str, commands: Vec<Command>| {
            let token = poll(queue);
            check(&store, || {
                store.complete_workflow_task(&token, "w", commands.clone())
            });
        };
        let activity = |n: u64, attempts: u32| Command::ScheduleActivity {
            seq: CommandSeq(n),
            activity_id: format!("act-{n}"),
            activity_type: "a".into(),
            task_queue: "q".into(),
            input: json!({}),
            retry_policy: RetryPolicy {
                maximum_attempts: attempts,
                ..Default::default()
            },
            schedule_to_close_timeout_ms: None,
            start_to_close_timeout_ms: None,
            heartbeat_timeout_ms: None,
        };
        let timer = |n: u64, ms: u64| Command::StartTimer {
            seq: CommandSeq(n),
            timer_id: format!("t{n}"),
            duration_ms: ms,
        };
        let outbox = |n: u64| Command::EnqueueOutbox {
            seq: CommandSeq(n),
            outbox_id: format!("ob-{n}").as_str().into(),
            topic: "t".into(),
            partition_key: "p".into(),
            payload: json!(1),
            headers: BTreeMap::new(),
        };

        check(&store, || start(&store, "wf"));
        let token = poll("q");
        let cause = WorkflowTaskFailureCause::UnhandledError;
        check(&store, || {
            store.fail_workflow_task(&token, "w", cause, "bug".into(), Duration::ZERO)
        });
        // Past the limit, events are replaced and not appended.
        for _ in 0..30 {
            let token = store
                .poll_workflow_task(&queue, "w", LEASE)
                .unwrap()
                .unwrap()
                .0
                .token;
            store
                .fail_workflow_task(&token, "w", cause, "bug".into(), Duration::ZERO)
                .unwrap();
        }
        clock.advance(Duration::from_secs(1));
        let token = poll("q");
        check(&store, || {
            store.fail_workflow_task(&token, "w", cause, "other".into(), Duration::ZERO)
        });
        run_turn(
            "q",
            vec![
                activity(1, 1),
                activity(2, 2),
                timer(3, 1000),
                timer(4, 1_000_000),
                outbox(5),
                outbox(6),
                child(7),
                child(8),
                child(9),
                Command::RecordSideEffect {
                    seq: CommandSeq(10),
                    payload: json!(1),
                },
                Command::CancelTimer {
                    timer_id: "t4".into(),
                },
            ],
        );

        let poll_activity = || {
            check(&store, || store.poll_activity_task(&queue, "w", LEASE))
                .unwrap()
                .token
        };
        let failing = [poll_activity(), poll_activity()];
        clock.advance(Duration::from_secs(1));
        check(&store, || {
            store.renew_activity_lease(&failing[0], "w", LEASE)
        });
        check(&store, || {
            store.heartbeat_activity_task(&failing[1], "w", Some(json!(1)), LEASE)
        });
        for token in &failing {
            check(&store, || {
                store.fail_activity_task(token, "w", "E".into(), "m".into(), true)
            });
        }
        clock.advance(Duration::from_secs(300));
        let retried = poll_activity();
        check(&store, || {
            store.complete_activity_task(&retried, "w", json!(1))
        });
        check(&store, || store.fire_due_timers());
        check(&store, || {
            store.signal_workflow(&"wf".into(), "s".into(), json!(1))
        });

        let sent = check(&store, || store.claim_outbox_batch(2, LEASE));
        check(&store, || store.mark_outbox_dispatched(&sent[0].id));
        let once = RetryPolicy {
            maximum_attempts: 1,
            ..Default::default()
        };
        check(&store, || {
            store.fail_outbox_message(&sent[1].id, "down".into(), &once)
        });
        for entry in store.list_dlq(false).unwrap() {
            check(&store, || store.redrive_dlq_entry(&entry.id));
            check(&store, || store.purge_dlq_entry(&entry.id));
        }

        // Children report to their parent; the last one is terminated.
        run_turn(
            "children",
            vec![Command::CompleteWorkflow { output: json!(1) }],
        );
        run_turn(
            "children",
            vec![Command::FailWorkflow {
                error_type: "E".into(),
                message: "m".into(),
            }],
        );
        check(&store, || {
            store.start_workflow(StartWorkflowRequest {
                workflow_id: "child-9".into(),
                workflow_type: "t".into(),
                task_queue: "children".into(),
                input: json!({}),
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: chronicle_core::WorkflowIdReusePolicy::TerminateExisting,
                search_attributes: BTreeMap::new(),
                seed: None,
            })
        });
        check(&store, || {
            store.request_cancel_workflow(&"child-9".into(), "stop".into())
        });
        run_turn(
            "children",
            vec![Command::CancelWorkflow {
                details: json!("stop"),
            }],
        );

        // Workers that disappear.
        run_turn(
            "q",
            vec![activity(11, 1), activity(12, 2), timer(13, 1_000_000)],
        );
        poll_activity();
        poll_activity();
        check(&store, || {
            store.signal_workflow(&"wf".into(), "s".into(), json!(1))
        });
        poll("q");
        clock.advance(LEASE);
        check(&store, || store.reclaim_expired_leases());
        run_turn("q", vec![Command::ContinueAsNew { input: json!(2) }]);

        let live = state_json(&store);
        drop(store);
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn a_rejected_mutation_leaves_no_trace() {
        let (dir, wal, ends) = three_frames();
        let store = open(dir.path()).unwrap();
        let before = state_json(&store);
        let mut inner = store.inner.lock().unwrap();
        // The second mutation fails, after the first one has changed several tables.
        let result = {
            let mut txn = Txn::begin(&mut inner.state);
            let now = ManualClock::epoch().now();
            let (token, _) = txn.workflow_tasks.first_key_value().unwrap();
            let token = token.clone();
            let poll = WalMutation::PollWorkflowTask {
                token: token.clone(),
                worker_id: "w".into(),
                lease_duration_ms: 1,
                now,
            };
            apply(&mut txn, &poll, RULES_CURRENT).unwrap();
            let fail = WalMutation::FailWorkflowTask {
                token,
                worker_id: "someone else".into(),
                cause: WorkflowTaskFailureCause::UnhandledError,
                message: String::new(),
                backoff_ms: 0,
                now,
            };
            apply(&mut txn, &fail, RULES_CURRENT)
        };
        assert!(matches!(
            result,
            Err(ChronicleError::LeaseOwnershipMismatch)
        ));
        drop(inner);
        assert_eq!(state_json(&store), before);
        assert!(start(&store, "a").is_err());
        assert_eq!(state_json(&store), before);
        assert_eq!(fs::metadata(&wal).unwrap().len() as usize, ends[2]);
    }

    /// A WAL in which "wf" got a signal that is nested `levels` deep, as earlier versions wrote it.
    fn wal_with_deep_signal(dir: &Path, levels: usize) {
        let store = open(dir).unwrap();
        start(&store, "wf").unwrap();
        drop(store);
        let deep = WalMutation::SignalWorkflow {
            workflow_id: "wf".into(),
            signal_name: "s".into(),
            payload: nested(levels),
            wf_task_token: TaskToken::generate(),
            now: ManualClock::epoch().now(),
        };
        let path = dir.join("chronicle.wal");
        let mut wal = fs::read(&path).unwrap();
        wal.extend(encode_frame(2, 4, &deep).unwrap());
        fs::write(&path, wal).unwrap();
    }

    #[test]
    fn stores_with_deeply_nested_payloads_open() {
        // Around the 128 levels at which JSON parsers give up, and at the limit.
        for levels in (110..135).chain([490]) {
            let dir = tempfile::tempdir().unwrap();
            wal_with_deep_signal(dir.path(), levels);
            let received = |store: &WalStore| {
                let events = store.get_history(&"wf".into()).unwrap().unwrap();
                events.into_iter().find_map(|e| match e.payload {
                    EventPayload::SignalReceived { payload, .. } => Some(payload),
                    _ => None,
                })
            };
            let store = open(dir.path()).unwrap();
            assert_eq!(received(&store), Some(nested(levels)));
            store.compact().unwrap();
            drop(store);
            let store = open(dir.path()).unwrap();
            assert_eq!(received(&store), Some(nested(levels)));
        }
    }

    #[test]
    fn a_store_nested_too_deeply_to_read_is_refused_unharmed() {
        let dir = tempfile::tempdir().unwrap();
        wal_with_deep_signal(dir.path(), 600);
        let path = dir.path().join("chronicle.wal");
        let before = fs::read(&path).unwrap();
        let err = open(dir.path()).err().unwrap().to_string();
        assert!(err.contains("levels deep"), "{err}");
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    #[test]
    fn payloads_nested_too_deeply_are_refused_everywhere() {
        let dir = tempfile::tempdir().unwrap();
        let clock = ManualClock::epoch();
        let wal: Arc<dyn WorkflowStore> = Arc::new(open(dir.path()).unwrap());
        let memory: Arc<dyn WorkflowStore> = Arc::new(MemoryStore::new(clock.arc()));
        for store in [wal, memory] {
            let request = |id: &str, input: Value| StartWorkflowRequest {
                workflow_id: id.into(),
                workflow_type: "t".into(),
                task_queue: "q".into(),
                input,
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: Default::default(),
                search_attributes: BTreeMap::new(),
                seed: None,
            };
            fn refused<T>(result: Result<T, ChronicleError>) {
                let err = result.err().expect("should be refused");
                assert!(matches!(err, ChronicleError::InvalidArgument(_)), "{err}");
            }
            let ok = || nested(MAX_PAYLOAD_DEPTH);
            let deep = || nested(MAX_PAYLOAD_DEPTH + 1);

            refused(store.start_workflow(request("wf", deep())));
            assert!(store.get_workflow(&"wf".into()).unwrap().is_none());
            store.start_workflow(request("wf", ok())).unwrap();
            refused(store.signal_workflow(&"wf".into(), "s".into(), deep()));
            store
                .signal_workflow(&"wf".into(), "s".into(), ok())
                .unwrap();

            let activity = |input: Value| Command::ScheduleActivity {
                seq: CommandSeq(1),
                activity_id: "a".into(),
                activity_type: "a".into(),
                task_queue: "q".into(),
                input,
                retry_policy: RetryPolicy::default(),
                schedule_to_close_timeout_ms: None,
                start_to_close_timeout_ms: None,
                heartbeat_timeout_ms: None,
            };
            let mut child = child(1);
            if let Command::StartChildWorkflow { input, .. } = &mut child {
                *input = deep();
            }
            let commands = [
                activity(deep()),
                child,
                Command::RecordSideEffect {
                    seq: CommandSeq(1),
                    payload: deep(),
                },
                Command::RecordMarker {
                    seq: CommandSeq(1),
                    marker_name: "m".into(),
                    details: deep(),
                },
                Command::EnqueueOutbox {
                    seq: CommandSeq(1),
                    outbox_id: "o".into(),
                    topic: "t".into(),
                    partition_key: "p".into(),
                    payload: deep(),
                    headers: BTreeMap::new(),
                },
                Command::RegisterCompensation {
                    seq: CommandSeq(1),
                    name: "c".into(),
                    activity_type: "a".into(),
                    task_queue: None,
                    input: deep(),
                    retry_policy: RetryPolicy::default(),
                },
                Command::CompleteWorkflow { output: deep() },
                Command::CancelWorkflow { details: deep() },
                Command::ContinueAsNew { input: deep() },
            ];
            let queue = "q".into();
            let (task, _) = store
                .poll_workflow_task(&queue, "w", LEASE)
                .unwrap()
                .unwrap();
            let events = || store.get_history(&"wf".into()).unwrap().unwrap().len();
            let before = events();
            for command in commands {
                let commands = vec![timer(2, 1000), command];
                refused(store.complete_workflow_task(&task.token, "w", commands));
                assert_eq!(events(), before);
            }
            store
                .complete_workflow_task(&task.token, "w", vec![activity(ok())])
                .unwrap();

            let task = store.poll_activity_task(&queue, "w", LEASE);
            let token = task.unwrap().unwrap().token;
            refused(store.heartbeat_activity_task(&token, "w", Some(deep()), LEASE));
            store
                .heartbeat_activity_task(&token, "w", Some(ok()), LEASE)
                .unwrap();
            refused(store.complete_activity_task(&token, "w", deep()));
            store.complete_activity_task(&token, "w", ok()).unwrap();
        }

        // Whatever was accepted can be read, from the WAL and from a snapshot.
        let store = open(dir.path()).unwrap();
        let live = state_json(&store);
        store.compact().unwrap();
        drop(store);
        let bytes = fs::read(dir.path().join("chronicle.snap")).unwrap();
        serde_json::from_slice::<Value>(&bytes).unwrap();
        assert_eq!(state_json(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn floats_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).unwrap();
        start(&store, "wf").unwrap();
        let mut bits = 1u64;
        let floats: Vec<f64> = std::iter::repeat_with(|| {
            bits = bits.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            // In [1, 2), with random digits.
            f64::from_bits((bits >> 12) | 0x3ff0_0000_0000_0000)
        })
        .take(1_000)
        .collect();
        store
            .signal_workflow(&"wf".into(), "s".into(), json!(floats))
            .unwrap();
        let sent = |store: &WalStore| store.get_history(&"wf".into()).unwrap().unwrap();
        let live = sent(&store);
        drop(store);
        let store = open(dir.path()).unwrap();
        assert_eq!(sent(&store), live);
        store.compact().unwrap();
        drop(store);
        assert_eq!(sent(&open(dir.path()).unwrap()), live);
    }

    #[test]
    fn canceling_a_timer_leads_to_another_turn() {
        for rules in RULES_OLDEST_WRITABLE..=RULES_CURRENT {
            let dir = tempfile::tempdir().unwrap();
            let clock = ManualClock::epoch().arc();
            let store = WalStore::open_with_rules(dir.path(), clock, rules).unwrap();
            start(&store, "wf").unwrap();
            turn(&store, "q", vec![timer(1, 1000), timer(2, 1000)]).unwrap();
            signal(&store);
            let cancel = |id: &str| Command::CancelTimer {
                timer_id: id.into(),
            };
            let pending = || store.queue_stats().unwrap().workflow_tasks_pending;
            turn(&store, "q", vec![cancel("t1")]).unwrap();
            assert_eq!(pending(), usize::from(rules >= 5));
            if rules < 5 {
                signal(&store);
            }
            // Neither a timer that is gone nor a run that closes needs another turn.
            turn(&store, "q", vec![cancel("t1")]).unwrap();
            assert_eq!(pending(), 0);
            signal(&store);
            let complete = Command::CompleteWorkflow { output: json!(1) };
            turn(&store, "q", vec![cancel("t2"), complete]).unwrap();
            assert_eq!(pending(), 0);

            let live = state_json(&store);
            drop(store);
            assert_eq!(state_json(&open(dir.path()).unwrap()), live);
        }
    }

    #[test]
    fn an_expired_lease_is_counted_before_the_task_is_handed_out_again() {
        let clock = ManualClock::epoch();
        let store = MemoryStore::new(clock.arc());
        store
            .start_workflow(StartWorkflowRequest {
                workflow_id: "wf".into(),
                workflow_type: "t".into(),
                task_queue: "q".into(),
                input: json!({}),
                retry_policy: RetryPolicy::default(),
                id_reuse_policy: Default::default(),
                search_attributes: BTreeMap::new(),
                seed: None,
            })
            .unwrap();
        let queue: TaskQueue = "q".into();
        let poll_workflow = || store.poll_workflow_task(&queue, "w", LEASE).unwrap();
        assert_eq!(poll_workflow().unwrap().0.attempt, 1);
        clock.advance(LEASE);
        assert!(poll_workflow().is_none());
        store.reclaim_expired_leases().unwrap();
        let (task, _) = poll_workflow().unwrap();
        assert_eq!(task.attempt, 2);

        let activity = |n: u64, deadline: Option<u64>| Command::ScheduleActivity {
            seq: CommandSeq(n),
            activity_id: format!("a{n}"),
            activity_type: "a".into(),
            task_queue: queue.clone(),
            input: json!({}),
            retry_policy: RetryPolicy::no_retry(),
            schedule_to_close_timeout_ms: deadline,
            start_to_close_timeout_ms: None,
            heartbeat_timeout_ms: None,
        };
        let commands = vec![activity(1, None), activity(2, Some(1_000))];
        store
            .complete_workflow_task(&task.token, "w", commands)
            .unwrap();
        let poll = || store.poll_activity_task(&queue, "w", LEASE).unwrap();
        assert_eq!(poll().unwrap().activity_id, "a1");
        clock.advance(LEASE);
        // The only attempt of the first is lost, and the second is past its deadline.
        assert!(poll().is_none());
        let report = store.reclaim_expired_leases().unwrap();
        assert_eq!(report.activity_tasks_timed_out_terminal, 2);
        assert!(poll().is_none());
    }

    #[test]
    fn a_commit_copies_only_what_it_changes() {
        let undo_len = |workflows: usize, signals: usize| {
            let dir = tempfile::tempdir().unwrap();
            let store = open(dir.path()).unwrap();
            for i in 0..workflows {
                start(&store, &format!("wf-{i}")).unwrap();
            }
            let signal = || WalMutation::SignalWorkflow {
                workflow_id: "wf-0".into(),
                signal_name: "s".into(),
                payload: json!(1),
                wf_task_token: TaskToken::generate(),
                now: ManualClock::epoch().now(),
            };
            for _ in 0..signals {
                store.inner.lock().unwrap().commit(signal()).unwrap();
            }
            let mut inner = store.inner.lock().unwrap();
            let mut txn = Txn::begin(&mut inner.state);
            apply(&mut txn, &signal(), RULES_CURRENT).unwrap();
            txn.undo_len()
        };
        assert_eq!(undo_len(1, 1), 2);
        assert_eq!(undo_len(50, 20), 2);
    }
}
