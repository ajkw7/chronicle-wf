//! Undoable changes to a [`StoreState`].

use crate::state::StoreState;
use chronicle_core::{
    ActivityTask, DlqEntry, DlqEntryId, EventId, HistoryEvent, OutboxId, OutboxMessage, RunId,
    TaskToken, TimerRecord, WorkflowExecutionRecord, WorkflowId, WorkflowTask,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;

type RunKey = (WorkflowId, RunId);

/// Changes a [`StoreState`] in place and takes everything back when dropped without a
/// [`Self::commit`]. It remembers only what was changed, so its cost does not depend on the size of
/// the state.
///
/// The tables can be read like the maps they stand for, but offer no way around the undo log.
pub(crate) struct Txn<'a> {
    pub executions: Table<'a, RunKey, WorkflowExecutionRecord>,
    pub latest_runs: Table<'a, WorkflowId, RunId>,
    pub histories: Histories<'a>,
    pub workflow_tasks: Table<'a, TaskToken, WorkflowTask>,
    pub activity_tasks: Table<'a, TaskToken, ActivityTask>,
    pub timers: Table<'a, (WorkflowId, RunId, EventId), TimerRecord>,
    pub outbox: Table<'a, OutboxId, OutboxMessage>,
    pub dlq: Table<'a, DlqEntryId, DlqEntry>,
    pub pending_workflow_tasks: Set<'a, RunKey>,
    pub needs_reschedule: Set<'a, RunKey>,
}

impl<'a> Txn<'a> {
    pub fn begin(state: &'a mut StoreState) -> Self {
        Self {
            executions: Table::new(&mut state.executions),
            latest_runs: Table::new(&mut state.latest_runs),
            histories: Histories {
                map: &mut state.histories,
                undo: Vec::new(),
            },
            workflow_tasks: Table::new(&mut state.workflow_tasks),
            activity_tasks: Table::new(&mut state.activity_tasks),
            timers: Table::new(&mut state.timers),
            outbox: Table::new(&mut state.outbox),
            dlq: Table::new(&mut state.dlq),
            pending_workflow_tasks: Set::new(&mut state.pending_workflow_tasks),
            needs_reschedule: Set::new(&mut state.needs_reschedule),
        }
    }

    pub fn commit(mut self) {
        self.executions.undo.clear();
        self.latest_runs.undo.clear();
        self.histories.undo.clear();
        self.workflow_tasks.undo.clear();
        self.activity_tasks.undo.clear();
        self.timers.undo.clear();
        self.outbox.undo.clear();
        self.dlq.undo.clear();
        self.pending_workflow_tasks.undo.clear();
        self.needs_reschedule.undo.clear();
    }

    /// Number of values kept for undoing this transaction.
    #[cfg(test)]
    pub fn undo_len(&self) -> usize {
        self.executions.undo.len()
            + self.latest_runs.undo.len()
            + self.histories.undo.len()
            + self.workflow_tasks.undo.len()
            + self.activity_tasks.undo.len()
            + self.timers.undo.len()
            + self.outbox.undo.len()
            + self.dlq.undo.len()
            + self.pending_workflow_tasks.undo.len()
            + self.needs_reschedule.undo.len()
    }
}

pub(crate) struct Table<'a, K: Ord + Clone, V: Clone> {
    map: &'a mut BTreeMap<K, V>,
    /// Earlier values by key, oldest change first.
    undo: Vec<(K, Option<V>)>,
}

impl<'a, K: Ord + Clone, V: Clone> Table<'a, K, V> {
    fn new(map: &'a mut BTreeMap<K, V>) -> Self {
        Self {
            map,
            undo: Vec::new(),
        }
    }

    pub fn insert(&mut self, key: K, value: V) {
        let old = self.map.insert(key.clone(), value);
        self.undo.push((key, old));
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let value = self.map.get_mut(key)?;
        self.undo.push((key.clone(), Some(value.clone())));
        Some(value)
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        let old = self.map.remove(key)?;
        self.undo.push((key.clone(), Some(old.clone())));
        Some(old)
    }

    pub fn retain(&mut self, keep: impl Fn(&K, &V) -> bool) {
        let dropped: Vec<K> = self
            .map
            .iter()
            .filter(|(k, v)| !keep(k, v))
            .map(|(k, _)| k.clone())
            .collect();
        for key in dropped {
            self.remove(&key);
        }
    }
}

impl<K: Ord + Clone, V: Clone> Deref for Table<'_, K, V> {
    type Target = BTreeMap<K, V>;

    fn deref(&self) -> &Self::Target {
        self.map
    }
}

impl<K: Ord + Clone, V: Clone> Drop for Table<'_, K, V> {
    fn drop(&mut self) {
        while let Some((key, old)) = self.undo.pop() {
            match old {
                Some(value) => self.map.insert(key, value),
                None => self.map.remove(&key),
            };
        }
    }
}

pub(crate) struct Set<'a, K: Ord + Clone> {
    set: &'a mut BTreeSet<K>,
    /// Changed keys, and whether they were present before.
    undo: Vec<(K, bool)>,
}

impl<'a, K: Ord + Clone> Set<'a, K> {
    fn new(set: &'a mut BTreeSet<K>) -> Self {
        Self {
            set,
            undo: Vec::new(),
        }
    }

    pub fn insert(&mut self, key: K) {
        if self.set.insert(key.clone()) {
            self.undo.push((key, false));
        }
    }

    pub fn remove(&mut self, key: &K) -> bool {
        let removed = self.set.remove(key);
        if removed {
            self.undo.push((key.clone(), true));
        }
        removed
    }
}

impl<K: Ord + Clone> Deref for Set<'_, K> {
    type Target = BTreeSet<K>;

    fn deref(&self) -> &Self::Target {
        self.set
    }
}

impl<K: Ord + Clone> Drop for Set<'_, K> {
    fn drop(&mut self) {
        while let Some((key, was_present)) = self.undo.pop() {
            if was_present {
                self.set.insert(key);
            } else {
                self.set.remove(&key);
            }
        }
    }
}

enum HistoryUndo {
    Created(RunKey, Option<Vec<HistoryEvent>>),
    Appended(RunKey),
    Replaced(RunKey, usize, Box<HistoryEvent>),
}

/// Histories get long, so unlike in a [`Table`] only the affected events are remembered.
pub(crate) struct Histories<'a> {
    map: &'a mut BTreeMap<RunKey, Vec<HistoryEvent>>,
    undo: Vec<HistoryUndo>,
}

impl Histories<'_> {
    /// Starts an empty history.
    pub fn create(&mut self, key: RunKey) {
        let old = self.map.insert(key.clone(), Vec::new());
        self.undo.push(HistoryUndo::Created(key, old));
    }

    pub fn append(&mut self, key: RunKey, event: HistoryEvent) {
        if !self.map.contains_key(&key) {
            self.create(key.clone());
        }
        if let Some(events) = self.map.get_mut(&key) {
            events.push(event);
            self.undo.push(HistoryUndo::Appended(key));
        }
    }

    /// Replaces the event at `index`, if there is one.
    pub fn replace(&mut self, key: &RunKey, index: usize, event: HistoryEvent) {
        if let Some(slot) = self
            .map
            .get_mut(key)
            .and_then(|events| events.get_mut(index))
        {
            let old = std::mem::replace(slot, event);
            self.undo
                .push(HistoryUndo::Replaced(key.clone(), index, Box::new(old)));
        }
    }
}

impl Deref for Histories<'_> {
    type Target = BTreeMap<RunKey, Vec<HistoryEvent>>;

    fn deref(&self) -> &Self::Target {
        self.map
    }
}

impl Drop for Histories<'_> {
    fn drop(&mut self) {
        while let Some(change) = self.undo.pop() {
            match change {
                HistoryUndo::Created(key, Some(old)) => {
                    self.map.insert(key, old);
                }
                HistoryUndo::Created(key, None) => {
                    self.map.remove(&key);
                }
                HistoryUndo::Appended(key) => {
                    if let Some(events) = self.map.get_mut(&key) {
                        events.pop();
                    }
                }
                HistoryUndo::Replaced(key, index, old) => {
                    if let Some(slot) = self.map.get_mut(&key).and_then(|e| e.get_mut(index)) {
                        *slot = *old;
                    }
                }
            }
        }
    }
}
