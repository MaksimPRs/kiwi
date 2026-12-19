//! The replicated Raft log: indexed/term entries, commit and apply cursors,
//! snapshots, and compaction.
//!
//! [`CommandLog`] is the synchronous log store shared by every role of a node,
//! the snapshot job, and the replication path. Implementations use interior
//! mutability. Entries are contiguous by index; a node with a snapshot retains
//! the entries after the snapshot boundary.

use crate::transport::model::command::Command;
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::sync::{Mutex, PoisonError};
use thiserror::Error;

/// A Raft term (leader epoch).
pub type Term = u64;

/// A 1-based log position. `0` means "no entry" (`term_at(0) == 0`).
pub type LogIndex = u64;

/// One replicated command at a fixed log position and leader term.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: LogIndex,
    pub term: Term,
    pub command: Command,
}

/// A snapshot of materialized state at a particular applied index.
///
/// `data` is opaque to the log: it is produced and restored by [`Storage`](crate::storage::Storage).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogSnapshot {
    pub last_included_index: LogIndex,
    pub last_included_term: Term,
    pub data: Vec<u8>,
}

/// The result of verifying the prefix of an [`CommandLog::append_entries`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppendOutcome {
    /// The prefix matched and the entries were stored. `last_matched_index` is
    /// the last index covered by the verified prefix plus the incoming entries.
    Accepted { last_matched_index: LogIndex },
    /// The prefix did not match. Nothing was modified; the hint lets the caller
    /// retry from an earlier position.
    Rejected {
        conflict_index: LogIndex,
        conflict_term: Term,
    },
}

/// A failure reported by a [`CommandLog`] implementation.
#[derive(Debug, Error)]
pub enum LogError {
    #[error("command log operation failed: {0}")]
    Operation(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("log index [{index}] is unavailable")]
    UnavailableIndex { index: LogIndex },
    #[error("cannot remove committed entry at index [{index}] (commit index [{commit_index}])")]
    CommittedTruncation {
        index: LogIndex,
        commit_index: LogIndex,
    },
    #[error("invalid log metadata: {reason}")]
    InvalidMetadata { reason: String },
    #[error("entries are not contiguous: expected index [{expected}], got [{actual}]")]
    NonContiguousEntries {
        expected: LogIndex,
        actual: LogIndex,
    },
}

impl LogError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Operation(error.into())
    }
}

/// The Raft log store: entries, commit/apply cursors, snapshots, and compaction.
///
/// The log owns the volatile consensus metadata (`commit_index`, `last_applied`,
/// and the latest snapshot) because every role, the snapshot job, and the
/// replication path need it. Operations are synchronous; implementations use
/// interior mutability.
pub trait CommandLog: Debug + Send + Sync {
    /// Leader-local append. Assigns `last_index + 1` and returns it.
    fn append(&self, term: Term, command: Command) -> Result<LogIndex, LogError>;

    /// Index of the last entry, or the snapshot boundary when the log is empty.
    fn last_index(&self) -> LogIndex;

    /// Term of the last entry, or the snapshot term when the log is empty.
    fn last_term(&self) -> Term;

    /// `0` for index `0`; the snapshot term at the snapshot boundary; `None`
    /// for a compacted index or an index above `last_index`.
    fn term_at(&self, index: LogIndex) -> Result<Option<Term>, LogError>;

    /// `None` for index `0`, the snapshot boundary, and compacted or absent
    /// indices.
    fn entry(&self, index: LogIndex) -> Result<Option<LogEntry>, LogError>;

    /// Entries with index strictly greater than `from`, at most `limit`, in order.
    ///
    /// Returns [`LogError::UnavailableIndex`] when `from` is below the snapshot
    /// boundary.
    fn entries_after(&self, from: LogIndex, limit: usize) -> Result<Vec<LogEntry>, LogError>;

    /// Verifies the entry at `prev_index` has `prev_term` and appends entries
    /// starting at `prev_index + 1`.
    ///
    /// A conflicting entry truncates the existing suffix from that point, but an
    /// entry at or below `commit_index` is never truncated. A prefix rejection
    /// does not modify the log.
    fn append_entries(
        &self,
        prev_index: LogIndex,
        prev_term: Term,
        entries: Vec<LogEntry>,
    ) -> Result<AppendOutcome, LogError>;

    /// Discards entries with index greater than `index`.
    ///
    /// Used only for an uncommitted conflicting suffix. Refuses to remove an
    /// entry at or below `commit_index`.
    fn truncate_after(&self, index: LogIndex) -> Result<(), LogError>;

    /// The highest committed index.
    fn commit_index(&self) -> LogIndex;

    /// Advances the commit index monotonically. It must not exceed `last_index`
    /// or drop below `last_applied`.
    fn advance_commit(&self, index: LogIndex) -> Result<(), LogError>;

    /// The highest applied index.
    fn last_applied(&self) -> LogIndex;

    /// Advances the applied cursor monotonically. It must not exceed
    /// `commit_index`.
    fn advance_applied(&self, index: LogIndex) -> Result<(), LogError>;

    /// The latest stored snapshot, if any.
    fn snapshot(&self) -> Result<Option<LogSnapshot>, LogError>;

    /// Stores a local snapshot taken at `last_applied` and discards entries at
    /// or below its index.
    ///
    /// Requires the snapshot index to be at least the current snapshot index and
    /// at most `last_applied`.
    fn compact(&self, snapshot: LogSnapshot) -> Result<(), LogError>;

    /// Replaces the log with a snapshot received from a leader, discarding all
    /// entries and setting `commit_index` and `last_applied` to its index.
    ///
    /// Requires the snapshot index to be at least the current commit index and
    /// at least the current snapshot index.
    fn install_snapshot(&self, snapshot: LogSnapshot) -> Result<(), LogError>;
}

#[derive(Debug, Default)]
struct LogState {
    /// Retained entries, contiguous and starting one past the snapshot boundary
    /// (or at index 1 when there is no snapshot).
    entries: Vec<LogEntry>,
    snapshot: Option<LogSnapshot>,
    commit_index: LogIndex,
    last_applied: LogIndex,
}

impl LogState {
    fn base(&self) -> LogIndex {
        self.snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_included_index)
            .unwrap_or(0)
    }

    fn last_index(&self) -> LogIndex {
        self.entries
            .last()
            .map(|entry| entry.index)
            .unwrap_or_else(|| self.base())
    }

    fn last_term(&self) -> Term {
        self.entries
            .last()
            .map(|entry| entry.term)
            .or_else(|| self.snapshot.as_ref().map(|s| s.last_included_term))
            .unwrap_or(0)
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        let base = self.base();

        if let Some(snapshot) = &self.snapshot {
            if index < base {
                return None;
            } else if index == base {
                return Some(snapshot.last_included_term);
            }
        }
        if index > self.last_index() {
            return None;
        }
        let position = usize::try_from(index.checked_sub(base)?.checked_sub(1)?).ok()?;
        self.entries.get(position).map(|entry| entry.term)
    }

    fn entry(&self, index: LogIndex) -> Option<&LogEntry> {
        if index == 0 {
            return None;
        }
        let base = self.base();
        if self.snapshot.is_some() && index <= base {
            return None;
        }
        if index > self.last_index() {
            return None;
        }
        let position = usize::try_from(index.checked_sub(base)?.checked_sub(1)?).ok()?;
        self.entries.get(position)
    }

    fn check_prefix(&self, prev_index: LogIndex, prev_term: Term) -> Result<(), (LogIndex, Term)> {
        if let Some(snapshot) = &self.snapshot
            && prev_index < snapshot.last_included_index
        {
            return Err((snapshot.last_included_index, snapshot.last_included_term));
        }
        if prev_index == 0 {
            return if prev_term == 0 { Ok(()) } else { Err((0, 0)) };
        }
        if prev_index > self.last_index() {
            return Err((self.last_index(), self.last_term()));
        }
        match self.term_at(prev_index) {
            Some(term) if term == prev_term => Ok(()),
            Some(term) => Err((prev_index, term)),
            None => Err((
                self.base(),
                self.snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.last_included_term)
                    .unwrap_or(0),
            )),
        }
    }

    // TODO Way too complex function. Need to simplify it
    fn append_entries(
        &mut self,
        prev_index: LogIndex,
        prev_term: Term,
        entries: Vec<LogEntry>,
    ) -> Result<AppendOutcome, LogError> {
        if let Err((conflict_index, conflict_term)) = self.check_prefix(prev_index, prev_term) {
            return Ok(AppendOutcome::Rejected {
                conflict_index,
                conflict_term,
            });
        }

        let mut expected = prev_index
            .checked_add(1)
            .ok_or_else(|| LogError::InvalidMetadata {
                reason: format!("log index overflow after [{prev_index}]"),
            })?;
        for entry in &entries {
            if entry.index != expected {
                return Err(LogError::NonContiguousEntries {
                    expected,
                    actual: entry.index,
                });
            }
            expected = expected
                .checked_add(1)
                .ok_or_else(|| LogError::InvalidMetadata {
                    reason: format!("log index overflow after [{}]", entry.index),
                })?;
        }

        let last_index = self.last_index();
        let mut append_from = None;
        for (position, entry) in entries.iter().enumerate() {
            if entry.index <= last_index {
                let existing = self.term_at(entry.index)
                    .ok_or_else(|| LogError::InvalidMetadata {
                        reason: format!(
                            "entry at index [{}] is unexpectedly missing",
                            entry.index
                        ),
                    })?;
                if existing != entry.term {
                    if entry.index <= self.commit_index {
                        return Err(LogError::CommittedTruncation {
                            index: entry.index,
                            commit_index: self.commit_index,
                        });
                    }
                    append_from = Some(position);
                    break;
                }
            } else {
                append_from = Some(position);
                break;
            }
        }

        if let Some(position) = append_from {
            let from_index = entries[position].index;
            let keep = self
                .entries
                .partition_point(|entry| entry.index < from_index);
            self.entries.truncate(keep);
            self.entries.shrink_to_fit();
            self.entries.extend(entries[position..].iter().cloned());
        }

        let last_matched_index = entries
            .last()
            .map(|entry| entry.index)
            .unwrap_or(prev_index);
        Ok(AppendOutcome::Accepted { last_matched_index })
    }
}

/// The reference in-memory [`CommandLog`].
///
/// Entries live in a contiguous `Vec`; compaction drains the covered prefix and
/// releases its backing storage. The log's latest snapshot is kept as raw bytes.
#[derive(Debug, Default)]
pub struct InMemoryCommandLog {
    state: Mutex<LogState>,
}

impl InMemoryCommandLog {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, LogState> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Number of retained entries since the snapshot boundary.
    ///
    /// Useful for asserting that compaction actually releases discarded entries.
    pub fn retained_len(&self) -> usize {
        self.lock_state().entries.len()
    }
}

impl CommandLog for InMemoryCommandLog {
    fn append(&self, term: Term, command: Command) -> Result<LogIndex, LogError> {
        let mut state = self.lock_state();
        let index = state
            .last_index()
            .checked_add(1)
            .ok_or_else(|| LogError::InvalidMetadata {
                reason: "log index overflow".to_owned(),
            })?;
        state.entries.push(LogEntry {
            index,
            term,
            command,
        });
        Ok(index)
    }

    fn last_index(&self) -> LogIndex {
        self.lock_state().last_index()
    }

    fn last_term(&self) -> Term {
        self.lock_state().last_term()
    }

    fn term_at(&self, index: LogIndex) -> Result<Option<Term>, LogError> {
        Ok(self.lock_state().term_at(index))
    }

    fn entry(&self, index: LogIndex) -> Result<Option<LogEntry>, LogError> {
        Ok(self.lock_state().entry(index).cloned())
    }

    fn entries_after(&self, from: LogIndex, limit: usize) -> Result<Vec<LogEntry>, LogError> {
        let state = self.lock_state();
        if from < state.base() {
            return Err(LogError::UnavailableIndex { index: from });
        }
        Ok(state
            .entries
            .iter()
            .filter(|entry| entry.index > from)
            .take(limit)
            .cloned()
            .collect())
    }

    fn append_entries(
        &self,
        prev_index: LogIndex,
        prev_term: Term,
        entries: Vec<LogEntry>,
    ) -> Result<AppendOutcome, LogError> {
        self.lock_state()
            .append_entries(prev_index, prev_term, entries)
    }

    fn truncate_after(&self, index: LogIndex) -> Result<(), LogError> {
        let mut state = self.lock_state();
        if index < state.commit_index {
            return Err(LogError::CommittedTruncation {
                index,
                commit_index: state.commit_index,
            });
        }
        if index < state.base() {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "cannot truncate below the snapshot boundary [{}]",
                    state.base()
                ),
            });
        }
        if index >= state.last_index() {
            return Ok(());
        }
        let keep = state.entries.partition_point(|entry| entry.index <= index);
        state.entries.truncate(keep);
        state.entries.shrink_to_fit();
        Ok(())
    }

    fn commit_index(&self) -> LogIndex {
        self.lock_state().commit_index
    }

    fn advance_commit(&self, index: LogIndex) -> Result<(), LogError> {
        let mut state = self.lock_state();
        if index < state.commit_index {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "commit index cannot decrease from [{}] to [{index}]",
                    state.commit_index
                ),
            });
        }
        if index > state.last_index() {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "commit index [{index}] exceeds last index [{}]",
                    state.last_index()
                ),
            });
        }
        if index < state.last_applied {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "commit index [{index}] is below last applied [{}]",
                    state.last_applied
                ),
            });
        }
        state.commit_index = index;
        Ok(())
    }

    fn last_applied(&self) -> LogIndex {
        self.lock_state().last_applied
    }

    fn advance_applied(&self, index: LogIndex) -> Result<(), LogError> {
        let mut state = self.lock_state();
        if index < state.last_applied {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "applied index cannot decrease from [{}] to [{index}]",
                    state.last_applied
                ),
            });
        }
        if index > state.commit_index {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "applied index [{index}] exceeds commit index [{}]",
                    state.commit_index
                ),
            });
        }
        state.last_applied = index;
        Ok(())
    }

    fn snapshot(&self) -> Result<Option<LogSnapshot>, LogError> {
        Ok(self.lock_state().snapshot.clone())
    }

    fn compact(&self, snapshot: LogSnapshot) -> Result<(), LogError> {
        let mut state = self.lock_state();
        let current_snapshot_index = state
            .snapshot
            .as_ref()
            .map(|current| current.last_included_index)
            .unwrap_or(0);
        if snapshot.last_included_index < current_snapshot_index {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "snapshot index [{}] is older than the stored snapshot [{}]",
                    snapshot.last_included_index, current_snapshot_index
                ),
            });
        }
        if snapshot.last_included_index > state.last_applied {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "snapshot index [{}] is above last applied [{}]",
                    snapshot.last_included_index, state.last_applied
                ),
            });
        }
        if snapshot.last_included_index > state.last_index() {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "snapshot index [{}] is above last index [{}]",
                    snapshot.last_included_index,
                    state.last_index()
                ),
            });
        }
        match state.term_at(snapshot.last_included_index) {
            Some(term) if term == snapshot.last_included_term => {}
            Some(term) => {
                return Err(LogError::InvalidMetadata {
                    reason: format!(
                        "snapshot term [{}] does not match log term [{term}] at index [{}]",
                        snapshot.last_included_term, snapshot.last_included_index
                    ),
                });
            }
            None => {
                return Err(LogError::InvalidMetadata {
                    reason: format!(
                        "log has no term at snapshot index [{}]",
                        snapshot.last_included_index
                    ),
                });
            }
        }

        let keep = state
            .entries
            .partition_point(|entry| entry.index <= snapshot.last_included_index);
        // Move the retained tail into a fresh vector and drop the old allocation
        // together with every covered entry.
        let retained = state.entries.split_off(keep);
        state.entries = retained;
        state.snapshot = Some(snapshot);
        Ok(())
    }

    fn install_snapshot(&self, snapshot: LogSnapshot) -> Result<(), LogError> {
        let mut state = self.lock_state();
        let current_snapshot_index = state
            .snapshot
            .as_ref()
            .map(|current| current.last_included_index)
            .unwrap_or(0);
        if snapshot.last_included_index < state.commit_index {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "snapshot index [{}] is below commit index [{}]",
                    snapshot.last_included_index, state.commit_index
                ),
            });
        }
        if snapshot.last_included_index < current_snapshot_index {
            return Err(LogError::InvalidMetadata {
                reason: format!(
                    "snapshot index [{}] is older than the stored snapshot [{}]",
                    snapshot.last_included_index, current_snapshot_index
                ),
            });
        }
        let index = snapshot.last_included_index;
        state.entries = Vec::new();
        state.snapshot = Some(snapshot);
        state.commit_index = index;
        state.last_applied = index;
        Ok(())
    }
}
