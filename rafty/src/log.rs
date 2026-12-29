//! The replicated Raft log: indexed/term entries, commit and apply cursors,
//! snapshots, and compaction.
//!
//! [`CommandLog`] is the synchronous log store shared by every role of a node,
//! the snapshot job, and the replication path. Implementations use interior
//! mutability. Entries are contiguous by index; a node with a snapshot retains
//! the entries after the snapshot boundary.

use crate::transport::model::command::Command;
use crate::transport::model::{LogIndex, Term};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::{Mutex, PoisonError};
use thiserror::Error;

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
    /// Immutable bytes, so cloning a snapshot or serving it does not copy the
    /// materialized state.
    pub data: Arc<[u8]>,
}

/// The result of verifying the prefix of an [`CommandLog::append_entries`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppendOutcome {
    /// The prefix matched and the entries were stored. `last_matched_index` is
    /// the last index covered by the verified prefix plus the incoming entries.
    Accepted { last_matched_index: LogIndex },
    /// The incoming batch was not applied and nothing was modified.
    ///
    /// This covers a rejected prefix and a batch that cannot be applied safely,
    /// such as one that is non-contiguous, overflows, or would overwrite
    /// committed entries. The hint is a local position from which a caller may
    /// backtrack, together with the local term there. For a malformed batch it
    /// is the verified prefix, so retrying the same batch cannot make progress.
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
    #[error("cannot remove committed entry at index [{index}] (commit index [{commit_index}])")]
    CommittedTruncation {
        index: LogIndex,
        commit_index: LogIndex,
    },
    #[error("log index overflow after [{index}]")]
    IndexOverflow { index: LogIndex },
    #[error(
        "snapshot index [{snapshot_index}] is older than stored snapshot [{current_snapshot_index}]"
    )]
    StaleSnapshot {
        snapshot_index: LogIndex,
        current_snapshot_index: LogIndex,
    },
    #[error("snapshot index [{snapshot_index}] is above last applied [{last_applied}]")]
    SnapshotAheadOfApplied {
        snapshot_index: LogIndex,
        last_applied: LogIndex,
    },
    #[error(
        "snapshot term [{snapshot_term}] does not match log term [{log_term}] at index [{index}]"
    )]
    SnapshotTermMismatch {
        index: LogIndex,
        snapshot_term: Term,
        log_term: Term,
    },
    #[error("snapshot index [{snapshot_index}] is below commit index [{commit_index}]")]
    SnapshotBehindCommit {
        snapshot_index: LogIndex,
        commit_index: LogIndex,
    },
    #[error("log has no entry at index [{index}]")]
    MissingEntry { index: LogIndex },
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

    /// The default [`Term`] for the default [`LogIndex`]; the snapshot term at
    /// the snapshot boundary; `None` for a compacted index or an index above
    /// `last_index`.
    fn term_at(&self, index: LogIndex) -> Option<Term>;

    /// `None` for the default [`LogIndex`], the snapshot boundary, and
    /// compacted or absent indices. The entry is owned: an implementation may
    /// need to release its internal lock before returning.
    fn entry(&self, index: LogIndex) -> Option<LogEntry>;

    /// Entries with index strictly greater than `from`, at most `limit`, in order.
    ///
    /// Returns an empty vector when `from` is below the snapshot boundary, at or
    /// above `last_index`, or otherwise has no retained successor.
    fn entries_after(&self, from: LogIndex, limit: usize) -> Vec<LogEntry>;

    /// Verifies the entry at `prev_index` has `prev_term` and appends entries
    /// starting at `prev_index + 1`.
    ///
    /// A conflicting entry above `commit_index` truncates the existing suffix
    /// from that point. A prefix mismatch, a non-contiguous batch, an overflow,
    /// or a conflict at or below `commit_index` returns
    /// [`AppendOutcome::Rejected`] without modifying the log.
    fn append_entries(
        &self,
        prev_index: LogIndex,
        prev_term: Term,
        entries: Vec<LogEntry>,
    ) -> AppendOutcome;

    /// Discards entries with index greater than `index`.
    ///
    /// Used only for an uncommitted conflicting suffix. Refuses to remove an
    /// entry at or below `commit_index`.
    fn truncate_after(&self, index: LogIndex) -> Result<(), LogError>;

    /// The highest committed index.
    fn commit_index(&self) -> LogIndex;

    /// Advances the commit index monotonically. A lower index or an index above
    /// `last_index` is ignored.
    fn advance_commit(&self, index: LogIndex);

    /// The highest applied index.
    fn last_applied(&self) -> LogIndex;

    /// Advances the applied cursor monotonically. A lower index or an index above
    /// `commit_index` is ignored.
    fn advance_applied(&self, index: LogIndex);

    /// The latest stored snapshot, if any.
    fn snapshot(&self) -> Option<LogSnapshot>;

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
            .map_or_default(|snapshot| snapshot.last_included_index)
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
            .unwrap_or_default()
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index.is_none() {
            return Some(Term::default());
        }
        let base = self.base();

        if let Some(snapshot) = &self.snapshot
            && index <= base
        {
            return (index == base).then_some(snapshot.last_included_term);
        }
        if index > self.last_index() {
            return None;
        }
        let position = usize::try_from(index.distance_from(base)?.checked_sub(1)?).ok()?;
        self.entries.get(position).map(|entry| entry.term)
    }

    fn entry(&self, index: LogIndex) -> Option<&LogEntry> {
        let base = self.base();
        if index.is_none()
            || index > self.last_index()
            || (index <= base && self.snapshot.is_some())
        {
            return None;
        }
        let position = usize::try_from(index.distance_from(base)?.checked_sub(1)?).ok()?;
        self.entries.get(position)
    }

    fn prefix_conflict(&self, prev_index: LogIndex, prev_term: Term) -> Option<(LogIndex, Term)> {
        if let Some(snapshot) = &self.snapshot
            && prev_index < snapshot.last_included_index
        {
            return Some((snapshot.last_included_index, snapshot.last_included_term));
        }
        if prev_index.is_none() {
            return (prev_term != Term::default()).then_some(Default::default());
        }
        if prev_index > self.last_index() {
            return Some((self.last_index(), self.last_term()));
        }
        let Some(local_term) = self.term_at(prev_index) else {
            return Some((self.last_index(), self.last_term()));
        };
        (local_term != prev_term).then_some((prev_index, local_term))
    }

    /// Checks that the incoming batch is consecutive after `prev_index`, and
    /// returns the last index covered by the matched prefix and the batch.
    fn validate_entries(prev_index: LogIndex, entries: &[LogEntry]) -> Option<LogIndex> {
        let mut expected = prev_index;
        for entry in entries {
            expected = expected.next()?;
            if entry.index != expected {
                return None;
            }
        }
        Some(expected)
    }

    /// Plans the suffix replacement without mutating the log.
    fn merge_plan(&self, prev_index: LogIndex, entries: &[LogEntry]) -> MergePlan {
        let start = self
            .entries
            .partition_point(|entry| entry.index <= prev_index);
        let overlap = entries.len().min(self.entries.len() - start);

        for position in 0..overlap {
            if self.entries[start + position].term == entries[position].term {
                continue;
            }
            let index = entries[position].index;
            if index <= self.commit_index {
                return MergePlan::Reject {
                    conflict_index: index,
                    conflict_term: self.entries[start + position].term,
                };
            }
            return MergePlan::Apply {
                append_from: position,
                truncate_to: Some(start + position),
            };
        }

        MergePlan::Apply {
            append_from: overlap,
            truncate_to: None,
        }
    }

    fn apply_merge(
        &mut self,
        append_from: usize,
        truncate_to: Option<usize>,
        entries: Vec<LogEntry>,
    ) {
        if let Some(keep) = truncate_to {
            self.entries.truncate(keep);
            self.entries.shrink_to_fit();
        }
        self.entries.extend(entries.into_iter().skip(append_from));
    }

    fn append_entries(
        &mut self,
        prev_index: LogIndex,
        prev_term: Term,
        entries: Vec<LogEntry>,
    ) -> AppendOutcome {
        if let Some((conflict_index, conflict_term)) = self.prefix_conflict(prev_index, prev_term) {
            return AppendOutcome::Rejected {
                conflict_index,
                conflict_term,
            };
        }

        let Some(last_matched_index) = Self::validate_entries(prev_index, &entries) else {
            return AppendOutcome::Rejected {
                conflict_index: prev_index,
                conflict_term: prev_term,
            };
        };
        match self.merge_plan(prev_index, &entries) {
            MergePlan::Apply {
                append_from,
                truncate_to,
            } => {
                self.apply_merge(append_from, truncate_to, entries);
                AppendOutcome::Accepted { last_matched_index }
            }
            MergePlan::Reject {
                conflict_index,
                conflict_term,
            } => AppendOutcome::Rejected {
                conflict_index,
                conflict_term,
            },
        }
    }
}

enum MergePlan {
    /// Position in the incoming batch from which entries are appended, and the
    /// length to truncate the retained suffix to before appending.
    Apply {
        append_from: usize,
        truncate_to: Option<usize>,
    },
    /// The conflict is at or below the commit index and must not be truncated.
    Reject {
        conflict_index: LogIndex,
        conflict_term: Term,
    },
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
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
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
        let index = state.last_index().next().ok_or(LogError::IndexOverflow {
            index: state.last_index(),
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

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        self.lock_state().term_at(index)
    }

    fn entry(&self, index: LogIndex) -> Option<LogEntry> {
        self.lock_state().entry(index).cloned()
    }

    fn entries_after(&self, from: LogIndex, limit: usize) -> Vec<LogEntry> {
        let state = self.lock_state();
        if from < state.base() {
            return Vec::new();
        }
        let start = state.entries.partition_point(|entry| entry.index <= from);
        state.entries[start..].iter().take(limit).cloned().collect()
    }

    fn append_entries(
        &self,
        prev_index: LogIndex,
        prev_term: Term,
        entries: Vec<LogEntry>,
    ) -> AppendOutcome {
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

    fn advance_commit(&self, index: LogIndex) {
        let mut state = self.lock_state();
        if index > state.commit_index && index <= state.last_index() {
            state.commit_index = index;
        }
    }

    fn last_applied(&self) -> LogIndex {
        self.lock_state().last_applied
    }

    fn advance_applied(&self, index: LogIndex) {
        let mut state = self.lock_state();
        // last_applied < index <= commit_index
        if state.last_applied < index && index <= state.commit_index {
            state.last_applied = index;
        }
    }

    fn snapshot(&self) -> Option<LogSnapshot> {
        self.lock_state().snapshot.clone()
    }

    fn compact(&self, snapshot: LogSnapshot) -> Result<(), LogError> {
        let mut state = self.lock_state();
        let current_snapshot_index = state
            .snapshot
            .as_ref()
            .map_or_default(|current| current.last_included_index);
        if snapshot.last_included_index < current_snapshot_index {
            return Err(LogError::StaleSnapshot {
                snapshot_index: snapshot.last_included_index,
                current_snapshot_index,
            });
        }
        if snapshot.last_included_index > state.last_applied {
            return Err(LogError::SnapshotAheadOfApplied {
                snapshot_index: snapshot.last_included_index,
                last_applied: state.last_applied,
            });
        }
        match state.term_at(snapshot.last_included_index) {
            Some(term) if term == snapshot.last_included_term => {}
            Some(term) => {
                return Err(LogError::SnapshotTermMismatch {
                    index: snapshot.last_included_index,
                    snapshot_term: snapshot.last_included_term,
                    log_term: term,
                });
            }
            None => {
                return Err(LogError::MissingEntry {
                    index: snapshot.last_included_index,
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
        if snapshot.last_included_index < state.commit_index {
            return Err(LogError::SnapshotBehindCommit {
                snapshot_index: snapshot.last_included_index,
                commit_index: state.commit_index,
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
