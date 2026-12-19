//! Indexed/term log, commit/apply cursors, snapshots, and compaction.

use chrono::Utc;
use rafty::log::{AppendOutcome, CommandLog, InMemoryCommandLog, LogEntry, LogError, LogSnapshot};
use rafty::transport::model::Key;
use rafty::transport::model::command::{Command, Payload};

fn set(key: &str, value: i64) -> Command {
    Command::Set(Key::new(key), Payload::Integer(value), Utc::now())
}

fn entry(index: u64, term: u64, value: i64) -> LogEntry {
    LogEntry {
        index,
        term,
        command: set("k", value),
    }
}

fn log_with_entries(terms: &[u64]) -> InMemoryCommandLog {
    let log = InMemoryCommandLog::default();
    for (position, &term) in terms.iter().enumerate() {
        log.append(term, set("k", position as i64)).unwrap();
    }
    log
}

#[test]
fn append_assigns_contiguous_indices_and_preserves_entries() {
    let log = InMemoryCommandLog::default();
    let first = set("a", 1);
    let second = set("b", 2);

    assert_eq!(log.append(1, first.clone()).unwrap(), 1);
    assert_eq!(log.append(2, second.clone()).unwrap(), 2);

    assert_eq!(log.last_index(), 2);
    assert_eq!(log.last_term(), 2);
    assert_eq!(log.term_at(0).unwrap(), Some(0));
    assert_eq!(log.term_at(1).unwrap(), Some(1));
    assert_eq!(log.term_at(2).unwrap(), Some(2));
    assert_eq!(log.term_at(3).unwrap(), None);

    let stored = log.entry(1).unwrap().unwrap();
    assert_eq!(stored.index, 1);
    assert_eq!(stored.term, 1);
    assert_eq!(stored.command, first);
    assert_eq!(log.entry(2).unwrap().unwrap().command, second);
    assert_eq!(log.entry(0).unwrap(), None);
    assert_eq!(log.entry(3).unwrap(), None);
}

#[test]
fn term_at_handles_the_snapshot_boundary_and_compacted_indices() {
    let log = log_with_entries(&[1, 1, 2, 2, 3]);
    log.advance_commit(5).unwrap();
    log.advance_applied(5).unwrap();
    log.compact(LogSnapshot {
        last_included_index: 3,
        last_included_term: 2,
        data: vec![1, 2, 3],
    })
    .unwrap();

    assert_eq!(log.term_at(0).unwrap(), Some(0));
    assert_eq!(
        log.term_at(1).unwrap(),
        None,
        "an index below the snapshot is compacted"
    );
    assert_eq!(log.term_at(2).unwrap(), None);
    assert_eq!(log.term_at(3).unwrap(), Some(2));
    assert_eq!(log.term_at(4).unwrap(), Some(2));
    assert_eq!(log.term_at(5).unwrap(), Some(3));
    assert_eq!(log.term_at(6).unwrap(), None);

    assert_eq!(
        log.entry(3).unwrap(),
        None,
        "the snapshot boundary is not a retained entry"
    );
    assert_eq!(log.entry(4).unwrap().unwrap().term, 2);
    assert!(
        log.entries_after(3, 10)
            .unwrap()
            .iter()
            .all(|e| e.index > 3)
    );
    assert!(matches!(
        log.entries_after(2, 10),
        Err(LogError::UnavailableIndex { index: 2 })
    ));
}

#[test]
fn append_entries_accepts_a_matching_prefix() {
    let log = log_with_entries(&[1, 2]);
    let existing = log.entry(2).unwrap().unwrap();
    let incoming = vec![existing.clone(), entry(3, 2, 33)];

    let outcome = log.append_entries(1, 1, incoming).unwrap();

    assert_eq!(
        outcome,
        AppendOutcome::Accepted {
            last_matched_index: 3
        }
    );
    assert_eq!(log.last_index(), 3);
    assert_eq!(log.entry(2).unwrap(), Some(existing));
    assert_eq!(log.entry(3).unwrap().unwrap().term, 2);

    let empty = log.append_entries(3, 2, Vec::new()).unwrap();
    assert_eq!(
        empty,
        AppendOutcome::Accepted {
            last_matched_index: 3
        }
    );
    assert_eq!(log.last_index(), 3);
}

#[test]
fn append_entries_rejects_a_mismatched_prefix_without_mutation() {
    let log = log_with_entries(&[1, 2]);
    log.advance_commit(1).unwrap();

    let outcome = log.append_entries(1, 9, vec![entry(2, 9, 99)]).unwrap();

    assert_eq!(
        outcome,
        AppendOutcome::Rejected {
            conflict_index: 1,
            conflict_term: 1,
        }
    );
    assert_eq!(log.last_index(), 2);
    assert_eq!(log.last_term(), 2);
    assert_eq!(log.entry(2).unwrap().unwrap().term, 2);
    assert_eq!(log.commit_index(), 1);

    let beyond = log.append_entries(5, 2, vec![entry(6, 2, 6)]).unwrap();
    assert_eq!(
        beyond,
        AppendOutcome::Rejected {
            conflict_index: 2,
            conflict_term: 2,
        }
    );
    assert_eq!(log.last_index(), 2);
}

#[test]
fn append_entries_truncates_an_uncommitted_conflicting_suffix() {
    let log = log_with_entries(&[1, 1, 1]);
    log.advance_commit(1).unwrap();

    let outcome = log
        .append_entries(1, 1, vec![entry(2, 2, 20), entry(3, 2, 30)])
        .unwrap();

    assert_eq!(
        outcome,
        AppendOutcome::Accepted {
            last_matched_index: 3
        }
    );
    assert_eq!(log.entry(1).unwrap().unwrap().term, 1);
    assert_eq!(log.entry(2).unwrap().unwrap().term, 2);
    assert_eq!(log.entry(3).unwrap().unwrap().term, 2);
    assert_eq!(log.commit_index(), 1);
}

#[test]
fn truncation_and_append_entries_refuse_to_remove_committed_entries() {
    let log = log_with_entries(&[1, 1, 1]);
    log.advance_commit(2).unwrap();

    let truncation = log.truncate_after(1).unwrap_err();
    assert!(matches!(
        truncation,
        LogError::CommittedTruncation {
            index: 1,
            commit_index: 2
        }
    ));
    assert_eq!(log.last_index(), 3, "a refused truncation changes nothing");

    log.truncate_after(2).unwrap();
    assert_eq!(log.last_index(), 2);
    assert_eq!(log.entry(2).unwrap().unwrap().term, 1);

    let conflict = log
        .append_entries(1, 1, vec![entry(2, 9, 99), entry(3, 9, 99)])
        .unwrap_err();
    assert!(matches!(
        conflict,
        LogError::CommittedTruncation {
            index: 2,
            commit_index: 2
        }
    ));
    assert_eq!(log.entry(2).unwrap().unwrap().term, 1);
    assert_eq!(log.last_index(), 2);
}

#[test]
fn advance_commit_and_advance_applied_are_monotonic_and_bounded() {
    let log = log_with_entries(&[1, 1, 1]);

    log.advance_commit(2).unwrap();
    assert!(log.advance_commit(1).is_err(), "commit must not decrease");
    assert!(log.advance_commit(4).is_err(), "commit cannot exceed last");
    assert_eq!(log.commit_index(), 2);

    assert!(
        log.advance_applied(3).is_err(),
        "applied cannot exceed commit"
    );
    log.advance_applied(2).unwrap();
    assert!(log.advance_applied(1).is_err(), "applied must not decrease");
    assert_eq!(log.last_applied(), 2);

    log.advance_commit(3).unwrap();
    log.advance_applied(3).unwrap();
    assert_eq!(log.commit_index(), 3);
    assert_eq!(log.last_applied(), 3);
}

#[test]
fn compact_drops_only_covered_entries_and_stores_the_snapshot() {
    let log = log_with_entries(&[1, 1, 2, 2, 3]);
    log.advance_commit(5).unwrap();
    log.advance_applied(5).unwrap();
    let snapshot = LogSnapshot {
        last_included_index: 3,
        last_included_term: 2,
        data: vec![7, 8, 9],
    };

    log.compact(snapshot.clone()).unwrap();

    assert_eq!(log.snapshot().unwrap(), Some(snapshot));
    assert_eq!(
        log.retained_len(),
        2,
        "entries at or below the snapshot are freed"
    );
    assert_eq!(log.last_index(), 5);
    assert_eq!(log.term_at(3).unwrap(), Some(2));
    let retained = log.entries_after(3, 10).unwrap();
    assert_eq!(
        retained.iter().map(|e| e.index).collect::<Vec<_>>(),
        vec![4, 5]
    );

    let invalid = log.compact(LogSnapshot {
        last_included_index: 4,
        last_included_term: 3,
        data: Vec::new(),
    });
    assert!(matches!(invalid, Err(LogError::InvalidMetadata { .. })));
    assert_eq!(
        log.retained_len(),
        2,
        "a failed compaction leaves the log intact"
    );
}

#[test]
fn install_snapshot_clears_the_log_and_sets_the_cursors() {
    let log = log_with_entries(&[1, 1, 1]);
    log.advance_commit(2).unwrap();
    log.advance_applied(1).unwrap();
    let snapshot = LogSnapshot {
        last_included_index: 5,
        last_included_term: 3,
        data: vec![1, 2, 3, 4, 5],
    };

    log.install_snapshot(snapshot.clone()).unwrap();

    assert_eq!(log.snapshot().unwrap(), Some(snapshot));
    assert_eq!(log.retained_len(), 0);
    assert_eq!(log.last_index(), 5);
    assert_eq!(log.last_term(), 3);
    assert_eq!(log.commit_index(), 5);
    assert_eq!(log.last_applied(), 5);
    assert_eq!(log.term_at(5).unwrap(), Some(3));
    assert_eq!(log.entry(5).unwrap(), None);
    assert!(log.entries_after(5, 10).unwrap().is_empty());

    let older = log.install_snapshot(LogSnapshot {
        last_included_index: 4,
        last_included_term: 2,
        data: Vec::new(),
    });
    assert!(matches!(older, Err(LogError::InvalidMetadata { .. })));
}

#[test]
fn append_entries_rejects_non_contiguous_entries() {
    let log = InMemoryCommandLog::default();

    let error = log.append_entries(0, 0, vec![entry(2, 1, 1)]).unwrap_err();
    assert!(matches!(
        error,
        LogError::NonContiguousEntries {
            expected: 1,
            actual: 2
        }
    ));
    assert_eq!(log.last_index(), 0);
}

#[test]
fn append_entries_reports_the_snapshot_boundary_as_conflict_hint() {
    let log = log_with_entries(&[1, 1, 2, 2, 3]);
    log.advance_commit(5).unwrap();
    log.advance_applied(5).unwrap();
    log.compact(LogSnapshot {
        last_included_index: 3,
        last_included_term: 2,
        data: vec![1, 2, 3],
    })
    .unwrap();

    let behind = log.append_entries(2, 2, vec![entry(3, 2, 30)]).unwrap();
    assert_eq!(
        behind,
        AppendOutcome::Rejected {
            conflict_index: 3,
            conflict_term: 2,
        },
        "a follower behind the snapshot boundary is told where to retry"
    );
    assert_eq!(log.last_index(), 5, "a rejection does not modify the log");
    assert_eq!(log.retained_len(), 2);

    let wrong_boundary_term = log.append_entries(3, 9, Vec::new()).unwrap();
    assert_eq!(
        wrong_boundary_term,
        AppendOutcome::Rejected {
            conflict_index: 3,
            conflict_term: 2,
        },
        "a mismatched term at the boundary reports the snapshot term"
    );
    assert_eq!(log.retained_len(), 2);
}

#[test]
fn compact_refuses_snapshots_ahead_of_applied_or_behind_the_stored_one() {
    let log = log_with_entries(&[1, 1, 2, 2, 3]);
    log.advance_commit(3).unwrap();
    log.advance_applied(3).unwrap();

    let ahead_of_applied = log.compact(LogSnapshot {
        last_included_index: 4,
        last_included_term: 2,
        data: Vec::new(),
    });
    assert!(matches!(
        ahead_of_applied,
        Err(LogError::InvalidMetadata { .. })
    ));
    assert_eq!(log.snapshot().unwrap(), None);
    assert_eq!(
        log.retained_len(),
        5,
        "a refused compaction leaves the log intact"
    );

    let snapshot = LogSnapshot {
        last_included_index: 3,
        last_included_term: 2,
        data: vec![1, 2, 3],
    };
    log.compact(snapshot.clone()).unwrap();
    assert_eq!(log.snapshot().unwrap(), Some(snapshot));
    assert_eq!(log.retained_len(), 2);

    let behind_the_stored_snapshot = log.compact(LogSnapshot {
        last_included_index: 2,
        last_included_term: 1,
        data: Vec::new(),
    });
    assert!(matches!(
        behind_the_stored_snapshot,
        Err(LogError::InvalidMetadata { .. })
    ));
    assert_eq!(log.retained_len(), 2);
    assert_eq!(
        log.snapshot().unwrap().unwrap().last_included_index,
        3,
        "a stale compaction must not replace the stored snapshot"
    );
}

#[test]
fn install_snapshot_refuses_a_snapshot_below_the_commit_index() {
    let log = log_with_entries(&[1, 1, 1]);
    log.advance_commit(2).unwrap();
    log.advance_applied(1).unwrap();

    let stale = log.install_snapshot(LogSnapshot {
        last_included_index: 1,
        last_included_term: 1,
        data: Vec::new(),
    });
    assert!(matches!(stale, Err(LogError::InvalidMetadata { .. })));
    assert_eq!(log.snapshot().unwrap(), None);
    assert_eq!(
        log.last_index(),
        3,
        "a refused installation keeps the existing log"
    );
    assert_eq!(log.commit_index(), 2);
    assert_eq!(log.last_applied(), 1);

    let at_commit = LogSnapshot {
        last_included_index: 2,
        last_included_term: 1,
        data: vec![1, 2],
    };
    log.install_snapshot(at_commit.clone()).unwrap();

    assert_eq!(log.snapshot().unwrap(), Some(at_commit));
    assert_eq!(log.retained_len(), 0);
    assert_eq!(
        log.last_index(),
        2,
        "the suffix after the installed snapshot is discarded"
    );
    assert_eq!(log.last_term(), 1);
    assert_eq!(log.commit_index(), 2);
    assert_eq!(log.last_applied(), 2);
    assert_eq!(log.term_at(0).unwrap(), Some(0));
    assert_eq!(
        log.term_at(1).unwrap(),
        None,
        "compacted below the snapshot"
    );
    assert_eq!(log.term_at(2).unwrap(), Some(1));
    assert_eq!(log.term_at(3).unwrap(), None);
    assert_eq!(log.entry(2).unwrap(), None);
    assert_eq!(log.entry(3).unwrap(), None);
}
