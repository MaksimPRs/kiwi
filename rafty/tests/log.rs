//! Indexed/term log, commit/apply cursors, snapshots, and compaction.

use chrono::Utc;
use rafty::log::{AppendOutcome, CommandLog, InMemoryCommandLog, LogEntry, LogError, LogSnapshot};
use rafty::transport::model::command::{Command, CommandType, Payload};
use rafty::transport::model::{Key, LogIndex, Term};

fn set(key: &str, value: i64) -> Command {
    Command::Set(Key::new(key), Payload::Integer(value), Utc::now())
}

fn index(value: u64) -> LogIndex {
    LogIndex::new(value)
}

fn term(value: u64) -> Term {
    Term::new(value)
}

fn entry(index_value: u64, term_value: u64, value: i64) -> LogEntry {
    LogEntry {
        index: index(index_value),
        term: term(term_value),
        command: set("k", value),
    }
}

fn log_with_entries(terms: &[u64]) -> InMemoryCommandLog {
    let log = InMemoryCommandLog::default();
    for (position, &term_value) in terms.iter().enumerate() {
        log.append(term(term_value), set("k", position as i64))
            .unwrap();
    }
    log
}

#[test]
fn log_index_and_term_boundaries_use_explicit_constructors_and_the_numeric_wire_form() {
    let position = LogIndex::new(7);

    assert_eq!(position.as_u64(), 7);
    assert!(!position.is_none());
    assert_eq!(position, index(7));
    assert_eq!(LogIndex::new(0).as_u64(), 0);
    assert!(LogIndex::new(0).is_none());
    assert_eq!(LogIndex::default(), index(0));
    assert!(LogIndex::default().is_none());
    assert_eq!(LogIndex::default().as_u64(), 0);
    assert_eq!(LogIndex::default().next(), Some(index(1)));
    assert_eq!(position.next(), Some(index(8)));
    assert_eq!(index(u64::MAX).next(), None);
    assert_eq!(position.checked_sub(3), Some(index(4)));
    assert_eq!(position.checked_sub(7), Some(index(0)));
    assert!(position.checked_sub(8).is_none());
    assert_eq!(position.distance_from(index(3)), Some(4));
    assert_eq!(position.distance_from(position), Some(0));
    assert!(position.distance_from(index(8)).is_none());

    assert_eq!(Term::new(7).get(), 7);
    assert_eq!(Term::default(), term(0));
    assert_eq!(Term::default().get(), 0);

    assert_eq!(serde_json::to_string(&LogIndex::default()).unwrap(), "0");
    assert_eq!(serde_json::to_string(&position).unwrap(), "7");
    assert_eq!(serde_json::to_string(&Term::new(4)).unwrap(), "4");
    assert_eq!(
        serde_json::to_string(&Some(LogIndex::default())).unwrap(),
        "0"
    );
    assert_eq!(
        serde_json::to_string(&Option::<LogIndex>::None).unwrap(),
        "null"
    );
    assert_eq!(
        serde_json::from_str::<LogIndex>("0").unwrap(),
        LogIndex::default()
    );
    assert_eq!(serde_json::from_str::<LogIndex>("7").unwrap(), position);
    assert_eq!(serde_json::from_str::<Term>("4").unwrap(), term(4));
    assert_eq!(
        serde_json::from_str::<Option<LogIndex>>("null").unwrap(),
        None
    );

    let snapshot = LogSnapshot {
        last_included_index: position,
        last_included_term: term(3),
        data: vec![1, 2, 3].into(),
    };
    let encoded = serde_json::to_string(&snapshot).unwrap();
    assert_eq!(
        serde_json::from_str::<LogSnapshot>(&encoded).unwrap(),
        snapshot
    );
}

#[test]
fn a_noop_entry_is_serializable_and_uses_the_normal_log_cursors_and_compaction() {
    let log = InMemoryCommandLog::default();
    let noop = Command::Noop;
    assert!(matches!(noop.get_type(), CommandType::Internal));
    let encoded = serde_json::to_string(&noop).unwrap();
    assert_eq!(serde_json::from_str::<Command>(&encoded).unwrap(), noop);

    let command = set("k", 7);
    assert_eq!(log.append(term(1), noop.clone()).unwrap(), index(1));
    assert_eq!(log.append(term(2), command.clone()).unwrap(), index(2));
    assert_eq!(log.entry(index(1)).unwrap().command, noop);
    assert_eq!(log.commit_index(), index(0));
    assert_eq!(log.last_applied(), index(0));

    log.advance_commit(index(2));
    log.advance_applied(index(2));
    assert_eq!(log.commit_index(), index(2));
    assert_eq!(log.last_applied(), index(2));
    log.compact(LogSnapshot {
        last_included_index: index(1),
        last_included_term: term(1),
        data: vec![7].into(),
    })
    .unwrap();
    assert_eq!(log.last_index(), index(2));
    assert_eq!(log.retained_len(), 1);
    assert!(log.entry(index(1)).is_none());
    assert_eq!(log.term_at(index(1)), Some(term(1)));
    assert_eq!(log.entries_after(index(1), 10).len(), 1);
    assert_eq!(log.entry(index(2)).unwrap().command, command);

    log.install_snapshot(LogSnapshot {
        last_included_index: index(2),
        last_included_term: term(2),
        data: vec![8].into(),
    })
    .unwrap();
    assert_eq!(log.last_index(), index(2));
    assert_eq!(log.last_term(), term(2));
    assert_eq!(log.commit_index(), index(2));
    assert_eq!(log.last_applied(), index(2));
}

#[test]
fn append_overflow_is_typed_and_an_overflowing_batch_is_rejected() {
    let log = InMemoryCommandLog::default();
    let maximum = index(u64::MAX);
    log.install_snapshot(LogSnapshot {
        last_included_index: index(u64::MAX - 1),
        last_included_term: term(1),
        data: Vec::new().into(),
    })
    .unwrap();

    assert_eq!(
        log.append_entries(index(u64::MAX - 1), term(1), vec![entry(u64::MAX, 2, 10)],),
        AppendOutcome::Accepted {
            last_matched_index: maximum
        }
    );
    assert_eq!(log.last_index(), maximum);
    assert_eq!(log.last_term(), term(2));

    assert!(matches!(
        log.append(term(3), set("k", 11)),
        Err(LogError::IndexOverflow { index }) if index == maximum
    ));
    assert_eq!(
        log.append_entries(maximum, term(2), vec![entry(u64::MAX, 3, 12)]),
        AppendOutcome::Rejected {
            conflict_index: maximum,
            conflict_term: term(2),
        }
    );
    assert_eq!(log.last_index(), maximum);
    assert_eq!(log.last_term(), term(2));
    assert_eq!(
        log.append_entries(maximum, term(2), Vec::new()),
        AppendOutcome::Accepted {
            last_matched_index: maximum
        },
        "an empty batch needs no next index"
    );
}

#[test]
fn append_assigns_contiguous_indices_and_preserves_entries() {
    let log = InMemoryCommandLog::default();
    let first = set("a", 1);
    let second = set("b", 2);

    assert_eq!(log.append(term(1), first.clone()).unwrap(), index(1));
    assert_eq!(log.append(term(2), second.clone()).unwrap(), index(2));

    assert_eq!(log.last_index(), index(2));
    assert_eq!(log.last_term(), term(2));
    assert_eq!(log.term_at(index(0)), Some(Term::default()));
    assert_eq!(log.term_at(index(1)), Some(term(1)));
    assert_eq!(log.term_at(index(2)), Some(term(2)));
    assert_eq!(log.term_at(index(3)), None);

    let stored = log.entry(index(1)).unwrap();
    assert_eq!(stored.index, index(1));
    assert_eq!(stored.term, term(1));
    assert_eq!(stored.command, first);
    assert_eq!(log.entry(index(2)).unwrap().command, second);
    assert_eq!(log.entry(index(0)), None);
    assert_eq!(log.entry(index(3)), None);
}

#[test]
fn term_at_handles_the_snapshot_boundary_and_compacted_indices() {
    let log = log_with_entries(&[1, 1, 2, 2, 3]);
    log.advance_commit(index(5));
    log.advance_applied(index(5));
    log.compact(LogSnapshot {
        last_included_index: index(3),
        last_included_term: term(2),
        data: vec![1, 2, 3].into(),
    })
    .unwrap();

    assert_eq!(log.term_at(index(0)), Some(Term::default()));
    assert_eq!(
        log.term_at(index(1)),
        None,
        "an index below the snapshot is compacted"
    );
    assert_eq!(log.term_at(index(2)), None);
    assert_eq!(log.term_at(index(3)), Some(term(2)));
    assert_eq!(log.term_at(index(4)), Some(term(2)));
    assert_eq!(log.term_at(index(5)), Some(term(3)));
    assert_eq!(log.term_at(index(6)), None);

    assert_eq!(
        log.entry(index(3)),
        None,
        "the snapshot boundary is not a retained entry"
    );
    assert_eq!(log.entry(index(4)).unwrap().term, term(2));
    assert!(
        log.entries_after(index(3), 10)
            .iter()
            .all(|e| e.index > index(3))
    );
    assert!(
        log.entries_after(index(2), 10).is_empty(),
        "the caller handles an unavailable start as an empty batch"
    );
    assert!(
        log.entries_after(index(6), 10).is_empty(),
        "there is no retained successor past the last index"
    );
}

#[test]
fn append_entries_accepts_a_matching_prefix() {
    let log = log_with_entries(&[1, 2]);
    let existing = log.entry(index(2)).unwrap();
    let incoming = vec![existing.clone(), entry(3, 2, 33)];

    let outcome = log.append_entries(index(1), term(1), incoming);

    assert_eq!(
        outcome,
        AppendOutcome::Accepted {
            last_matched_index: index(3)
        }
    );
    assert_eq!(log.last_index(), index(3));
    assert_eq!(log.entry(index(2)), Some(existing));
    assert_eq!(log.entry(index(3)).unwrap().term, term(2));

    let empty = log.append_entries(index(3), term(2), Vec::new());
    assert_eq!(
        empty,
        AppendOutcome::Accepted {
            last_matched_index: index(3)
        }
    );
    assert_eq!(log.last_index(), index(3));
}

#[test]
fn append_entries_rejects_a_mismatched_prefix_without_mutation() {
    let log = log_with_entries(&[1, 2]);
    log.advance_commit(index(1));

    let outcome = log.append_entries(index(1), term(9), vec![entry(2, 9, 99)]);

    assert_eq!(
        outcome,
        AppendOutcome::Rejected {
            conflict_index: index(1),
            conflict_term: term(1),
        }
    );
    assert_eq!(log.last_index(), index(2));
    assert_eq!(log.last_term(), term(2));
    assert_eq!(log.entry(index(2)).unwrap().term, term(2));
    assert_eq!(log.commit_index(), index(1));

    let beyond = log.append_entries(index(5), term(2), vec![entry(6, 2, 6)]);
    assert_eq!(
        beyond,
        AppendOutcome::Rejected {
            conflict_index: index(2),
            conflict_term: term(2),
        }
    );
    assert_eq!(log.last_index(), index(2));
}

#[test]
fn append_entries_truncates_an_uncommitted_conflicting_suffix() {
    let log = log_with_entries(&[1, 1, 1]);
    log.advance_commit(index(1));

    let outcome = log.append_entries(index(1), term(1), vec![entry(2, 2, 20), entry(3, 2, 30)]);

    assert_eq!(
        outcome,
        AppendOutcome::Accepted {
            last_matched_index: index(3)
        }
    );
    assert_eq!(log.entry(index(1)).unwrap().term, term(1));
    assert_eq!(log.entry(index(2)).unwrap().term, term(2));
    assert_eq!(log.entry(index(3)).unwrap().term, term(2));
    assert_eq!(log.commit_index(), index(1));
}

#[test]
fn truncation_and_append_entries_refuse_to_remove_committed_entries() {
    let log = log_with_entries(&[1, 1, 1]);
    log.advance_commit(index(2));

    let truncation = log.truncate_after(index(1)).unwrap_err();
    assert!(matches!(
        truncation,
        LogError::CommittedTruncation {
            index: truncated,
            commit_index,
        } if truncated.as_u64() == 1 && commit_index.as_u64() == 2
    ));
    assert_eq!(
        log.last_index(),
        index(3),
        "a refused truncation changes nothing"
    );

    log.truncate_after(index(2)).unwrap();
    assert_eq!(log.last_index(), index(2));
    assert_eq!(log.entry(index(2)).unwrap().term, term(1));

    let conflict = log.append_entries(index(1), term(1), vec![entry(2, 9, 99), entry(3, 9, 99)]);
    assert_eq!(
        conflict,
        AppendOutcome::Rejected {
            conflict_index: index(2),
            conflict_term: term(1),
        },
        "a committed conflict is reported without changing the log"
    );
    assert_eq!(log.entry(index(2)).unwrap().term, term(1));
    assert_eq!(log.last_index(), index(2));

    let below_commit =
        log.append_entries(LogIndex::default(), Term::default(), vec![entry(1, 9, 99)]);
    assert_eq!(
        below_commit,
        AppendOutcome::Rejected {
            conflict_index: index(1),
            conflict_term: term(1),
        }
    );
    assert_eq!(log.entry(index(1)).unwrap().term, term(1));
    assert_eq!(log.entry(index(2)).unwrap().term, term(1));
}

#[test]
fn advance_commit_and_advance_applied_ignore_invalid_requests() {
    let log = log_with_entries(&[1, 1, 1]);

    log.advance_commit(index(2));
    log.advance_commit(index(1));
    assert_eq!(log.commit_index(), index(2), "commit must not decrease");
    log.advance_commit(index(4));
    assert_eq!(log.commit_index(), index(2), "commit cannot exceed last");
    assert_eq!(log.commit_index(), index(2));

    log.advance_applied(index(3));
    assert_eq!(
        log.last_applied(),
        LogIndex::default(),
        "applied cannot exceed commit"
    );
    log.advance_applied(index(2));
    log.advance_applied(index(1));
    assert_eq!(log.last_applied(), index(2), "applied must not decrease");
    assert_eq!(log.last_applied(), index(2));

    log.advance_commit(index(3));
    log.advance_applied(index(3));
    assert_eq!(log.commit_index(), index(3));
    assert_eq!(log.last_applied(), index(3));
}

#[test]
fn compact_drops_only_covered_entries_and_stores_the_snapshot() {
    let log = log_with_entries(&[1, 1, 2, 2, 3]);
    log.advance_commit(index(5));
    log.advance_applied(index(5));
    let snapshot = LogSnapshot {
        last_included_index: index(3),
        last_included_term: term(2),
        data: vec![7, 8, 9].into(),
    };

    log.compact(snapshot.clone()).unwrap();

    assert_eq!(log.snapshot(), Some(snapshot));
    assert_eq!(
        log.retained_len(),
        2,
        "entries at or below the snapshot are freed"
    );
    assert_eq!(log.last_index(), index(5));
    assert_eq!(log.term_at(index(3)), Some(term(2)));
    let retained = log.entries_after(index(3), 10);
    assert_eq!(
        retained.iter().map(|e| e.index).collect::<Vec<_>>(),
        vec![index(4), index(5)]
    );

    let invalid = log.compact(LogSnapshot {
        last_included_index: index(4),
        last_included_term: term(3),
        data: Vec::new().into(),
    });
    assert!(matches!(
        invalid,
        Err(LogError::SnapshotTermMismatch {
            index,
            snapshot_term,
            log_term,
        }) if index.as_u64() == 4 && snapshot_term.get() == 3 && log_term.get() == 2
    ));
    assert_eq!(
        log.retained_len(),
        2,
        "a failed compaction leaves the log intact"
    );
}

#[test]
fn install_snapshot_clears_the_log_and_sets_the_cursors() {
    let log = log_with_entries(&[1, 1, 1]);
    log.advance_commit(index(2));
    log.advance_applied(index(1));
    let snapshot = LogSnapshot {
        last_included_index: index(5),
        last_included_term: term(3),
        data: vec![1, 2, 3, 4, 5].into(),
    };

    log.install_snapshot(snapshot.clone()).unwrap();

    assert_eq!(log.snapshot(), Some(snapshot));
    assert_eq!(log.retained_len(), 0);
    assert_eq!(log.last_index(), index(5));
    assert_eq!(log.last_term(), term(3));
    assert_eq!(log.commit_index(), index(5));
    assert_eq!(log.last_applied(), index(5));
    assert_eq!(log.term_at(index(5)), Some(term(3)));
    assert_eq!(log.entry(index(5)), None);
    assert!(log.entries_after(index(5), 10).is_empty());

    let older = log.install_snapshot(LogSnapshot {
        last_included_index: index(4),
        last_included_term: term(2),
        data: Vec::new().into(),
    });
    assert!(matches!(
        older,
        Err(LogError::SnapshotBehindCommit {
            snapshot_index,
            commit_index,
        }) if snapshot_index.as_u64() == 4 && commit_index.as_u64() == 5
    ));
}

#[test]
fn append_entries_rejects_non_contiguous_entries_without_mutation() {
    let log = InMemoryCommandLog::default();

    let outcome = log.append_entries(LogIndex::default(), Term::default(), vec![entry(2, 1, 1)]);
    assert_eq!(
        outcome,
        AppendOutcome::Rejected {
            conflict_index: LogIndex::default(),
            conflict_term: Term::default(),
        }
    );
    assert_eq!(log.last_index(), LogIndex::default());

    let log = log_with_entries(&[1, 2]);
    let before = log.entry(index(2)).unwrap();
    let outcome = log.append_entries(index(1), term(1), vec![entry(2, 1, 20), entry(4, 1, 40)]);
    assert_eq!(
        outcome,
        AppendOutcome::Rejected {
            conflict_index: index(1),
            conflict_term: term(1),
        },
        "the reported hint is the matched prefix"
    );
    assert_eq!(log.last_index(), index(2));
    assert_eq!(log.last_term(), term(2));
    assert_eq!(log.entry(index(2)), Some(before));
}

#[test]
fn append_entries_reports_the_snapshot_boundary_as_conflict_hint() {
    let log = log_with_entries(&[1, 1, 2, 2, 3]);
    log.advance_commit(index(5));
    log.advance_applied(index(5));
    log.compact(LogSnapshot {
        last_included_index: index(3),
        last_included_term: term(2),
        data: vec![1, 2, 3].into(),
    })
    .unwrap();

    let behind = log.append_entries(index(2), term(2), vec![entry(3, 2, 30)]);
    assert_eq!(
        behind,
        AppendOutcome::Rejected {
            conflict_index: index(3),
            conflict_term: term(2),
        },
        "a follower behind the snapshot boundary is told where to retry"
    );
    assert_eq!(
        log.last_index(),
        index(5),
        "a rejection does not modify the log"
    );
    assert_eq!(log.retained_len(), 2);

    let wrong_boundary_term = log.append_entries(index(3), term(9), Vec::new());
    assert_eq!(
        wrong_boundary_term,
        AppendOutcome::Rejected {
            conflict_index: index(3),
            conflict_term: term(2),
        },
        "a mismatched term at the boundary reports the snapshot term"
    );
    assert_eq!(log.retained_len(), 2);
}

#[test]
fn compact_refuses_snapshots_ahead_of_applied_or_behind_the_stored_one() {
    let log = log_with_entries(&[1, 1, 2, 2, 3]);
    log.advance_commit(index(3));
    log.advance_applied(index(3));

    let ahead_of_applied = log.compact(LogSnapshot {
        last_included_index: index(4),
        last_included_term: term(2),
        data: Vec::new().into(),
    });
    assert!(matches!(
        ahead_of_applied,
        Err(LogError::SnapshotAheadOfApplied {
            snapshot_index,
            last_applied,
        }) if snapshot_index.as_u64() == 4 && last_applied.as_u64() == 3
    ));
    assert_eq!(log.snapshot(), None);
    assert_eq!(
        log.retained_len(),
        5,
        "a refused compaction leaves the log intact"
    );

    let snapshot = LogSnapshot {
        last_included_index: index(3),
        last_included_term: term(2),
        data: vec![1, 2, 3].into(),
    };
    log.compact(snapshot.clone()).unwrap();
    assert_eq!(log.snapshot(), Some(snapshot));
    assert_eq!(log.retained_len(), 2);

    let behind_the_stored_snapshot = log.compact(LogSnapshot {
        last_included_index: index(2),
        last_included_term: term(1),
        data: Vec::new().into(),
    });
    assert!(matches!(
        behind_the_stored_snapshot,
        Err(LogError::StaleSnapshot {
            snapshot_index,
            current_snapshot_index,
        }) if snapshot_index.as_u64() == 2 && current_snapshot_index.as_u64() == 3
    ));
    assert_eq!(log.retained_len(), 2);
    assert_eq!(
        log.snapshot().unwrap().last_included_index,
        index(3),
        "a stale compaction must not replace the stored snapshot"
    );
}

#[test]
fn install_snapshot_refuses_a_snapshot_below_the_commit_index() {
    let log = log_with_entries(&[1, 1, 1]);
    log.advance_commit(index(2));
    log.advance_applied(index(1));

    let stale = log.install_snapshot(LogSnapshot {
        last_included_index: index(1),
        last_included_term: term(1),
        data: Vec::new().into(),
    });
    assert!(matches!(
        stale,
        Err(LogError::SnapshotBehindCommit {
            snapshot_index,
            commit_index,
        }) if snapshot_index.as_u64() == 1 && commit_index.as_u64() == 2
    ));
    assert_eq!(log.snapshot(), None);
    assert_eq!(
        log.last_index(),
        index(3),
        "a refused installation keeps the existing log"
    );
    assert_eq!(log.commit_index(), index(2));
    assert_eq!(log.last_applied(), index(1));

    let at_commit = LogSnapshot {
        last_included_index: index(2),
        last_included_term: term(1),
        data: vec![1, 2].into(),
    };
    log.install_snapshot(at_commit.clone()).unwrap();

    assert_eq!(log.snapshot(), Some(at_commit));
    assert_eq!(log.retained_len(), 0);
    assert_eq!(
        log.last_index(),
        index(2),
        "the suffix after the installed snapshot is discarded"
    );
    assert_eq!(log.last_term(), term(1));
    assert_eq!(log.commit_index(), index(2));
    assert_eq!(log.last_applied(), index(2));
    assert_eq!(log.term_at(index(0)), Some(Term::default()));
    assert_eq!(log.term_at(index(1)), None, "compacted below the snapshot");
    assert_eq!(log.term_at(index(2)), Some(term(1)));
    assert_eq!(log.term_at(index(3)), None);
    assert_eq!(log.entry(index(2)), None);
    assert_eq!(log.entry(index(3)), None);
}
