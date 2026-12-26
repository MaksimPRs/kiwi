//! The reference in-memory materialized state machine.

use chrono::Utc;
use rafty::storage::{InMemoryStorage, Storage, StorageError};
use rafty::transport::model::Key;
use rafty::transport::model::command::{Command, Payload};

fn key(value: &str) -> Key {
    Key::new(value)
}

fn set(key: &str, value: &str) -> Command {
    Command::Set(Key::new(key), Payload::String(value.into()), Utc::now())
}

fn delete(key: &str) -> Command {
    Command::Delete(Key::new(key), Utc::now())
}

#[test]
fn set_and_delete_apply_to_the_materialized_state() {
    let storage = InMemoryStorage::default();

    storage.apply(&set("greeting", "hello")).unwrap();
    assert_eq!(
        storage.get(key("greeting")).unwrap(),
        Some(Payload::String("hello".into()))
    );

    storage.apply(&set("greeting", "world")).unwrap();
    assert_eq!(
        storage.get(key("greeting")).unwrap(),
        Some(Payload::String("world".into()))
    );

    storage.apply(&delete("greeting")).unwrap();
    assert_eq!(storage.get(key("greeting")).unwrap(), None);
}

#[test]
fn snapshot_and_restore_round_trip_the_whole_state() {
    let source = InMemoryStorage::default();
    source.apply(&set("alpha", "one")).unwrap();
    source.apply(&set("beta", "two")).unwrap();
    let snapshot = source.snapshot().unwrap();

    let target = InMemoryStorage::default();
    target.apply(&set("stale", "gone")).unwrap();
    target.restore(&snapshot).unwrap();

    assert_eq!(
        target.get(key("alpha")).unwrap(),
        Some(Payload::String("one".into()))
    );
    assert_eq!(
        target.get(key("beta")).unwrap(),
        Some(Payload::String("two".into()))
    );
    assert_eq!(
        target.get(key("stale")).unwrap(),
        None,
        "restore must replace the whole state, not merge into it"
    );
}

#[test]
fn restore_from_an_emptier_snapshot_replaces_the_current_state() {
    let derived = InMemoryStorage::default();
    derived.apply(&set("only", "this")).unwrap();
    let empty = InMemoryStorage::default().snapshot().unwrap();

    derived.restore(&empty).unwrap();

    assert_eq!(derived.get(key("only")).unwrap(), None);
}

#[test]
fn get_and_update_are_rejected_as_storage_commands() {
    let storage = InMemoryStorage::default();

    let get_error = storage
        .apply(&Command::Get(Key::new("greeting")))
        .unwrap_err();
    assert!(matches!(
        &get_error,
        StorageError::UnsupportedCommand { command: "Get" }
    ));
    assert!(get_error.to_string().contains("Get"));

    let update_error = storage
        .apply(&Command::Update(Key::new("greeting"), Utc::now()))
        .unwrap_err();
    assert!(matches!(
        update_error,
        StorageError::UnsupportedCommand { command: "Update" }
    ));
}

#[test]
fn the_internal_noop_leaves_the_materialized_state_and_snapshot_unchanged() {
    let storage = InMemoryStorage::default();
    storage.apply(&set("kept", "value")).unwrap();
    let before = storage.snapshot().unwrap();

    storage.apply(&Command::Noop).unwrap();
    storage.apply(&Command::Noop).unwrap();

    assert_eq!(
        storage.get(key("kept")).unwrap(),
        Some(Payload::String("value".into()))
    );
    assert_eq!(
        storage.snapshot().unwrap(),
        before,
        "applying a no-op must not perturb the opaque snapshot bytes"
    );
}

#[test]
fn a_corrupt_snapshot_is_reported_as_a_typed_error() {
    let storage = InMemoryStorage::default();
    let error = storage.restore(b"not a snapshot").unwrap_err();
    assert!(matches!(error, StorageError::InvalidSnapshot(_)));
}

#[test]
fn a_failed_restore_leaves_the_materialized_state_intact() {
    let storage = InMemoryStorage::default();
    storage.apply(&set("kept", "value")).unwrap();

    let error = storage.restore(b"not a snapshot").unwrap_err();

    assert!(matches!(error, StorageError::InvalidSnapshot(_)));
    assert_eq!(
        storage.get(key("kept")).unwrap(),
        Some(Payload::String("value".into())),
        "an invalid snapshot must not replace the current state"
    );
}
