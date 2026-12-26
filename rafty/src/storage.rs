//! The materialized state machine: applies committed commands and captures or
//! restores snapshots of the resulting key-value state.

use crate::transport::model::Key;
use crate::transport::model::command::{Command, Payload};
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};
use thiserror::Error;

/// A failure reported by a [`Storage`] implementation.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("storage operation failed: {0}")]
    Operation(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("command [{command}] cannot be applied to storage")]
    UnsupportedCommand { command: &'static str },
    #[error("storage snapshot is invalid: {0}")]
    InvalidSnapshot(#[source] serde_json::Error),
}

impl StorageError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Operation(error.into())
    }
}

/// The materialized state machine applied to by the Raft log.
///
/// `apply` handles `Set` and `Delete`; the internal leader-election `Noop`
/// leaves the state unchanged, `Get` is never applied, and reserved or
/// unsupported commands return a typed error. `snapshot` captures the whole
/// state as bytes and `restore` replaces it.
pub trait Storage: Debug + Send + Sync {
    /// Applies one committed command to the materialized state.
    fn apply(&self, command: &Command) -> Result<(), StorageError>;

    /// Returns the materialized value for `key`.
    fn get(&self, key: Key) -> Result<Option<Payload>, StorageError>;

    /// Captures the whole materialized state as opaque bytes.
    fn snapshot(&self) -> Result<Arc<[u8]>, StorageError>;

    /// Replaces the materialized state with `snapshot`.
    fn restore(&self, snapshot: &[u8]) -> Result<(), StorageError>;
}

pub type StorageValues = HashMap<Key, Payload>;

/// The reference in-memory [`Storage`] backed by a key-value map.
#[derive(Default)]
pub struct InMemoryStorage {
    values: Mutex<StorageValues>,
}

impl Debug for InMemoryStorage {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InMemoryStorage")
            .field("entries", &self.lock_values().len())
            .finish()
    }
}

impl InMemoryStorage {
    fn lock_values(&self) -> std::sync::MutexGuard<'_, StorageValues> {
        self.values
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Storage for InMemoryStorage {
    fn apply(&self, command: &Command) -> Result<(), StorageError> {
        match command {
            Command::Set(key, payload, _) => {
                self.lock_values().insert(key.clone(), payload.clone())
            }
            Command::Delete(key, _) => self.lock_values().remove(key),
            Command::Noop => None,
            Command::Get(_) => Err(StorageError::UnsupportedCommand { command: "Get" })?,
            Command::Update(_, _) => Err(StorageError::UnsupportedCommand { command: "Update" })?,
        };
        Ok(())
    }

    fn get(&self, key: Key) -> Result<Option<Payload>, StorageError> {
        Ok(self.lock_values().get(&key).cloned())
    }

    fn snapshot(&self) -> Result<Arc<[u8]>, StorageError> {
        serde_json::to_vec(&*self.lock_values())
            .map(Into::into)
            .map_err(|error| StorageError::new(format!("unable to encode snapshot: {error}")))
    }

    fn restore(&self, snapshot: &[u8]) -> Result<(), StorageError> {
        let restored: StorageValues =
            serde_json::from_slice(snapshot).map_err(StorageError::InvalidSnapshot)?;
        let mut values = self.lock_values();
        *values = restored;
        Ok(())
    }
}
