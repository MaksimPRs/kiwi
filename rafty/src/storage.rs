use crate::transport::model::Key;
use crate::transport::model::command::Payload;
use std::fmt::Debug;
use thiserror::Error;

/// A failure reported by a [`Storage`] implementation.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("storage operation failed: {0}")]
    Operation(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl StorageError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Operation(error.into())
    }
}

pub trait Storage: Debug + Send + Sync {
    fn push(&self, key: Key, payload: Payload) -> Result<(), StorageError>;

    fn get(&self, key: Key) -> Result<Option<Payload>, StorageError>;
}

#[derive(Debug, Default)]
pub struct InMemoryStorage {}

#[allow(unused_variables)]
impl Storage for InMemoryStorage {
    fn push(&self, key: Key, payload: Payload) -> Result<(), StorageError> {
        todo!()
    }

    fn get(&self, key: Key) -> Result<Option<Payload>, StorageError> {
        todo!()
    }
}
