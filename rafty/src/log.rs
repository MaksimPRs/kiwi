use crate::transport::model::Key;
use crate::transport::model::command::{Command, Payload};
use chrono::{DateTime, Utc};
use std::fmt::Debug;
use thiserror::Error;

/// A failure reported by a [`CommandLog`] implementation.
#[derive(Debug, Error)]
pub enum LogError {
    #[error("command log operation failed: {0}")]
    Operation(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl LogError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Operation(error.into())
    }
}

pub trait CommandLog: Debug + Send + Sync {
    fn push(&self, cmd: Command) -> Result<(), LogError>;

    fn push_all(&self, cmds: Vec<Command>) -> Result<(), LogError>;

    fn commit(&self, key: Key) -> Result<Payload, LogError>;

    fn get_commands(&self, since: DateTime<Utc>) -> Result<Vec<Command>, LogError>;

    fn get_last_change(&self) -> Option<DateTime<Utc>>;
}

#[derive(Debug, Default)]
pub struct InMemoryCommandLog;

impl CommandLog for InMemoryCommandLog {
    fn push(&self, _cmd: Command) -> Result<(), LogError> {
        todo!()
    }

    fn push_all(&self, _cmds: Vec<Command>) -> Result<(), LogError> {
        todo!()
    }

    fn commit(&self, _key: Key) -> Result<Payload, LogError> {
        todo!()
    }

    fn get_commands(&self, _since: DateTime<Utc>) -> Result<Vec<Command>, LogError> {
        todo!()
    }

    fn get_last_change(&self) -> Option<DateTime<Utc>> {
        todo!()
    }
}
