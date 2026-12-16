use crate::error::StorageError;
use crate::transport::model::Key;
use crate::transport::model::command::Payload;
use std::fmt::Debug;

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
