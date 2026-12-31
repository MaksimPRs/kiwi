use super::{Config, ConfigValidationError};
use crate::validation::Validate;
use std::collections::HashSet;

impl Validate for Config {
    type Error = ConfigValidationError;

    fn validate(&self) -> Result<(), Self::Error> {
        if self.node_id.as_str().trim().is_empty() {
            Err(ConfigValidationError::EmptyNodeId)?
        }
        if !self.listen.is_dialable() {
            Err(ConfigValidationError::ListenNotDialable {
                address: self.listen.clone(),
            })?
        }
        if !self.advertise.is_dialable() {
            Err(ConfigValidationError::AdvertiseNotDialable {
                address: self.advertise.clone(),
            })?
        }
        if matches!(self.advertise.host(), "0.0.0.0" | "::") {
            Err(ConfigValidationError::WildcardAdvertise {
                address: self.advertise.clone(),
            })?
        }
        if self.nodes.is_empty() {
            Err(ConfigValidationError::NoNodes)?
        }

        let mut addresses = HashSet::with_capacity(self.nodes.len());
        for (id, address) in &self.nodes {
            if id.as_str().trim().is_empty() {
                Err(ConfigValidationError::EmptyNodeKey)?
            }
            if !address.is_dialable() {
                Err(ConfigValidationError::NodeNotDialable {
                    node_id: id.clone(),
                    address: address.clone(),
                })?
            }
            if !addresses.insert(address) {
                Err(ConfigValidationError::DuplicateNodeAddress {
                    address: address.clone(),
                })?
            }
        }

        match self.nodes.get(&self.node_id) {
            Some(address) if address != &self.advertise => Err(ConfigValidationError::AdvertiseMismatch {
                node_id: self.node_id.clone(),
                configured: address.clone(),
                advertised: self.advertise.clone(),
            })?,
            None if self.bootstrap => Err(ConfigValidationError::BootstrapNodeMissing {
                node_id: self.node_id.clone(),
            })?,
            _ => {}
        }

        if self.heartbeat_interval.is_zero() {
            Err(ConfigValidationError::ZeroHeartbeatInterval)?
        }
        if self.election_timeout <= self.heartbeat_interval {
            Err(ConfigValidationError::ElectionTimeoutTooShort {
                election_timeout: self.election_timeout,
                heartbeat_interval: self.heartbeat_interval,
            })?
        }
        if self.request_timeout.is_zero() {
            Err(ConfigValidationError::ZeroRequestTimeout)?
        }
        if self.replication_chunk_size == 0 {
            Err(ConfigValidationError::ZeroReplicationChunkSize)?
        }
        if self.snapshot_threshold == 0 {
            Err(ConfigValidationError::ZeroSnapshotThreshold)?
        }
        if self.snapshot_interval.is_zero() {
            Err(ConfigValidationError::ZeroSnapshotInterval)?
        }
        Ok(())
    }
}
