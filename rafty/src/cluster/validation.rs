use super::{ClusterConfiguration, ConfigChange, ConfigurationError, MembershipError};
use crate::validation::{Validate, ValidateWith};
use std::collections::HashSet;

impl Validate for ClusterConfiguration {
    type Error = ConfigurationError;

    fn validate(&self) -> Result<(), Self::Error> {
        let mut addresses = HashSet::with_capacity(self.members.len());
        for (id, member) in &self.members {
            if id != &member.id {
                Err(ConfigurationError::MemberIdMismatch {
                    key: id.clone(),
                    member_id: member.id.clone(),
                })?
            }
            // Placeholder addresses (used by in-process transports) are not dialable and
            // are allowed to repeat. Real addresses must be unique.
            if member.address.is_dialable() && !addresses.insert(&member.address) {
                Err(ConfigurationError::DuplicateAddress {
                    address: member.address.clone(),
                })?
            }
        }
        Ok(())
    }
}

impl ValidateWith<ClusterConfiguration> for ConfigChange {
    type Error = ConfigurationError;

    fn validate_with(&self, current: &ClusterConfiguration) -> Result<(), Self::Error> {
        match self {
            ConfigChange::AddLearner { node_id, address } => {
                if current.members.contains_key(node_id) {
                    Err(ConfigurationError::NodeAlreadyMember {
                        node_id: node_id.clone(),
                    })?
                }
                if !address.is_dialable() {
                    Err(ConfigurationError::NonDialableAddress {
                        node_id: node_id.clone(),
                        address: address.clone(),
                    })?
                }
                if current
                    .members
                    .values()
                    .any(|member| &member.address == address)
                {
                    Err(ConfigurationError::AddressAlreadyUsed {
                        address: address.clone(),
                    })?
                }
                Ok(())
            }
            ConfigChange::Promote { node_id } => {
                let member =
                    current
                        .members
                        .get(node_id)
                        .ok_or_else(|| ConfigurationError::NotAMember {
                            node_id: node_id.clone(),
                        })?;
                if member.is_voter() {
                    Err(ConfigurationError::AlreadyVoter {
                        node_id: node_id.clone(),
                    })?
                }
                Ok(())
            }
            ConfigChange::Remove { node_id } => {
                let member =
                    current
                        .members
                        .get(node_id)
                        .ok_or_else(|| ConfigurationError::NotAMember {
                            node_id: node_id.clone(),
                        })?;
                if member.is_voter() && current.voter_count() == 1 {
                    Err(ConfigurationError::LastVoter {
                        node_id: node_id.clone(),
                    })?
                }
                Ok(())
            }
        }
    }
}

impl ValidateWith<ClusterConfiguration> for ClusterConfiguration {
    type Error = MembershipError;

    /// Validates an authoritative snapshot against the currently installed one.
    fn validate_with(&self, current: &ClusterConfiguration) -> Result<(), Self::Error> {
        if self.cluster_id != current.cluster_id {
            Err(MembershipError::ClusterMismatch {
                snapshot_cluster_id: self.cluster_id.clone(),
                local_cluster_id: current.cluster_id.clone(),
            })?
        }
        if self.index < current.index {
            Err(MembershipError::StaleSnapshot {
                snapshot_index: self.index,
                current_index: current.index,
            })?
        }
        Validate::validate(self)?;
        Ok(())
    }
}
