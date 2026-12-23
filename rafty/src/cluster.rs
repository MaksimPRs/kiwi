//! Cluster membership: identity, addresses and replicated configuration.
//!
//! Raft distinguishes three things that are easy to conflate:
//!
//! * **Identity** — [`NodeId`] is stable for the lifetime of a node.
//! * **Address** — [`NodeAddress`] is how other nodes dial it. In Docker this is a
//!   service name, not a container IP, because container IPs change on restart.
//! * **Membership** — which nodes are voters or learners. This is replicated as a
//!   [`ConfigurationEntry`] and applied to a [`ClusterMembership`].
//!
//! [`ClusterMembership::new`] is the state a node is born with (the static config from
//! `config.yaml`) and requires an already-validated configuration. From then on, the
//! only ways it changes are a replicated [`ConfigurationEntry`] or a join snapshot
//! received from the leader.

use crate::node_state::NodeId;
use crate::transport::model::{LogIndex, Term};
use crate::validation::{Unvalidated, Valid, ValidateWith};
use arc_swap::ArcSwap;
use http::uri::Authority;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::{Debug, Display, Formatter};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use thiserror::Error;

mod validation;

/// An invalid [`ClusterId`].
#[derive(Debug, Error)]
pub enum ClusterIdError {
    #[error("cluster id must not be empty")]
    Empty,
}

/// Identifier of a Raft cluster.
///
/// A node refuses to join, or to apply a configuration from, a different cluster.
/// This is what stops a restarted node with an empty data directory from silently
/// forming a second cluster that later merges with the first one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ClusterId(Arc<str>);

impl ClusterId {
    pub fn new(value: impl Into<String>) -> Result<Self, ClusterIdError> {
        value.into().parse()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for ClusterId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for ClusterId {
    type Err = ClusterIdError;

    fn from_str(value: &str) -> Result<Self, ClusterIdError> {
        let value = value.trim();
        if value.is_empty() {
            return Err(ClusterIdError::Empty);
        }
        Ok(Self(Arc::from(value)))
    }
}

impl TryFrom<String> for ClusterId {
    type Error = ClusterIdError;

    fn try_from(value: String) -> Result<Self, ClusterIdError> {
        value.parse()
    }
}

impl From<ClusterId> for String {
    fn from(value: ClusterId) -> Self {
        value.as_str().to_owned()
    }
}

/// An invalid [`NodeAddress`].
#[derive(Debug, Error)]
pub enum NodeAddressError {
    #[error("node address host must not be empty")]
    EmptyHostInput,
    #[error("invalid node address [{value}]: {source}")]
    Invalid {
        value: String,
        #[source]
        source: http::uri::InvalidUri,
    },
    #[error("invalid node address [{value}]: host must not be empty")]
    EmptyHost { value: String },
    #[error("invalid node address [{value}]: expected host:port")]
    MissingPort { value: String },
}

/// A dialable `host:port` pair.
///
/// This wraps [`http::uri::Authority`] instead of hand-rolling a parser: the URI
/// authority grammar already covers DNS names, IPv4 and bracketed IPv6. It is
/// serialized as a string (`"node2:1002"`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct NodeAddress(Authority);

impl NodeAddress {
    pub fn new(host: impl AsRef<str>, port: u16) -> Result<Self, NodeAddressError> {
        let host = host.as_ref().trim();
        if host.is_empty() {
            return Err(NodeAddressError::EmptyHostInput);
        }
        let rendered = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        rendered.parse()
    }

    /// Address used by in-process clients that do not dial a socket.
    pub fn placeholder(id: &NodeId) -> Self {
        Self::new(id.as_str(), 0).expect("node ids are valid authority hosts")
    }

    pub fn host(&self) -> &str {
        let host = self.0.host();
        host.strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host)
    }

    pub fn port(&self) -> u16 {
        self.0
            .port_u16()
            .expect("a NodeAddress always contains a port")
    }

    /// A wildcard listen address (`0.0.0.0:1001`) is not a valid advertised address.
    pub fn is_dialable(&self) -> bool {
        self.port() != 0
    }
}

impl Display for NodeAddress {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.0, formatter)
    }
}

impl FromStr for NodeAddress {
    type Err = NodeAddressError;

    fn from_str(value: &str) -> Result<Self, NodeAddressError> {
        let value = value.trim();
        let authority: Authority = value.parse().map_err(|source| NodeAddressError::Invalid {
            value: value.to_owned(),
            source,
        })?;
        if authority.host().is_empty() {
            return Err(NodeAddressError::EmptyHost {
                value: value.to_owned(),
            });
        }
        if authority.port_u16().is_none() {
            return Err(NodeAddressError::MissingPort {
                value: value.to_owned(),
            });
        }
        Ok(Self(authority))
    }
}

impl TryFrom<String> for NodeAddress {
    type Error = NodeAddressError;

    fn try_from(value: String) -> Result<Self, NodeAddressError> {
        value.parse()
    }
}

impl From<NodeAddress> for String {
    fn from(value: NodeAddress) -> Self {
        value.to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MemberRole {
    Voter,
    Learner,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMember {
    pub id: NodeId,
    pub address: NodeAddress,
    pub role: MemberRole,
}

impl ClusterMember {
    pub fn voter(id: NodeId, address: NodeAddress) -> Self {
        Self {
            id,
            address,
            role: MemberRole::Voter,
        }
    }

    pub fn learner(id: NodeId, address: NodeAddress) -> Self {
        Self {
            id,
            address,
            role: MemberRole::Learner,
        }
    }

    pub fn is_voter(&self) -> bool {
        self.role == MemberRole::Voter
    }

    pub fn is_learner(&self) -> bool {
        self.role == MemberRole::Learner
    }
}

/// A malformed or inconsistent cluster configuration.
#[derive(Debug, Error)]
pub enum ConfigurationError {
    #[error("duplicate node id [{node_id}] in cluster configuration")]
    DuplicateNodeId { node_id: NodeId },
    #[error("member key [{key}] does not match member id [{member_id}]")]
    MemberIdMismatch { key: NodeId, member_id: NodeId },
    #[error("duplicate node address [{address}]")]
    DuplicateAddress { address: NodeAddress },
    #[error("configuration index overflow")]
    IndexOverflow,
    #[error("node [{node_id}] is already a member")]
    NodeAlreadyMember { node_id: NodeId },
    #[error("node [{node_id}] has a non-dialable address [{address}]")]
    NonDialableAddress {
        node_id: NodeId,
        address: NodeAddress,
    },
    #[error("address [{address}] is already used by another member")]
    AddressAlreadyUsed { address: NodeAddress },
    #[error("node [{node_id}] is not a member")]
    NotAMember { node_id: NodeId },
    #[error("node [{node_id}] is already a voter")]
    AlreadyVoter { node_id: NodeId },
    #[error("cannot remove the last voter [{node_id}]")]
    LastVoter { node_id: NodeId },
}

/// The full membership of a cluster at a given configuration index.
///
/// The index is the Raft log index of the entry that produced this configuration.
/// Bootstrap configuration has index `None`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConfiguration {
    pub cluster_id: ClusterId,
    pub index: LogIndex,
    pub members: HashMap<NodeId, ClusterMember>,
}

impl ClusterConfiguration {
    pub fn new(
        cluster_id: ClusterId,
        index: LogIndex,
        members: impl IntoIterator<Item = ClusterMember>,
    ) -> Result<Valid<Self>, ConfigurationError> {
        let mut by_id = HashMap::new();
        for member in members {
            let node_id = member.id.clone();
            if by_id.insert(node_id.clone(), member).is_some() {
                return Err(ConfigurationError::DuplicateNodeId { node_id });
            }
        }
        let configuration = Self {
            cluster_id,
            index,
            members: by_id,
        };
        Unvalidated::new(configuration).validate()
    }

    pub fn members(&self) -> impl Iterator<Item = &ClusterMember> {
        self.members.values()
    }

    pub fn voters(&self) -> impl Iterator<Item = &ClusterMember> {
        self.members.values().filter(|member| member.is_voter())
    }

    pub fn learners(&self) -> impl Iterator<Item = &ClusterMember> {
        self.members.values().filter(|member| member.is_learner())
    }

    pub fn voter_count(&self) -> usize {
        self.voters().count()
    }

    /// Number of nodes that form a majority, including the local node when it is a voter.
    pub fn quorum_size(&self) -> Option<usize> {
        let voters = self.voter_count();
        if voters == 0 {
            None
        } else {
            Some(voters / 2 + 1)
        }
    }

    pub fn get(&self, node_id: &NodeId) -> Option<&ClusterMember> {
        self.members.get(node_id)
    }

    pub fn contains(&self, node_id: &NodeId) -> bool {
        self.members.contains_key(node_id)
    }

    pub fn is_voter(&self, node_id: &NodeId) -> bool {
        self.get(node_id).is_some_and(ClusterMember::is_voter)
    }

    pub fn is_learner(&self, node_id: &NodeId) -> bool {
        self.get(node_id).is_some_and(ClusterMember::is_learner)
    }

    pub fn address_of(&self, node_id: &NodeId) -> Option<&NodeAddress> {
        self.get(node_id).map(|member| &member.address)
    }

    /// Computes the configuration produced by `change` without mutating `self`.
    ///
    /// The change is validated against `self` and the resulting configuration is
    /// wrapped in a [`ConfigurationPlan`]. Applying the plan is infallible.
    pub fn applied(&self, change: &ConfigChange) -> Result<Self, ConfigurationError> {
        Ok(self.validated_plan(change)?.into_configuration())
    }

    /// Validates `change` against `self` and computes the resulting configuration.
    ///
    /// This is the validation used by both the leader (before broadcasting) and the
    /// follower (before installing). All change-specific rules live in the
    /// [`ValidateWith`] implementation for [`ConfigChange`].
    pub fn validated_plan(
        &self,
        change: &ConfigChange,
    ) -> Result<ConfigurationChangePlan, ConfigurationError> {
        // Configurations may be built from public fields, so establish the starting
        // invariant before relying on the change rules to preserve it.
        let current = Unvalidated::new(self.clone()).validate()?;
        let next = change.apply(current)?;
        Ok(ConfigurationChangePlan { next })
    }
}

/// A single membership change. Raft allows only one uncommitted change at a time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ConfigChange {
    AddLearner {
        node_id: NodeId,
        address: NodeAddress,
    },
    Promote {
        node_id: NodeId,
    },
    Remove {
        node_id: NodeId,
    },
}

impl ConfigChange {
    /// Applies this change to a validated configuration and returns the validated
    /// result.
    ///
    /// The change-specific rules are checked against `current` first. The index is
    /// derived from that configuration, the mutation is applied, and the result is
    /// validated again; no invalid configuration can be wrapped as [`Valid`].
    fn apply(
        &self,
        current: Valid<ClusterConfiguration>,
    ) -> Result<Valid<ClusterConfiguration>, ConfigurationError> {
        self.validate_with(current.as_ref())?;
        let mut next = current.into_inner();
        next.index = next.index.next().ok_or(ConfigurationError::IndexOverflow)?;
        match self {
            ConfigChange::AddLearner { node_id, address } => {
                next.members.insert(
                    node_id.clone(),
                    ClusterMember::learner(node_id.clone(), address.clone()),
                );
            }
            ConfigChange::Promote { node_id } => {
                let member = next
                    .members
                    .get_mut(node_id)
                    .expect("a validated promote target is a member");
                member.role = MemberRole::Voter;
            }
            ConfigChange::Remove { node_id } => {
                next.members.remove(node_id);
            }
        }
        Unvalidated::new(next).validate()
    }
}

/// The validated result of applying a [`ConfigChange`] to a [`ClusterConfiguration`].
///
/// A plan proves that the change was checked against a particular configuration. It is
/// the context-bound alternative to a bare [`Valid<ConfigChange>`]: the caller can apply
/// the resulting configuration without repeating the transition checks.
#[derive(Debug, Clone)]
pub struct ConfigurationChangePlan {
    next: Valid<ClusterConfiguration>,
}

impl ConfigurationChangePlan {
    /// The next configuration, already validated.
    pub fn configuration(&self) -> &ClusterConfiguration {
        self.next.as_ref()
    }

    /// Consumes the plan and returns the next configuration.
    pub fn into_configuration(self) -> ClusterConfiguration {
        self.next.into_inner()
    }

    pub(crate) fn into_validated(self) -> Valid<ClusterConfiguration> {
        self.next
    }
}

/// A Raft configuration entry.
///
/// It is replicated like any other log entry; once acknowledged by a quorum it is
/// applied to the [`ClusterMembership`] and the index becomes the new configuration
/// index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigurationEntry {
    pub index: LogIndex,
    pub term: Term,
    pub change: ConfigChange,
}

impl ConfigurationEntry {
    pub fn new(index: LogIndex, term: Term, change: ConfigChange) -> Self {
        Self {
            index,
            term,
            change,
        }
    }
}

/// A failure reported by a [`ConfigurationJournal`] implementation.
#[derive(Debug, Error)]
pub enum JournalError {
    #[error("configuration journal is poisoned")]
    Poisoned,
    #[error("configuration journal operation failed: {0}")]
    Operation(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl JournalError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Operation(error.into())
    }
}

/// Optional durable record of committed configuration entries.
///
/// The repository has no durable log yet, so the default journal is in-memory. The
/// trait exists so a persistent implementation can be plugged in without changing the
/// membership code.
pub trait ConfigurationJournal: Debug + Send + Sync {
    fn record(&self, entry: ConfigurationEntry) -> Result<(), JournalError>;
    // TODO Consider returning slice instead
    fn entries(&self) -> Result<Vec<ConfigurationEntry>, JournalError>;
}

#[derive(Debug, Default)]
pub struct InMemoryConfigurationJournal {
    entries: Mutex<JournalEntries>,
}

type JournalEntries = Vec<ConfigurationEntry>;

impl ConfigurationJournal for InMemoryConfigurationJournal {
    fn record(&self, entry: ConfigurationEntry) -> Result<(), JournalError> {
        self.entries
            .lock()
            .map_err(|_| JournalError::Poisoned)?
            .push(entry);
        Ok(())
    }

    fn entries(&self) -> Result<Vec<ConfigurationEntry>, JournalError> {
        Ok(self
            .entries
            .lock()
            .map_err(|_| JournalError::Poisoned)?
            .clone())
    }
}

/// A failed membership snapshot or configuration-entry application.
#[derive(Debug, Error)]
pub enum MembershipError {
    #[error(
        "configuration belongs to cluster [{snapshot_cluster_id}], local cluster is [{local_cluster_id}]"
    )]
    ClusterMismatch {
        snapshot_cluster_id: ClusterId,
        local_cluster_id: ClusterId,
    },
    #[error("refusing stale configuration snapshot: index {snapshot_index} < {current_index}")]
    StaleSnapshot {
        snapshot_index: LogIndex,
        current_index: LogIndex,
    },
    #[error("configuration entry gap: got index {got}, expected {expected}")]
    EntryGap { got: LogIndex, expected: LogIndex },
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
    #[error(transparent)]
    Journal(#[from] JournalError),
}

/// Thread-safe holder for the currently applied [`ClusterConfiguration`].
///
/// Readers never block; writers replace the whole configuration with `ArcSwap`, which
/// matches how Raft applies a configuration entry atomically.
#[derive(Debug)]
pub struct ClusterMembership {
    configuration: ArcSwap<ClusterConfiguration>,
    journal: Option<Arc<dyn ConfigurationJournal>>,
    writes: Mutex<MembershipWrite>,
}

#[derive(Debug, Default)]
pub(crate) struct MembershipWrite;

impl ClusterMembership {
    pub fn new(configuration: Valid<ClusterConfiguration>) -> Self {
        Self {
            configuration: ArcSwap::from_pointee(configuration.into_inner()),
            // Configuration changes are rare, so keeping them in memory by default
            // makes the applied entries inspectable without any extra wiring.
            journal: Some(Arc::new(InMemoryConfigurationJournal::default())),
            writes: Mutex::default(),
        }
    }

    pub fn with_journal(
        configuration: Valid<ClusterConfiguration>,
        journal: Option<Arc<dyn ConfigurationJournal>>,
    ) -> Self {
        Self {
            configuration: ArcSwap::from_pointee(configuration.into_inner()),
            journal,
            writes: Mutex::default(),
        }
    }

    pub(crate) fn write_guard(&self) -> std::sync::MutexGuard<'_, MembershipWrite> {
        self.writes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn configuration(&self) -> Arc<ClusterConfiguration> {
        self.configuration.load_full()
    }

    /// Committed configuration entries applied to this membership, oldest first.
    pub fn entries(&self) -> Result<Vec<ConfigurationEntry>, MembershipError> {
        match &self.journal {
            Some(journal) => journal.entries(),
            None => Ok(Vec::with_capacity(0)),
        }
        .map_err(MembershipError::from)
    }

    /// Replaces the configuration with an authoritative snapshot (e.g. from a join
    /// response). Older snapshots are rejected so a delayed response cannot roll
    /// membership backwards.
    pub fn install_snapshot(
        &self,
        snapshot: ClusterConfiguration,
    ) -> Result<Arc<ClusterConfiguration>, MembershipError> {
        let _write = self.write_guard();
        let current = self.configuration();
        let snapshot = Unvalidated::new(snapshot).validate_with(current.as_ref())?;
        Ok(self.install_validated_locked(snapshot, &_write))
    }

    /// Installs a configuration while the caller holds [`Self::write_guard`].
    pub(crate) fn install_validated_locked(
        &self,
        configuration: Valid<ClusterConfiguration>,
        _guard: &std::sync::MutexGuard<'_, MembershipWrite>,
    ) -> Arc<ClusterConfiguration> {
        let configuration = Arc::new(configuration.into_inner());
        self.configuration.store(Arc::clone(&configuration));
        configuration
    }

    /// Records an entry that has been committed by a quorum.
    ///
    /// [`ClusterMembership::apply`] records automatically; this is for the leader path,
    /// where the configuration is installed as a snapshot after the quorum ack.
    pub fn record_committed(&self, entry: ConfigurationEntry) -> Result<(), MembershipError> {
        let _write = self.write_guard();
        self.record_committed_locked(entry, &_write)
    }

    /// Records a committed entry while the caller holds [`Self::write_guard`].
    pub(crate) fn record_committed_locked(
        &self,
        entry: ConfigurationEntry,
        _guard: &std::sync::MutexGuard<'_, MembershipWrite>,
    ) -> Result<(), MembershipError> {
        if let Some(journal) = &self.journal {
            journal.record(entry)?;
        }
        Ok(())
    }

    /// Applies a replicated configuration entry.
    ///
    /// Returns the current configuration unchanged when the entry was already applied
    /// (at-least-once delivery) and fails when entries were skipped, because applying a
    /// later change without its predecessor could corrupt membership.
    pub fn apply(
        &self,
        entry: ConfigurationEntry,
    ) -> Result<Arc<ClusterConfiguration>, MembershipError> {
        let _write = self.write_guard();
        let current = self.configuration();
        if entry.index <= current.index {
            return Ok(current);
        }
        let expected = current
            .index
            .next()
            .ok_or(ConfigurationError::IndexOverflow)?;
        if entry.index != expected {
            return Err(MembershipError::EntryGap {
                got: entry.index,
                expected,
            });
        }
        let next = current.validated_plan(&entry.change)?;
        self.record_committed_locked(entry, &_write)?;
        Ok(self.install_validated_locked(next.into_validated(), &_write))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(value: &str) -> NodeId {
        NodeId::new(value)
    }

    fn address(value: &str) -> NodeAddress {
        value.parse().unwrap()
    }

    fn cluster_id() -> ClusterId {
        ClusterId::new("test").unwrap()
    }

    fn three_voters() -> Valid<ClusterConfiguration> {
        ClusterConfiguration::new(
            cluster_id(),
            LogIndex::default(),
            [
                ClusterMember::voter(id("node1"), address("node1:1001")),
                ClusterMember::voter(id("node2"), address("node2:1002")),
                ClusterMember::voter(id("node3"), address("node3:1003")),
            ],
        )
        .unwrap()
    }

    #[test]
    fn adding_a_learner_increments_the_index_and_keeps_voters() {
        let next = three_voters()
            .applied(&ConfigChange::AddLearner {
                node_id: id("node4"),
                address: address("node4:1004"),
            })
            .unwrap();

        assert_eq!(next.index, LogIndex::new(1));
        assert_eq!(next.voter_count(), 3);
        assert!(next.is_learner(&id("node4")));
    }

    #[test]
    fn promoting_a_learner_makes_it_a_voter() {
        let with_learner = three_voters()
            .applied(&ConfigChange::AddLearner {
                node_id: id("node4"),
                address: address("node4:1004"),
            })
            .unwrap();
        let promoted = with_learner
            .applied(&ConfigChange::Promote {
                node_id: id("node4"),
            })
            .unwrap();

        assert_eq!(promoted.voter_count(), 4);
        assert!(promoted.is_voter(&id("node4")));
    }

    #[test]
    fn removing_the_last_voter_is_rejected() {
        let single = ClusterConfiguration::new(
            cluster_id(),
            LogIndex::default(),
            [ClusterMember::voter(id("node1"), address("node1:1001"))],
        )
        .unwrap();

        let error = single
            .applied(&ConfigChange::Remove {
                node_id: id("node1"),
            })
            .unwrap_err();

        assert!(matches!(
            error,
            ConfigurationError::LastVoter { node_id } if node_id == id("node1")
        ));
    }

    #[test]
    fn duplicate_addresses_are_rejected() {
        let error = three_voters()
            .applied(&ConfigChange::AddLearner {
                node_id: id("node4"),
                address: address("node2:1002"),
            })
            .unwrap_err();

        assert!(matches!(
            error,
            ConfigurationError::AddressAlreadyUsed { address }
                if address.to_string() == "node2:1002"
        ));
    }

    #[test]
    fn a_plan_carries_the_validated_next_configuration() {
        let current = three_voters();
        let change = ConfigChange::AddLearner {
            node_id: id("node4"),
            address: address("node4:1004"),
        };

        let plan = current.validated_plan(&change).unwrap();
        assert_eq!(plan.configuration().index, LogIndex::new(1));
        assert!(plan.configuration().is_learner(&id("node4")));
        assert_eq!(plan.into_configuration(), current.applied(&change).unwrap());
    }

    #[test]
    fn a_plan_rejects_an_invalid_starting_configuration() {
        let mut current = three_voters().into_inner();
        current.members.get_mut(&id("node1")).unwrap().id = id("other");

        let error = current
            .validated_plan(&ConfigChange::AddLearner {
                node_id: id("node4"),
                address: address("node4:1004"),
            })
            .unwrap_err();

        assert!(matches!(error, ConfigurationError::MemberIdMismatch { .. }));
    }

    #[test]
    fn membership_ignores_replayed_entries_and_rejects_gaps() {
        let membership = ClusterMembership::new(three_voters());
        let entry = ConfigurationEntry::new(
            LogIndex::new(1),
            Term::new(3),
            ConfigChange::AddLearner {
                node_id: id("node4"),
                address: address("node4:1004"),
            },
        );

        membership.apply(entry.clone()).unwrap();
        membership.apply(entry).unwrap();
        assert_eq!(membership.configuration().index, LogIndex::new(1));

        let gap = ConfigurationEntry::new(
            LogIndex::new(3),
            Term::new(3),
            ConfigChange::Promote {
                node_id: id("node4"),
            },
        );
        assert!(matches!(
            membership.apply(gap),
            Err(MembershipError::EntryGap { got, expected })
                if got == LogIndex::new(3) && expected == LogIndex::new(2)
        ));
    }

    #[test]
    fn configuration_round_trips_through_json() {
        let configuration = three_voters().into_inner();
        let json = serde_json::to_string(&configuration).unwrap();
        let decoded: ClusterConfiguration = serde_json::from_str(&json).unwrap();

        assert_eq!(decoded, configuration);
        assert!(json.contains("node2:1002"));
    }

    #[test]
    fn journal_records_applied_entries() {
        let journal = Arc::new(InMemoryConfigurationJournal::default());
        let membership = ClusterMembership::with_journal(three_voters(), Some(journal.clone()));
        let entry = ConfigurationEntry::new(
            LogIndex::new(1),
            Term::new(2),
            ConfigChange::AddLearner {
                node_id: id("node4"),
                address: address("node4:1004"),
            },
        );

        membership.apply(entry.clone()).unwrap();

        assert_eq!(journal.entries().unwrap(), vec![entry]);
    }

    #[test]
    fn snapshot_from_another_cluster_is_rejected() {
        let membership = ClusterMembership::new(three_voters());
        let mut snapshot = three_voters().into_inner();
        snapshot.cluster_id = ClusterId::new("other").unwrap();

        assert!(matches!(
            membership.install_snapshot(snapshot),
            Err(MembershipError::ClusterMismatch { .. })
        ));
    }

    #[test]
    fn node_address_round_trips_and_supports_ipv6() {
        let address: NodeAddress = "node2:1002".parse().unwrap();

        assert_eq!(address.to_string(), "node2:1002");
        assert_eq!(address.host(), "node2");
        assert_eq!(address.port(), 1002);

        let json = serde_json::to_string(&address).unwrap();
        assert_eq!(json, "\"node2:1002\"");
        assert_eq!(serde_json::from_str::<NodeAddress>(&json).unwrap(), address);

        let ipv6: NodeAddress = "[::1]:1001".parse().unwrap();
        assert_eq!(ipv6.host(), "::1");
        assert_eq!(ipv6.port(), 1001);
        assert_eq!(ipv6.to_string(), "[::1]:1001");

        assert!(
            "node2".parse::<NodeAddress>().is_err(),
            "a port is required"
        );
    }
}
