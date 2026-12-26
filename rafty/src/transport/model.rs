use crate::node_state::NodeId;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::{Debug, Display};
use std::num::NonZeroU64;
use std::ops::Deref;
use std::sync::Arc;

/// A Raft term (leader epoch).
///
/// Zero is the initial term, so every `u64` is a valid term.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Term(u64);

impl Term {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

impl Display for Term {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// A 1-based log position, or the default (zero) value for "no entry".
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogIndex(Option<NonZeroU64>);

impl LogIndex {
    pub const fn new(value: u64) -> Self {
        match NonZeroU64::new(value) {
            Some(index) => Self(Some(index)),
            None => Self(None),
        }
    }

    pub const fn as_u64(self) -> u64 {
        match self.0 {
            Some(index) => index.get(),
            None => 0,
        }
    }

    pub const fn is_none(self) -> bool {
        self.0.is_none()
    }

    /// The next position, or `None` when the index would overflow.
    pub fn next(self) -> Option<Self> {
        self.as_u64().checked_add(1).map(Self::new)
    }

    /// `Some(default)` when subtracting exactly reaches zero.
    pub fn checked_sub(self, amount: u64) -> Option<Self> {
        self.as_u64().checked_sub(amount).map(Self::new)
    }

    /// The distance from an earlier position, or `None` when `earlier` is ahead.
    pub const fn distance_from(self, earlier: Self) -> Option<u64> {
        self.as_u64().checked_sub(earlier.as_u64())
    }

    pub const fn saturating_sub(self, amount: u64) -> Self {
        Self::new(self.as_u64().saturating_sub(amount))
    }
}

impl Debug for LogIndex {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("LogIndex")
            .field(&self.as_u64())
            .finish()
    }
}

impl Display for LogIndex {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.as_u64(), formatter)
    }
}

impl Serialize for LogIndex {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.as_u64())
    }
}

impl<'de> Deserialize<'de> for LogIndex {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self::new(u64::deserialize(deserializer)?))
    }
}

pub trait NodeAware {
    fn node_id(&self) -> &NodeId;
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct Key(Arc<str>);

impl Key {
    pub fn new(s: &str) -> Self {
        Key(Arc::from(s))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Metadata {
    pub node_id: NodeId,
    pub term: Term,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterMessage<T> {
    pub metadata: Metadata,
    pub payload: T,
}

impl<T> NodeAware for ClusterMessage<T> {
    fn node_id(&self) -> &NodeId {
        &self.metadata.node_id
    }
}

impl<T> Deref for ClusterMessage<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.payload
    }
}

impl<T> ClusterMessage<T> {
    pub fn new(node_id: NodeId, term: Term, payload: T) -> Self {
        Self {
            metadata: Metadata { node_id, term },
            payload,
        }
    }
}

pub mod common {
    use crate::transport::model::{LogIndex, Term};
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct HeartbeatRequest {
        /// The leader's last log index.
        pub last_index: LogIndex,
        /// The term of the leader's last log entry (or snapshot boundary).
        pub last_term: Term,
        /// The leader's current commit index.
        pub commit_index: LogIndex,
    }

    /// Heartbeat acknowledgement; carries no payload beyond the message metadata.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct HeartbeatResponse {}
}

pub mod command {
    use crate::transport::model::Key;
    use chrono::{DateTime, Utc};
    use serde::{Deserialize, Serialize};
    use std::sync::Arc;

    pub trait TimeAware {
        fn timestamp(&self) -> Option<DateTime<Utc>>;
    }

    #[derive(Debug)]
    pub enum CommandType {
        Read,
        Write,
        Modify,
        Internal,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum Command {
        Set(Key, Payload, DateTime<Utc>), // TODO wrapping with Arc may have sense
        Get(Key),
        Update(Key, DateTime<Utc>), // reserved for future implementation
        Delete(Key, DateTime<Utc>),
        /// Internal leader-election no-op. It is never accepted as a client write.
        Noop,
    }

    impl Command {
        pub fn get_type(&self) -> CommandType {
            match self {
                Command::Set(_, _, _) | Command::Delete(_, _) => CommandType::Write,
                Command::Get(_) => CommandType::Read,
                Command::Update(_, _) => CommandType::Modify,
                Command::Noop => CommandType::Internal,
            }
        }
    }

    impl TimeAware for Command {
        fn timestamp(&self) -> Option<DateTime<Utc>> {
            use self::Command::*;
            match self {
                Set(_, _, timestamp) | Update(_, timestamp) | Delete(_, timestamp) => {
                    Some(*timestamp)
                }
                Get(_) | Noop => None,
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum Payload {
        Integer(i64),
        Float(f64),
        String(Arc<str>),
        DateTime(DateTime<Utc>),
        Object, // reserved for future implementation
    }
}

pub mod log {
    use crate::log::{LogEntry, LogSnapshot};
    use crate::transport::model::{LogIndex, Term};
    use serde::{Deserialize, Serialize};

    /// Leader push for newly appended entries.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct AppendEntriesRequest {
        /// Index of the entry preceding `entries` (the default [`LogIndex`] means
        /// the start of the log).
        pub prev_index: LogIndex,
        /// Term of the entry at `prev_index` (the default [`Term`] for the
        /// default [`LogIndex`]).
        pub prev_term: Term,
        /// New entries starting at `prev_index + 1`, contiguous by index.
        pub entries: Vec<LogEntry>,
        /// The leader's commit index.
        pub leader_commit: LogIndex,
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct AppendEntriesResponse {
        /// `true` when the prefix matched and the entries were stored.
        pub success: bool,
        /// Hint for the caller when the append was rejected.
        pub conflict_index: Option<LogIndex>,
        /// Term at `conflict_index` on the responder, when known.
        pub conflict_term: Option<Term>,
    }

    /// Follower-to-leader catch-up request.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct LogReplicationRequest {
        /// The follower's last log index; the leader serves entries after it.
        pub prev_index: LogIndex,
        /// The follower's term at `prev_index`.
        pub prev_term: Term,
        /// Maximum number of entries to return.
        pub chunk_size: usize,
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct LogReplicationResponse {
        /// `true` when `entries` continues the follower's prefix.
        pub success: bool,
        /// Entries after `prev_index`, in order.
        pub entries: Vec<LogEntry>,
        /// The leader's commit index.
        pub leader_commit: LogIndex,
        /// Conflict hint when the prefix was rejected.
        pub conflict_index: Option<LogIndex>,
        /// Term at the conflict index on the leader, when known.
        pub conflict_term: Option<Term>,
        /// The leader's last log index.
        pub leader_last_index: LogIndex,
        /// The term of the leader's last log entry.
        pub leader_last_term: Term,
        /// The leader's latest snapshot when it cannot serve entries after
        /// `prev_index` (below the boundary or a term mismatch at the boundary).
        pub snapshot: Option<LogSnapshot>,
    }
}

pub mod vote {
    use crate::transport::model::{LogIndex, Term};
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct VoteRequest {
        /// The candidate's last log index (including its snapshot boundary).
        pub last_index: LogIndex,
        /// The candidate's last log term (including its snapshot boundary).
        pub last_term: Term,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct VoteResponse {
        pub voted: bool,
    }
}

/// Messages used to discover the cluster and to replicate its configuration.
///
/// The distinction matters: a [`JoinRequest`] is an *edge* operation (a node that is
/// not a member yet asks an existing one for admission), while a
/// [`ConfigurationBroadcast`] is a *Raft* operation (a committed configuration entry is
/// replicated to every member).
pub mod membership {
    use crate::cluster::{ClusterConfiguration, ClusterId, ConfigurationEntry, NodeAddress};
    use crate::node_state::NodeId;
    use crate::transport::model::LogIndex;
    use serde::{Deserialize, Serialize};

    /// Sent by a node that wants to become a member.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct JoinRequest {
        /// Must match the receiver's cluster, otherwise the node is rejected.
        pub cluster_id: ClusterId,
        pub node_id: NodeId,
        /// Address the joining node advertises to the rest of the cluster.
        pub address: NodeAddress,
    }

    impl JoinRequest {
        pub fn new(cluster_id: ClusterId, node_id: NodeId, address: NodeAddress) -> Self {
            Self {
                cluster_id,
                node_id,
                address,
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum JoinResponse {
        /// The leader admitted the node as a learner (or it was already a member).
        Accepted {
            leader_id: NodeId,
            configuration: ClusterConfiguration,
            /// `false` while the node is still catching up as a learner.
            voter: bool,
        },
        /// This node is not the leader and points at the one that is.
        Redirect {
            leader_id: NodeId,
            address: NodeAddress,
        },
        Rejected {
            reason: String,
        },
    }

    /// A committed configuration entry plus the full configuration it produces.
    ///
    /// Followers validate the entry against their current configuration and then
    /// install the snapshot, which makes the update idempotent under retries.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct ConfigurationBroadcast {
        pub entry: ConfigurationEntry,
        pub configuration: ClusterConfiguration,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct ConfigurationAck {
        pub applied_index: LogIndex,
        pub reason: Option<String>,
    }

    impl ConfigurationAck {
        pub fn accepted(applied_index: LogIndex) -> Self {
            Self {
                applied_index,
                reason: None,
            }
        }

        pub fn rejected(applied_index: LogIndex, reason: impl Into<String>) -> Self {
            Self {
                applied_index,
                reason: Some(reason.into()),
            }
        }

        pub fn is_accepted(&self) -> bool {
            self.reason.is_none()
        }
    }
}
