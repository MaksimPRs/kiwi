use crate::cluster::{
    ClusterConfiguration, ClusterId, ClusterMember, ClusterMembership, ConfigChange, ConfigurationEntry,
    ConfigurationError, MembershipError, NodeAddress,
};
use crate::node_state::NodeId;
use crate::transport::model::common::{HeartbeatRequest, HeartbeatResponse};
use crate::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use crate::transport::model::membership::{ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse};
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, LogIndex, NodeAware, Term};
use async_trait::async_trait;
use dashmap::DashMap;
use dashmap::mapref::one::Ref;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use log::warn;
use std::collections::HashMap;
use std::collections::hash_map::Keys;
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use thiserror::Error;
use tokio::time::timeout;

#[async_trait]
pub trait CandidateClient: Debug + Send + Sync {
    async fn ask_for_vote(
        &self,
        req: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, RemoteNodeError>;
}

#[async_trait]
pub trait FollowerClient: Debug + Send + Sync {
    async fn request_log(
        &self,
        req: &ClusterMessage<LogReplicationRequest>,
    ) -> Result<ClusterMessage<LogReplicationResponse>, RemoteNodeError>;
}

#[async_trait]
pub trait LeaderClient: Debug + Send + Sync {
    /// Pushes newly appended entries to a follower.
    async fn append_entries(
        &self,
        req: &ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, RemoteNodeError>;

    async fn heartbeat(
        &self,
        req: &ClusterMessage<HeartbeatRequest>,
    ) -> Result<ClusterMessage<HeartbeatResponse>, RemoteNodeError>;

    /// Replicates a committed configuration entry.
    ///
    /// The default keeps existing transports source-compatible; a transport that wants
    /// to participate in membership changes must override it, otherwise the leader can
    /// never form a quorum for a configuration change.
    async fn install_configuration(
        &self,
        req: &ClusterMessage<&ConfigurationBroadcast>,
    ) -> Result<ClusterMessage<ConfigurationAck>, RemoteNodeError> {
        Ok(ClusterMessage::new(
            req.node_id().clone(),
            req.metadata.term,
            ConfigurationAck::rejected(
                LogIndex::default(),
                "configuration replication is not supported by this transport",
            ),
        ))
    }
}

/// Edge RPC used by a node that is not a member yet.
///
/// It is deliberately separate from [`LeaderClient`]: joining is not a Raft operation,
/// and the seed may redirect the caller to the actual leader.
#[async_trait]
pub trait JoinClient: Debug + Send + Sync {
    async fn join(
        &self,
        req: &ClusterMessage<Arc<JoinRequest>>,
    ) -> Result<ClusterMessage<JoinResponse>, RemoteNodeError>;
}

/// A failure reported while building or using a remote-node transport.
///
/// Transport failures are deliberately separate from Raft rejections: a rejection
/// still travels as a well-formed [`ClusterMessage`], while any variant here means
/// that no trustworthy response was received. A failed call must never be counted
/// as an acknowledgement or contribute a fabricated term.
#[derive(Debug, Error)]
pub enum RemoteNodeError {
    #[error("unable to create remote node transport: {0}")]
    Create(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("remote node is unreachable: {0}")]
    Unreachable(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("remote node request timed out")]
    Timeout,
    #[error("remote node returned HTTP status {status}: {body}")]
    HttpStatus { status: u16, body: String },
    #[error("remote node returned an invalid response: {0}")]
    InvalidResponse(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("remote request could not be encoded: {0}")]
    InvalidRequest(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("remote request failed: {0}")]
    Transport(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl RemoteNodeError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Create(error.into())
    }

    /// The remote endpoint could not be reached (for example, connection refused).
    pub fn unreachable(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Unreachable(error.into())
    }

    /// The remote endpoint did not answer within the transport timeout.
    pub fn timeout() -> Self {
        Self::Timeout
    }

    /// The remote endpoint answered with a non-success HTTP status.
    pub fn http_status(status: u16, body: impl Into<String>) -> Self {
        Self::HttpStatus {
            status,
            body: body.into(),
        }
    }

    /// The remote endpoint answered with a body that could not be decoded.
    pub fn invalid_response(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::InvalidResponse(error.into())
    }

    /// The local request could not be serialized.
    pub fn invalid_request(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::InvalidRequest(error.into())
    }

    /// The request failed for a transport reason other than an unreachable host
    /// or an explicit transport timeout.
    pub fn transport(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Transport(error.into())
    }
}

/// Builds a transport for a member that was added at runtime.
///
/// The membership layer knows *who* the peers are and *where* they live; this factory
/// turns an address into role-specific HTTP clients.
pub trait RemoteNodeFactory: Debug + Send + Sync {
    fn create(&self, member: &ClusterMember) -> Result<RemoteNode, RemoteNodeError>;
}

#[derive(Debug, Clone)]
pub struct RemoteNode {
    candidate_client: Arc<dyn CandidateClient>,
    follower_client: Arc<dyn FollowerClient>,
    leader_client: Arc<dyn LeaderClient>,
    join_client: Arc<dyn JoinClient>,
}

impl RemoteNode {
    /// Builds a remote node from its per-role transport clients.
    ///
    /// A peer may implement only a subset of the roles; in that case the remaining
    /// clients can be supplied by the same object (as an in-memory transport does).
    /// Join is unsupported unless [`RemoteNode::with_join`] is used.
    pub fn new(
        candidate_client: Arc<dyn CandidateClient>,
        follower_client: Arc<dyn FollowerClient>,
        leader_client: Arc<dyn LeaderClient>,
    ) -> Self {
        Self::with_join(
            candidate_client,
            follower_client,
            leader_client,
            Arc::new(UnsupportedJoin),
        )
    }

    pub fn with_join(
        candidate_client: Arc<dyn CandidateClient>,
        follower_client: Arc<dyn FollowerClient>,
        leader_client: Arc<dyn LeaderClient>,
        join_client: Arc<dyn JoinClient>,
    ) -> Self {
        Self {
            candidate_client,
            follower_client,
            leader_client,
            join_client,
        }
    }
}

#[derive(Debug)]
struct UnsupportedJoin;

#[async_trait]
impl JoinClient for UnsupportedJoin {
    async fn join(
        &self,
        req: &ClusterMessage<Arc<JoinRequest>>,
    ) -> Result<ClusterMessage<JoinResponse>, RemoteNodeError> {
        Ok(ClusterMessage::new(
            req.node_id().clone(),
            req.metadata.term,
            JoinResponse::Rejected {
                reason: "join is not supported by this transport".to_owned(),
            },
        ))
    }
}

#[derive(Debug)]
struct ConfigChangeGuard<'a>(&'a AtomicBool);

impl Drop for ConfigChangeGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// A failure of a cluster RPC or membership operation.
#[derive(Debug, Error)]
pub enum ClusterClientError {
    #[error("leader with id [{leader_id}] not found")]
    LeaderNotFound { leader_id: NodeId },
    #[error("seed node [{seed}] is not known to this node")]
    SeedUnknown { seed: NodeId },
    #[error("join request to [{seed}] timed out")]
    JoinTimedOut { seed: NodeId },
    #[error("another configuration change is already in progress")]
    ConfigurationChangeInProgress,
    #[error("the cluster configuration changed while the change was in flight")]
    ConfigurationChanged,
    #[error("cannot change the configuration of a cluster without voters")]
    NoVotersForConfigurationChange,
    #[error("cluster has no voters; the node has not joined yet")]
    NoVoters,
    #[error("join request to [{seed}] failed: {source}")]
    JoinFailed {
        seed: NodeId,
        #[source]
        source: RemoteNodeError,
    },
    #[error("remote call failed: {0}")]
    RemoteCallFailed(#[from] RemoteCallError),
    #[error("quorum has not been achieved for request: {request}")]
    QuorumNotReached { request: String },
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
    #[error(transparent)]
    Membership(#[from] MembershipError),
}

/// One failed background call: either the transport itself failed or the
/// cluster-client deadline elapsed.
///
/// Neither variant is a Raft response, so neither is counted toward quorum or
/// allowed to report a term/leader decision.
#[derive(Debug, Error)]
pub enum RemoteCallError {
    #[error("remote call timed out")]
    Timeout(#[source] tokio::time::error::Elapsed),
    #[error(transparent)]
    Transport(#[from] RemoteNodeError),
}

#[derive(Debug)]
pub struct ClusterClient {
    node_id: NodeId,
    membership: Arc<ClusterMembership>,
    remote_nodes: Arc<DashMap<NodeId, RemoteNode>>,
    factory: Option<Arc<dyn RemoteNodeFactory>>,
    max_timeout: Duration,
    /// Raft allows a single uncommitted configuration change at a time.
    config_change_in_flight: AtomicBool,
}

fn accept_all<T>(_response: &T) -> bool {
    true
}

trait ResponseTerm {
    fn response_term(&self) -> Term;
}

impl<T> ResponseTerm for ClusterMessage<T> {
    fn response_term(&self) -> Term {
        self.metadata.term
    }
}

/// The outcome of one outbound broadcast, including the highest term reported
/// by any response even when the operation itself failed.
#[derive(Debug)]
pub(crate) struct Observed<T> {
    pub(crate) result: Result<T, ClusterClientError>,
    pub(crate) highest_term: Option<Term>,
}

/// Receives a higher response term that arrives after a quorum call already
/// returned. The observer runs in a bounded background task.
pub(crate) type ResponseTermObserver = Arc<dyn Fn(Term) -> BoxFuture<'static, ()> + Send + Sync>;

type RemoteCallFuture<Resp> = BoxFuture<'static, Result<Resp, RemoteCallError>>;

struct BroadcastOutcome<T> {
    result: Result<T, ClusterClientError>,
    highest_term: Option<Term>,
}

type RemoteNodeRefer<'a> = Ref<'a, NodeId, RemoteNode>;

impl ClusterClient {
    fn _empty_map<K, V>() -> HashMap<K, V> {
        HashMap::<K, V>::with_capacity(0)
    }

    pub fn new(node_id: NodeId, remote_nodes: Arc<DashMap<NodeId, RemoteNode>>, max_timeout: Duration) -> Self {
        let members = remote_nodes
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|id| *id != node_id)
            .chain(std::iter::once(node_id.clone()))
            .map(|id| ClusterMember::voter(id.clone(), NodeAddress::placeholder(&id)));

        let configuration = ClusterConfiguration::new(
            ClusterId::new("anonymous").expect("static"),
            LogIndex::default(),
            members,
        )
        .expect("in-memory cluster configuration is valid");
        Self::with_membership(
            node_id,
            Arc::new(ClusterMembership::new(configuration)),
            remote_nodes,
            max_timeout,
        )
    }

    pub fn with_membership(
        node_id: NodeId,
        membership: Arc<ClusterMembership>,
        remote_nodes: Arc<DashMap<NodeId, RemoteNode>>,
        max_timeout: Duration,
    ) -> Self {
        Self {
            node_id,
            membership,
            remote_nodes,
            factory: None,
            max_timeout,
            config_change_in_flight: AtomicBool::new(false),
        }
    }

    pub fn with_factory(mut self, factory: Arc<dyn RemoteNodeFactory>) -> Self {
        self.factory = Some(factory);
        self
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    pub fn membership(&self) -> &Arc<ClusterMembership> {
        &self.membership
    }

    pub fn configuration(&self) -> Arc<ClusterConfiguration> {
        self.membership.configuration()
    }

    /// Committed configuration entries, oldest first.
    pub fn configuration_history(&self) -> Result<Vec<ConfigurationEntry>, ClusterClientError> {
        Ok(self.membership.entries()?)
    }

    pub async fn heartbeat(&self, request: ClusterMessage<HeartbeatRequest>) -> Result<(), ClusterClientError> {
        self.heartbeat_observed(request, None)
            .await
            .result
            .map(|_| ())
    }

    pub(crate) async fn heartbeat_observed(
        &self,
        request: ClusterMessage<HeartbeatRequest>,
        observer: Option<ResponseTermObserver>,
    ) -> Observed<()> {
        let expected = self
            .remote_nodes
            .iter()
            .filter(|entry| entry.key() != &self.node_id)
            .count();
        let remote_calls = self.remote_calls(&request, |node, request| {
            Box::pin(async move { node.leader_client.heartbeat(&request).await })
        });
        let outcome = self
            .drive_broadcast(
                &request,
                remote_calls,
                accept_all,
                move |succeeded| succeeded.len() >= expected,
                observer,
                false,
            )
            .await;
        Observed {
            result: outcome.result.map(|_| ()),
            highest_term: outcome.highest_term,
        }
    }

    /// Confirms leadership with a heartbeat round against a quorum of voters.
    ///
    /// A read-index barrier uses this instead of [`Self::heartbeat`], which
    /// waits for every configured peer. Only responses whose metadata term still
    /// equals `term` count, and the local node counts when it is a voter, just
    /// like the write quorum rule. Responses from a newer term do not count and
    /// are reported in `highest_term`; an empty peer map confirms immediately
    /// for a single-voter cluster. A failed call is never a confirmation.
    pub(crate) async fn confirm_leadership_observed(
        &self,
        request: ClusterMessage<HeartbeatRequest>,
        term: Term,
        observer: Option<ResponseTermObserver>,
    ) -> Observed<()> {
        let remote_calls = self.remote_calls(&request, |node, request| {
            Box::pin(async move { node.leader_client.heartbeat(&request).await })
        });
        let outcome = self
            .broadcast_call_quorum(
                &request,
                remote_calls,
                move |response| response.metadata.term == term,
                observer,
            )
            .await;
        Observed {
            result: outcome.result.map(|_| ()),
            highest_term: outcome.highest_term,
        }
    }

    /// Broadcasts an `AppendEntries` push and succeeds when a quorum accepts it.
    pub async fn append_entries(
        &self,
        request: ClusterMessage<AppendEntriesRequest>,
    ) -> Result<(), ClusterClientError> {
        self.append_entries_observed(request, None).await.result
    }

    pub(crate) async fn append_entries_observed(
        &self,
        request: ClusterMessage<AppendEntriesRequest>,
        observer: Option<ResponseTermObserver>,
    ) -> Observed<()> {
        let remote_calls = self.remote_calls(&request, |node, request| {
            Box::pin(async move { node.leader_client.append_entries(&request).await })
        });
        let outcome = self
            .broadcast_call_quorum(&request, remote_calls, |response| response.payload.success, observer)
            .await;
        Observed {
            result: outcome.result.map(|_| ()),
            highest_term: outcome.highest_term,
        }
    }

    pub async fn ask_for_vote(
        &self,
        term: &AtomicU64,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<(), ClusterClientError> {
        self.ask_for_vote_observed(term, request, None).await.result
    }

    pub(crate) async fn ask_for_vote_observed(
        &self,
        term: &AtomicU64,
        request: ClusterMessage<VoteRequest>,
        observer: Option<ResponseTermObserver>,
    ) -> Observed<()> {
        let remote_calls = self.remote_calls(&request, |node, request| {
            Box::pin(async move { node.candidate_client.ask_for_vote(&request).await })
        });
        let outcome = self
            .broadcast_call_quorum(
                &request,
                remote_calls,
                |resp| resp.voted && Term::new(term.load(Ordering::Relaxed)) == resp.metadata.term,
                observer,
            )
            .await;
        Observed {
            result: outcome.result.map(|_| ()),
            highest_term: outcome.highest_term,
        }
    }

    pub async fn ask_for_log(
        &self,
        leader_id: NodeId,
        request: ClusterMessage<LogReplicationRequest>,
    ) -> Result<ClusterMessage<LogReplicationResponse>, ClusterClientError> {
        let client = self
            .remote_nodes
            .get(&leader_id)
            .map(|leader_node| Arc::clone(&leader_node.follower_client))
            .ok_or_else(|| ClusterClientError::LeaderNotFound { leader_id })?;
        match timeout(self.max_timeout, client.request_log(&request)).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => Err(RemoteCallError::Transport(error).into()),
            Err(error) => Err(RemoteCallError::Timeout(error).into()),
        }
    }

    pub fn exists(&self, node_id: &NodeId) -> bool {
        self.membership.configuration().contains(node_id)
    }

    pub fn is_voter(&self, node_id: &NodeId) -> bool {
        self.membership.configuration().is_voter(node_id)
    }

    pub fn address_of(&self, node_id: &NodeId) -> Option<NodeAddress> {
        self.membership.configuration().address_of(node_id).cloned()
    }

    /// Sends a join request to a seed.
    pub async fn join(
        &self,
        seed: &NodeId,
        request: ClusterMessage<Arc<JoinRequest>>,
    ) -> Result<ClusterMessage<JoinResponse>, ClusterClientError> {
        let join_client = self
            .remote_nodes
            .get(seed)
            .map(|remote| Arc::clone(&remote.join_client))
            .ok_or_else(|| ClusterClientError::SeedUnknown { seed: seed.clone() })?;
        match timeout(self.max_timeout, join_client.join(&request)).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(source)) => Err(ClusterClientError::JoinFailed {
                seed: seed.clone(),
                source,
            }),
            Err(_) => Err(ClusterClientError::JoinTimedOut { seed: seed.clone() }),
        }
    }

    /// Installs the authoritative configuration returned by the leader.
    pub fn install_snapshot(&self, configuration: ClusterConfiguration) -> Result<(), ClusterClientError> {
        let configuration = self.membership.install_snapshot(configuration)?;
        self.reconcile_remotes(&configuration);
        Ok(())
    }

    /// Applies a replicated configuration entry.
    pub fn install_configuration(&self, message: &ClusterMessage<ConfigurationBroadcast>) -> ConfigurationAck {
        let broadcast = &message.payload;
        let snapshot = {
            let _write = self.membership.write_guard();
            let current = self.membership.configuration();

            if broadcast.entry.term != message.metadata.term {
                return ConfigurationAck::rejected(
                    current.index,
                    format!(
                        "entry term {} does not match message term {}",
                        broadcast.entry.term, message.metadata.term
                    ),
                );
            }
            if broadcast.configuration.cluster_id != current.cluster_id {
                return ConfigurationAck::rejected(
                    current.index,
                    format!(
                        "configuration belongs to cluster [{}], local cluster is [{}]",
                        broadcast.configuration.cluster_id, current.cluster_id
                    ),
                );
            }

            if broadcast.entry.index <= current.index {
                return ConfigurationAck::accepted(current.index);
            }
            let Some(expected) = current.index.next() else {
                return ConfigurationAck::rejected(current.index, ConfigurationError::IndexOverflow.to_string());
            };
            if broadcast.entry.index != expected {
                return ConfigurationAck::rejected(
                    current.index,
                    format!(
                        "configuration entry gap: got index {}, expected {expected}",
                        broadcast.entry.index
                    ),
                );
            }

            let plan = match current.validated_plan(&broadcast.entry.change) {
                Ok(plan) => plan,
                Err(error) => {
                    return ConfigurationAck::rejected(current.index, error.to_string());
                }
            };
            if plan.configuration() != &broadcast.configuration {
                return ConfigurationAck::rejected(current.index, "broadcast configuration does not match its entry");
            }

            if let Err(error) = self
                .membership
                .record_committed_locked(broadcast.entry.clone(), &_write)
            {
                return ConfigurationAck::rejected(current.index, error.to_string());
            }
            self.membership
                .install_validated_locked(plan.into_validated(), &_write)
        };
        self.reconcile_remotes(&snapshot);
        ConfigurationAck::accepted(broadcast.configuration.index)
    }

    /// Proposes, replicates and applies a membership change as leader.
    ///
    /// Only one change may be in flight. The new configuration is installed locally
    /// only after a quorum of the *current* voters acknowledged it.
    pub async fn change_configuration(
        &self,
        change: ConfigChange,
        term: Term,
    ) -> Result<Arc<ClusterConfiguration>, ClusterClientError> {
        self.change_configuration_observed(change, term)
            .await
            .result
    }

    pub(crate) async fn change_configuration_observed(
        &self,
        change: ConfigChange,
        term: Term,
    ) -> Observed<Arc<ClusterConfiguration>> {
        let mut highest_term = None;
        let result = self
            .change_configuration_inner(change, term, &mut highest_term)
            .await;
        Observed { result, highest_term }
    }

    async fn change_configuration_inner(
        &self,
        change: ConfigChange,
        term: Term,
        highest_term: &mut Option<Term>,
    ) -> Result<Arc<ClusterConfiguration>, ClusterClientError> {
        let guard = self.begin_config_change()?;

        let current = self.membership.configuration();
        let plan = current.validated_plan(&change)?;
        let next = plan.configuration().clone();
        let entry = ConfigurationEntry::new(next.index, term, change);
        let configuration_broadcast = ConfigurationBroadcast {
            entry,
            configuration: next,
        };
        let message = ClusterMessage::new(self.node_id.clone(), term, &configuration_broadcast);

        let quorum_configuration = Arc::clone(&current);
        let Some(quorum) = current.quorum_size() else {
            return Err(ClusterClientError::NoVotersForConfigurationChange);
        };
        let needed = if current.is_voter(&self.node_id) {
            quorum.saturating_sub(1)
        } else {
            quorum
        };

        let config_change_message = ClusterMessage::new(self.node_id.clone(), term, configuration_broadcast.clone());
        let outcome = self
            .broadcast_call(
                &config_change_message,
                |node, request: ClusterMessage<ConfigurationBroadcast>| {
                    Box::pin(async move {
                        let borrowed = ClusterMessage::new(
                            request.metadata.node_id.clone(),
                            request.metadata.term,
                            &request.payload,
                        );
                        node.leader_client.install_configuration(&borrowed).await
                    })
                },
                |ack| ack.is_accepted(),
                move |succeeded| {
                    succeeded
                        .filter(|id| quorum_configuration.is_voter(id))
                        .count()
                        >= needed
                },
                // A single unreachable follower must not defeat an otherwise formed quorum.
                true,
            )
            .await;
        record_highest_term(highest_term, outcome.highest_term);
        outcome.result?;

        let delivery_highest_term = self.deliver_to_new_members(&message, &current).await;
        record_highest_term(highest_term, delivery_highest_term);

        let installed_configuration = {
            let _write = self.membership.write_guard();
            if *self.membership.configuration() != *current {
                return Err(ClusterClientError::ConfigurationChanged);
            }
            self.membership
                .record_committed_locked(configuration_broadcast.entry, &_write)?;
            self.membership
                .install_validated_locked(plan.into_validated(), &_write)
        };
        self.reconcile_remotes(&installed_configuration);
        drop(guard);
        Ok(installed_configuration)
    }

    fn begin_config_change(&self) -> Result<ConfigChangeGuard<'_>, ClusterClientError> {
        self.config_change_in_flight
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .map_err(|_| ClusterClientError::ConfigurationChangeInProgress)?;
        Ok(ConfigChangeGuard(&self.config_change_in_flight))
    }

    /// Best-effort delivery to members that were not part of the old configuration
    /// (typically the learner that just joined).
    async fn deliver_to_new_members(
        &self,
        message: &ClusterMessage<&ConfigurationBroadcast>,
        current: &ClusterConfiguration,
    ) -> Option<Term> {
        let mut deliveries = FuturesUnordered::new();
        for member in message
            .configuration
            .members()
            .filter(|member| !current.contains(&member.id) && member.id != self.node_id)
        {
            deliveries.push(async move {
                let remote = self.remote_for(member)?;
                let client = Arc::clone(&remote.leader_client);
                // Release the shard guard before awaiting the network call.
                drop(remote);
                match timeout(self.max_timeout, client.install_configuration(message)).await {
                    Ok(Ok(response)) => Some(response.metadata.term),
                    Ok(Err(error)) => {
                        warn!("[membership] configuration delivery to [{}] failed: {error}", member.id);
                        None
                    }
                    Err(_) => None,
                }
            });
        }
        let mut highest_term = None;
        while let Some(term) = deliveries.next().await {
            record_highest_term(&mut highest_term, term);
        }
        highest_term
    }

    fn remote_for(&self, member: &ClusterMember) -> Option<RemoteNodeRefer<'_>> {
        if let Some(remote) = self.remote_nodes.get(&member.id) {
            return Some(remote);
        }
        match self.factory.as_ref()?.create(member) {
            Ok(remote) => Some(
                self.remote_nodes
                    .entry(member.id.clone())
                    .or_insert(remote)
                    .downgrade(),
            ),
            Err(error) => {
                warn!(
                    "[membership] unable to build a transport for [{}] at [{}]: {error}",
                    member.id, member.address
                );
                None
            }
        }
    }

    fn reconcile_remotes(&self, configuration: &ClusterConfiguration) {
        self.remote_nodes.retain(|id, _| configuration.contains(id));
        if self.factory.is_none() {
            warn!("[membership] unable to reconcile remotes. [factory] is [None]");
            return;
        }
        let missing = configuration
            .members()
            .filter(|&member| member.id != self.node_id && !self.remote_nodes.contains_key(&member.id));
        for member in missing {
            // Sharing `remote_for` ensures only one transport is registered per member.
            let _ = self.remote_for(member);
        }
    }

    fn remote_calls<Req, Resp, Call>(&self, request: &Req, call: Call) -> FuturesUnordered<RemoteCallFuture<Resp>>
    where
        Req: Clone + Send + 'static,
        Resp: Send + 'static,
        Call: Fn(RemoteNode, Req) -> BoxFuture<'static, Result<Resp, RemoteNodeError>>,
    {
        let max_timeout = self.max_timeout;
        // Snapshot the clients before awaiting: a DashMap shard guard must not
        // straddle a network call, or membership reconciliation blocks on it.
        self.remote_nodes
            .iter()
            .filter(|entry| entry.key() != &self.node_id)
            .map(|remote_node| {
                let request = request.clone();
                let call_future = call(remote_node.value().clone(), request);
                Box::pin(async move {
                    match timeout(max_timeout, call_future).await {
                        Ok(Ok(response)) => Ok(response),
                        Ok(Err(error)) => Err(RemoteCallError::Transport(error)),
                        Err(error) => Err(RemoteCallError::Timeout(error)),
                    }
                }) as RemoteCallFuture<Resp>
            })
            .collect()
    }

    async fn broadcast_call_quorum<Resp, SuccessPred>(
        &self,
        request: &(dyn Debug + Sync),
        remote_calls: FuturesUnordered<RemoteCallFuture<Resp>>,
        success_predicate: SuccessPred,
        observer: Option<ResponseTermObserver>,
    ) -> BroadcastOutcome<HashMap<NodeId, Resp>>
    where
        Resp: NodeAware + ResponseTerm + Send + 'static,
        SuccessPred: Fn(&Resp) -> bool,
    {
        let configuration = self.membership.configuration();
        let Some(quorum) = configuration.quorum_size() else {
            // A node that has not joined yet has no voters. Treating that as "quorum
            // already reached" would let it win an election or commit changes alone.
            return BroadcastOutcome {
                result: Err(ClusterClientError::NoVoters),
                highest_term: None,
            };
        };
        let needed = if configuration.is_voter(&self.node_id) {
            quorum.saturating_sub(1)
        } else {
            quorum
        };
        self.drive_broadcast(
            request,
            remote_calls,
            success_predicate,
            move |succeeded| {
                let acknowledgements = succeeded.filter(|id| configuration.is_voter(id)).count();
                acknowledgements >= needed
            },
            observer,
            false,
        )
        .await
    }

    async fn drive_broadcast<Resp, SuccessPred, QuorumPred>(
        &self,
        request: &(dyn Debug + Sync),
        mut remote_calls: FuturesUnordered<RemoteCallFuture<Resp>>,
        success_criteria: SuccessPred,
        quorum_predicate: QuorumPred,
        observer: Option<ResponseTermObserver>,
        tolerate_errors: bool,
    ) -> BroadcastOutcome<HashMap<NodeId, Resp>>
    where
        Resp: NodeAware + ResponseTerm + Send + 'static,
        SuccessPred: Fn(&Resp) -> bool,
        QuorumPred: Fn(Keys<NodeId, Resp>) -> bool,
    {
        let mut succeeded_requests = HashMap::with_capacity(remote_calls.len());
        let mut highest_term = None;
        let mut first_failure = None;
        while let Some(result) = remote_calls.next().await {
            record_broadcast_result(
                result,
                &success_criteria,
                &mut succeeded_requests,
                &mut highest_term,
                &mut first_failure,
                tolerate_errors,
            );
            if !tolerate_errors && quorum_predicate(succeeded_requests.keys()) {
                // Include responses that are already ready before deciding. Anything
                // still pending is observed by a bounded background task so quorum
                // success stays prompt even when a peer is slow or hung.
                while let Some(Some(result)) = remote_calls.next().now_or_never() {
                    record_broadcast_result(
                        result,
                        &success_criteria,
                        &mut succeeded_requests,
                        &mut highest_term,
                        &mut first_failure,
                        tolerate_errors,
                    );
                }
                if let Some(observer) = observer
                    && !remote_calls.is_empty()
                {
                    let baseline = highest_term;
                    tokio::spawn(async move {
                        while let Some(result) = remote_calls.next().await {
                            if let Ok(response) = result {
                                let term = response.response_term();
                                if baseline.is_none_or(|baseline| term > baseline) {
                                    observer(term).await;
                                }
                            }
                        }
                    });
                }
                return BroadcastOutcome {
                    result: Ok(succeeded_requests),
                    highest_term,
                };
            }
        }

        let result = if quorum_predicate(succeeded_requests.keys()) {
            Ok(succeeded_requests)
        } else if let Some(error) = first_failure {
            Err(ClusterClientError::RemoteCallFailed(error))
        } else {
            Err(ClusterClientError::QuorumNotReached {
                request: format!("{request:?}"),
            })
        };
        BroadcastOutcome { result, highest_term }
    }

    async fn broadcast_call<Req, Resp, RemCall, SuccessPred, QuorumPred>(
        &self,
        request: &Req,
        remote_call_fn: RemCall,
        success_criteria: SuccessPred,
        quorum_predicate: QuorumPred,
        tolerate_errors: bool,
    ) -> BroadcastOutcome<HashMap<NodeId, Resp>>
    where
        Req: Debug + Clone + Send + 'static,
        RemCall: Fn(RemoteNode, Req) -> BoxFuture<'static, Result<Resp, RemoteNodeError>>,
        Resp: NodeAware + ResponseTerm + Send + 'static,
        SuccessPred: Fn(&Resp) -> bool,
        QuorumPred: Fn(Keys<NodeId, Resp>) -> bool,
    {
        // Snapshot the clients before awaiting: a DashMap shard guard must not
        // straddle a network call, or membership reconciliation blocks on it.
        let remotes: Vec<_> = self
            .remote_nodes
            .iter()
            .filter(|entry| entry.key() != &self.node_id)
            .map(|entry| entry.value().clone())
            .collect();
        let max_timeout = self.max_timeout;
        let mut remote_calls = remotes
            .iter()
            .map(|remote_node| {
                let request = request.clone();
                let call = remote_call_fn(remote_node.clone(), request);
                Box::pin(async move {
                    match timeout(max_timeout, call).await {
                        Ok(Ok(response)) => Ok(response),
                        Ok(Err(error)) => Err(RemoteCallError::Transport(error)),
                        Err(error) => Err(RemoteCallError::Timeout(error)),
                    }
                }) as RemoteCallFuture<Resp>
            })
            .collect::<FuturesUnordered<_>>();

        let mut succeeded_requests = HashMap::with_capacity(remote_calls.len());
        let mut highest_term = None;
        let mut first_failure = None;
        while let Some(result) = remote_calls.next().await {
            record_broadcast_result(
                result,
                &success_criteria,
                &mut succeeded_requests,
                &mut highest_term,
                &mut first_failure,
                tolerate_errors,
            );
        }

        let result = if quorum_predicate(succeeded_requests.keys()) {
            Ok(succeeded_requests)
        } else if let Some(error) = first_failure {
            Err(ClusterClientError::RemoteCallFailed(error))
        } else {
            Err(ClusterClientError::QuorumNotReached {
                request: format!("{request:?}"),
            })
        };
        BroadcastOutcome { result, highest_term }
    }
}

fn record_broadcast_result<Resp, SuccessPred>(
    result: Result<Resp, RemoteCallError>,
    success_criteria: &SuccessPred,
    succeeded_requests: &mut HashMap<NodeId, Resp>,
    highest_term: &mut Option<Term>,
    first_failure: &mut Option<RemoteCallError>,
    tolerate_errors: bool,
) where
    Resp: NodeAware + ResponseTerm,
    SuccessPred: Fn(&Resp) -> bool,
{
    match result {
        Ok(response) => {
            record_highest_term(highest_term, Some(response.response_term()));
            if success_criteria(&response) {
                succeeded_requests.insert(response.node_id().clone(), response);
            }
        }
        Err(error) if tolerate_errors => {
            warn!("[broadcast] remote call failed: {error}")
        }
        Err(error) => {
            // Keep draining the other replies so a higher-term response
            // can still be observed when a peer fails or times out.
            first_failure.get_or_insert(error);
        }
    }
}

fn record_highest_term(highest_term: &mut Option<Term>, term: Option<Term>) {
    if let Some(term) = term {
        *highest_term = Some(highest_term.map_or(term, |current| current.max(term)));
    }
}
