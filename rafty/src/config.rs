//! Static bootstrap configuration.
//!
//! Every node starts from a [`Config`] loaded from YAML. The file is deliberately the
//! *initial* state only: once the cluster is running, membership is owned by the Raft
//! log (see [`crate::cluster`]) and the file is not consulted again.
//!
//! The struct derives [`serde::Deserialize`] directly, so the YAML shape and the Rust
//! type cannot drift apart. Durations accept a small human-readable format (`150ms`,
//! `2s`, `1h35m`, `2s50ms`; a bare number means milliseconds) and addresses are
//! [`NodeAddress`] values.
//!
//! Command-line and environment overrides live in the binary (`clap`), not here; see
//! `Valid<Config>::apply_overrides`.

use crate::cluster::{
    ClusterConfiguration, ClusterId, ClusterMember, ClusterMembership, ConfigurationError, NodeAddress,
};
use crate::node_state::NodeId;
use crate::transport::model::LogIndex;
use crate::transport::model::membership::JoinRequest;
use crate::validation::{Unvalidated, Valid};
use serde::{Deserialize, Deserializer, de};
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

mod validation;

const DEFAULT_CLUSTER_ID: &str = "rafty";
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(150);
const DEFAULT_ELECTION_TIMEOUT: Duration = Duration::from_secs(1);
const DEFAULT_REPLICATION_CHUNK_SIZE: usize = 1000;
const DEFAULT_SNAPSHOT_THRESHOLD: u64 = 1000;
const DEFAULT_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_cluster_id")]
    pub cluster_id: ClusterId,
    #[serde(rename = "current-node")]
    pub node_id: NodeId,
    pub listen: NodeAddress,
    pub advertise: NodeAddress,
    #[serde(default = "default_request_timeout", deserialize_with = "deserialize_duration")]
    pub request_timeout: Duration,
    #[serde(default = "default_heartbeat_interval", deserialize_with = "deserialize_duration")]
    pub heartbeat_interval: Duration,
    #[serde(default = "default_election_timeout", deserialize_with = "deserialize_duration")]
    pub election_timeout: Duration,
    /// Number of commands requested per log-replication round.
    #[serde(default = "default_replication_chunk_size")]
    pub replication_chunk_size: usize,
    /// Take a snapshot once `last_applied - snapshot_index >= threshold`.
    #[serde(default = "default_snapshot_threshold")]
    pub snapshot_threshold: u64,
    /// Period of the snapshot threshold check.
    #[serde(default = "default_snapshot_interval", deserialize_with = "deserialize_duration")]
    pub snapshot_interval: Duration,
    /// `true` only for the nodes that form the cluster for the first time.
    #[serde(default)]
    pub bootstrap: bool,
    /// Initial members (or, for a joining node, the seed nodes).
    pub nodes: HashMap<NodeId, NodeAddress>,
}

/// Values that a CLI or environment can override on top of the YAML file.
#[derive(Debug, Default, Clone)]
pub struct ConfigOverrides {
    pub cluster_id: Option<ClusterId>,
    pub node_id: Option<NodeId>,
    pub listen: Option<NodeAddress>,
    pub advertise: Option<NodeAddress>,
    pub bootstrap: Option<bool>,
}

/// An invalid bootstrap configuration.
#[derive(Debug, Error)]
pub enum ConfigValidationError {
    #[error("current-node must not be empty")]
    EmptyNodeId,
    #[error("listen address [{address}] must include a non-zero port")]
    ListenNotDialable { address: NodeAddress },
    #[error("advertise address [{address}] must include a non-zero port")]
    AdvertiseNotDialable { address: NodeAddress },
    #[error("advertise address [{address}] is a wildcard; other nodes cannot dial it")]
    WildcardAdvertise { address: NodeAddress },
    #[error("at least one node must be configured")]
    NoNodes,
    #[error("node id must not be empty")]
    EmptyNodeKey,
    #[error("node [{node_id}] has a non-dialable address [{address}]")]
    NodeNotDialable { node_id: NodeId, address: NodeAddress },
    #[error("duplicate node address [{address}]")]
    DuplicateNodeAddress { address: NodeAddress },
    #[error("current node [{node_id}] is configured at [{configured}] but advertises [{advertised}]")]
    AdvertiseMismatch {
        node_id: NodeId,
        configured: NodeAddress,
        advertised: NodeAddress,
    },
    #[error("bootstrap node [{node_id}] must be present in the nodes list")]
    BootstrapNodeMissing { node_id: NodeId },
    #[error("heartbeat-interval must be greater than zero")]
    ZeroHeartbeatInterval,
    #[error("election-timeout [{election_timeout:?}] must be greater than heartbeat-interval [{heartbeat_interval:?}]")]
    ElectionTimeoutTooShort {
        election_timeout: Duration,
        heartbeat_interval: Duration,
    },
    #[error("request-timeout must be greater than zero")]
    ZeroRequestTimeout,
    #[error("replication-chunk-size must be greater than zero")]
    ZeroReplicationChunkSize,
    #[error("snapshot-threshold must be greater than zero")]
    ZeroSnapshotThreshold,
    #[error("snapshot-interval must be greater than zero")]
    ZeroSnapshotInterval,
}

/// A failure while loading or parsing a bootstrap configuration.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("unable to read configuration [{}]: {source}", .path.display())]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid configuration [{}]: {source}", .path.display())]
    Invalid {
        path: PathBuf,
        #[source]
        source: Box<ConfigError>,
    },
    #[error("invalid configuration YAML: {0}")]
    Yaml(#[source] serde_saphyr::Error),
    #[error(transparent)]
    Validation(#[from] ConfigValidationError),
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
}

impl Config {
    /// Parses and validates a YAML document.
    pub fn from_yaml(yaml: &str) -> Result<Valid<Self>, ConfigError> {
        let Root { config } = serde_saphyr::from_str(yaml).map_err(ConfigError::Yaml)?;
        Ok(Unvalidated::new(config).validate()?)
    }

    /// Loads and validates a configuration file.
    pub fn load(path: impl AsRef<Path>) -> Result<Valid<Self>, ConfigError> {
        let path = path.as_ref();
        let contents = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::from_yaml(&contents).map_err(|source| ConfigError::Invalid {
            path: path.to_path_buf(),
            source: Box::new(source),
        })
    }

    /// The configuration every node is born with.
    ///
    /// A bootstrapping node starts with every listed node as a voter. A joining node
    /// starts with an *empty* voter set: it is not a member until the leader admits it,
    /// and an empty configuration can never form a quorum by accident. The seed
    /// addresses still live in [`Config::nodes`] and are used to build the transports
    /// the join job dials.
    pub fn initial_configuration(&self) -> Result<Valid<ClusterConfiguration>, ConfigurationError> {
        let members = if self.bootstrap {
            self.nodes
                .iter()
                .map(|(id, address)| ClusterMember::voter(id.clone(), address.clone()))
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        ClusterConfiguration::new(self.cluster_id.clone(), LogIndex::default(), members)
    }

    /// The membership this node starts with. See [`Config::initial_configuration`].
    pub fn initial_membership(&self) -> Result<Arc<ClusterMembership>, ConfigurationError> {
        Ok(Arc::new(ClusterMembership::new(self.initial_configuration()?)))
    }

    /// Nodes to contact when joining, excluding this node.
    pub fn seeds(&self) -> Vec<(&NodeId, &NodeAddress)> {
        self.nodes
            .iter()
            .filter(|(id, _)| **id != self.node_id)
            .collect()
    }

    /// Seed identities, ready to hand to [`crate::job::join::JoinJob`].
    pub fn seed_ids(&self) -> Vec<&NodeId> {
        self.seeds().into_iter().map(|(id, _)| id).collect()
    }

    /// The join request this node sends to a seed at startup.
    pub fn join_request(&self) -> JoinRequest {
        JoinRequest::new(self.cluster_id.clone(), self.node_id.clone(), self.advertise.clone())
    }
}

impl Valid<Config> {
    /// Applies CLI/environment overrides, then re-validates the whole configuration.
    ///
    /// The validated value is consumed: an invalid override cannot leave the caller
    /// holding a configuration that failed validation.
    pub fn apply_overrides(self, overrides: ConfigOverrides) -> Result<Self, ConfigValidationError> {
        let mut config = self.into_inner();
        if let Some(cluster_id) = overrides.cluster_id {
            config.cluster_id = cluster_id;
        }
        if let Some(node_id) = overrides.node_id {
            config.node_id = node_id;
        }
        if let Some(listen) = overrides.listen {
            config.listen = listen;
        }
        if let Some(advertise) = overrides.advertise {
            config.advertise = advertise;
        }
        if let Some(bootstrap) = overrides.bootstrap {
            config.bootstrap = bootstrap;
        }
        Unvalidated::new(config).validate()
    }
}

/// The YAML document has a single top-level `config` key.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Root {
    config: Config,
}

fn default_cluster_id() -> ClusterId {
    ClusterId::new(DEFAULT_CLUSTER_ID).expect("static cluster id is valid")
}

fn default_request_timeout() -> Duration {
    DEFAULT_REQUEST_TIMEOUT
}

fn default_heartbeat_interval() -> Duration {
    DEFAULT_HEARTBEAT_INTERVAL
}

fn default_election_timeout() -> Duration {
    DEFAULT_ELECTION_TIMEOUT
}

fn default_replication_chunk_size() -> usize {
    DEFAULT_REPLICATION_CHUNK_SIZE
}

fn default_snapshot_threshold() -> u64 {
    DEFAULT_SNAPSHOT_THRESHOLD
}

fn default_snapshot_interval() -> Duration {
    DEFAULT_SNAPSHOT_INTERVAL
}

fn deserialize_duration<'de, D>(deserializer: D) -> std::result::Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    parse_duration(&value).map_err(de::Error::custom)
}

/// An invalid duration string.
#[derive(Debug, Error)]
pub enum DurationError {
    #[error("duration must not be empty")]
    Empty,
    #[error("invalid duration [{value}]: expected a positive number")]
    NotAPositiveNumber { value: String },
    #[error("invalid duration [{value}]: unknown unit [{unit}]")]
    UnknownUnit { value: String, unit: String },
    #[error("invalid duration [{value}]: value is too large")]
    TooLarge { value: String },
    #[error("invalid duration [{value}]: expected a unit after [{number}]")]
    MissingUnit { value: String, number: u64 },
}

/// Parses `150ms`, `2s`, `1m`, `1h`, combinations such as `1h35m` or `2s50ms`,
/// and bare numbers interpreted as milliseconds.
///
/// Components are written as `<positive integer><unit>`. ASCII whitespace is allowed
/// between components and between a number and its unit, so `1h 35m` and `1 h 35 m`
/// are equivalent to `1h35m`. Every component needs an explicit unit; only an input
/// consisting solely of digits is treated as milliseconds.
pub fn parse_duration(value: &str) -> Result<Duration, DurationError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(DurationError::Empty);
    }

    if value
        .bytes()
        .all(|byte| byte.is_ascii_digit() || byte.is_ascii_whitespace())
    {
        let millis: NonZeroU64 = value
            .parse()
            .map_err(|_| DurationError::NotAPositiveNumber {
                value: value.to_owned(),
            })?;
        return Ok(Duration::from_millis(millis.get()));
    }

    let mut duration = Duration::ZERO;
    let mut remaining = value.trim_start();

    while !remaining.is_empty() {
        let (number, rest) = extract_number(value, remaining)?;
        remaining = rest.trim_start();
        let (unit, rest) = extract_unit(value, remaining, number)?;
        remaining = rest.trim_start();

        let too_large = || DurationError::TooLarge {
            value: value.to_owned(),
        };
        let component = match unit {
            "ns" => Duration::from_nanos(number),
            "us" => Duration::from_micros(number),
            "ms" => Duration::from_millis(number),
            "s" => Duration::from_secs(number),
            "m" => Duration::from_secs(number.checked_mul(60).ok_or_else(too_large)?),
            "h" => Duration::from_secs(number.checked_mul(3_600).ok_or_else(too_large)?),
            other => {
                return Err(DurationError::UnknownUnit {
                    value: value.to_owned(),
                    unit: other.to_owned(),
                });
            }
        };
        duration = duration.checked_add(component).ok_or_else(too_large)?;
    }

    Ok(duration)
}

fn extract_number<'a>(value: &'a str, remaining: &'a str) -> Result<(u64, &'a str), DurationError> {
    let number_end = remaining
        .find(|chr: char| !chr.is_ascii_digit())
        .unwrap_or(remaining.len());
    if number_end == 0 {
        return Err(DurationError::NotAPositiveNumber {
            value: value.to_owned(),
        });
    }
    let number: NonZeroU64 = remaining[..number_end]
        .parse()
        .map_err(|_| DurationError::NotAPositiveNumber {
            value: value.to_owned(),
        })?;
    Ok((number.get(), &remaining[number_end..]))
}

fn extract_unit<'a>(value: &'a str, remaining: &'a str, number: u64) -> Result<(&'a str, &'a str), DurationError> {
    let unit_end = remaining
        .find(|chr: char| !chr.is_ascii_alphabetic())
        .unwrap_or(remaining.len());
    if unit_end == 0 {
        return Err(DurationError::MissingUnit {
            value: value.to_owned(),
            number,
        });
    }
    Ok(remaining.split_at(unit_end))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_node::{ClusterClient, RemoteNode};
    use dashmap::DashMap;
    use rstest::rstest;

    const REFERENCE: &str = include_str!("../config.yaml");
    const JOINER: &str = include_str!("../config.joiner.yaml");

    const DUPLICATE_ADDRESS_CONFIG: &str = r#"
config:
  cluster-id: demo
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  bootstrap: true
  nodes:
    node1: node1:1001
    node2: node1:1001
"#;

    const MISSING_BOOTSTRAP_NODE_CONFIG: &str = r#"
config:
  cluster-id: demo
  current-node: node9
  listen: 0.0.0.0:1009
  advertise: node9:1009
  bootstrap: true
  nodes:
    node1: node1:1001
"#;

    const WILDCARD_ADVERTISE_CONFIG: &str = r#"
config:
  cluster-id: demo
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: 0.0.0.0:1001
  bootstrap: true
  nodes:
    node1: 0.0.0.0:1001
"#;

    const ELECTION_TIMEOUT_CONFIG: &str = r#"
config:
  cluster-id: demo
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  heartbeat-interval: 500ms
  election-timeout: 500ms
  bootstrap: true
  nodes:
    node1: node1:1001
"#;

    const INVALID_DURATION_CONFIG: &str = r#"
config:
  cluster-id: demo
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  request-timeout: two seconds
  nodes:
    node1: node1:1001
"#;

    const INVALID_SNAPSHOT_SETTINGS_CONFIG: &str = r#"
config:
  cluster-id: demo
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  replication-chunk-size: 0
  snapshot-threshold: 0
  snapshot-interval: 0s
  nodes:
    node1: node1:1001
"#;

    #[rstest]
    #[case::duplicate_address(DUPLICATE_ADDRESS_CONFIG, "duplicate node address")]
    #[case::bootstrap_node_absent(MISSING_BOOTSTRAP_NODE_CONFIG, "bootstrap node [node9] must be present")]
    #[case::wildcard_advertise(WILDCARD_ADVERTISE_CONFIG, "wildcard")]
    #[case::election_timeout_too_short(ELECTION_TIMEOUT_CONFIG, "election-timeout")]
    #[case::invalid_duration(INVALID_DURATION_CONFIG, "expected a positive number")]
    fn rejects_invalid_configuration(#[case] yaml: &str, #[case] expected_error: &str) {
        let error = Config::from_yaml(yaml).unwrap_err();
        let message = format!("{error:#}");

        assert!(message.contains(expected_error), "unexpected error: {message}");
    }

    #[test]
    fn parses_the_reference_configuration() {
        let config = Config::from_yaml(REFERENCE).unwrap();

        assert_eq!(config.node_id, NodeId::new("node1"));
        assert_eq!(config.cluster_id.as_str(), "rafty-dev");
        assert_eq!(config.listen.to_string(), "0.0.0.0:1001");
        assert_eq!(config.advertise.to_string(), "node1:1001");
        assert_eq!(config.nodes.len(), 3);
        assert!(config.bootstrap);
        assert_eq!(config.heartbeat_interval, Duration::from_millis(150));
        assert_eq!(config.election_timeout, Duration::from_secs(1));
        assert_eq!(config.replication_chunk_size, 1000);
        assert_eq!(config.snapshot_threshold, 1000);
        assert_eq!(config.snapshot_interval, Duration::from_secs(1));

        let configuration = config.initial_configuration().unwrap();
        assert_eq!(configuration.voter_count(), 3);
        assert!(configuration.is_voter(&NodeId::new("node2")));
    }

    /// Builds the node's [`ClusterClient`] from this static configuration.
    ///
    /// `remote_nodes` must contain a transport for every peer this node can dial.
    fn cluster_client(
        config: &Config,
        remote_nodes: DashMap<NodeId, RemoteNode>,
    ) -> Result<Arc<ClusterClient>, ConfigurationError> {
        Ok(Arc::new(ClusterClient::with_membership(
            config.node_id.clone(),
            config.initial_membership()?,
            Arc::new(remote_nodes),
            config.request_timeout,
        )))
    }

    #[test]
    fn parses_the_joiner_configuration() {
        let config = Config::from_yaml(JOINER).unwrap();

        assert_eq!(config.node_id, NodeId::new("node4"));
        assert!(!config.bootstrap);
        assert_eq!(config.seed_ids().len(), 3);
        assert_eq!(config.initial_configuration().unwrap().voter_count(), 0);

        let client = cluster_client(&config, DashMap::new()).unwrap();
        assert_eq!(client.configuration().index, LogIndex::default());
        assert_eq!(client.configuration().voter_count(), 0);
    }

    #[test]
    fn bootstrap_configuration_builds_a_client_with_all_voters() {
        let config = Config::from_yaml(REFERENCE).unwrap();
        let client = cluster_client(&config, DashMap::new()).unwrap();

        assert_eq!(client.configuration().voter_count(), 3);
        assert_eq!(client.configuration().quorum_size(), Some(2));
        assert!(client.configuration().is_voter(&NodeId::new("node2")));
    }

    #[test]
    fn parses_short_addresses_and_scale_suffixes() {
        let yaml = r#"
config:
  cluster-id: demo
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  request-timeout: 750ms
  heartbeat-interval: 100ms
  election-timeout: 1s
  bootstrap: true
  nodes:
    node1: node1:1001
    node2: "node2:1002"
"#;
        let config = Config::from_yaml(yaml).unwrap();

        assert_eq!(config.request_timeout, Duration::from_millis(750));
        assert_eq!(config.nodes[&NodeId::new("node2")].to_string(), "node2:1002");
    }

    #[test]
    fn a_joining_node_may_be_absent_from_the_seed_list() {
        let yaml = r#"
config:
  cluster-id: demo
  current-node: node4
  listen: 0.0.0.0:1004
  advertise: node4:1004
  bootstrap: false
  nodes:
    node1: node1:1001
    node2: node2:1002
"#;
        let config = Config::from_yaml(yaml).unwrap();

        assert!(!config.bootstrap);
        assert_eq!(config.seeds().len(), 2);
        assert_eq!(config.seed_ids().len(), 2);
        assert_eq!(config.join_request().node_id, NodeId::new("node4"));
        assert_eq!(
            config.initial_configuration().unwrap().voter_count(),
            0,
            "a node that has not joined yet must not be able to form a quorum"
        );
    }

    #[rstest]
    #[case::milliseconds("150ms", Duration::from_millis(150))]
    #[case::seconds("2s", Duration::from_secs(2))]
    #[case::minutes("1m", Duration::from_mins(1))]
    #[case::hours("1h", Duration::from_hours(1))]
    #[case::bare_number_is_milliseconds("250", Duration::from_millis(250))]
    #[case::bare_number_with_preceeding_whitespace_is_milliseconds(" 355", Duration::from_millis(355))]
    #[case::bare_number_with_following_whitespace_is_milliseconds("980 ", Duration::from_millis(980))]
    #[case::bare_number_with_surrounding_whitespace_is_milliseconds(" 1170  ", Duration::from_millis(1170))]
    #[case::whitespace_and_spaced_unit(" 2 s ", Duration::from_secs(2))]
    #[case::hours_and_minutes("1h35m", Duration::from_mins(95))]
    #[case::short_remainder("1h5m", Duration::from_mins(65))]
    #[case::seconds_and_milliseconds("2s50ms", Duration::from_millis(2_050))]
    #[case::seconds_and_milliseconds_with_prefixed_zero("2s050ms", Duration::from_millis(2_050))]
    #[case::sparse_combination("1h 49m", Duration::from_mins(109))]
    #[case::all_units("1h35m20s250ms", Duration::from_mins(95) + Duration::from_millis(20_250))]
    fn accept_valid_duration(#[case] input: &str, #[case] expected: Duration) {
        let result = parse_duration(input);
        assert!(result.is_ok(), "Parsing failed: {result:?}");
        assert_eq!(result.unwrap(), expected);
    }

    #[rstest]
    #[case::unknown_unit("2fortnights")]
    #[case::missing_unit("1h30")]
    #[case::non_numeric("two seconds")]
    #[case::misprinted_postfix("1sm")]
    #[case::zero("0s")]
    #[case::empty("")]
    fn reject_invalid_duration(#[case] input: &str) {
        assert!(parse_duration(input).is_err(), "expected [{input}] to be rejected");
    }

    #[test]
    fn numeric_duration_are_milliseconds() {
        let yaml = r#"
config:
  cluster-id: demo
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  request-timeout: 250
  nodes:
    node1: node1:1001
"#;
        let config = Config::from_yaml(yaml).unwrap();

        assert_eq!(config.request_timeout, Duration::from_millis(250));
    }

    #[test]
    fn parses_replication_and_snapshot_settings() {
        let yaml = r#"
config:
  cluster-id: demo
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  replication-chunk-size: 64
  snapshot-threshold: 512
  snapshot-interval: 250ms
  nodes:
    node1: node1:1001
"#;
        let config = Config::from_yaml(yaml).unwrap();

        assert_eq!(config.replication_chunk_size, 64);
        assert_eq!(config.snapshot_threshold, 512);
        assert_eq!(config.snapshot_interval, Duration::from_millis(250));
    }

    #[rstest]
    #[case::chunk_size("replication-chunk-size", "replication-chunk-size must be greater than zero")]
    #[case::snapshot_threshold("snapshot-threshold", "snapshot-threshold must be greater than zero")]
    #[case::snapshot_interval("snapshot-interval", "expected a positive number")]
    fn rejects_zero_replication_or_snapshot_settings(#[case] field: &str, #[case] expected: &str) {
        let yaml = INVALID_SNAPSHOT_SETTINGS_CONFIG.replace(
            "  replication-chunk-size: 0\n  snapshot-threshold: 0\n  snapshot-interval: 0s\n",
            &format!(
                "  {field}: 0{unit}\n",
                unit = if field == "snapshot-interval" { "s" } else { "" }
            ),
        );
        let error = Config::from_yaml(&yaml).unwrap_err();

        assert!(format!("{error:#}").contains(expected), "unexpected error: {error:#}");
    }

    #[test]
    fn overrides_are_applied_before_validation() {
        let config = Config::from_yaml(REFERENCE).unwrap();
        let config = config
            .apply_overrides(ConfigOverrides {
                node_id: Some(NodeId::new("node2")),
                advertise: Some("node2:1002".parse().unwrap()),
                listen: Some("0.0.0.0:1002".parse().unwrap()),
                ..ConfigOverrides::default()
            })
            .unwrap();

        assert_eq!(config.node_id, NodeId::new("node2"));
        assert_eq!(config.advertise.to_string(), "node2:1002");
    }
}
