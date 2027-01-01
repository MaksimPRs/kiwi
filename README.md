# kiwi

Reference node for the `rafty` Raft library. The workspace has two crates:

- `rafty/` — the request-unaware consensus library.
- `kiwi/` — the node binary and HTTP composition layer. It uses only `rafty`'s public API;
  election, replication, membership, and job policy stay in `rafty`.

## Run

```sh
cargo run -p kiwi -- --config rafty/config.yaml
```

CLI flags (and their `RAFTY_*` environment fallbacks) override the YAML file:
`--node-id`, `--cluster-id`, `--listen`, `--advertise`, `--bootstrap`, `--http-listen`, and
`--config`. Precedence is CLI > environment > YAML > defaults. Configuration is loaded and
validated by `rafty::config::Config`; an invalid file exits with a readable error instead of
panicking.

The YAML `config:` block supports `cluster-id`, `current-node`, `listen`, `advertise`,
`request-timeout`, `heartbeat-interval`, `election-timeout`, `replication-chunk-size`,
`snapshot-threshold`, `snapshot-interval`, `bootstrap`, and `nodes`. Durations use the
library format (`150ms`, `2s`, ...). The timings, chunk size, snapshot threshold, and snapshot
interval are mapped into `rafty::supervisor::NodeConfig`; zero values are rejected during
configuration validation.

## Lifecycle

`kiwi::di_container` owns every shared allocation for one node as a singleton service: identity,
initial membership, `ClusterClient`, peer map, `ArcSwap<Node>`, `JobRegistry`, transition and
consensus locks, log, storage, `NodeConfig`, `NodeContext`, `NodeRuntime`, and `NodeSupervisor`.
Handlers inject the services they need, and the binary resolves the services the lifecycle
needs and passes them explicitly, so no second node or parallel set of handles is constructed.

- `bootstrap: true` — starts the supervisor and its role jobs immediately using the initial
  voter set.
- `bootstrap: false` — registers and starts a `JoinJob` for the configured seeds. The node's
  consensus jobs start only after the membership returned by a seed includes this node.

`kiwi::node::RunningNode::start` receives its dependencies explicitly and retains only the
`JobRegistry` and `NodeId` that `shutdown()` uses. It aborts the join waiter (if any) and
awaits every registry-owned job. The binary serves both the client API and the peer listener
with graceful shutdown on Ctrl+C/SIGTERM, then shuts the node down before exiting.

## Transport and HTTP scope

The peer transport interfaces live in `rafty::remote_node`. The DI container owns the node's
single `reqwest::Client` and registers the default `RemoteNodeFactory` built from it. The client
ignores system proxies and never follows redirects; TLS and HTTP/2 are disabled at compile time
by the workspace's `reqwest` feature selection. Each request carries its own timeout, so the
client has no client-wide deadline. The binary resolves the factory and passes it with the peer
map to `RunningNode::start`, which seeds a `RemoteNode` for every configured peer before the
bootstrap or join flow starts; the same factory is installed on `ClusterClient` for members
added later. `build_provider_for_with_factory` lets tests substitute another factory in the
container while the shared HTTP client remains available to forwarding handlers. The default
HTTP/JSON transport lives in `kiwi::transport`:

- `HttpTransport::new(client, address, timeout)` implements `CandidateClient`, `FollowerClient`,
  `LeaderClient`, and `JoinClient` over HTTP and exposes a `RemoteNode` via `remote_node()`. It
  clones the DI-owned client rather than creating one.
- `HttpRemoteNodeFactory::new(client, timeout)` implements `RemoteNodeFactory`. The DI container
  installs it as the default factory, so configured peers are dialable immediately and members
  added at runtime get a transport that shares the node's connection pool.

Every transport trait method is fallible: a connection failure, timeout, non-2xx status, or
undecodable body returns a typed `RemoteNodeError` instead of a `ClusterMessage`. `ClusterClient`
reports these as `RemoteCallError` / `ClusterClientError` failures; a failed call never counts
toward quorum and never contributes a term. Valid Raft rejections (for example `voted: false`, a
rejected append, a stale heartbeat/configuration, or a join redirect) are ordinary 2xx JSON
responses carrying the receiver's metadata.

The peer contract is `POST` with a JSON `ClusterMessage<T>` body on the peer listener (`listen`):

| Path | Request payload | Response payload | Owner operation |
| --- | --- | --- | --- |
| `/raft/vote` | `VoteRequest` | `VoteResponse` | `NodeSupervisor::process_vote` |
| `/raft/heartbeat` | `HeartbeatRequest` | `HeartbeatResponse` | `NodeSupervisor::process_heartbeat` |
| `/raft/append-entries` | `AppendEntriesRequest` | `AppendEntriesResponse` | `NodeSupervisor::process_append_entries` |
| `/raft/log` | `LogReplicationRequest` | `LogReplicationResponse` | `NodeSupervisor::handle_log_request` |
| `/raft/join` | `JoinRequest` | `JoinResponse` | `Node::handle_join` (leader admits, followers redirect) |
| `/raft/configuration` | `ConfigurationBroadcast` | `ConfigurationAck` | `Node::apply_configuration` |

Snapshot transfer uses the existing `LogReplicationResponse::snapshot` field on `/raft/log`; there
is no separate snapshot endpoint. The peer routes are also merged into the client API router (so
in-process tests can use the same handlers), and the legacy `/follower/vote` and
`/follower/heartbeat` routes remain for compatibility. The binary binds both the client API
listener (`--http-listen`) and the peer listener (`listen`); a shutdown signal drains both before
the node's jobs are stopped.

## Docker

The `docker-configuration` branch has the reference `Dockerfile` and `docker-compose.yaml`.
Its builder copies `Cargo.toml`, `Cargo.lock`, `rafty/Cargo.toml`, `kiwi/Cargo.toml`, then
`rafty/src` and `kiwi/src`, and runs `cargo build --release -p kiwi --bin kiwi`; that matches
this crate layout. The image runs `/usr/local/bin/kiwi` with `RAFTY_CONFIG`,
`RAFTY_HTTP_LISTEN`, and per-node identity/address overrides from compose.
The peer listener uses `listen` (`RAFTY_LISTEN`) and the compose file already publishes the
1001-1004 peer ports, so no Docker route or configuration change is required for the transport.

## Tests

```sh
cargo fmt --all --check
cargo test --locked -p kiwi
cargo test --locked -p rafty -p kiwi
cargo build --locked --workspace --all-targets
```
