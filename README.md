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
`/follower/heartbeat` routes remain for compatibility. The client KV routes below are served by
both routers too: the peer listener must serve them so a follower can forward a request to the
leader's advertised address. The binary binds both the client API listener (`--http-listen`) and
the peer listener (`listen`); a shutdown signal drains both before the node's jobs are stopped.

## Client KV API

The client-facing contract is served by `build_router` and by `build_peer_router`:

| Method and path | Request body | Success response |
| --- | --- | --- |
| `PUT /kv/{key}` | one payload object (below) | `200 {"key":"...","value":<payload>}` |
| `GET /kv/{key}` | none | `200 {"key":"...","value":<payload>}` |
| `DELETE /kv/{key}` | none | `200 {"key":"...","deleted":true}` |

`key` is one percent-decoded URL path segment and must not be empty. Deleting an absent key is
idempotent: the delete command is committed and returns `deleted: true`. A missing key on `GET` is
an explicit `404` with code `KeyNotFound`, not a successful `null`.

A value is a tagged JSON object with exactly a `type` and a `value` field:

```json
{"type": "integer", "value": 42}
{"type": "float", "value": 1.5}
{"type": "string", "value": "hello"}
{"type": "datetime", "value": "2026-12-31T15:00:00Z"}
```

`datetime` uses RFC 3339. Unknown types, the reserved `object` type, unknown fields, and malformed
JSON are rejected with `400 InvalidPayload` before any command can reach the leader or be appended.
`Command::Update` is never exposed, `Payload::Object` is not part of this contract, and `Get` is a
read, not a replicated command.

Timestamps are not part of the client contract. The leader assigns `Utc::now()` when it constructs
the replicated `Set` or `Delete`; a client-supplied `timestamp` is an unknown field and is
rejected. The timestamp is command metadata only, not a stored value, and is not returned by
`GET`.

### Routing and consistency

- A leader handles the request locally. A write goes through `State<Leader>::push` (the normal
  leader write path: append, replicate to quorum, commit, apply); handlers never mutate `Storage`.
  A read goes through `State<Leader>::linearizable_get`, which runs the read-index barrier: a
  current-term entry must be committed, leadership is confirmed by a quorum heartbeat round, and
  local apply must reach the read index before the value is read. A bare local `Storage::get` is
  never used by the handler.
- A follower with a known leader forwards the same method, path, and body to the leader's
  advertised peer address and relays the leader's status and JSON body verbatim. The forwarded
  request carries `x-kiwi-forwarded: 1`; a request that reaches a non-leader with that marker is
  rejected instead of being forwarded again, so a stale routing view cannot loop. The forwarding
  timeout is twice the configured `request-timeout` so the leader can finish its own quorum wait.
  Forwarding uses the same DI-owned `reqwest::Client` as peer RPCs, so it shares their connection
  pool and their no-proxy/no-redirect policy.
- A candidate, a follower with no known leader, or a request that cannot be forwarded reports a
  retryable `503`/`504`. A follower never appends a client write to its own log and never serves a
  value from its own lagging local state.

Every error response has the JSON body
`{"code": "<stable code>", "message": "<human message>", "retryable": <bool>}`:

| Status | Code | Retryable | Meaning |
| --- | --- | --- | --- |
| 400 | `InvalidKey`, `InvalidPayload`, `UnsupportedCommand` | false | the request is not part of the contract |
| 404 | `KeyNotFound` | false | the key is absent at the established read point |
| 503 | `NoLeader` | true | this node knows no leader to route to |
| 503 | `NotLeader` | true | a forwarded request reached a non-leader |
| 503 | `LeadershipChanged` | true | the leader's term changed; retry against the new leader |
| 503 | `ReadNotReady` | true | the leader has no committed entry from its term yet |
| 503 | `QuorumUnavailable` | true | leadership or the write could not be confirmed by a quorum |
| 503 | `LeaderUnavailable` | true | forwarding to the leader's address failed |
| 504 | `Timeout` | true | the quorum round or forwarded request timed out |
| 500 | `ApplyFailed`, `StorageFailed`, `ConsensusFailed`, `InternalError` | false | committed state could not be applied/read or an unexpected failure occurred |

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
