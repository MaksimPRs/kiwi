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
awaits every registry-owned job. The binary serves the client API with graceful shutdown on
Ctrl+C/SIGTERM, then shuts the node down before exiting.

## Docker

The `docker-configuration` branch has the reference `Dockerfile` and `docker-compose.yaml`.
Its builder copies `Cargo.toml`, `Cargo.lock`, `rafty/Cargo.toml`, `kiwi/Cargo.toml`, then
`rafty/src` and `kiwi/src`, and runs `cargo build --release -p kiwi --bin kiwi`; that matches
this crate layout. The image runs `/usr/local/bin/kiwi` with `RAFTY_CONFIG`,
`RAFTY_HTTP_LISTEN`, and per-node identity/address overrides from compose.

## Tests

```sh
cargo fmt --all --check
cargo test --locked -p kiwi
cargo test --locked -p rafty -p kiwi
cargo build --locked --workspace --all-targets
```
