# rafty

`rafty` is an asynchronous Rust library that implements the consensus core of the
[Raft](https://thesecretlivesofdata.com/raft/) algorithm: leader election, heartbeats, quorum RPCs, log
replication, and application of committed commands to storage.

The crate is deliberately **request-unaware**. It knows about node roles, terms, peers, a
replicated command log, materialized storage, and the background jobs that drive them. It knows
nothing about HTTP, client sessions, dependency injection, or a particular serialization format.
A server such as an HTTP layer is expected to own the `Node` handle, match it to the current role,
and call the appropriate consensus operations.

> **Status: early prototype.** This is library-only code. The `CommandLog` and `Storage`
> implementations are stubs, there is no network transport, persistence, cluster configuration
> loader, or binary in this checkout. See [Current limitations](#current-limitations-wip) before
> relying on it for anything durable.

## How Raft is modelled here

A Raft cluster keeps a replicated log consistent by electing a single leader for a term and having
that leader replicate commands to a quorum of followers. The implementation is split into three
ideas:

1. **A typed state machine.** Each node is in exactly one role, and each role exposes only the
   operations that are valid in it. Invalid operations are rejected by the type system: each role
   is a separate state type, and the erased `Node` is matched on its current variant.
2. **A shared node handle.** The current state should live behind any container, which provides
   atomic replacements of the state, so request handlers can read it without a lock while
   background jobs replace it. On way to achieve that is to use `ArcSwap` struct from
   [arc-swap](https://crates.io/crates/arc-swap) crate.
3. **Registry-driven background work.** Timers are not hidden inside the node. They are `Job`s
   owned by a `JobRegistry`; each job executes one bounded unit of work when the registry says so.
   The registry owns the task, the timers, and cancellation.

```mermaid
flowchart LR
    Caller["Request handlers / future HTTP layer"]

    subgraph Core["rafty"]
        Supervisor["NodeSupervisor<br/>owns role transitions"]
        Handle["Shared node handle<br/>ArcSwap Node"]
        State["Typed state<br/>Follower / Candidate / Leader"]
        Log["CommandLog trait"]
        Store["Storage trait"]
        Jobs["JobRegistry"]
        Election["ElectionCountdownJob"]
        Heartbeat["HeartbeatPollingJob"]
        Replication["LogReplicationJob"]
        Cluster["ClusterClient"]
        Remote["RemoteNode per peer"]
    end

    Caller -->|"match on Node role"| Handle
    Caller -->|"start / step_down / process_heartbeat / process_vote"| Supervisor
    Supervisor -->|"commit state, stop/start jobs"| Handle
    Supervisor --> Jobs
    Supervisor -->|"injects the client + log into the round"| Replication
    Handle --> State
    State --> Log
    State --> Store
    State --> Cluster
    Jobs --> Election
    Jobs --> Heartbeat
    Jobs --> Replication
    Election -->|"run_election"| Supervisor
    Heartbeat -->|"send_heartbeat"| Supervisor
    Cluster --> Remote
    Remote --> Peers["Peer RPC clients<br/>Candidate / Follower / Leader"]
    Replication --> Log
```

### Roles and typed states

`State<S>` carries:
- the node identity;
- the cluster client;
- the log;
- the storage;
- and the current term.

It carries no job machinery: no job registry, no `NodeConfig`, and no method that starts a job.
Which job runs belongs to `NodeSupervisor`.

`S` is one of the sealed marker types `Follower`, `Candidate`, or `Leader`.
Only operations that make sense in that role are implemented, so the compiler prevents, for
example, sending a leader heartbeat from a follower state.

`Node` is the erased, publicly matchable union of the three states. It is the handle stored in
atomic container like `ArcSwap`; callers match on the role before acting:

```rust
let node = node.load();
let Node::Leader(leader) = &*node else {
    return Err("this operation requires a leader"); // your application error
};
leader.push(command).await?;
```

Matching borrows the typed state from the snapshot; the snapshot is an `Arc`, so it is safe to hold
the state across an `await`.

```mermaid
stateDiagram-v2
    [*] --> Follower: State\:\:new (Follower)
    Follower --> Candidate: election timeout / into_candidate()
    Candidate --> Leader: start_election() wins a quorum
    Candidate --> Follower: election rejected or timed out
    Leader --> Follower: heartbeat / explicit step_down(leader_id)
    Follower --> Follower: heartbeat / catch-up replication
    note right of Leader
        NodeSupervisor steps a leader down on
        an equal or newer heartbeat term. The
        raw State API still requires an
        explicit transition.
    end note
    note right of Follower
        A steady-state heartbeat (same term,
        same leader, no catch-up) only re-arms
        the countdown: NodeSupervisor serves it
        without the transition lock.
    end note
```

A node is always constructed as a `Follower`; the other states are reached through
transitions. The transition consumes `self` and returns the next typed state, reusing the same
`node_id`, shared `term`, `log`, `storage`, and `cluster client`.

`State::into_*` is a pure value conversion. A transition becomes visible only when
`NodeSupervisor` commits it to the `ArcSwap`; the supervisor then stops the jobs of the old role and
starts the jobs of the new one. Stale states (clones taken before the commit) can still be converted,
but they cannot rewrite the job set.

Role changes and writes to the shared node are serialized by the supervisor's transition mutex.
Inbound heartbeats are not all equal: `process_heartbeat` validates the term once without the lock
(a heartbeat older than the local term is rejected for every role), then picks a path. A steady-state
follower heartbeat — same term, sender already recorded as leader, no catch-up to start — does not
change the shared node at all; it is served lock-free by re-arming the countdown. Before doing so it
checks that the node it validated is still the installed one (`Arc::ptr_eq`) and falls back to the
locked path if a transition committed in between. The lock is taken when the heartbeat carries a new
term or leader, has to start a catch-up round, or forces a candidate or leader to step down; the
locked path re-loads the node, because the term may have advanced since validation.

### Terms and elections

The term is an `Arc<AtomicU64>` shared by every state derived from the same node, so advancing it
through one handle is immediately visible through the others. It starts at zero.

An election works as follows:

- `State<Candidate>::start_election` increments the term once and broadcasts `VoteRequest` to the
  configured peers with a fixed 500 ms timeout.
- A peer grants a vote when the requested term is higher than its current term; a vote in the same
  or an older term is denied. Unknown candidates are rejected without touching the term.
- If enough peers voted for the same candidate, node transitions to a `State<Leader>`. Otherwise it returns to a
  `State<Follower>` with no known leader, and the election may be retried by the countdown job.
  Leader assigned later with subsequent `heartbeat` messages
- A vote reply only counts while its term still equals the node's current term. If a vote request for
  a higher term arrives while the replies are in flight, that term is adopted and the pending
  replies for the old term are dropped, so a candidate cannot win an election it no longer holds.
- A won quorum is re-checked against the term the election started in before the leader state is
  installed. If the node adopted a higher term in the meantime, the win is discarded and the
  candidate steps back to a follower instead of leading a term it never won.
- Inbound vote requests are handled by `NodeSupervisor::process_vote`, which takes the transition
  lock. A vote that arrives while an election is in flight waits for that election to be committed,
  then is answered against the role it installed: a winning candidate becomes leader and steps down
  to a follower for the higher term in the same transition sequence. This is what makes the term
  check above deterministic rather than a race that the caller has to win.

```mermaid
sequenceDiagram
    autonumber
    participant Timer as ElectionCountdownJob
    participant Supervisor as NodeSupervisor
    participant Handle as Node handle
    participant Candidate as Candidate state
    participant Cluster as ClusterClient
    participant Peers as Remote peers

    Timer->>Supervisor: run_election_from_countdown()
    Supervisor->>Supervisor: lock transition
    Supervisor->>Handle: commit Candidate
    Supervisor->>Candidate: start_election()
    Candidate->>Candidate: term += 1
    Candidate->>Cluster: ask_for_vote(VoteRequest)
    Cluster->>Peers: broadcast with per-call timeout
    Peers-->>Cluster: VoteResponse
    Cluster-->>Candidate: quorum reached or error
    Candidate-->>Supervisor: leader or recovered follower
    alt quorum reached
        Supervisor->>Handle: commit Leader
        Supervisor->>Supervisor: start HeartbeatPollingJob
        Timer-->>Timer: Control::Done
    else rejected or timed out
        Supervisor->>Handle: commit Follower
        Timer-->>Timer: Control::Continue (same run)
    end
```

The timeout that triggers an election is owned by `ElectionCountdownJob`, not by the state
machine. Its delay is redrawn from a range on every reset (`AfterQuiet` trigger), which is how
split votes are reduced. The job asks `NodeSupervisor` to run the transition, so the job never
replaces the shared node itself.

### Heartbeats and catch-up replication

A leader periodically broadcasts a `HeartbeatRequest` containing its last changed timestamp. On the
receiving node, `NodeSupervisor::process_heartbeat` decides whether anything besides the election
deadline has to change: a steady-state follower heartbeat re-arms the countdown without the
transition lock, while a heartbeat with a new term or leader, or one that finds the follower behind,
takes the lock. `State<Follower>::process_heartbeat` merges the term upwards and records the sender
as the leader; a heartbeat in the current term is accepted only from the leader that term already
installed, so a different sender — or any sender while no leader is known for that term — is
rejected. The supervisor then builds and starts the catch-up round, because job wiring is
its responsibility, not the state's. The commit registers a one-shot `LogReplicationJob` that pulls
commands from the leader in chunks until the cursor stops moving.

The round is bound to the leader it dials and to the local cursor it was created with. Every commit on
the locked path (re)starts it: a round that is already in flight is replaced, and a round that is not
needed asks the leader for entries after the local cursor and stops on the empty reply. That costs one
rare request and keeps the commit free of job-registry and cursor checks; the lock-free path already
keeps steady-state heartbeats away from it.

```mermaid
sequenceDiagram
    autonumber
    participant HB as HeartbeatPollingJob
    participant Supervisor as NodeSupervisor
    participant Cluster as ClusterClient
    participant Peer as Remote peer
    participant Handle as Node handle
    participant Follower as Follower state
    participant Jobs as JobRegistry
    participant Rep as LogReplicationJob
    participant Log as CommandLog

    HB->>Supervisor: send_heartbeat()
    Supervisor->>Cluster: heartbeat(last_change)
    Cluster->>Peer: HeartbeatRequest to every peer

    Note over Peer,Supervisor: on the receiving node
    Peer->>Supervisor: process_heartbeat(request)
    Supervisor->>Supervisor: validate term · no lock (stale → Err, nothing changes)
    alt steady-state follower: same term and leader, no catch-up to start
        Supervisor->>Jobs: re-arm ElectionCountdown · no lock, no node write
    else transition required
        Supervisor->>Supervisor: lock transition, re-load the node
        opt candidate or leader on an equal or newer term
            Supervisor->>Supervisor: step down to follower
            Supervisor->>Jobs: stop leader jobs
        end
        Supervisor->>Follower: clone, fetch_max(term), record leader
        Supervisor->>Handle: store updated follower
        Follower->>Jobs: register_and_start(LogReplicationJob)
        Rep->>Cluster: ask_for_log(cursor, chunk_size)
        Cluster-->>Rep: commands + next cursor
        Rep->>Log: push_all(commands)
        Supervisor->>Jobs: re-arm ElectionCountdown
    end
```

Heartbeats are sent to **all** configured peers and awaits response from them; ordinary writes,
  commits, and votes are sent to all peers as well, but it awaits only for a successful responses,
  which are enough for quorum. The replication job stops when the cursor stops advancing, and it
  gives up on a failed request. A later heartbeat can schedule it again.

### Writes and commits [WIP]

`push` appends a write or modify command to the log and broadcasts it. `commit` asks the peers to
acknowledge the key, then applies the committed payload to storage. Reads are classified by
`CommandType`, but a `Get` is a no-op in the push path and the state API does not expose a read
operation yet.

```mermaid
sequenceDiagram
    autonumber
    participant Caller
    participant Leader as Leader state
    participant Log as CommandLog
    participant Cluster as ClusterClient
    participant Peers
    participant Store as Storage

    Caller->>Leader: push(Command::Set)
    Leader->>Log: push(command)
    Leader->>Cluster: broadcast command
    Cluster->>Peers: send_payload
    Peers-->>Cluster: quorum acknowledgements
    Cluster-->>Leader: Ok
    Caller->>Leader: commit(key)
    Leader->>Cluster: broadcast CommitRequest
    Cluster->>Peers: commit
    Peers-->>Cluster: quorum acknowledgements
    Cluster-->>Leader: Ok
    Leader->>Log: commit(key) returns Payload
    Leader->>Store: push(key, payload)
```

A follower has the same `push` and `commit` methods for local wiring, but they do not forward
anything to the leader in the current implementation. In a cluster, writes must be routed to the
leader by the server layer.

### Timestamp-based log [WIP]

The current log uses `DateTime<Utc>` as its cursor instead of Raft's `(index, term)` pair:

- `CommandLog::get_last_change` returns the timestamp of the latest entry.
- A `HeartbeatRequest` carries the leader's latest timestamp.
- `LogReplicationRequest { cursor_from, chunk_size }` asks for entries after a cursor.
- `LogReplicationResponse { cursor_id, commands }` returns the next cursor.

This keeps the prototype small and makes catch-up easy to express, but it does not yet provide
Raft's log matching property, per-entry terms, a commit index, or conflict/truncation handling.
Those are important for a production implementation; see the limitations below.

### Jobs

A `Job` is a listener for a `Trigger`, not a task that loops forever:

```rust
#[async_trait]
pub trait Job: Debug + Send + Sync + 'static {
    async fn execute(&self, context: &JobContext) -> Control;
    fn key(&self) -> JobKey;
    fn trigger(&self) -> Trigger;
}
```

- `Control::Continue` asks the registry to schedule the next execution.
- `Control::Done` ends the driver loop. A `Trigger::Once` job always ends after one execution.
- `Trigger::Once` runs immediately.
- `Trigger::Every(period)` runs immediately and then every period.
- `Trigger::AfterQuiet(range)` waits for a random duration in `range`; `JobRegistry::reset`
  redraws the deadline. This is the election countdown trigger.

Jobs must not spawn detached tasks or block forever: `JobRegistry::stop` cancels the driver task,
aborts it, and waits for it, and the registry remains the owner of timers and cancellation.

Each `JobRegistry::start` creates a new `JobContext` generation. Starting a job that is already
running does not warn and return: the previous context is fenced, its driver is cancelled, and the
new run replaces it. A job should check `context.is_current()` at the start of `execute` and again
after any suspension point that precedes a side effect, so a stale run cannot act after the
replacement.

`stop` stays async. It must not be called from inside the job being stopped, because it awaits that
job's own `JoinHandle`. The election countdown is the one job that triggers a transition; the
supervisor excludes it from the stop list so it can return `Control::Done` itself.

### Peer RPC and quorum

`RemoteNode` bundles one transport client per role:

- `CandidateClient::ask_for_vote`
- `FollowerClient::request_log`
- `LeaderClient::send_payload`, `commit`, and `heartbeat`

`ClusterClient` fans a broadcast request out to the peer map, applies a per-call timeout, and stops
as soon as enough responses satisfy the operation's predicate. For writes, commits, and votes, the
quorum predicate is `successful_remote_calls * 2 >= remote_nodes.len()`; this assumes the map
contains the peers but **not** the local node. An empty or self-only map short-circuits to success,
which makes a single-node cluster usable.

## Components at a glance

| Module | Contents |
| --- | --- |
| `config` | `Config`, YAML loading, static bootstrap configuration, and `ConfigValidationError`. |
| `cluster` | `ClusterId`, `NodeAddress`, `ClusterConfiguration`, `ConfigChange`, `ConfigurationPlan`, and `ClusterMembership`. |
| `node_state` | `NodeId`, `Node`, `State<S>`, and the sealed `Follower`, `Candidate`, `Leader` states. Pure typed transitions and role-scoped operations live here. |
| `supervisor` | `NodeSupervisor` and `NodeConfig`. Commits role transitions, serializes writers, and builds, starts, and stops the role jobs. |
| `job` | `Job`, `JobContext`, `JobKey`, `Trigger`, `Control`, `JobRegistry`, plus `ElectionCountdownJob`, `HeartbeatPollingJob`, and `LogReplicationJob`. |
| `remote_node` | `RemoteNode`, `ClusterClient`, and the `CandidateClient` / `FollowerClient` / `LeaderClient` transport traits. |
| `validation` | The shared `Validate` / `ValidateWith` traits and the `Unvalidated<T>` / `Valid<T>` wrappers. |
| `error` | Crate-level `Error` aggregator and `Result` alias; each domain's errors live with its module. |
| `transport::model` | `ClusterMessage<T>`, `Metadata`, `NodeAware`, `Key`, and the command, heartbeat, commit, log, and vote payloads. |
| `log` | The `CommandLog` trait and an unimplemented `InMemoryCommandLog`. |
| `storage` | The `Storage` trait and an unimplemented `InMemoryStorage`. |

Wire types:

- `ClusterMessage<T> { metadata: Metadata { node_id, term }, payload: T }` is the envelope for
  every RPC. It dereferences to its payload.
- `Command`s are classified by `CommandType`:
  - `Write`:
    - `Set`
    - `Delete`
  - `Modify`:
    - `Commit`
    - `Update`
  - `Read`:
    - `Get`
- `Payload` is `Integer`, `Float`, `String`, `DateTime`, or `Object` (WIP).
- `Key` and `NodeId` are cheap `Arc<str>` wrappers.

## Errors

`rafty` exposes typed errors instead of `anyhow::Error`. Every fallible operation returns the
error type defined beside the abstraction it fails in:

| Area | Location |
| --- | --- |
| Cluster id and address parsing | `rafty::cluster::{ClusterIdError, NodeAddressError}` |
| Cluster configuration and membership | `rafty::cluster::{ConfigurationError, MembershipError, JournalError}` |
| Bootstrap configuration | `rafty::config::{ConfigError, ConfigValidationError, DurationError}` |
| Command log | `rafty::log::LogError` |
| Storage | `rafty::storage::StorageError` |
| Remote transports | `rafty::remote_node::RemoteNodeError` |
| Cluster RPCs and membership changes | `rafty::remote_node::ClusterClientError` |
| Typed node state operations | `rafty::node_state::NodeStateError` |
| Supervisor operations | `rafty::supervisor::SupervisorError` |

Callers can match on the variant they care about, and the `Display` implementation still carries
the context needed for logs:

```rust
use rafty::supervisor::SupervisorError;

match supervisor.process_heartbeat(heartbeat).await {
    Ok(()) => {}
    Err(SupervisorError::StaleHeartbeat {
        request_term,
        local_term,
    }) => {
        // Reject the stale heartbeat and keep the local term.
    }
    Err(error) => return Err(error.into()),
}
```

`rafty::error::Error` aggregates every domain for applications that prefer one error type at
their boundary, and `rafty::error::Result<T>` is the matching result alias. The port traits
(`CommandLog`, `Storage`, `ConfigurationJournal`, and `RemoteNodeFactory`) return their own
typed wrapper; implementations wrap custom failures with `LogError::new(...)`,
`StorageError::new(...)`, `JournalError::new(...)`, or `RemoteNodeError::new(...)`, which
preserves the original error as the source.

## Validation

Validation is kept out of business methods. Shared machinery lives in `rafty::validation`:

- `Validate` checks a value that is valid on its own.
- `ValidateWith<C>` checks a value relative to a context; a tuple can be the context type.
- `Unvalidated<T>` wraps a value before checking it. `Unvalidated::validate()` returns a
  `Valid<T>` only after the check succeeds, and `Unvalidated::validate_with(context)` does the
  same for contextual checks.

The trait implementations live in `src/config/validation.rs` and
`src/cluster/validation.rs`, next to but separate from the operations. `Valid<T>` has no
mutable access, no `Deserialize` implementation, and no unchecked constructor, so
validation cannot be bypassed by mutating, deserializing, or manually constructing a
validated value.

Context-dependent checks produce plans rather than a bare `Valid<T>`. A `Valid<ConfigChange>`
would not record which `ClusterConfiguration` it was checked against; a `ConfigurationPlan`
does. `ClusterConfiguration::change_plan(&change)` validates the change against the current
configuration and returns a plan containing the already-validated next configuration. The
leader and follower install from that plan, so the preconditions are not checked again.

Current entry points:

- `Config::from_yaml` and `Config::load` return `Valid<Config>`. `Valid<Config>::apply_overrides`
  consumes the value and revalidates it, so a failed override cannot leave a validated
  configuration behind.
- `ClusterConfiguration::new` returns `Valid<ClusterConfiguration>`, and `ClusterMembership`
  constructors require it. Incoming snapshots are checked with
  `ValidateWith<ClusterConfiguration>` (cluster id, stale index, structural validity) before
  installation.
- `ConfigChange::validate_with(&current)` holds the membership transition rules;
  `ConfigChange::apply` consumes a `Valid<ClusterConfiguration>`, checks the change against
  it, applies the validated change, and revalidates the result before returning `Valid`.
  `ClusterConfiguration::applied` remains a convenience that returns the plan's next
  configuration.

## Usage

The crate exposes traits for its external dependencies and in-memory implementations. To customize
  library for personal needs, several traits provided:

1. a `CommandLog` trait;
2. a `Storage` trait;
3. per-peer transport client traits (`CandidateClient`, `FollowerClient`, `LeaderClient`);
  the three role traits;
4. a Tokio runtime (or `JobRegistry` can own one).

The integration tests use small in-memory fakes for all of these;
[`tests/support/mod.rs`](tests/support/mod.rs) is the best working reference.

### 1. Implement the log and storage ports

```rust
use rafty::log::LogError;
use rafty::storage::StorageError;

pub trait CommandLog: Debug + Send + Sync {
    fn push(&self, cmd: Command) -> Result<(), LogError>;
    fn push_all(&self, cmds: Vec<Command>) -> Result<(), LogError>;
    fn commit(&self, key: Key) -> Result<Payload, LogError>;
    fn get_commands(&self, since: DateTime<Utc>) -> Result<Vec<Command>, LogError>;
    fn get_last_change(&self) -> Option<DateTime<Utc>>;
}

pub trait Storage: Debug + Send + Sync {
    fn push(&self, key: Key, payload: Payload) -> Result<(), StorageError>;
    fn get(&self, key: Key) -> Result<Option<Payload>, StorageError>;
}
```

`CommandLog` is the replicated, ordered command history. `Storage` is the materialized key-value
state that `commit` applies to. The provided `InMemoryCommandLog` and `InMemoryStorage` are
placeholders whose methods call `todo!()`; do not instantiate them expecting them to work at current stage (WIP).

### 2. Build the cluster client

```rust
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use rafty::node_state::NodeId;
use rafty::remote_node::{ClusterClient, RemoteNode};

// `vote_client`, `log_client`, and `leader_client` are your transport
// implementations of CandidateClient, FollowerClient, and LeaderClient.
let peer_node = RemoteNode::new(vote_client, log_client, leader_client);

let cluster = Arc::new(ClusterClient::new(
    NodeId::new("current_node"),
    Arc::new(HashMap::from([(NodeId::new("peer_node"), peer_node)])),
    Duration::from_millis(100), // per-RPC timeout
));
```

The peer map contains the other nodes only. Keep the local node out of it; the quorum calculation
expects that.

### 3. Create the node state and supervisor

```rust
use arc_swap::ArcSwap;
use rafty::job::registry::JobRegistry;
use rafty::node_state::{Node, NodeId, State, states::Follower};
use rafty::supervisor::{NodeConfig, NodeSupervisor};

// The registry is owned by the supervisor. The state has no job machinery.
let jobs = Arc::new(JobRegistry::from_current());

let log = Arc::new(KvLog::default());         // your CommandLog from step 1
let storage = Arc::new(KvStorage::default()); // your Storage from step 1

// The config is the supervisor's: it reads the timing fields and the
// replication chunk size for the rounds it starts.
let config = Arc::new(NodeConfig::default());

// All nodes start as followers. The type argument is required because the
// state parameter cannot be inferred from the constructor arguments.
let follower = State::<Follower>::new(
    NodeId::new("node1"),
    Arc::clone(&cluster),
    Arc::clone(&log),
    Arc::clone(&storage),
);

// The caller owns the shared handles and injects them: the supervisor builds
// the catch-up round from the same client and log the state uses.
let node = Arc::new(ArcSwap::from_pointee(Node::Follower(follower)));
let supervisor = NodeSupervisor::new(
    Arc::clone(&node),
    Arc::clone(&jobs),
    config,
    cluster,
    log,
);
```

`JobRegistry::from_current()` uses the current Tokio runtime and panics if called outside one. Use
`JobRegistry::new(runtime)` if the registry should own a runtime instead.

`NodeSupervisor` is the component that replaces the node state. Keep the `Arc<ArcSwap<Node>>`,
`Arc<JobRegistry>`, `Arc<ClusterClient>` and `Arc<dyn CommandLog>` handles you injected; do not create
a second node handle and swap it yourself, because that would bypass job lifecycle management.
`supervisor.load()` returns a snapshot of the current role.

### 4. Start the follower jobs

```rust
supervisor.start().await?;
```

`start` inspects the current role. A follower gets an `ElectionCountdownJob`; a leader gets a
`HeartbeatPollingJob`. Calling it again replaces the previous run. The countdown's range and
the heartbeat period come from `NodeConfig`.

### 5. Let the countdown run an election

Elections are triggered by the countdown that `start` installed jobs. When its deadline passes,
`ElectionCountdownJob` calls the supervisor's `run_election_from_countdown`, which stops the
follower jobs, installs the candidate state, runs one election, and then installs either the
leader state (starting heartbeats) or the follower state. A won election ends the countdown; a
lost one leaves the same run timing the next attempt.

When a leader must step down, use:

```rust
supervisor.step_down(leader_id).await?;
```

From a candidate or a leader this stops heartbeat polling, stops any replication job, installs a
follower that follows `leader_id`, and starts a fresh countdown; called on a follower it only
records the new leader. In both cases the commit re-registers the catch-up round for `leader_id`,
because the round is bound to the leader it dials. The explicit `State::into_candidate` /
`start_election` / `into_follower` methods still exist, but they are pure state conversions: they
do not start or stop jobs.

### 6. Write and commit through a leader

```rust
use chrono::Utc;
use rafty::storage::Storage;
use rafty::transport::model::Key;
use rafty::transport::model::command::{Command, Payload};

// Match the current role, then call the operation. The snapshot is an Arc
// clone, so no ArcSwap guard is held across the await.
let node = node.load();
let Node::Leader(leader) = &*node else {
    return Err("this operation requires a leader"); // your application error
};
let key = Key::new("greeting");

leader
    .push(Command::Set(
        key.clone(),
        Payload::String("hello".into()),
        Utc::now(),
    ))
    .await?;

leader.commit(key).await?;

// Reads are not exposed by State yet: query the materialized Storage directly.
let value = storage.get(Key::new("greeting"))?;
```

`push` logs locally before broadcasting; if the broadcast fails, the command is already in the
log. `commit` broadcasts the commit before applying it locally. The write path has no retries or
rollback; (WIP) both behaviours are prototype-level, not the final consistency story.

### 7. Update a follower from a heartbeat

Route inbound heartbeats through the supervisor:

```rust
supervisor.process_heartbeat(heartbeat).await?;
```

A heartbeat older than the local term is rejected for every role before any state is touched. For a
steady-state follower — same term, sender already recorded as leader, no catch-up to start — the call only
re-arms the election countdown: no transition lock and no write to the shared node. A heartbeat in the
follower's current term from another sender is rejected and changes nothing. Otherwise, under
the transition lock, a follower merges the term and records the sender as leader, while a candidate or
leader steps down to a follower that follows the sender; the countdown is re-armed in both cases.
Because job wiring belongs to the supervisor, the commit then builds and registers the catch-up
round for the leader the heartbeat installed — from the same cluster client and log the state was
given, the leader id stored in the follower, and its live term handle. A round that is not needed
stops on the leader's empty reply.

The raw `State<Follower>::process_heartbeat` only merges the term and records the leader: it does not
reset the countdown, does not start or stop jobs, and does not step a candidate or leader down. A
heartbeat at the current term is rejected unless it comes from the installed leader; a follower that
participated in a term without ending up with a leader rejects a heartbeat at that term as well and
waits for a newer term. Use the supervisor for the managed path.

`Node` has no interior mutability. If you must mutate a raw state, clone it from the handle, mutate
the clone, and commit it with `ArcSwap::compare_and_swap`; then update the job set yourself. The
supervisor already serializes its own writers, so do not mix the two paths.

### 8. Implement a custom job

```rust
use async_trait::async_trait;
use rafty::job::registry::{Control, Job, JobContext, JobKey, Trigger};

#[derive(Debug)]
struct MyJob;

#[async_trait]
impl Job for MyJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }
        // Do one bounded unit of work, then return.
        Control::Continue
    }

    fn key(&self) -> JobKey {
        // JobKey is a closed enum today. A new job kind currently has to
        // reuse one of the built-in keys, which means it cannot run
        // alongside that built-in job.
        JobKey::LogReplication
    }

    fn trigger(&self) -> Trigger {
        Trigger::Every(Duration::from_secs(30))
    }
}

jobs.register_and_start(Arc::new(MyJob));
```

## Supervisor reference

| Method | Effect |
| --- | --- |
| `start()` | Installs the jobs of the current role. Replaces existing runs. |
| `step_down(leader_id)` | Any role -> follower following `leader_id`, with a fresh countdown; the catch-up round is re-registered for `leader_id`. |
| `process_heartbeat(request)` | Resets the countdown, (re)starts the catch-up round, or steps down on an equal/newer term. Every commit on the locked path re-registers the round for the leader it installed; a round that is not needed stops on the leader's empty reply. A steady-state follower heartbeat (same term and leader, no catch-up) is served without the transition lock; a stale term is rejected before any path is chosen. |
| `process_vote(request)` | Answers an inbound vote request under the transition lock. A leader that sees a higher term steps down to a leaderless follower before granting; a vote for its own term is denied. A request that arrives during an election waits for the election to commit. |
| `send_heartbeat()` | Sends one heartbeat if the node is still leader; `Ok(false)` means it stepped down. |
| `load()` | Snapshot of the current `Node`; the caller keeps its own `Arc<ArcSwap<Node>>` for matching the current role. |

Elections are not part of the public surface: `run_election_from_countdown` is crate-internal and only
the countdown job calls it.

## State operations reference

| State | Construction / transitions | Role operations |
| --- | --- | --- |
| `State<Follower>` | - initial state on `State::<Follower>::new` invocation;<br/>- `State<Candidate>::into_follower`<br/>- `State<Leader>::into_follower` | - `leader_id`<br/>- `set_leader`<br/>- `process_heartbeat`<br/>- `push`<br/>- `commit`<br/>- `process_vote`<br/>- `into_candidate` |
| `State<Candidate>` | - `State<Follower>::into_candidate` | - `start_election`<br/>- `process_vote`<br/>- `into_leader`<br/>- `into_follower` |
| `State<Leader>` | - `State<Candidate>::into_leader`<br/>- on succes of `start_election` | - `push`<br/>- `commit`<br/>- `send_heartbeat`<br/>- `into_follower` |

`Node` has no narrowing helpers: match on `Node::Follower` / `Node::Candidate` / `Node::Leader` to
get the typed `State` for the current role. Role changes are committed only by `NodeSupervisor`, so
a snapshot used for matching should be refreshed after any call that may transition the node.

### Job and trigger reference

| `JobKey` | Meaning |
| --- | --- |
| `ElectionCountdown` | Election timeout job. |
| `HeartbeatPooling` | Leader heartbeat job. |
| `LogReplication` | One-shot follower catch-up job. |

| `Control` | Meaning |
| --- | --- |
| `Continue` | Allows for the next iteration to occur. |
| `Done` | Stops the Job. |

| `Trigger` | Meaning |
| --- | --- |
| `Once` | Execute once, immediately. |
| `Every(period)` | Execute immediately, then every period. |
| `AfterQuiet(range)` | Execute after a random quiet period; `reset` redraws it. |

The registry allows at most one live run per `JobKey`. Starting one that is already running
replaces it: the old `JobContext` is fenced, the old driver is cancelled, and the new
generation takes over. A finished job can be started again. `stop` is idempotent and async; it
waits for the task to be dropped.

## Repository layout

```text
.
├── Cargo.toml          # workspace and shared dependency versions
├── rafty/
│   ├── src/
│   │   ├── config.rs
│   │   ├── config/validation.rs
│   │   ├── cluster.rs
│   │   ├── cluster/validation.rs
│   │   ├── node_state.rs
│   │   ├── supervisor.rs # role transitions and job wiring
│   │   ├── job/        # registry and the three built-in jobs
│   │   ├── remote_node.rs
│   │   ├── validation.rs
│   │   ├── transport/  # message envelope and wire models
│   │   ├── log.rs
│   │   └── storage.rs
│   └── tests/          # integration tests (including supervisor.rs) and in-memory fakes
└── AGENTS.md           # instructions for agents working in this repo
```

`../kiwi` is not a crate in this checkout: there is no `Cargo.toml`, source, or workspace member for
it, and nothing named `kiwi` is built.

## Current limitations (WIP)

This is the honest baseline, not a roadmap promise:

- **No persistence.** Terms live in the in-memory state; logs and materialized storage live in
  caller-supplied objects (usually memory). There is no durable `voted_for`, WAL, snapshot, or
  restart recovery.
- **No network layer.** The transport is traits only. There is no HTTP server/client, no wire
  serialization pipeline, and no binary to run.
- **Simplified log semantics.** Entries do not carry `(index, term)`, there is no commit index,
  log-matching check, conflict resolution, or truncation. Timestamp cursors assume the log is
  append-only and clocks advance monotonically.
- **Incomplete election safety.** There is no durable `voted_for`; the implementation relies on
  term bumps to deny repeat votes. Vote decisions do not check log up-to-dateness. A term at
  `u64::MAX` can wrap (there is an ignored test for it).
- **Supervisor-scoped step-down.** `NodeSupervisor::process_heartbeat` steps a candidate/leader
  down on an equal or newer term. The raw `State` API exposes no inbound-heartbeat handling for a
  leader, so callers that bypass the supervisor still need an explicit `into_follower`.
- **Raw `State` still has manual wiring.** `State<Follower>::process_heartbeat` does not reset the
  countdown, and the state cannot start a job at all: it has no registry and no config, so a caller
  that bypasses the supervisor must build and register the jobs itself. `State::process_vote` does not
  take the transition lock, and `State::into_*` does not start or stop jobs. Use `NodeSupervisor` for
  the managed path; the raw methods are building blocks for tests and custom orchestration.
- **Writes are not fully safe yet.** Follower `push`/`commit` apply locally without forwarding.
  Leader `push` logs before the broadcast succeeds, and `commit` broadcasts before applying
  locally. There are no retries or rollback paths.
- **Reads are not exposed.** `State` has no get method; callers query `Storage::get` directly.
- **Static membership.** The peer map is fixed at construction. There is no join/leave, learner,
  or configuration-change protocol, and no cluster configuration loader in this checkout.
- **Placeholder implementations.** `InMemoryCommandLog` and `InMemoryStorage` call `todo!()`;
  `Command::Update` and `Payload::Object` are reserved.
- **API edges.** `State::<Follower>::new` needs an explicit type argument, node updates through
  the raw state need caller-managed compare-and-swap, `JobKey` is a closed enum, and jobs receive a
  `JobContext` that they must consult before side effects.

## Development

Requires a stable Rust toolchain with the 2024 edition and the newer `std::range` API (Rust 1.96+).
The crate is tested on Tokio.

```bash
cargo check --workspace --all-targets
cargo test -p rafty
cargo fmt --all --check
```

The integration suite covers state transitions, elections, heartbeats, quorum broadcasts, and job
lifecycle using the fakes in `tests/support/mod.rs`.

## License

MIT. See [LICENSE](../LICENSE).
