# rafty

`rafty` is an asynchronous Rust library that implements the consensus core of the
[Raft](https://thesecretlivesofdata.com/raft/) algorithm: leader election, heartbeats, quorum RPCs,
indexed log replication, commit tracking, snapshots, log compaction, and application of committed
commands to storage.

The crate is deliberately **request-unaware**. It knows about node roles, terms, peers, a
replicated indexed log, materialized storage, snapshots, and the background jobs that drive them. It
knows nothing about HTTP, client sessions, dependency injection, or a particular serialization
format. A server such as an HTTP layer is expected to own the `Node` handle, match it to the current
role, and call the appropriate consensus operations.

> **Status: library only.** The reference `InMemoryCommandLog` and `InMemoryStorage` are fully
> implemented, including indexed entries, commit/apply cursors, snapshots, and compaction. There is
> still no persistence, network transport, binary, or read-index protocol in this checkout. See
> [Current limitations](#current-limitations-wip) before relying on it for anything durable.

## How Raft is modelled here

A Raft cluster keeps a replicated log consistent by electing a single leader for a term and having
that leader replicate entries to a quorum of followers. The implementation is split into three
ideas:

1. **A typed state machine.** Each node is in exactly one role, and each role exposes only the
   operations that are valid in it. Invalid operations are rejected by the type system: each role
   is a separate state type, and the erased `Node` is matched on its current variant.
2. **A shared node handle.** The current state lives behind any container that provides atomic
   replacements of the state, so request handlers can read it without a lock while background jobs
   replace it. One way to achieve that is `ArcSwap` from [arc-swap](https://crates.io/crates/arc-swap).
3. **Registry-driven background work.** Timers are not hidden inside the node. They are `Job`s owned
   by a `JobRegistry`; each job executes one bounded unit of work when the registry says so. The
   registry owns the task, the timers, and cancellation.

```mermaid
flowchart LR
    Caller["Request handlers / future HTTP layer"]

    subgraph Core["rafty"]
        Supervisor["NodeSupervisor<br/>boundary · forwards inbound RPCs"]
        Runtime["NodeRuntime<br/>single operation owner<br/>handles · locks · jobs · config"]
        Handle["Shared node handle<br/>ArcSwap Node"]
        State["Typed state<br/>Follower / Candidate / Leader<br/>+ shared NodeContext pointer"]
        Log["CommandLog trait<br/>indexed entries · commit/apply · snapshot"]
        Store["Storage trait<br/>apply · get · snapshot/restore"]
        Jobs["JobRegistry"]
        Election["ElectionCountdownJob<br/>driver"]
        Heartbeat["HeartbeatPollingJob<br/>driver"]
        Replication["LogReplicationJob<br/>driver"]
        Snapshot["SnapshotJob<br/>driver"]
        Cluster["ClusterClient"]
        Remote["RemoteNode per peer"]
    end

    Caller -->|"match on Node role"| Handle
    Caller -->|"heartbeat · vote · append · log request · snapshot"| Supervisor
    Supervisor -->|"forward one operation"| Runtime
    Runtime -->|"load/commit role"| Handle
    Runtime -->|"start/stop/reconcile jobs"| Jobs
    Runtime -->|"consensus workflows"| Log
    Runtime -->|"apply / snapshot coordination"| Store
    Runtime -->|"RPCs"| Cluster
    Handle --> State
    State -->|"public facade via shared context"| Runtime
    Jobs --> Election
    Jobs --> Heartbeat
    Jobs --> Replication
    Jobs --> Snapshot
    Election -->|"one bounded owner call"| Runtime
    Heartbeat -->|"one bounded owner call"| Runtime
    Replication -->|"one bounded owner call"| Runtime
    Snapshot -->|"one bounded owner call"| Runtime
    Cluster --> Remote
    Remote --> Peers["Peer RPC clients<br/>Candidate / Follower / Leader"]
```

The ownership split is structural. Raft semantics and outcomes, the wire/message model and
transport traits, job keys/triggers/cadence and `Control` semantics, validation, persistence,
read-index/read behavior, and the HTTP/`kiwi` scope are unchanged by it. The single change is
where the node-scoped consensus handles, locks, workflows, and role/job reconciliation live.

### Roles and typed states

`State<S>` is the typed role value. It carries:

- the node identity and public read views (`node_id`, `term`, `cluster_nodes`, `configuration`);
- the role marker and role-owned data: the follower's recorded leader and the leader's elected
  term;
- one shared `NodeContext` pointer to the node-scoped core owned by the crate-private
  `NodeRuntime`.

It carries no shared consensus handle directly, no per-state late-bound runtime/control slot, no
job registry, no `NodeConfig`, no log/storage/apply/write lock, and no method that starts or stops
a job. `NodeRuntime` is the single operation owner: it owns the node slot, shared term, log,
storage, cluster client, apply/snapshot and leader-write locks, transition lock, job registry, and
runtime configuration, implements every consensus workflow, and commits every role change.

`S` is one of the sealed marker types `Follower`, `Candidate`, or `Leader`.
Only operations that make sense in that role are implemented, so the compiler prevents, for
example, sending a leader heartbeat from a follower state.

`Node` is the erased, publicly matchable union of the three states. It is the handle stored in an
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
    Candidate --> Follower: election rejected, timed out, or higher-term response
    Leader --> Follower: higher/equal-term message, higher-term response, or explicit step_down(leader_id)
    Follower --> Follower: heartbeat / append entries / catch-up replication
    note right of Leader
        NodeSupervisor steps a leader down on a
        newer-term heartbeat or append. An equal-term
        leader message advances the term and installs
        a leaderless follower. Explicit step_down on a
        leader also advances the term. An outbound
        response with a higher term steps a candidate
        or leader down at the reported term.
    end note
    note right of Follower
        A steady-state heartbeat (same term and
        leader, matching log, nothing new to commit
        or apply) only re-arms the countdown.
    end note
```

A node is always constructed as a `Follower`; the other states are reached through transitions.
The transition consumes `self` and returns the next typed state, reusing the same shared
`NodeContext` (so the node identity, shared term, handles, locks, and runtime attachment are the
same).

`State::into_*` is a pure value conversion. A transition becomes visible only when
`NodeRuntime` commits it to the `ArcSwap` through its single role-commit operation under the shared
transition lock. `NodeSupervisor` only forwards an inbound or explicit operation to that owner;
the built-in jobs only own timing, trigger cadence, fencing, and `JobContext::is_current` checks,
then call one bounded owner operation. The owner stops the jobs that are not valid in the new role
before committing the new state and starts the new role's jobs after it; the snapshot job runs in
every role and is never stopped by a transition. Stale states (clones taken before the commit) can
still be converted, but they cannot rewrite the job set. Every leader demotion advances the shared
term: `step_down`, an equal-term leader message, and a higher-term message each raise it. An
in-flight leader write therefore fails its term check and cannot commit after the demotion.

Outbound RPC responses with a higher term drive the same single rule in the owner. This includes
the already-locked election path and a heartbeat polling job observing its own response: the owner
applies the rule inside the operation while the transition lock is held instead of exposing
lock-aware "observed" variants or moving an outcome decision to a job. When the reported term is
above the installed node's term, a candidate or leader is replaced by a leaderless follower at
the reported term; a follower only raises its term. A stale response, or a response whose term is
lower or equal to the local term, has no effect. Responses are handed to a bounded background
observer task after a prompt quorum return; the observer re-enters the same owner transition and
re-checks the installed term under the lock, so a stale late response does not create a second
transition. A standalone state has no installed node to replace and only raises the shared term.

Role changes and writes to the shared node are serialized by one transition mutex owned by
`NodeRuntime`. Every mutex has a named payload type: the public `Transition` marker for node
transitions, and domain-specific marker or state structs for the other locks. Helpers whose
correctness requires one of these locks to be held already receive its guard by reference, so an
unlocked call cannot pass type checking. The witness belongs at the boundary that relies on the
protected invariant; a synchronous helper reachable only through that boundary does not need a
second copy of the guard. The owner also handles calls that already hold the transition lock
internally, so jobs and public facades use the same operation entrypoints without re-locking.
Inbound heartbeats are not all equal: `process_heartbeat` validates the term once without the lock
(a heartbeat older than the local term is rejected for every role), then picks a path. A
steady-state follower heartbeat — same term, sender already recorded as leader, `(last_index,
last_term)` matching the follower's log, no new commit, and no pending apply — does not change the
shared node at all; it is served lock-free by re-arming an already-running countdown. Before doing
so the owner checks that the node it validated is still the installed one (`Arc::ptr_eq`) and
falls back to the locked path if a transition committed in between or no countdown is running.
The lock is taken when the heartbeat carries a new term or leader, has to advance commit or
apply, or has to start (or keep) a catch-up round; the locked path re-loads the node, because the
term may have advanced since validation.

Lock nesting is one-directional: `transition` may take `apply`, `writes` may take `apply`, and
`apply` may take the log/storage leaf mutexes. A leader write keeps its write guard while observing
a higher response term, so that path nests `writes -> transition -> apply`. The election countdown
takes the leader-write mutex before the transition lock and holds both across its election and
no-op append, so that path has the same `writes -> transition -> apply` order; no path acquires the
write mutex while holding the transition lock. The owner applies a higher term returned by the
no-op append through the same higher-term rule while that lock is held; it is not deferred as an
outcome for the job to interpret or re-applied through a second transition lock. No path takes
`transition` while holding `apply`, a job-registry guard, or a log/storage guard. Shared-term
updates also take `apply`, so a demotion cannot land between a leader write's term check and its
append or commit. A `DashMap` or `ArcSwap` guard is never held across a network await:
`ClusterClient` clones the peer handles before broadcasting or joining. Configuration validation,
journal recording, and installation are serialized by the membership write mutex, which only
nests the journal mutex and is independent of the node locks.

### Indexed log, commit, apply, snapshots and compaction

The log is a Raft log, not a timestamp-cursored command history:

- `LogIndex` and `Term` live in `rafty::transport::model` and are newtypes rather than `u64`
  aliases. `LogIndex` wraps `Option<NonZeroU64>`; its default is the absence of an entry and real
  positions are 1-based. `Term` is the leader epoch; its default is the initial term. Several
  APIs take both types explicitly rather than accepting raw integers. Construction and extraction
  use `new`/`as_u64` or `new`/`get`, without numeric `From` or `PartialEq` implementations; both
  serialize as their numeric wire value. A `LogEntry` carries `{ index, term, command }`. Command
  timestamps are application data only.
- Entries are contiguous. Without a snapshot they are `1..=last_index`; with a snapshot at `S` the
  retained entries are `S+1..=last_index`.
- `CommandLog` owns the volatile consensus metadata: `commit_index`, `last_applied`, and the latest
  `LogSnapshot`. `advance_commit` and `advance_applied` are monotonic: an index below the current
  cursor or above its ceiling (`last_index` or `commit_index`) is silently ignored. `term_at` and
  `entry` are infallible reads returning `Option`: absence, a compacted index, or the snapshot
  boundary is not an error. `entry` returns an owned `LogEntry`; the reference log cannot lend an
  entry reference past its mutex guard. `snapshot` returns `Option<LogSnapshot>` directly, and
  `entries_after` returns a `Vec<LogEntry>` whose empty case covers an unavailable start.
- `append_entries(prev_index, prev_term, entries)` returns `AppendOutcome` directly. A prefix
  mismatch, non-contiguous batch, index overflow, or conflict at or below `commit_index` returns
  `AppendOutcome::Rejected { conflict_index, conflict_term }` without mutation. A conflicting
  suffix above `commit_index` is truncated and accepted.
- Applying is driven by the shared cursors: while `last_applied < commit_index`, the node reads
  entry `last_applied + 1`, calls `Storage::apply`, and advances the applied cursor. A failed apply
  stops at that entry without advancing, leaving it committed for a later retry.
- A snapshot is `{ last_included_index, last_included_term, data }`. `Storage::snapshot` produces
  the opaque bytes and `Storage::restore` replaces the state from them. The log keeps `data` in an
  `Arc<[u8]>`, so cloning a snapshot or sending it does not copy the materialized state.
  `CommandLog::compact` stores a snapshot taken at an applied index and discards entries at or below it.
  `install_snapshot` replaces the log with a leader's snapshot and sets `commit_index` and
  `last_applied` to its index.
- Compaction is physical. `InMemoryCommandLog` drains the covered prefix out of its entry vector
  and shrinks it, so the retained tail is bounded by the snapshot threshold rather than by the
  historical maximum log length.

Applying, snapshot capture, snapshot installation, and leader log mutations/reads (append/commit
in `push`, the heartbeat snapshot, and `serve_log_request`) share one apply lock in the node
context, so a snapshot is captured at exactly one applied index, no entry is dropped before the
snapshot bytes exist, and a leader serves one consistent log/snapshot view while a write is in
flight. The lock is never held across an `await`.

`Command::Noop` is the internal leader-election no-op. It is an ordinary serializable `LogEntry`
command for indices, terms, replication, snapshots, compaction, and the apply cursor, but `push`
rejects it with `UnsupportedCommand` and `Storage::apply` leaves the materialized state unchanged,
so it is not a KV write. `Command::Get` is never logged; `Command::Update` is reserved and
unsupported, and applying it is a typed error. `Command::Commit` and the commit RPC are gone: a
commit is now a log index.

### Terms and elections

The term is an `Arc<AtomicU64>` shared by every state derived from the same node, so advancing it
through one handle is immediately visible through the others. It starts at zero.

An election works as follows:

- `State<Candidate>::start_election` increments the term once and broadcasts `VoteRequest`
  `{ last_index, last_term }` to the configured peers with a fixed 500 ms timeout. The request is
  built from the candidate's log, including its snapshot boundary when it has no retained entries.
- A peer grants a vote only when the requested term is higher than its current term and the
  candidate's log is at least as up-to-date as its own: compare the last term first, then the last
  index. A vote in the same or an older term is denied; unknown candidates are rejected without
  touching the term. A higher-term request still advances the local term even when the candidate's
  log is stale and the vote is denied.
- If enough peers voted for the same candidate and its term is still current, the candidate appends
  exactly one `Command::Noop` with the elected term and replicates it through the normal leader
  write/quorum path before `start_election` returns `State<Leader>`. Once a quorum accepts it, the
  no-op is committed and applied without changing KV state. If it cannot reach a quorum, the
  elected leader keeps it uncommitted and unapplied; a later successful write can commit it.
  If the vote quorum is not reached, the node returns to a `State<Follower>` with no known leader,
  and the election may be retried by the countdown job. A failed election appends nothing, and
  heartbeats never append a no-op. A leader is assigned later by subsequent
  `heartbeat`/`append_entries` messages.
- A vote reply only counts while its term still equals the node's current term. If a vote request for
  a higher term arrives while the replies are in flight, that term is adopted and the pending
  replies for the old term are dropped, so a candidate cannot win an election it no longer holds.
- A vote reply whose metadata term is higher than the campaign term also feeds the response path: the
  candidate raises its shared term and becomes a leaderless follower at the reported term in the
  owner's single higher-term transition, including when the election operation already holds the
  transition lock. A lower or equal reply term changes nothing beyond the existing vote predicate.
- A won quorum is re-checked against the term the election started in before the leader state is
  installed. The no-op replication repeats the same term check after the quorum reply. If the node
  adopted a higher term in the meantime, the win is discarded and the candidate steps back to a
  follower instead of leading a term it never won; the already-appended no-op stays in the log
  uncommitted and may later be truncated or committed.
- Inbound vote requests are forwarded by `NodeSupervisor::process_vote` to the owner, which takes
  the transition lock shared with the election operation. A vote that arrives while an election is
  in flight waits for that election to be committed, then is answered against the role it
  installed: a winning candidate becomes leader and steps down to a follower for the higher term in
  the same transition sequence. This is what makes the term check above deterministic rather than
  a race that the caller has to win.

The election no-op is the current-term entry a new leader uses to establish its commit index.
Committing it commits every preceding entry in the leader's log, including entries from earlier
terms. A future read-index protocol must wait for an entry from the current term to be committed
(the election no-op, or a later write if the no-op is not yet committed) before serving a
linearizable read; an inherited commit index is not enough. This checkout has no read protocol or
read API yet.

```mermaid
sequenceDiagram
    autonumber
    participant Timer as ElectionCountdownJob
    participant Runtime as NodeRuntime (owner)
    participant Handle as Node handle
    participant Cluster as ClusterClient
    participant Peers as Remote peers

    Timer->>Runtime: run_election(context)
    Runtime->>Runtime: lock writes -> lock transition
    Runtime->>Handle: commit Candidate
    Runtime->>Runtime: term += 1
    Runtime->>Cluster: ask_for_vote(VoteRequest { last_index, last_term })
    Cluster->>Peers: broadcast with per-call timeout
    Peers-->>Cluster: VoteResponse
    Cluster-->>Runtime: quorum reached or error
    opt won in the current term
        Runtime->>Cluster: append_entries(Command::Noop, elected term)
        Cluster->>Peers: normal append quorum
        Peers-->>Cluster: AppendEntriesResponse
        Cluster-->>Runtime: commit no-op or leave it uncommitted
    end
    alt won
        Runtime->>Handle: commit Leader (start heartbeat, keep snapshot)
        Runtime-->>Timer: ElectionResult::Won
        Timer-->>Timer: Control::Done
    else rejected, timed out, or higher response term
        Runtime->>Handle: commit Follower (keep countdown, catch up)
        Runtime-->>Timer: ElectionResult::Lost
        Timer-->>Timer: Control::Continue (same run)
    end
```

The timeout that triggers an election is owned by `ElectionCountdownJob`, not by the state
machine. Its delay is redrawn from a range on every reset (`AfterQuiet` trigger), which is how
split votes are reduced. When the timeout fires, the job calls the owner's bounded election
operation with its `JobContext`. The owner takes the leader-write mutex before the transition
lock, installs and runs the candidate, and commits either the leader or recovered follower
through the one role-commit path. A win ends the countdown run; a loss keeps the same run timing
the next attempt. The supervisor does not run elections on the job's behalf.

### Heartbeats, replication and commit propagation

A leader periodically broadcasts a `HeartbeatRequest` carrying `last_index`, `last_term`, and
`commit_index`. On the receiving node, `NodeSupervisor::process_heartbeat` forwards to the owner,
which applies the term/leader rules and then decides what to do:

- A follower whose `(last_index, last_term)` matches the heartbeat has a matching log and advances
  its commit index to `min(leader_commit, last_index)` and applies. A heartbeat whose position
  differs does not advance commit; the owner starts (or keeps) the follower catch-up round.
  Being behind, ahead with an uncommitted suffix, or having a different term at the same index all
  count as a mismatch.
- A candidate receiving a valid equal-or-newer heartbeat steps down to a follower following the
  sender and resets its countdown. A leader receiving a newer-term heartbeat steps down to a
  follower following the sender. A leader receiving an equal-term heartbeat steps down to a
  leaderless follower at the next term and ignores the heartbeat.
- A leader whose heartbeat response carries a higher term raises the shared term to the reported
  value and installs a leaderless follower through the owner's single transition. When the
  heartbeat polling job itself observed the term, the owner's reconciliation skips the currently
  executing heartbeat job so it never awaits its own handle; the job then returns `Control::Done`.
  Transitions from other paths still stop the heartbeat job normally. A lower or equal heartbeat
  response term leaves the leader untouched.
- `State<Follower>::process_heartbeat` merges the term upwards and records the sender as leader.
  For a follower or candidate, any non-stale leader message (request term at least the local term)
  records the sender as the leader for the current term, replacing an older or same-term recorded
  leader; only a lower-term message is rejected.

A leader write is a single append/replicate/commit/apply operation, not a separate `commit` call:

1. `Get` is a no-op; reserved `Update` and internal `Noop` are rejected with a typed error.
2. Writes are serialized so two appends cannot be replicated out of order.
3. The leader checks that the shared term still equals the term it was elected in; if not, it fails
   without appending. Otherwise it appends the command with its elected term (never a term learned
   after the election) and gets its index.
4. It broadcasts `AppendEntriesRequest { prev_index, prev_term, entries, leader_commit }` to the
   peers with the elected term in the message metadata.
5. If a quorum accepts and the shared term still equals the elected term, it advances
   `commit_index` to the entry's index and applies the committed prefix.
6. If a quorum is not reached, or the term advanced while the RPC was in flight, the entry stays in
   the log uncommitted and unapplied and the call returns an error. A later leader may truncate it.

Every `AppendEntries` response received before the quorum decision — including responses already
ready that are drained just before returning — is inspected for its metadata term, even when
another peer supplies the quorum success or the operation fails. A response with a higher term
is applied by the owner's higher-term rule, which steps the leader down and raises the shared term
to that value, making `push` return `NodeStateError::TermChanged` without advancing commit. The quorum still returns promptly;
responses still in flight after that return are drained by the bounded background observer task,
which reports any higher term to the runtime so the leader steps down even if `push` already
returned success. Stale responses and lower or equal terms do nothing.

A newly elected leader uses this same append/replicate/commit/apply path for its internal
`Command::Noop` before `start_election` returns the leader. With a quorum, the no-op is committed
at its index (which also commits every earlier entry) and applied without changing KV state. If no
quorum accepts it, the leader still exists and the no-op stays in the log uncommitted and
unapplied; there is no automatic retry in this checkout. A later successful write can commit it,
and a later leader may truncate it. The first client write on such a leader normally starts after
the no-op, not at index 1. The owner's election operation takes the leader-write mutex before the
transition lock and holds both across its no-op, so the append uses the normal write order. A higher term
reported by that append before it returns is applied by the owner through the same higher-term
rule while it still holds the transition lock; the job neither interprets a response term nor
re-locks the transition. If the shared term moved on while the no-op was in flight, its term fence
discards the win. A response that arrives after a prompt quorum return is still reported by the
background observer, so an election that returned success can still step down before or after the
leader is installed.

A follower does not accept client writes into its log; `State<Follower>::push` returns a typed
not-leader error for write commands.

`NodeSupervisor::process_append_entries` forwards the inbound push to the owner, which applies the
same term/leader/liveness rules as heartbeats (a stale term is rejected without touching the log, a
higher term is raised, a candidate steps down following the sender, and a leader steps down on a
higher term or rejects an equal-term append and steps down leaderless at the next term), verifies
the prefix, appends entries without truncating committed ones, advances commit to
`min(leader_commit, matched index)`, and applies. A rejected prefix returns the conflict hint and
still refreshes the leader/term/countdown state; it starts the catch-up round when it is not
already running.

#### Follower catch-up

`LogReplicationJob` is a thin driver: each `execute` calls one bounded catch-up operation on
`NodeRuntime`, which owns the request/apply loop. Each request asks the leader for entries after
`prev_index = local.last_index` with `prev_term = term_at(prev_index)` and the configured chunk
size. The owner re-checks the job liveness and that the node is still a follower following that
leader, the response sender, the response term, and that the local log did not change while the
request was in flight before applying a response. It takes the same transition lock as the
supervisor only for the local state change after the network await. One `execute` processes
bounded chunks until caught up, a failure, or no progress:

- **Snapshot present:** verify the term rules, restore `Storage` from the snapshot bytes, install
  the snapshot into the log (which sets commit/applied to its index), and continue from the
  snapshot boundary.
- **Success with entries:** append through the prefix-checked log API, advance commit to
  `min(leader_commit, last matched index)`, apply, and continue while the leader is ahead.
- **Success without entries:** advance commit to `min(leader_commit, verified index)` and apply;
  stop when the log matches the leader.
- **Rejection/conflict:** resolve only the uncommitted suffix. If the leader has fewer entries, the
  follower truncates entries above `leader_last_index`, never crossing `commit_index`. If terms
  disagree, it retries from a lower previous index (one step at a time) until the common prefix is
  found. A conflict that would require truncating committed entries is an error, not a silent
  rewrite.
- **Stale/higher term:** reject a stale response; raise the local term on a higher one as
  appropriate. A response from a role or leader that no longer matches the node is discarded.

The leader-side handler, `NodeSupervisor::handle_log_request`, checks terms first and answers only
when this node is the leader for the request term. If the follower's `prev_index` is below the
leader's snapshot boundary, or at the boundary with a different term, it returns the latest
snapshot. If the follower is beyond the leader's last index, it reports the leader's last index/term
as the conflict. If the terms at `prev_index` disagree, it returns a conflict that lets the follower
retry lower. Otherwise it returns up to `chunk_size` entries after `prev_index`, the leader's commit
index, and the leader's last index/term. A non-leader returns a failure carrying its current term
and log bounds.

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
    participant Store as Storage

    HB->>Handle: load current Node
    HB->>Cluster: leader.send_heartbeat(last_index, last_term, commit_index)
    Cluster->>Peer: HeartbeatRequest to every peer

    Note over Peer,Supervisor: on the receiving node
    Peer->>Supervisor: process_heartbeat(request)
    Supervisor->>Supervisor: validate term · no lock (stale → Err, nothing changes)
    alt steady-state follower: same term/leader, matching log, no commit/apply change
        Supervisor->>Jobs: re-arm ElectionCountdown · no lock, no node write
    else transition or catch-up required
        Supervisor->>Supervisor: lock transition, re-load the node
        alt leader receives an equal-term leader message
            Supervisor->>Supervisor: raise term, install leaderless follower, ignore message
            Supervisor->>Jobs: stop leader jobs
        else follower, candidate on an equal or newer term, or leader on a newer term
            opt candidate or leader leaves its role
                Supervisor->>Supervisor: step down to follower following sender
                Supervisor->>Jobs: stop leader jobs
            end
            Supervisor->>Follower: clone, fetch_max(term), record leader
            Supervisor->>Log: matching? advance_commit + apply
            Supervisor->>Handle: store updated follower when term/leader changed
            Follower->>Jobs: register_and_start(LogReplicationJob)
            Note over Rep: execute() owns the bounded catch-up loop
            Rep->>Handle: load follower
            Rep->>Cluster: ask_for_log(prev_index, prev_term, chunk_size)
            Cluster-->>Rep: entries or snapshot, commit, conflicts
            Rep->>Rep: lock transition, re-check role · leader · term · log version
            Rep->>Log: append_entries / install_snapshot / truncate_after
            Rep->>Store: apply / restore
            Rep->>Jobs: re-arm ElectionCountdown
        end
    end
```

Heartbeats are sent to **all** configured peers and await a response from each. Ordinary append
pushes, configuration changes, and votes are sent to all peers as well, but wait only for enough
successful responses to form quorum. A catch-up request is bounded by the cluster client's per-call
timeout and stops this round on failure; a later heartbeat can schedule it again.

### Snapshots and compaction

`NodeSupervisor` exposes:

- `snapshot()` — take a snapshot at the current `last_applied` if it is ahead of the stored
  snapshot, regardless of the threshold;
- `maybe_snapshot()` — take a snapshot only when
  `last_applied - snapshot_index >= snapshot_threshold`.

Both read `S = last_applied` and its term, capture `Storage::snapshot()`, build
`LogSnapshot { last_included_index: S, last_included_term: term_at(S), data }`, and call
`CommandLog::compact` under the shared apply lock. Nothing is compacted before the snapshot bytes
exist. If any step fails, the old snapshot and log stay intact and the error is returned. The leader
serves the log's stored latest snapshot to followers that are behind its boundary.

`SnapshotJob` runs every `snapshot_interval` and calls the owner's bounded thresholded snapshot
operation; the owner owns the snapshot/apply coordination and performs the check under the shared
apply lock. `NodeSupervisor::maybe_snapshot()` remains a synchronous convenience for callers that
need the same thresholded check. The job remains valid in every role and is never stopped by
ordinary role transitions.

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
- `Trigger::Once` runs immediately. This drives `LogReplicationJob`.
- `Trigger::Every(period)` runs immediately and then every period. This drives heartbeat
  polling, the snapshot threshold check, and join retries.
- `Trigger::AfterQuiet(range)` waits for a random duration in `range`; `JobRegistry::reset`
  redraws the deadline. This is the election countdown trigger.

Jobs must not spawn detached tasks or block forever: `JobRegistry::stop` cancels the driver task,
aborts it, and waits for it, and the registry remains the owner of timers and cancellation. A job
checks `JobContext::is_current` at the start of `execute` and the owner checks the same context
again after any suspension point that precedes a side effect, so a stale run cannot act after
replacement. The owner performs the threshold check in one bounded synchronous snapshot step,
checks catch-up liveness around every network await, and re-checks the heartbeat job's context
after its heartbeat await and again after taking the transition lock before a response-driven
step-down. The built-in jobs are boundary/driver code only: they forward to one owner operation
and do not implement Raft transition rules, mutate the node/log/storage, or interpret response
terms.

Each `JobRegistry::start` creates a new `JobContext` generation. Starting a job that is already
running does not warn and return: the previous context is fenced, its driver is cancelled, and the
new run replaces it.

`stop` stays async. It must not be called from inside the job being stopped, because it awaits that
job's own `JoinHandle`. `NodeRuntime`'s single role-commit path skips the currently executing job's
key when that job drives its own transition: the election countdown returns `Control::Done` after a
win (and `Control::Continue` after a loss, keeping the same run), and the heartbeat polling job
returns `Control::Done` after its own response-driven step-down. Transitions from other paths still
stop those jobs normally. The snapshot job is valid in every role and is never in a role-transition
stop list.

A won election commits the leader while the countdown driver is still unwinding before it returns
`Control::Done`. A Candidate/Leader-to-Follower transition therefore cannot reuse that exiting run as
the follower's countdown: the owner stops an old-role countdown before committing the follower
(unless the countdown itself is the job transitioning on a lost election and must continue), then
starts a fresh countdown after the commit. This preserves the invariant that a committed follower
always has a live countdown, even when the previous driver has not been observed to finish.

### Peer RPC and quorum

`RemoteNode` bundles one transport client per role:

- `CandidateClient::ask_for_vote` with `VoteRequest { last_index, last_term }`
- `FollowerClient::request_log` with `LogReplicationRequest { prev_index, prev_term, chunk_size }`
  and `LogReplicationResponse { success, entries, leader_commit, conflict_index, conflict_term,
  leader_last_index, leader_last_term, snapshot }`
- `LeaderClient::append_entries` with `AppendEntriesRequest { prev_index, prev_term, entries,
  leader_commit }` and `AppendEntriesResponse { success, conflict_index, conflict_term }`;
  `heartbeat` with `HeartbeatRequest { last_index, last_term, commit_index }`; and
  `install_configuration`

The old `LeaderClient::send_payload` / `commit` and the commit RPC are gone.

`ClusterClient` fans a broadcast request out to the peer map and applies a per-call timeout. A
successful quorum returns promptly: before deciding, the client drains any responses that are
already ready, then returns without waiting for slower peers. Failed calls drain all responses
before returning an error. The operation result still follows the existing quorum rules: append
pushes and votes count successful voter responses (the map is expected to contain the peers but
**not** the local node; an empty or self-only map short-circuits to success for a single-node
cluster), and a reached quorum succeeds even if another peer later times out.

For state and job callers, a successful quorum return hands the still-pending peer calls to one
bounded background observer task (the existing per-call timeouts still bound it). The task reports
any response term above the returned highest term to the runtime, so a late higher-term response is
still observed even though the quorum did not wait for it. Public `ClusterClient` broadcasts
without an observer keep the prompt short-circuit behavior and drop the pending calls.
`ask_for_log` routes the catch-up request to the named leader and returns the full
`ClusterMessage<LogReplicationResponse>` so the caller can inspect the responder and its term.

The higher response term is consumed by the owner, not only by the quorum predicate and never by
a job directly: vote responses feed the owner's election operation, append responses feed its
client write and election no-op, heartbeat responses feed its heartbeat operation, catch-up
responses feed its catch-up operation under the transition lock, and configuration
acknowledgements feed its leader configuration operations. `State` operation methods are thin
facades over those same owner operations. The owner's single higher-term rule steps a candidate or
leader down to a leaderless follower at the reported term under the transition lock (a follower
only raises its term). Late responses reach the same transition through the bounded observer task.
Stale responses (at or below the installed term) have no effect. Configuration broadcasts also
inspect the best-effort acks sent to newly added members.

## Components at a glance

| Module | Contents |
| --- | --- |
| `config` | `Config`, YAML loading, static bootstrap configuration, and `ConfigValidationError`. |
| `cluster` | `ClusterId`, `NodeAddress`, `ClusterConfiguration`, `ConfigChange`, `ConfigurationPlan`, and `ClusterMembership`. |
| `node_state` | `NodeId`, `Node`, `State<S>`, and the sealed `Follower`, `Candidate`, `Leader` states. The state is the typed role value plus pure transitions and public read/operation facades; it holds no consensus handles or locks, and every facade delegates to `NodeRuntime`. |
| `supervisor` | `NodeSupervisor`, `NodeConfig`, and the `Transition` lock marker. The supervisor is the boundary facade: it forwards inbound RPCs and explicit transitions to `NodeRuntime` and exposes the snapshot entry points; it holds no `Node` and implements no Raft rule. |
| `job` | `Job`, `JobContext`, `JobKey`, `Trigger`, `Control`, `JobRegistry`, the crate-private single operation owner `NodeRuntime` (with its shared `NodeContext` handles/locks and runtime configuration), plus the thin driver jobs `ElectionCountdownJob`, `HeartbeatPollingJob`, `LogReplicationJob`, `SnapshotJob`, and `JoinJob`. The owner implements consensus/orchestration and role/job reconciliation; jobs own timing and fencing only. |
| `remote_node` | `RemoteNode`, `ClusterClient`, and the `CandidateClient` / `FollowerClient` / `LeaderClient` transport traits. |
| `validation` | The shared `Validate` / `ValidateWith` traits and the `Unvalidated<T>` / `Valid<T>` wrappers. |
| `error` | Crate-level `Error` aggregator and `Result` alias; each domain's errors live with its module. |
| `transport::model` | `Term`, `LogIndex`, `ClusterMessage<T>`, `Metadata`, `NodeAware`, `Key`, and the command, heartbeat, append-entries, log-replication, vote, and membership payloads. |
| `log` | `LogEntry`, `LogSnapshot`, `AppendOutcome`, the `CommandLog` trait, and the real `InMemoryCommandLog`. |
| `storage` | The `Storage` trait and the real `InMemoryStorage` (applies commands, captures/restores snapshots). |

Wire types:

- `ClusterMessage<T> { metadata: Metadata { node_id, term }, payload: T }` is the envelope for
  every RPC. It dereferences to its payload.
- `Command`s are classified by `CommandType`:
  - `Write`: `Set`, `Delete`
  - `Modify`: `Update` (reserved; not implemented and rejected by `Storage::apply`)
  - `Read`: `Get` (never logged)
  - `Internal`: `Noop` (the election no-op; rejected by `push` and ignored by `Storage::apply`)
- `LogEntry { index, term, command }`; `LogSnapshot { last_included_index, last_included_term, data }`.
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

`LogError` has separate variants for overflow, snapshot boundaries, committed-entry truncation,
and missing entries, while `LogError::new` wraps implementation-specific failures. The log cursor
advance and read operations do not return it.
`StorageError` distinguishes unsupported commands and invalid snapshots, while `StorageError::new`
wraps implementation-specific failures.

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
  installation. Configuration indices use `LogIndex`, and configuration-entry terms use `Term`.
- `ConfigChange::validate_with(&current)` holds the membership transition rules;
  `ConfigChange::apply` consumes a `Valid<ClusterConfiguration>`, checks the change against
  it, applies the validated change, and revalidates the result before returning `Valid`.
  `ClusterConfiguration::applied` remains a convenience that returns the plan's next
  configuration.

## Usage

The crate exposes traits for its external dependencies and in-memory implementations. To customize
the library for personal needs, several traits are provided:

1. a `CommandLog` trait;
2. a `Storage` trait;
3. per-peer transport client traits (`CandidateClient`, `FollowerClient`, `LeaderClient`);
4. a Tokio runtime (or `JobRegistry` can own one).

The integration tests use the real in-memory log/storage (or thin wrappers around them for failure
injection) and small in-memory transport fakes;
[`tests/support/mod.rs`](tests/support/mod.rs) is the best working reference.

### 1. Implement the log and storage ports

```rust
use rafty::log::{AppendOutcome, LogEntry, LogSnapshot};
use rafty::storage::StorageError;
use rafty::transport::model::{Key, LogIndex, Term};
use rafty::transport::model::command::{Command, Payload};

pub trait CommandLog: Debug + Send + Sync {
    fn append(&self, term: Term, command: Command) -> Result<LogIndex, LogError>;
    fn last_index(&self) -> LogIndex;
    fn last_term(&self) -> Term;
    fn term_at(&self, index: LogIndex) -> Option<Term>;
    fn entry(&self, index: LogIndex) -> Option<LogEntry>;
    fn entries_after(&self, from: LogIndex, limit: usize) -> Vec<LogEntry>;
    fn append_entries(&self, prev_index: LogIndex, prev_term: Term, entries: Vec<LogEntry>)
        -> AppendOutcome;
    fn truncate_after(&self, index: LogIndex) -> Result<(), LogError>;
    fn commit_index(&self) -> LogIndex;
    fn advance_commit(&self, index: LogIndex);
    fn last_applied(&self) -> LogIndex;
    fn advance_applied(&self, index: LogIndex);
    fn snapshot(&self) -> Option<LogSnapshot>;
    fn compact(&self, snapshot: LogSnapshot) -> Result<(), LogError>;
    fn install_snapshot(&self, snapshot: LogSnapshot) -> Result<(), LogError>;
}

pub trait Storage: Debug + Send + Sync {
    fn apply(&self, command: &Command) -> Result<(), StorageError>;
    fn get(&self, key: Key) -> Result<Option<Payload>, StorageError>;
    fn snapshot(&self) -> Result<Vec<u8>, StorageError>;
    fn restore(&self, snapshot: &[u8]) -> Result<(), StorageError>;
}
```

`CommandLog` is the replicated indexed log and owns the volatile commit/apply/snapshot metadata.
`term_at`, `entry`, and `snapshot` are infallible `Option` reads; the returned entry is owned.
`entries_after`, `append_entries`, `advance_commit`, and `advance_applied` also return values
directly instead of wrapping the valid negative cases in `Result`. `Storage` is the materialized
key-value state that applying committed entries updates. The provided
`InMemoryCommandLog` and `InMemoryStorage` are the reference implementations and work out of the
box.

### 2. Build the cluster client

```rust
use dashmap::DashMap;
use std::sync::Arc;
use std::time::Duration;

use rafty::node_state::NodeId;
use rafty::remote_node::{ClusterClient, RemoteNode};

// `vote_client`, `log_client`, and `leader_client` are your transport
// implementations of CandidateClient, FollowerClient, and LeaderClient.
let peer_node = RemoteNode::new(vote_client, log_client, leader_client);

let cluster = Arc::new(ClusterClient::new(
    NodeId::new("current_node"),
    Arc::new(DashMap::from_iter([(
        NodeId::new("peer_node"),
        peer_node,
    )])),
    Duration::from_millis(100), // per-RPC timeout
));
```

The peer map contains the other nodes only. Keep the local node out of it; the quorum calculation
expects that.

### 3. Create the node state and supervisor

```rust
use arc_swap::ArcSwap;
use rafty::job::registry::JobRegistry;
use rafty::log::InMemoryCommandLog;
use rafty::node_state::{Node, NodeId, State, states::Follower};
use rafty::storage::InMemoryStorage;
use rafty::supervisor::{NodeConfig, NodeSupervisor, Transition};

// The registry is caller-owned and shared with the runtime owner; the state has no job machinery.
let jobs = Arc::new(JobRegistry::from_current());

let log = Arc::new(InMemoryCommandLog::default());
let storage = Arc::new(InMemoryStorage::default());

// The config belongs to the runtime owner: it reads the timing fields, the
// replication chunk size, and the snapshot threshold/interval for the jobs.
let config = Arc::new(NodeConfig::default());

// All nodes start as followers. The type argument is required because the
// state parameter cannot be inferred from the constructor arguments.
// The apply/snapshot lock and leader-write lock are caller-owned handles shared
// by every state derived from this one. The state holds one shared NodeContext
// pointer; NodeSupervisor::new attaches the single NodeRuntime owner to it.
let follower = State::<Follower>::new(
    NodeId::new("node1"),
    Arc::clone(&cluster),
    Arc::clone(&log),
    Arc::clone(&storage),
    Default::default(),
    Default::default(),
);

let node = Arc::new(ArcSwap::from_pointee(Node::Follower(follower)));
let transition = Arc::new(tokio::sync::Mutex::new(Transition));
let supervisor = NodeSupervisor::new(
    Arc::clone(&node),
    Arc::clone(&jobs),
    config,
    cluster,
    log,
    transition,
);
```

`NodeSupervisor::new` returns `Arc<NodeSupervisor>`. The node state holds one shared
`NodeContext` (the consensus handles, the apply/snapshot and leader-write locks, and the single
runtime attachment). The supervisor creates the crate-private `NodeRuntime` owner over that
context, attaches it once, and stores it; the jobs hold a `Weak` reference to the runtime, so the
job registry does not form a cycle and the registry does not outlive the supervisor. The
cluster client and log passed to the supervisor must be the exact handles the state was built
with (the constructor checks this). The context has one shared attachment point: constructing a
second supervisor while the previous runtime is still alive is rejected. After the previous
supervisor is dropped, its derived states run in the explicit standalone owner mode, and a later
supervisor may attach to the same shared context again. Response-term handling resolves the
currently attached owner at response time, so an operation that started standalone just before
attachment still reaches the installed runtime. The methods take `&self`.

`JobRegistry::from_current()` uses the current Tokio runtime and panics if called outside one. Use
`JobRegistry::new(runtime)` if the registry should own a runtime instead.

Node transitions are written under the transition lock. `supervisor.load()` returns a snapshot of
the current role.

### 4. Start the role and snapshot jobs

```rust
supervisor.start().await?;
```

`start` inspects the current role. A follower gets an `ElectionCountdownJob`; a leader gets a
`HeartbeatPollingJob`; every role gets the `SnapshotJob`. Calling it again replaces the previous
role runs. The countdown's range, the heartbeat period, and the replication chunk size come from
`NodeConfig`, as do `snapshot_threshold` and `snapshot_interval`.

### 5. Let the countdown run an election

Elections are triggered by the countdown that `start` installed jobs. When its deadline passes,
`ElectionCountdownJob` calls the owner's bounded election operation with its `JobContext`.
`NodeRuntime` takes the leader-write mutex before the transition lock, stops the jobs that do not
belong to the candidate role, installs the candidate, runs the election and its no-op, and then
commits either the leader state (starting heartbeats) or the recovered follower state. A higher
vote or no-op response term is applied by the owner through the same higher-term rule while it
holds the transition lock; the job does not interpret it. A won election ends the countdown run;
a lost one leaves the same run timing the next attempt.

When a leader must step down, use:

```rust
supervisor.step_down(leader_id).await?;
```

From a candidate or a leader this stops heartbeat polling, stops any replication job, installs a
follower that follows `leader_id`, and starts a fresh countdown; called on a follower it only
records the new leader. In both cases the commit re-registers the catch-up round for `leader_id`,
because the round is bound to the leader it dials. The explicit `State::into_candidate` /
`start_election` / `into_leader` / `into_follower` methods still exist.
`into_candidate`, `into_leader`, and `into_follower` are pure state conversions: they do not append
entries and do not start or stop jobs. `start_election` delegates to the owner: it takes the shared leader-write mutex, performs the
vote, appends and replicates the election no-op, and returns `State<Leader>`. The owner applies
higher vote and no-op response terms through its single higher-term rule under the transition lock
when a supervisor is installed; a standalone state (no installed runtime mode) only raises the
shared term and never installs or transitions a node. It still does not start or stop jobs itself.
Calling `push`, `send_heartbeat`, or a configuration operation on an installed state delegates to
the owner, which steps a candidate or leader down and reconciles the job set in one place.

### 6. Write through a leader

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

// Reads are not exposed by State yet: query the materialized Storage directly.
let value = storage.get(Key::new("greeting"))?;
```

`push` appends the entry with the term the leader won its election in, replicates it to peers, and
advances commit/apply only after a quorum accepts and the shared term still equals that elected
term. Every leader demotion advances the shared term, so if the supervisor demoted the leader while
the write was in flight, `push` fails before committing. If the shared term has already advanced —
even while the supervisor has not yet finished installing the follower — `push` fails before
appending. A failed or timed-out quorum leaves the entry in the log uncommitted and unapplied and
returns an error; a later leader may truncate it. A newly elected leader normally has its committed
no-op at index 1, so its first client write lands at index 2. There is no separate `commit(key)`
call and no `Command::Commit`. Reserved `Update` and internal `Noop` are rejected, and `Get`
remains a no-op in the write path.

If an `AppendEntries` response reports a higher term before the quorum decision, the leader steps
down and raises its term to the reported value even when another response supplied the quorum;
`push` then fails with `NodeStateError::TermChanged` and does not commit. A higher-term response
that arrives after the prompt quorum return is still observed by the bounded background task and
steps the leader down, but the already-returned successful write is not revisited. Heartbeat and
configuration responses follow the same rule.

### 7. Route inbound RPCs to the supervisor

```rust
// Heartbeat: updates term/leader/countdown and may advance commit/apply.
supervisor.process_heartbeat(heartbeat).await?;

// Leader AppendEntries push.
let append_response = supervisor.process_append_entries(append_request).await;

// Follower catch-up request served by a leader from its log or snapshot.
let log_response = supervisor.handle_log_request(log_request).await;

// Vote request.
let vote_response = supervisor.process_vote(vote_request).await?;
```

All four handlers apply term rules: every RPC rejects requests from a term lower than the
receiver's, and a receiver that sees a higher term raises its term. A candidate steps down on an
equal or newer heartbeat/append; a leader steps down on a newer term and follows the sender. An
equal-term heartbeat or append to a leader installs a leaderless follower at the next term and
does not apply the message (append also returns a failure). For a follower or candidate, a
non-stale heartbeat or append records its sender as the leader for the current term, including
replacing another or an old lower-term leader. A leader answering `handle_log_request` serves
only from its log/snapshot; a non-leader returns a failure that carries its current term and log
bounds.

The raw `State<Follower>::process_heartbeat` facade delegates to the owner's message-application
operation, which only merges the term, records the sender as leader for any non-stale message, and
applies the matching-log commit/apply part of the message: it does not reset the countdown, does
not start or stop jobs, and does not step a candidate or leader down.
`State<Follower>::process_append_entries` similarly applies the prefix-checked append (and matching
commit/apply) without any job lifecycle update. Use the supervisor for inbound operations and the
owner's election/catch-up operations for managed work; their shared transition lock is what makes
the managed path serialized.

`Node` has no interior mutability. Cloning a raw state and swapping the clone into the handle
bypasses the transition lock and the job lifecycle; do not do that. All writers, including the
built-in jobs, go through the shared `NodeRuntime` owner and its transition serialization.

### 8. Take or force a snapshot

```rust
// Force a snapshot at the current applied index (if it advanced past the stored one).
let taken = supervisor.snapshot()?;

let taken = supervisor.maybe_snapshot()?;
```

Both return `Ok(Some(index))` when a new snapshot was stored, or `Ok(None)` when nothing needed to
be done. They serialize with applying committed entries through the node's shared apply lock.

### 9. Implement a custom job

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
| `start()` | Installs the jobs of the current role and starts the snapshot job. Replaces existing role runs. |
| `step_down(leader_id)` | Any role -> follower following `leader_id`, with a fresh countdown; the catch-up round is re-registered for `leader_id`. Demoting a leader advances the shared term; demoting a candidate keeps it. |
| `process_heartbeat(request)` | Applies term/leader rules, resets the countdown, advances commit/apply on a matching log, or starts/steps down and starts catch-up. A steady-state follower heartbeat is served without the transition lock. |
| `process_append_entries(request)` | Inbound leader push. Applies term/leader rules, verifies/appends entries, advances commit/apply, and returns `AppendEntriesResponse` with any conflict hint. |
| `handle_log_request(request)` | Serves a follower catch-up request from the leader's log or latest snapshot; rejects stale terms, steps down on a higher term, and answers non-leaders with their current term/bounds. |
| `process_vote(request)` | Answers an inbound vote request under the transition lock, including log freshness. A candidate or leader that sees a higher term steps down to a leaderless follower before granting; a vote for its own term is denied. |
| `snapshot()` | Forces a snapshot at `last_applied` when it advanced past the stored snapshot. |
| `maybe_snapshot()` | Synchronous convenience for the threshold check the snapshot job also performs. |
| `load()` | Snapshot of the current `Node`; the caller keeps its own `Arc<ArcSwap<Node>>` for matching the current role. |

Elections and catch-up loops are not part of the supervisor's public surface: their thin jobs call
one bounded `NodeRuntime` operation, which takes the shared transition lock and commits the role
change through the same single role-commit path as explicit and inbound transitions. Outbound
state operations use that same owner: a higher response term is applied by the owner under the
transition lock through the one higher-term rule, and a heartbeat polling run that triggers its
own step-down has its currently executing key skipped inside the owner before returning
`Control::Done`.

## State operations reference

| State | Construction / transitions | Role operations |
| --- | --- | --- |
| `State<Follower>` | - initial state on `State::<Follower>::new` invocation;<br/>- `State<Candidate>::into_follower` / `into_follower_without_leader`<br/>- `State<Leader>::into_follower` / `into_follower_without_leader` | - `leader_id`<br/>- `set_leader`<br/>- `process_heartbeat`<br/>- `process_append_entries`<br/>- `push` (returns a not-leader error for writes)<br/>- `process_vote`<br/>- `into_candidate` |
| `State<Candidate>` | - `State<Follower>::into_candidate` | - `start_election` (thin facade over the owner's vote/no-op operation; appends the term no-op; higher response terms use the owner's single rule)<br/>- `process_vote`<br/>- `into_leader`<br/>- `into_follower` / `into_follower_without_leader` |
| `State<Leader>` | - `State<Candidate>::into_leader`<br/>- on success of `start_election` | - `push`<br/>- `send_heartbeat`<br/>- `into_follower` / `into_follower_without_leader` |

`into_leader` is a pure conversion and appends nothing. Only the successful `start_election` path
appends the leader's single term no-op; failed elections and heartbeats never append one. The
state holds only role data plus one shared `NodeContext` handle; the consensus handles and locks,
workflows, and role/job reconciliation live in `NodeRuntime`.

`Node` has no narrowing helpers: match on `Node::Follower` / `Node::Candidate` / `Node::Leader` to
get the typed `State` for the current role. Role changes are committed only by `NodeRuntime`'s
single role-commit path under the shared transition lock; the supervisor and the thin jobs forward
to owner operations, so a snapshot used for matching should be refreshed after any call that may
transition the node. The public `State` operation methods are facades over those same owner
operations: with an installed supervisor they can drive the installed role transition; a standalone
state (constructed without a supervisor) is an explicit owner mode that only raises its shared term
on a higher response term and never installs a node.

### Job and trigger reference

| `JobKey` | Meaning |
| --- | --- |
| `ElectionCountdown` | Election timeout job. |
| `HeartbeatPooling` | Leader heartbeat job. |
| `LogReplication` | One-shot follower catch-up driver; `NodeRuntime` owns the bounded request/apply loop. |
| `Join` | Boot-time join retry job. |
| `Snapshot` | Periodic snapshot threshold check; valid in every role. |

| `Control` | Meaning |
| --- | --- |
| `Continue` | Allows the next iteration to occur. |
| `Done` | Stops the job. |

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
│   │   ├── node_state.rs # typed role values, pure transitions, public facades
│   │   ├── supervisor.rs # boundary facade forwarding to the operation owner
│   │   ├── job/        # registry, NodeRuntime owner/operation logic, and thin job drivers
│   │   ├── remote_node.rs
│   │   ├── validation.rs
│   │   ├── transport/  # message envelope and wire models
│   │   ├── log.rs      # indexed/term log, commit/apply, snapshots, compaction
│   │   └── storage.rs  # materialized state and snapshot restore
│   └── tests/          # integration tests (supervisor, replication, log, storage, ...)
└── AGENTS.md           # instructions for agents working in this repo
```

`../kiwi` is not a crate in this checkout: there is no `Cargo.toml`, source, or workspace member for
it, and nothing named `kiwi` is built.

## Current limitations (WIP)

This is the honest baseline, not a roadmap promise:

- **No persistence.** Terms, role state, logs, commit/apply cursors, snapshots, and votes live in
  memory in caller-supplied objects. There is no durable `voted_for`, WAL, or restart recovery;
  the in-memory log and snapshot survive only as long as the objects the caller holds.
- **No network layer.** The transport is traits only. There is no HTTP server/client, no wire
  serialization pipeline, and no binary to run.
- **No read protocol.** There is no linearizable read or read-index API; `State` has no get method
  and callers query `Storage::get` directly. `Get` is not logged. The election no-op establishes
  the current-term commit a future read-index protocol must wait for; it must not serve reads from
  an inherited commit index alone.
- **Membership is not in the replicated log.** Membership keeps its own
  `ConfigurationJournal` path and does not use log entries/snapshots.
- **No optimized conflict backtracking.** Catch-up retries from a lower previous index one step
  at a time; it is correct but not optimized.
- **No term wrap protection.** A term at `u64::MAX` can wrap (there is an ignored test for it).
- **Writes are not forwarded.** A follower's `push` rejects client writes; the server layer must
  route writes to the leader. There are no retries or rollback beyond re-election/truncation.
- **Static peer map at construction.** Runtime membership changes use the existing
  configuration-change path; there is no join/leave protocol in the log.
- **Reserved commands.** `Command::Update` is rejected by `Storage::apply`; `Payload::Object` is
  reserved.
- **Snapshot transport is one message.** Snapshots are sent whole, not streamed in chunks.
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
cargo build --locked --workspace --all-targets
```

The integration suite covers state transitions, elections, log freshness, heartbeats, indexed
replication, quorum commits, conflict repair, snapshot installation, compaction bounds, job
lifecycle, membership, and the runtime ownership/job-reconciliation boundaries using the real
in-memory log/storage and the fakes/transport recorders in `tests/support/mod.rs`.

## License

MIT. See [LICENSE](../LICENSE).
