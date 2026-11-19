# Workspace instructions

## Questions are not change requests

- Treat a question as a request for an answer, not for an edit. Questions such as "can we …?", "could we replace X with Y?", "is it possible to …?", or "why does …?" do not authorize changing files.
- If a question implies a change, answer it and describe the proposed change; apply it only after the user explicitly asks for that change ("do it", "go ahead", "implement it").
- Read-only investigation (reading, searching, `git diff`, builds) is fine; leave the working tree untouched and do not discard or rewrite the user's uncommitted changes.

## Build artifacts — do not read

- `target/` (at the repo root and any nested one) holds Cargo build output. Never read, glob, grep, or open files under it.
- Scope searches to source instead of scanning the repo root: `rafty/src`, `rafty/tests`, or explicit files. Do not glob/grep the repo root; `.cargo-home/` (untracked) also contains vendored crate sources.
- Never stage or commit anything from `target/`; it is already in `.gitignore`.

## Layout

- Cargo workspace with a single member: `rafty/` (the consensus library).
- `kiwi/` is not a crate in this checkout. If the directory exists locally, it contains only empty `src/` and `tests/` directories: no `Cargo.toml`, no source, and no workspace member. Older docs that mention a `kiwi` binary or HTTP server describe something that is not here yet.
- Shared dependency versions live in the root `Cargo.toml` under `[workspace.dependencies]`; add new dependencies there rather than pinning versions per crate.
- Edition 2024. The crate uses `std::range::RangeInclusive`, which requires Rust 1.96+ (CI uses stable). Tokio is the async runtime.

## Project structure

`rafty` is a request-unaware Raft library: it models the node's consensus state and the background work that drives it, and knows nothing about HTTP, DI, or a concrete network transport. The server layer is expected to own a shared `Arc<ArcSwap<Node>>`, match it to the current role, and call the consensus operations.

- **`rafty/src/node_state.rs`** — `NodeId`, the public `Node` union (`Follower`, `Candidate`, `Leader`), and `State<S>`, a typed-state model over the sealed `Follower`, `Candidate`, and `Leader` markers. Each state exposes only its valid operations; callers match on the `Node` variant to get the typed state, and `Node` intentionally has no `try_*` narrowing helpers. `State::<Follower>::new(node_id, Arc<ClusterClient>, Arc<dyn CommandLog>, Arc<dyn Storage>)` is the only constructor; other states are reached via transitions. `State` shares identity, term (`Arc<AtomicU64>`), cluster client, log, and storage across transitions. It carries no job machinery — no job registry, no `NodeConfig`, and no method that starts a job — so it cannot rewire background work. The crate-private `State::<Follower>::term_handle` lends the live term to the supervisor, which builds the catch-up round. `State::process_heartbeat` and `State::process_vote` only apply the message (merge the term, record the leader, answer the vote); they never decide which jobs follow it.
- **`rafty/src/supervisor.rs`** — `NodeSupervisor` and `NodeConfig`. `NodeSupervisor::new` receives the caller-owned `Arc<ArcSwap<Node>>`, `Arc<JobRegistry>`, `Arc<NodeConfig>`, `Arc<ClusterClient>`, and `Arc<dyn CommandLog>`. It is the only component that replaces the shared `Node`, rewires role jobs, and builds them: `start_replication` constructs the catch-up `LogReplicationJob` from the injected client and log, the follower's leader id, its local cursor, and its live term handle. It exposes async `start`, `step_down`, `process_heartbeat`, and `process_vote`; elections are not public, only the countdown job starts one through the crate-internal `run_election_from_countdown`. A transition stops the jobs of the role it leaves before committing the new state; the message is applied to a detached follower clone first, so the stop cannot kill work it started. `commit_follower` then stores the follower, re-arms its countdown and unconditionally (re)starts the catch-up round for the leader it follows, because the locked path is rare (a new term or leader, a lagging heartbeat, an explicit `step_down`) and the commit should not consult the job registry or compare cursors: a needless round stops on the leader's empty reply, and one with no known leader is a no-op. A heartbeat that only repeats the follower's current term and leader is served without the transition mutex (it just re-arms the countdown); the mutex is taken for role changes, node writes, and catch-up starts. `State::into_*` remains a pure value conversion.
- **`rafty/src/job/`** — `registry` contains the `Job` trait, `JobContext`, `JobRegistry`, `JobKey`, `Trigger`, and `Control`. `election_countdown`, `heartbeat_polling`, and `log_replication` contain the three built-in jobs. The registry owns the driver task, timers, generation fencing, and cancellation; jobs only execute one bounded unit of work and must check `JobContext::is_current` before side effects. `JobRegistry::start` replaces the active run (the old context is fenced and the driver cancelled); `stop` is async and awaits the task.
- **`rafty/src/remote_node.rs`** — `RemoteNode`, `ClusterClient`, and the role-specific transport traits `CandidateClient`, `FollowerClient`, and `LeaderClient`. `ClusterClient` broadcasts requests, applies per-call timeouts, and checks quorum. The peer map is expected to exclude the local node.
- **`rafty/src/transport/model.rs`** — `ClusterMessage<T>` / `Metadata`, `NodeAware`, `Key`, and the command, heartbeat, commit, log-replication, and vote message types.
- **`rafty/src/log.rs`** — `CommandLog`, the timestamp-cursored replicated command log trait. `InMemoryCommandLog` is a stub whose methods call `todo!()`.
- **`rafty/src/storage.rs`** — `Storage`, the materialized key-value state trait. `InMemoryStorage` is a stub whose methods call `todo!()`.
- **`rafty/tests/`** — integration tests plus `support/mod.rs`, which provides the in-memory `FakeLog`, `FakeStorage`, transport recorders, and a scripted follower. Use these fakes when adding tests.

Status: early/WIP, library only. No binary, HTTP server, network transport, config loader, persistence, snapshots, or membership-change protocol exists in this checkout. The log uses `DateTime<Utc>` cursors rather than Raft `(index, term)` entries, so log matching, commit index, conflict resolution, and truncation are not implemented. `NodeSupervisor::process_heartbeat` resets the countdown and steps a candidate/leader down on an equal or newer term; calling the raw `State<Follower>::process_heartbeat` only merges the term and records the leader — it resets no countdown, steps nobody down, and starts no job. The raw method also rejects a heartbeat at the follower's current term that does not come from the installed leader, including one that arrives while no leader is known for that term. The supervisor owns role changes, but server wiring must call it rather than replacing `Node` directly. See `rafty/README.md` for the full component and limitation overview.

## Commands

- `cargo check --workspace --all-targets` — fastest structural check after changes.
- `cargo test -p rafty` — run the library and integration tests.
- `cargo test --workspace --all-targets` — what CI runs.
- `cargo fmt --all --check` — formatting check (CI enforces it).
- `cargo build --locked --workspace --all-targets` — CI build.

## Conventions

- Consensus and state-transition logic belongs in `rafty`. Do not add HTTP handlers, DI wiring, or concrete transport implementations to this crate; if a server crate is introduced, keep that boundary.
- Do not expose dependencies through accessors. Inject every dependency through the constructor as a *shareable* handle — `Arc<T>`, or another container whose clones refer to the same value — instead of an owned value, and let the caller keep its own handle. An owned dependency copied into each consumer can silently diverge; a shared handle cannot. `Node` and `NodeSupervisor` must not expose `JobRegistry` (no `job_registry()`, `jobs()`, or equivalent), and `NodeSupervisor::new` takes `Arc<ArcSwap<Node>>`, `Arc<JobRegistry>`, `Arc<NodeConfig>`, `Arc<ClusterClient>`, and `Arc<dyn CommandLog>` explicitly. `State` exposes no accessors; the only crate-private read the supervisor performs on it is `State::<Follower>::term_handle`.
- A `Job` must not loop forever waiting for events and must not spawn detached tasks. Return `Control::Continue` or `Control::Done` from one bounded `execute`, and let `JobRegistry` own timing and cancellation. Check `JobContext::is_current()` at entry and after any suspension point that precedes a side effect; a fenced run may still be finishing its last unit.
- Never call `JobRegistry::stop` (or a supervisor transition method) from inside the job being stopped: it awaits its own `JoinHandle`. The election countdown is explicitly excluded from the stop list for this reason; it returns `Control::Done` when the election is won (or the node is no longer a follower), and `Control::Continue` after a lost election so the same run keeps timing the next attempt.
- Do not hold an `ArcSwap` guard across an `await` when doing network work; clone the typed `State` out first (as the tests do). Update shared `Node` state only through `NodeSupervisor`, which serializes transitions; `Node` has no interior mutability. Route inbound vote requests through `NodeSupervisor::process_vote`, never `State::process_vote`: the supervisor takes the transition lock for every role, so a vote cannot advance the term between an election win and the leader install, and a leader that sees a higher term steps down before granting.
- Keep role-to-job wiring in `NodeSupervisor`. `State::into_*` must stay pure so it can be used in tests and in the election result path without firing side effects before the transition is committed.
- `JobKey` is a closed enum. A new job kind currently requires a new variant or has to reuse an existing key, which prevents it from running alongside that built-in job.
- When changing public modules, state transitions, job semantics, or supported commands, update `rafty/README.md` and this file together.
