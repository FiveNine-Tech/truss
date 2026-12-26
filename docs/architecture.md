# Truss Technical Architecture

Truss is a headless, domain-agnostic foundation for multi-agent orchestration and federated remote execution. It is **inspired by [Orca](https://github.com/stablyai/orca)** while intentionally shedding UI, terminal/PTY coupling, and Git/IDE assumptions so vertical industry applications (`Stage`, `Beam`, `Cue`, etc.) can treat Truss as a pure infrastructure layer.

---

## 1. Design Principles

1. **Zero UI**: No Electron, React, DOM, or terminal rendering in the Truss repository. All clients talk over versioned RPC and event streams.
2. **Domain-Agnostic Primitives**: Workspaces are generic asset containers; Workers are pluggable `WorkerExecutor`s; Artifacts carry multimodal URIs and universal review anchors.
3. **Symmetric Local & Remote Nodes**: Local and remote machines run the exact same `trussd` runtime and protocol.
4. **Composition Over Inheritance**: Core services (`WorkspaceStore`, `ArtifactStore`, `WorkerRegistry`, `Orchestrator`, `FederationManager`) are composed explicitly rather than stacked in a deep class hierarchy.
5. **Strict Dependency Boundaries**: Upper-layer apps depend **only** on `@truss/sdk` and `@truss/protocol`.

---

## 2. Package Dependency Graph

```text
@truss/protocol       (zero internal deps; Zod schemas + wire types)
   ├── @truss/transport     (Unix socket & WebSocket unary + streaming RPC)
   ├── @truss/orchestrator  (node:sqlite DAG scheduler, gates, mailbox, event log)
   └── @truss/sdk           (typed client + plugin authoring interface)
         ↑
@truss/runtime        (composes protocol + transport + orchestrator + federation)
   ├── @truss/trussd        (headless daemon binary)
   └── @truss/cli           (command-line client)
```

---

## 3. Upper-Layer Contract Boundary

Upper-layer industry apps interact with Truss through three explicit contracts:

### 3.1 Control API (RPC Methods)

All RPC calls are validated against `@truss/protocol` Zod schemas and return typed envelopes (`{ ok: true, result }` or `{ ok: false, error }`):
Clients validate unary results and stream chunks against the same method schemas before delivery, apply declared defaults such as artifact metadata without stripping top-level or nested extension fields, and end only the affected call with `INVALID_RESPONSE` when data is malformed. Late frames for that call are ignored and the connection stays usable. At the v1 server boundary, propagated validation errors become `PEER_UNAVAILABLE` without payload data so older clients still fail promptly.

- `node.info` — Node identity (`nodeId`, Ed25519 `fingerprint`, `name`, `capabilities`, registered `executors`). SDK and peer connections check `protocolVersion` before sending other requests. Application versions may differ.
- `node.peers.connect` / `node.peers.disconnect` / `node.peers.list` — Manage remote `trussd` peer connections.
- `workspace.create` / `workspace.get` / `workspace.list` / `workspace.delete` — Manage domain project containers.
- `run.create` / `run.submit` / `run.get` / `run.list` / `run.cancel` — Submit and control DAG runs. `run.submit` requires a caller-scoped `submissionKey` (see Idempotent submission).
- `task.get` / `task.sendInput` — Inspect a task or answer an active worker question. Delivery resumes only the question that was paused when input began, while the dispatch and run remain active. Each question starts a new pause, even with a repeated ID or timestamp. An explicit `replyToQuestionId` must match to resume, but the worker still receives mismatched input. Without an ID, or with a reused ID, a newly submitted reply cannot distinguish an earlier question from the current one.
- `gate.list` / `gate.resolve` — Inspect pending human decision gates and submit `approve` / `reject` / `revise`.
- `artifact.list` / `artifact.get` / `artifact.annotate` — Inspect produced artifacts and attach domain-specific review annotations.
- `mailbox.send` / `mailbox.list` — Send and read structured inter-agent messages within a run.
- `events.subscribe` (Streaming RPC) — Real-time ordered event stream with cursor replay (`afterSeq`). If sending an event throws synchronously, the server sends a stream error frame to end only that subscription. If sending the error frame also throws, the server closes that connection. Other connections stay open. Reconnect with the last received sequence to replay missed events.
- `federation.dispatch` (Internal peer-to-peer streaming RPC) — Executes a task on a remote `trussd` peer and streams `WorkerEvent`s back to the coordinator node. A dispatch stream that errors or closes before a terminal `WorkerEvent` fails once with non-retryable `PEER_STREAM_ERROR` and an outcome-unknown diagnostic, even when the peer remains connected; late events after a terminal event are ignored. Local callback or recording failures stay local: nonterminal notification faults are warned without blocking later terminal results, terminal settlement faults are reported through the settlement diagnostic, and rejected async callbacks or error hooks are isolated while preserving the original diagnostic and never retrying. Unreadable or non-stringifiable error values use fixed safe text without logging object contents.

### 3.2 Extension SPI (`TrussPlugin` & `WorkerExecutor`)

Industry packages register domain-specific executors without touching core code:

- `WorkerExecutor`: implements `kind`, optional `requiredCapabilities`, and `start(ctx) -> WorkerHandle`.
- `TrussPlugin`: bundles executors and optional lifecycle hooks (`beforeDispatch`, `afterArtifact`) loaded into `trussd`.

Stage and Beam own their local file artifact convention; core stores only descriptors and adds no byte transport. Around approved export they keep lexical containment, resolve the trusted workspace root and candidate with `realpath`, reject escapes and non-regular files before opening, read the verified regular file through the same checked descriptor, and preserve size, SHA-256, domain format and approval selection. This assumes each reader has the same local or shared root with suitable OS permissions; concurrent writer changes and host-level races remain outside what a point-in-time check can guarantee. Truss metadata and `0444` modes are not access controls, and neither local loopback nor two local processes establish real cross-host byte support.

### 3.3 Transport Layer

- **WebSocket (`ws://` / `wss://`)**: Primary transport for remote nodes and cross-machine federation, authenticated via Bearer token. The optional peer `expectedFingerprint` is checked only after the peer answers `node.info` over the authenticated connection; it cannot protect the initial bearer-token send. Plaintext `ws://` is allowed only for loopback targets: literal IPv4 `127.0.0.0/8`, IPv6 `::1` (including IPv4-mapped loopback), or hostnames whose resolved addresses are all loopback. Targets are checked before dialing and rechecked at address lookup; redirects are not followed, and similar-looking hostnames do not bypass the check.
- **Trusted TLS (`wss://`)**: Non-loopback hosts require `wss://` with normal certificate-chain and hostname verification through Node TLS and `ws`. Certificate checking cannot be disabled, failures never fall back to plaintext, and credentials are sent only in request frames after the encrypted connection opens.
- **Unix Domain Socket / Named Pipe (`unix://` / `pipe://`)**: Local same-machine IPC without TCP port contention.
- Both transports share the exact same JSON-frame multiplexing protocol supporting concurrent unary requests, long-lived server-to-client streams, and cancellation.
- The SDK, CLI, federation peer connections and reconnects all use the same transport policy. The built-in `TrussRpcServer` and `trussd` are plaintext listeners and default to `127.0.0.1`. For non-loopback use, terminate TLS with a trusted certificate in front of the loopback listener (for example a reverse proxy), keep the plaintext listener off non-loopback interfaces, and do not expose it directly. Transport checks apply to every connection and do not change receiver-configured authorization roles: `token` and `additionalTokens` keep full operator access, while `peerTokens` remain restricted to their four compute RPC methods. Built-in TLS termination, certificate management and production remote deployment are not provided.

`trussd` and the example hosts accept an explicit token through `--token` or `TRUSS_TOKEN`. Without one they generate a token and write it to an owner-only `token` file in the data directory (or a private temporary directory for ephemeral nodes); readiness JSON reports only `tokenFile`. Publication uses an exclusive owner-only temporary file with a complete write, sync and close before atomic rename, but the token and metadata pair is not updated as one atomic transaction. Managed handoffs rotate on restart; unrelated files, symlinks and hard links at the token path are rejected without modification. Failed rotation restores the previous pair if rename targets fail, staging recovery content privately and publishing it by exclusive link; if recovery is still incomplete, startup fails with a credential-free diagnostic and keeps paired recovery files rather than restoring a token alone. Hard kills and power loss can leave temporary or recovery files, and Stage and Beam reject `:memory:`. Normal logs, startup and connection output, and error paths never contain token values. New data directories are created `0700` and files `0600`; existing directory permissions are preserved, so lock failures never chmod storage owned by another process. POSIX modes do not establish Windows ACL protection, Windows was not tested, and explicit CLI arguments can remain visible in process listings or shell history.

#### Peer compute tokens

Receivers may configure optional independent compute credentials with `peerTokens` on `TrussRpcServer` and `runtime.listen`; `token` and every string entry in `additionalTokens` keep full operator access. A `peer` token authenticates every request independently and allows only `node.info`, `federation.dispatch`, `federation.sendInput` and `federation.cancel`; every other including unknown future method is denied with `UNAUTHORIZED` before parameters, handlers or stream subscriptions are touched. Unary denials use a response error and streaming denials use `stream_end`, both with the v1-compatible `UNAUTHORIZED` code. Empty, invalid or duplicate tokens across or within roles fail closed without echoing credentials, and `callerScope` derivation for `run.submit` remains the same SHA-256 of the matched token. No wire protocol or SQLite schema changes are needed.

`trussd` exposes the same receiver configuration through `--peer-tokens-file <path>` / `TRUSS_PEER_TOKENS_FILE` or `TRUSS_PEER_TOKENS` (comma or newline separated), never through a command-line token value. A tokens file must be an owner-only regular file with one link, read-only opened without following symlinks, with one token per line; configure either the file or `TRUSS_PEER_TOKENS`, not both. Readiness and errors never include token values, and peer tokens are not persisted or forwarded to other nodes. The receiving node enforces the method restriction, so upgrade receiving compute nodes first (upgrading both ends is recommended), keep the existing token as local operator/admin access, add a distinct peer token on each compute node, then reconnect the coordinator with that peer token and `expectedFingerprint`. Older receivers do not support compute credentials: they ignore `peerTokens`, so a value configured only there fails authentication (for example `node.info`), and only a value separately configured as `token` or `additionalTokens` gets full operator access. Do not move a compute token into those full-access settings just to restore a connection; keep both ends upgraded. Configuration has no live reload, and each restart requires finishing or safely handling in-progress and input-waiting dispatches beforehand. Rotate by adding the new peer token to the receiver configuration, restarting the receiver, reconnecting coordinators and verifying the new token and expected fingerprint, then removing the old token and restarting again. No store migration is required.

A peer token is still a node-level compute execution credential. Its holder can call any registered executor through `federation.dispatch`, answer or cancel any matching dispatch ID, and read node identity, capabilities and executor names. It does not enforce workspace, run, dispatch or tenant ownership, does not by itself protect transport on non-loopback networks (trusted TLS termination remains required there), and must be protected as an execution secret; stronger peer binding and multi-tenant ownership remain separate.

---

## 4. Orchestration State Machine

Only one `TrussRuntime` can own a persistent data directory on a local filesystem. Connect clients to its RPC endpoint or use a separate directory. Before opening the identity or store, the runtime exclusively locks `runtime-lock.sqlite` through the native `fs-native-extensions` binding. On Linux the lock belongs to the open file description, so reading the file through another descriptor is safe. Leave this file in place. Closing the runtime or exiting the process releases the lock. A failed listener startup closes the runtime. Taking ownership after a crash does not resume interrupted tasks.

Ephemeral runtimes and direct `TrussStore` connections bypass this lock. Network filesystems and concurrent daemons that ignore the lock are unsupported.

The store tracks the schema of `truss.sqlite` with SQLite’s `user_version`. Version 1 created the baseline tables; version 2 adds `run_submissions`. Version 2 accepts empty databases and compatible unversioned 0.1.0 or version 1 stores. It creates missing tables without validating or repairing existing table layouts. Only pending migrations acquire a writer lock and recheck the version under that lock. Schema changes and version updates commit together. A newer schema stops startup before the store changes journal mode, so older binaries refuse a store migrated by a newer runtime.

Every `Run`, `Task`, `Dispatch`, `Gate`, `Artifact`, `Annotation`, `MailMessage`, and `Event` is durably persisted in SQLite (`node:sqlite` in WAL mode):

- Tasks start `pending` and transition to `ready` once every task in `dependsOn` reaches `succeeded`.
- If `gateBefore` is true, a `ready` task opens a `Gate` (`awaiting_gate`) until an external client resolves it.
- `target.node` pins a task to one node. Automatic placement prefers a matching local executor, then a connected peer. Both routes require every `target.requiredCapabilities` entry. The execution host checks task and executor requirements before starting work, even if the peer advertisement is stale.
- Upgrade both nodes for host-side task capability checks. Older senders omit task requirements from `federation.dispatch`, and older receivers ignore the new `requiredCapabilities` field.
- `target.node` accepts a legacy string or an explicit `{ id }` selector. The object form selects only that exact node ID on the coordinator or a connected peer; missing or disconnected IDs fail without falling back to names, `local`, or automatic placement. Older servers reject new submissions containing the object during validation instead of ignoring it and auto-dispatching.
- Before using `{ id }`, upgrade the coordinator and every SDK or application that reads task records. Older SDKs still declare `target.node` as a string and may fail validation or string operations when reading an object.
- Before downgrading, let runs with object targets finish or cancel; older coordinators cannot dispatch work already stored with `{ id }`, even when the worker is connected. Check external effects first, redo only incomplete work, and do not resubmit completed work. Legacy strings may resolve to an alias instead of the exact ID, so keep a version supporting `{ id }` when exact targeting is required; downgrading does not convert stored object targets.
- Legacy `target.node` strings keep their name semantics: `local` always selects the coordinator, as does its exact node ID. Other strings resolve registered connected or session-known IDs first, regardless of ID format: an exact ID wins over names and a disconnected session ID does not fall back to an alias. Without a registered match, the built-in ID format (`node_` plus 8 lowercase hex digits, `-`, 3 lowercase hex digits) still fails as an unknown ID. Remaining strings are names and must uniquely identify the coordinator or one connected peer. Because the shared string field cannot distinguish an unseen custom ID from a name, use `{ id }` to pin one.
- Workers emit structured `WorkerEvent`s (`log`, `progress`, `message`, `artifact`, `question`, `completed`, `failed`).
- Downstream workers receive all artifacts from each dependency’s final successful dispatch after any required approval. Earlier drafts remain available through `artifact.list`.
- If `gateAfter` is true, a completed worker enters `review_gate`; resolving with `revise` re-queues the task with feedback injected into its next dispatch input.
- Retrying `gate.resolve` with the same gate ID, decision, feedback and actor returns the stored answer without new events or dispatches. The actor defaults to `operator`. Omitted feedback differs from an empty string. A conflicting answer or a stale open gate returns `CONFLICT`.
- Failures honor per-task `maxRetries` before transitioning the task (and dependent run) to `failed`. A federated stream loss without a terminal event does not retry: the original attempt, node and dispatch remain recorded, and reconnect, restart recovery and `run.submit` replay do not re-execute it. Check external effects before resubmitting. An unsettled local delivery or recording fault leaves the active attempt diagnosable and cancellable or recoverable, never overwriting a committed terminal state.

### Idempotent submission

`run.submit` accepts a required `submissionKey` and atomically persists the caller-scoped key, a canonical request fingerprint, the run, its tasks and the `run.created` event. Replaying the same scope, key and creation parameters returns the original run without scheduling work or publishing another creation event. Reusing the key with different parameters returns `CONFLICT`. Failure during creation rolls back the key and run together.

Caller scope is derived on the server from the authenticated bearer credential using domain-separated SHA-256. Client-supplied identity fields are not trusted, and raw credentials are never stored in SQLite. The scope stays stable across reconnects and runtime restarts with the same credential, and distinct credentials are isolated. A server accepts optional `additionalTokens`, each with its own caller scope; the standard daemon currently configures one token. Clients sharing a bearer token share one caller scope and can replay or conflict each other's submissions; token rotation changes the scope. Authorization remains node-wide bearer-token access, not per-user identity.

Deleting a workspace cascades to its runs and submission mappings. Replaying a deleted workspace's key returns `NOT_FOUND`, and another workspace can then reuse that key.

`run.create` keeps its keyless behavior. Keyed submission is a separate RPC method so older servers return `METHOD_NOT_FOUND` instead of ignoring the key and creating an ordinary run. `run.submit` never retries uncertain external execution; restart recovery still fails interrupted attempts.

### Restart recovery

After locking the data directory and migrating SQLite, the runtime fails interrupted workers, unanswered worker questions and stranded runnable tasks in one transaction. It cancels blocked descendants and closes terminal runs. Current decision gates remain actionable, including their pending downstream work. Artifacts and prior dispatch outcomes remain available.

Startup never retries work. A remote worker may still be running or may have finished without reporting back. Check external effects before resubmitting.

See [compatibility.md](compatibility.md) for the tested version matrix and
[upgrade.md](upgrade.md) for backup, restore and upgrade drills.
