# Truss

**A headless, domain-agnostic foundation for multi-agent orchestration and federated remote compute.**

Truss is the structural framework beneath vertical AI-native software. It carries no UI, makes no assumptions about Git or code editors, and exposes strict, versioned contracts so specialized industry applications can be built cleanly on top of it:

- **`Stage`** — Short-form drama & video production (scripts, storyboards, generative video pipelines, frame review)
- **`Beam`** — CAD & parametric engineering (modeling solvers, simulation workers, 3D spatial review)
- **`Cue`** — Animation & motion production (keyframe pipelines, remote render farms, shot review)
- *...and any other creative or engineering domain that coordinates specialized agents, local tools, remote GPUs, and human approvals.*

> **Inspiration**: Truss is **inspired by [Orca](https://github.com/stablyai/orca)** — specifically its headless-first runtime (`orcad`), durable SQLite multi-agent orchestration, human decision gates, and cross-machine federation — re-imagined from first principles as a zero-UI, domain-agnostic foundation for industries beyond software engineering.

---

## Vision

Software engineering was only the first domain to adopt autonomous, multi-agent workflows. Every knowledge-intensive creative and engineering industry — filmmaking, industrial CAD, 3D animation, architecture, scientific simulation — faces the exact same infrastructure challenges:

1. **Multi-agent coordination**: Breaking complex projects into dependency graphs (DAGs) executed by heterogeneous agents and specialized tools, with durable state, retries, and inter-agent messaging.
2. **Remote & heterogeneous compute**: Seamlessly dispatching work from a lightweight local machine to remote GPU workstations, render nodes, or cloud hosts over a unified protocol.
3. **Human-in-the-loop (HITL) control**: Pausing automated pipelines at explicit **Decision Gates** so humans can review multimodal artifacts, leave structured spatial/temporal annotations, approve, or send work back for revision.
4. **Clean separation of concerns**: Vertical industry products should focus 100% on domain UX, domain viewers, and domain workers — never rebuilding RPC framing, durable DAG engines, or remote node federation from scratch.

**Truss** exists to be that load-bearing skeleton: **zero UI, strict contracts, symmetric local/remote nodes, and pluggable executors.**

---

## Architecture at a Glance

```text
  [ Stage (Drama) ]   [ Beam (CAD) ]   [ Cue (Animation) ]   [ truss-cli ]
           \                 |                  /                  /
            +----------------+-----------------+------------------+
                             |
             @truss/sdk  +  @truss/protocol   (Strict Contract Boundary)
                             |
        +--------------------+--------------------+
        |      Local trussd (Coordinator Node)    |
        |  - @truss/transport (Unix Socket / WS)  |
        |  - @truss/orchestrator (SQLite DAG)     |
        |  - @truss/runtime (Workspace/Artifacts) |
        |  - Node Federation Manager              |
        +--------------------+--------------------+
                             |  WebSocket RPC + Event Streaming
        +--------------------+--------------------+
        |      Remote trussd (Compute Node)       |
        |  - Same runtime, zero Electron/UI       |
        |  - Pluggable WorkerExecutors            |
        +-----------------------------------------+
```

Read the full specification in [`docs/architecture.md`](./docs/architecture.md).

### Transport Security

Plaintext `ws://` clients connect only to loopback targets (IPv4 `127.0.0.0/8`, IPv6 `::1`, or hostnames resolving only to loopback), and local sockets remain available. Non-loopback endpoints require `wss://` with normal certificate-chain and hostname verification; TLS failures never fall back to plaintext, and redirects are not followed. The SDK, CLI and federation reconnects share this policy. Built-in `trussd` is a plaintext listener bound to `127.0.0.1` by default: for non-loopback access, put a trusted TLS terminator in front of it and do not expose the plaintext port. Transport checks apply to every connection without changing receiver-configured authorization roles: operator tokens (`token` / `additionalTokens`) keep full access, and restricted compute peer tokens (`peerTokens`) keep their four-method scope. Built-in TLS termination and production remote deployment are not provided.

---

## Core Primitives

| Primitive | Role |
| :--- | :--- |
| **`Workspace`** | Domain-agnostic project container (root path, domain tag, metadata) with no Git assumption. |
| **`WorkerExecutor`** | Pluggable execution SPI (`start`, `sendInput`, `cancel`, structured `WorkerEvent` stream) replacing terminal/PTY coupling. |
| **`Orchestrator`** | SQLite-backed durable DAG engine (`Run` → `Task` → `Dispatch`) with retries, **Decision Gates**, and inter-agent **Mailbox**. |
| **`Artifact`** | Multimodal output registry with lineage (`parentArtifactId`) and universal anchors (`text-range`, `timecode`, `frame`, `spatial-3d`, `custom`). |
| **`Node & Federation`** | Symmetric local/remote `trussd` nodes identified by Ed25519 key fingerprints, connected over WebSocket RPC for cross-machine task dispatch. |

---

## Monorepo Layout

```text
truss/
├── packages/
│   ├── protocol/         # Zod schemas & TypeScript contracts (RPC, events, DAG, artifacts, nodes)
│   ├── transport/        # Unix socket & WebSocket RPC server/client, framing, token auth, streaming
│   ├── orchestrator/     # Durable SQLite DAG engine, state machine, decision gates, mailbox, event log
│   ├── runtime/          # Headless core runtime: workspaces, artifacts, worker registry, federation
│   └── sdk/              # Typed client SDK & plugin authoring helpers for Stage / Beam / Cue
├── apps/
│   ├── trussd/           # Headless node daemon (runs locally or on remote compute machines)
│   └── truss-cli/        # CLI for node inspection, pairing, DAG submission, and gate resolution
├── examples/
│   ├── mock-federation/  # End-to-end M1 demo: 2 trussd nodes + mock workers + DAG + remote dispatch + gate
│   ├── stage-review/     # Installed-package Stage shot-list review: CSV, approval, revision and export
│   └── beam-review/      # Installed-package Beam parts-list review: validation, approval, revision and export
└── docs/
    └── architecture.md   # Technical architecture and contract specification
```

---

## Quick Start

### Prerequisites

- **Node.js 24+** (uses built-in `node:sqlite`, zero native C++ compilation required)
- **pnpm 10+**

### Install, Build, and Test

```bash
pnpm install
pnpm build
pnpm test
```

`pnpm test` runs the test runner checks and compiled `dist/**/*.test.js` files
in packages and apps. At least one test in the runtime federation suite must
run. Skips and TODOs do not count. Add `*.test.ts` files under `src/` and
rebuild before testing. Run `pnpm clean && pnpm build` after removing tests,
restoring files with old timestamps or finding stale output. Run the demo separately.

### Run the Cross-Node Federation Demo

Starts two independent headless `trussd` nodes (`local-coordinator` and `remote-gpu-node`), pairs them over WebSocket, submits a 4-task DAG that dispatches parallel workers to the remote node, pauses at a human Decision Gate, approves it, and converges:

```bash
pnpm demo:federation
```

### Run the Stage Shot-List Review Example

Packs the five local library archives, installs them outside the monorepo, and runs a strict TypeScript Stage client with a separate trusted host and real file outputs:

```bash
./scripts/test-stage-example.mjs
```

The script checks CSV normalization, review revision, restart and cursor resume, history and annotation retention, one export of only the approved 6500 ms JSON, and zero exports for rejection, cancellation and malformed CSV. See [`examples/stage-review/README.md`](./examples/stage-review/README.md) for details.

### Run the Beam Parts-List Review Example

Packs the same five local library archives, installs them outside the monorepo, and runs a strict TypeScript Beam client with a separate trusted host and real file outputs:

```bash
./scripts/test-beam-example.mjs
```

The script checks four-part CSV validation, review revision, restart and cursor resume, history and annotation retention, one export of only the approved 20-unit JSON, and zero exports for rejection, cancellation and malformed CSV. See [`examples/beam-review/README.md`](./examples/beam-review/README.md) for details.

### Run a Standalone `trussd` Node & Query via CLI

Pass the auth token explicitly with `--token` / `TRUSS_TOKEN`, or omit it to let
`trussd` generate one. A generated token is written to an owner-only `token`
file in the data directory (or a private temporary directory for an ephemeral
node), and the readiness JSON reports its path as `tokenFile`. Each handoff
file is written to an exclusive temporary file and published by atomic rename;
the token and metadata pair is not a single atomic transaction. Managed files
rotate on restart, while collisions or links at the token path are rejected
without modifying them. Rollback fallback stages the previous file privately
and publishes it with an exclusive link when rename fails. If restoration is
incomplete, startup fails with a credential-free diagnostic and retains paired
recovery backups instead of publishing a lone token. Hard kills or power loss
can leave temporary or recovery files behind. Readiness, logs, connection output and errors never
include the token value. New data directories are created `0700` and handoff
files `0600`; existing directories keep their permissions. Local file modes
apply on POSIX; Windows relies on local ACLs and was not tested, and explicit
command-line tokens can remain visible to local process listings.

```bash
# Terminal 1: start a headless node with built-in mock workers enabled
# Omit --token to receive a generated token through the readiness tokenFile path.
pnpm --filter @truss/trussd start -- --name local-node --port 7420 --data-dir .truss/node --mock-workers

# Terminal 2: read the generated token file from the data directory
TRUSS_TOKEN="$(cat .truss/node/token)" pnpm --filter @truss/cli start -- node info --url ws://127.0.0.1:7420

# Explicit tokens remain available through --token or TRUSS_TOKEN
TRUSS_TOKEN=dev-secret pnpm --filter @truss/cli start -- node info --url ws://127.0.0.1:7420
```

### Restricted Peer Compute Tokens

A receiver can accept optional independent compute tokens restricted to
`node.info`, `federation.dispatch`, `federation.sendInput` and
`federation.cancel`. Pass `peerTokens` to `runtime.listen`, or give `trussd` an
owner-only file with one token per line via `--peer-tokens-file` /
`TRUSS_PEER_TOKENS_FILE` (or comma/newline separated `TRUSS_PEER_TOKENS`).
Existing `token` and `additionalTokens` remain full operator access. The
receiving node enforces the restriction, so upgrade receivers first and keep
both ends upgraded. Older receivers ignore `peerTokens`: a value configured
only there fails authentication (such as `node.info`), and only a value
separately configured as `token` or `additionalTokens` gets full operator
access, so never move a compute token into those settings to restore a
connection. Configuration has no live reload: before each restart, finish or
safely handle active and input-waiting dispatches, then add the new token and
restart, reconnect and verify with the expected fingerprint, remove the old
token, and restart again. Peer tokens can still invoke any registered executor,
so keep operator tokens separate and protect compute tokens as execution
secrets. See [docs/architecture.md](docs/architecture.md) for configuration,
rollback limits and the trust boundary.

---

## License

MIT
