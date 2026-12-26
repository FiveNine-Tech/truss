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

Verified on Linux x64 (Ubuntu 26.04.1, Node.js 24.24.0, pnpm 10.34.10) against
commit `b0b3e34`; CI uses Ubuntu 24.04 with the same Node.js and pnpm versions.
macOS and Windows were not tested. Requirements: Node.js 24+, pnpm 10+, npm
registry access for third-party dependencies, and a Unix-like shell for the
example scripts. `@truss` packages are installed from local archives; this
repository does not publish them to a registry.

### Build and test a fresh checkout

```bash
pnpm install --frozen-lockfile
pnpm build
pnpm typecheck
pnpm test
```

`pnpm test` requires at least one passing test in the runtime federation suite;
skips and TODOs do not count. Add `*.test.ts` files under `src/` and rebuild
before testing. Run `pnpm clean && pnpm build` after removing tests, restoring
files with old timestamps, or finding stale output.

### Run the mock federation demo

```bash
pnpm demo:federation
```

Starts two `TrussRuntime` nodes in one process on loopback, pairs them over
WebSocket, and runs a four-task DAG with scripted mock workers, a retry, a
worker question, an approval gate, and artifacts. It is a deterministic
demonstration, not a real remote worker, GPU, or multi-host test. Expect
`Run status: succeeded`, 4 artifacts, and 1 mailbox message.

### Verify installed packages and local examples

```bash
./scripts/test-installed.mjs
./scripts/test-stage-example.mjs
./scripts/test-beam-example.mjs
```

Each script cleans and builds the workspace, packs local archives, installs
them outside the repository without workspace links, compiles strict TypeScript
consumers, and removes its temporary installation. `@truss` registry access is
blocked; npm still needs registry access for third-party dependencies. See
[installed packages](docs/installed-packages.md),
[Stage review](examples/stage-review/README.md), and
[Beam review](examples/beam-review/README.md). Stage and Beam are local
single-host file workflows with deterministic workers, not remote or paid
workloads.

### Run a standalone node and query it with the CLI

After the build above, Terminal 1 creates a new private directory for this
example and starts a loopback node on an ephemeral port:

```bash
umask 077
DEMO_DIR="$(mktemp -d "${TMPDIR:-/tmp}/truss-quickstart.XXXXXX")"
printf 'Demo directory: %s\n' "$DEMO_DIR"
env -u TRUSS_TOKEN node apps/trussd/dist/index.js \
  --name local-node --host 127.0.0.1 --port 0 \
  --data-dir "$DEMO_DIR/node" --mock-workers > "$DEMO_DIR/ready.json"
```

`env -u TRUSS_TOKEN` ignores any preset token so this example uses a newly
generated token stored in `$DEMO_DIR/node/token`; `--port 0` selects a free
loopback port instead of using or probing another service. Readiness (URL and
`tokenFile`, never the token value) is written to `$DEMO_DIR/ready.json`.
Terminal 1 prints only the directory path.

In Terminal 2, from the repository root, set `DEMO_DIR` to the exact path
printed by Terminal 1. The terminals share only that path; these commands read
the URL and token file from it without printing the token:

```bash
DEMO_DIR="/path/printed/by/terminal-1"
READY="$DEMO_DIR/ready.json"
until WS_URL="$(node -p 'JSON.parse(require("node:fs").readFileSync(process.argv[1],"utf8")).wsUrl' "$READY" 2>/dev/null)" && [ -n "$WS_URL" ]; do sleep 0.1; done
TOKEN_FILE="$(node -p 'JSON.parse(require("node:fs").readFileSync(process.argv[1],"utf8")).tokenFile' "$READY")"
TRUSS_TOKEN="$(cat "$TOKEN_FILE")" node apps/truss-cli/dist/index.js node info --url "$WS_URL"
```

The CLI command overrides any ambient `TRUSS_TOKEN` only for that process, and
`--url` overrides any ambient `TRUSS_URL`, so it cannot query another service.

Stop Terminal 1 with Ctrl-C (or SIGTERM) and wait for exit 0. Then remove only
the unique `DEMO_DIR` created above; never delete `.truss` or any existing
directory:

```bash
case "$DEMO_DIR" in
  "${TMPDIR:-/tmp}"/truss-quickstart.*) rm -rf -- "$DEMO_DIR" ;;
  *) echo "Refusing to remove unexpected path: $DEMO_DIR" ;;
esac
```

The example intentionally unsets any preset `TRUSS_TOKEN` on the daemon command
so a stale or foreign value cannot replace the generated handoff token. To use
an explicit token instead, omit `env -u TRUSS_TOKEN` from Terminal 1 and provide
it through protected environment/config (`TRUSS_TOKEN` preferred over
command-line `--token`); explicit tokens are not persisted as a handoff file.
Generated tokens rotate on restart and previous tokens are rejected; token-path
collisions or links are refused. Keep a data directory for restarts and use a
fresh directory for disposable tests. See
[compatibility and support matrix](docs/compatibility.md) and
[upgrade, backup, and recovery](docs/upgrade.md).

Programmatic access uses `@truss/sdk` (and optional `@truss/protocol`); a trusted
host imports `@truss/runtime` and registers explicit plugins such as
`WorkerExecutor`. The stock daemon only wires the optional mock plugin enabled by
`--mock-workers`. For an installed-client example see
[`scripts/installed-consumer.mts`](scripts/installed-consumer.mts), and for local
file-output integrations see the Stage and Beam examples. Remote hosts, real
GPU/model workloads, and paid services are not verified or promised here.

---

## License

MIT
