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

Requires Bash. Paste this whole block as one command after the build above. It
runs in an isolated `bash --noprofile --norc` child, so options, `umask`, traps,
variables and failures do not affect the parent shell, and cleanup runs when the
child exits before the next prompt. The child starts an ephemeral in-memory
loopback node in a new private temporary directory, waits up to 10 seconds for
its readiness JSON, validates the loopback URL and generated token handoff,
runs the CLI with the generated token, then stops and reaps the node and removes
only that exact directory. It ignores inherited `TRUSS_TOKEN` and `TRUSS_URL`
and clears inherited `TRUSS_PEER_TOKENS` and `TRUSS_PEER_TOKENS_FILE` inside the
child, so the disposable mock node never inherits compute credentials or reads a
parent peer-tokens file; the parent environment is unchanged. It never prints a
token and exits before running the CLI if creation, readiness or validation
fails. Failure paths print only a fixed safe diagnostic; cleanup
bounds child termination before removing that exact directory:

```bash
bash --noprofile --norc <<'BASH'
set -euo pipefail
MODE="${TRUSS_MODE:-generated}"
unset TRUSS_PEER_TOKENS TRUSS_PEER_TOKENS_FILE
if [ "$MODE" = explicit ]; then
  if [ -z "${TRUSS_TOKEN:-}" ]; then
    read -rsp 'Synthetic TRUSS_TOKEN: ' TRUSS_TOKEN < /dev/tty || { printf '\nQuick start failed\n' >&2; exit 1; }
    echo >&2
  fi
  export TRUSS_TOKEN
elif [ "$MODE" = generated ]; then
  unset TRUSS_TOKEN
else
  echo 'Quick start failed' >&2
  exit 1
fi
umask 077
DEMO_TMP="$(mktemp -d "${TMPDIR:-/tmp}/truss-quickstart.XXXXXX" 2>/dev/null)" || { echo 'Quick start failed' >&2; exit 1; }
[ -n "$DEMO_TMP" ] && [ -d "$DEMO_TMP" ] && [ ! -L "$DEMO_TMP" ] && [ -z "$(ls -A -- "$DEMO_TMP" 2>/dev/null)" ] || { echo 'Quick start failed' >&2; exit 1; }
DEMO_PID=""
cleanup() {
  status=$?
  if [ -n "$DEMO_PID" ]; then
    kill -TERM "$DEMO_PID" 2>/dev/null || true
    for ((i = 0; i < 30; i++)); do
      kill -0 "$DEMO_PID" 2>/dev/null || break
      sleep 0.1
    done
    if kill -0 "$DEMO_PID" 2>/dev/null; then
      kill -KILL "$DEMO_PID" 2>/dev/null || true
    fi
    wait "$DEMO_PID" 2>/dev/null || status=1
  fi
  if [ -n "$DEMO_TMP" ] && [ -d "$DEMO_TMP" ] && [ ! -L "$DEMO_TMP" ]; then
    rm -rf -- "$DEMO_TMP" 2>/dev/null || status=1
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if [ "$MODE" = generated ]; then
  env -u TRUSS_TOKEN TMPDIR="$DEMO_TMP" node apps/trussd/dist/index.js \
    --name local-node --host 127.0.0.1 --port 0 --mock-workers \
    >"$DEMO_TMP/ready.json" 2>"$DEMO_TMP/daemon.log" &
else
  TMPDIR="$DEMO_TMP" node apps/trussd/dist/index.js \
    --name local-node --host 127.0.0.1 --port 0 --mock-workers \
    >"$DEMO_TMP/ready.json" 2>"$DEMO_TMP/daemon.log" &
fi
DEMO_PID=$!
node --input-type=module - "$DEMO_TMP" "$DEMO_TMP/ready.json" "$DEMO_TMP/daemon.log" "$DEMO_PID" "$MODE" <<'NODE'
import fs from 'node:fs'
import path from 'node:path'
import { spawnSync } from 'node:child_process'

const [tmpArg, readyPath, logPath, pidArg, mode] = process.argv.slice(2)
const pid = Number(pidArg)
const root = fs.realpathSync(tmpArg)
const alive = () => { try { process.kill(pid, 0); return true } catch { return false } }
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
try {
  const deadline = Date.now() + 10_000
  let ready
  while (!ready) {
    if (!alive()) throw new Error('daemon exited before readiness')
    if (Date.now() > deadline) throw new Error('readiness timed out')
    const text = fs.existsSync(readyPath) ? fs.readFileSync(readyPath, 'utf8') : ''
    if (text.trimEnd().endsWith('}')) ready = JSON.parse(text)
    else await sleep(50)
  }
  const match = typeof ready.wsUrl === 'string' && /^ws:\/\/127\.0\.0\.1:([1-9]\d{0,4})$/.exec(ready.wsUrl)
  if (!match || Number(match[1]) > 65535) throw new Error('unexpected readiness URL')
  if (typeof ready.nodeId !== 'string') throw new Error('incomplete readiness')
  let token
  if (mode === 'explicit') {
    if (!process.env.TRUSS_TOKEN || Object.hasOwn(ready, 'tokenFile') || Object.hasOwn(ready, 'token')) {
      throw new Error('unexpected explicit-token handoff')
    }
    token = process.env.TRUSS_TOKEN
  } else {
    if (typeof ready.tokenFile !== 'string') throw new Error('missing tokenFile')
    const tokenDir = fs.realpathSync(path.dirname(ready.tokenFile))
    const dirStat = fs.lstatSync(tokenDir)
    const tokenStat = fs.lstatSync(ready.tokenFile)
    if (path.dirname(tokenDir) !== root || !path.basename(tokenDir).startsWith('trussd-') ||
        !dirStat.isDirectory() || dirStat.isSymbolicLink() || (dirStat.mode & 0o777) !== 0o700 ||
        path.basename(ready.tokenFile) !== 'token' || !tokenStat.isFile() || tokenStat.isSymbolicLink() ||
        tokenStat.nlink !== 1 || (tokenStat.mode & 0o777) !== 0o600) {
      throw new Error('unexpected private token handoff')
    }
    token = fs.readFileSync(ready.tokenFile, 'utf8')
    if (!/^[A-Za-z0-9_-]{32}$/.test(token)) throw new Error('invalid generated token')
  }
  if (!alive()) throw new Error('daemon exited before CLI')
  const cli = spawnSync(process.execPath, ['apps/truss-cli/dist/index.js', 'node', 'info', '--url', ready.wsUrl], {
    env: { ...process.env, TRUSS_URL: 'ws://127.0.0.1:9', ...(mode === 'explicit' ? {} : { TRUSS_TOKEN: token }) },
    encoding: 'utf8', timeout: 10_000, killSignal: 'SIGKILL'
  })
  if (cli.status !== 0) throw new Error('CLI failed')
  const info = JSON.parse(cli.stdout)
  const outputs = [cli.stdout, cli.stderr, fs.readFileSync(readyPath, 'utf8'), fs.existsSync(logPath) ? fs.readFileSync(logPath, 'utf8') : '']
  if (info.nodeId !== ready.nodeId || outputs.some((text) => text.includes(token))) throw new Error('CLI verification failed')
  console.log(`Node ${info.nodeId} answered at ${ready.wsUrl} (${mode} token, redacted)`)
} catch {
  console.error('Quick start failed')
  process.exitCode = 1
}
NODE
BASH
```

Generated tokens rotate on restart and previous tokens are rejected; token-path
collisions or links are refused. Keep a persistent `--data-dir` outside `$TMPDIR`
only when you need restart state, and use a fresh directory for disposable tests.

For explicit-token mode, paste the same block with its first line prefixed:
`TRUSS_MODE=explicit bash --noprofile --norc <<'BASH'`. The child prompts on
`/dev/tty` without echo when `TRUSS_TOKEN` is unset, or accepts `TRUSS_TOKEN` only
for that child invocation; never export it in the parent shell (prefix with
`env -u TRUSS_TOKEN` if the parent already exports one). Explicit mode expects
no `tokenFile`, passes that child-only credential directly to the CLI, and
still ignores inherited `TRUSS_URL` via `--url`.

Programmatic access uses `@truss/sdk` (and optional `@truss/protocol`); a trusted
host imports `@truss/runtime` and registers explicit plugins such as
`WorkerExecutor`. The stock daemon only wires the optional mock plugin enabled by
`--mock-workers`. For an installed-client example see
[`scripts/installed-consumer.mts`](scripts/installed-consumer.mts), and for local
file-output integrations see the Stage and Beam examples. Remote hosts, real
GPU/model workloads, and paid services are not verified or promised here.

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
