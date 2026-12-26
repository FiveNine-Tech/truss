# Compatibility and support matrix

Verified on 2026-12-26 UTC against main commit `b0b3e34` (`0.1.0`, RPC protocol
version 1, SQLite schema version 2). All commits in this table keep package
version `0.1.0` and RPC protocol version 1, so use the commit hash, not the
package version, to identify behavior.

## Tested environment

- Linux x64, Ubuntu 26.04.1 LTS, Node.js `24.24.0`, pnpm `10.34.10`.
- Fresh `git archive` source trees outside the repository, with isolated `HOME`,
  `TMPDIR`, caches, data directories and loopback ports.
- External consumers installed local `pnpm pack` archives with `@truss` registry
  access blocked, no workspace links and no prebuilt node modules. npm used the
  registry only for third-party dependencies.
- Synthetic loopback credentials only. No production data, real user configs,
  real credentials, paid services or GPUs were used.
- CI runs Ubuntu 24.04 with Node.js `24.24.0` and pnpm `10.34.10` in the
  `verify`, `installed-packages`, `stage-example` and `beam-example` jobs.
- Not tested: macOS, Windows, non-x64 platforms, multiple physical hosts,
  remote file transfer, load tests, crash injection beyond the isolated SIGKILL
  drill in [upgrade.md](upgrade.md), or public package publication.

## Scope and boundaries

| Surface | Verified boundary |
| :--- | :--- |
| Programmatic client | `@truss/sdk` and optional `@truss/protocol` over loopback RPC. Current SDK checks `protocolVersion` before other calls and validates replies. |
| Trusted host and plugins | `@truss/runtime` registers explicit `WorkerExecutor`s and `TrussPlugin`s in code. Stock `trussd` only wires the optional mock plugin (`--mock-workers`). |
| Mock federation demo | `pnpm demo:federation` runs two `TrussRuntime` nodes in one process on loopback with scripted mock workers. It is not a multi-host, GPU, or real-worker test. |
| Stage and Beam examples | Local installed-archive verification with deterministic workers and real files in one workspace. No Stage/Beam application, GPU, model account, or remote host is included. |
| Distribution | Local `pnpm pack` archives only. The repository neither publishes `@truss` packages nor promises a registry release. |
| Remote and paid workloads | Not verified or promised. Remote transport, real remote workers, billing, and untrusted peers remain deferred work; see [architecture](architecture.md). |

## Version matrix

| Commit | Position | Package version | Protocol | SQLite schema | Relevant behavior |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `b0b3e34` | current main (after #34 and #36) | `0.1.0` | 1 | 2 | `run.submit` with caller-scoped keys, exact `{ id }` node selector, RPC reply validation, generated `tokenFile` bootstrap and credential-safe readiness/logs, restart recovery |
| `5c15116` | previous main (before #34 and #36) | `0.1.0` | 1 | 1 | Exact `{ id }` selector and reply validation; no `run.submit`; readiness prints a `token` field and writes no `tokenFile` |
| `9a51a8f` | older main (before #28, #32, #34 and #36) | `0.1.0` | 1 | 1 | String-only `target.node` declarations, no `run.submit`, no exact object selector; readiness prints a `token` field |

## Tested SDK and daemon combinations

All rows used loopback and synthetic tokens. Each check also confirmed that
tokens did not appear in command output, logs, or readiness JSON.

| SDK | Daemon | Result |
| :--- | :--- | :--- |
| `b0b3e34` | `b0b3e34` | `node.info` returned protocol 1. Basic run succeeded with attempts 1. Exact `{ node: { id } }` succeeded on the requested node. Unknown exact ID failed with `Requested peer node not connected: node_00000000-000` and never fell back (attempts 1). Bad token returned `UNAUTHORIZED`. Protocol-2 stub was rejected before mutation with `PEER_UNAVAILABLE` and zero writes. |
| `b0b3e34` | `5c15116` | Basic run and exact `{ id }` succeeded. `run.submit` returned `METHOD_NOT_FOUND` (`Unknown RPC method: run.submit`), so callers must use keyless `run.create` or upgrade the daemon. Old readiness exposed a `token` field and no `tokenFile`. |
| `b0b3e34` | `9a51a8f` | Basic run succeeded. `run.submit` returned `METHOD_NOT_FOUND`. A task with object selector was rejected with `INVALID_PARAMS` during validation instead of being auto-dispatched. |
| `5c15116` | `b0b3e34` | Basic run and exact `{ id }` creation succeeded. The older SDK has no `client.runs.submit` method. |
| `9a51a8f` | `b0b3e34` | Basic run succeeded. The older SDK has no `client.runs.submit` method and strict TypeScript rejects the object selector. Reading a run stored with `{ id }` returned an object where the old declaration says `string`; calling `.startsWith()` threw `TypeError: node.startsWith is not a function`. Upgrade readers before using `{ id }`. |
| `9a51a8f` | `9a51a8f` | Basic run succeeded; newer submission and exact-target features are absent. |

An RPC `protocolVersion` other than 1 is rejected by both current and tested
older SDKs at connect time with `PEER_UNAVAILABLE` before any write. Application
versions may differ while protocol version 1 matches.

## Idempotent submission limits

`run.submit` is described in [architecture](architecture.md#idempotent-submission).
Observed behavior on `b0b3e34`:

| Case | Observed result |
| :--- | :--- |
| Same token, key and parameters replayed | Same run ID, attempts stayed 1, workspace run count stayed 1, no new dispatch. |
| Same token and key with changed parameters | `CONFLICT`: `Submission key ... was already used with different parameters`. |
| Two independent SDK connections sharing one bearer token | Same caller scope: the second submission returned the first run ID. The token identifies the node credential, not an end user. |
| Generated token rotated by daemon restart | Same `tokenFile` path contained a new token; old token returned `UNAUTHORIZED`. Replaying the old key with the new token created a second run (run count 2). Deduplication scope does not survive token rotation. |
| Explicit stable token across daemon restart | Replay returned the same run ID, run count 1, attempts 1. No `tokenFile` was written. |
| Old daemon before `run.submit` | `METHOD_NOT_FOUND`; the request was rejected rather than silently creating a keyless run. |

The standard daemon configures one token. Callers sharing it share replay and
conflict scope; rotating the generated token creates a new scope. Keep an
explicit token stable only from a protected source if cross-restart deduplication
is required, and never use a replay key as permission to retry uncertain external
work.

## Upgrade and storage compatibility

- Current `b0b3e34` accepts empty stores, the 0.1.0 unversioned fixture and
  schema version 1 stores, and migrates them atomically to schema version 2
  (adding `run_submissions`).
- A schema version 1 binary rejects a version 2 store before changing journal
  mode. Observed with `5c15116`: exit code 1, diagnostic that schema version 2 is
  newer than supported version 1, SQLite bytes unchanged, no readiness output.
- Schema version 1 data preserved runs, tasks, events and an open gate through
  upgrade; restoring the pre-upgrade copy reopened under the old daemon and then
  migrated again under the current daemon. See [upgrade.md](upgrade.md).
- Before using exact `{ id }` targets, upgrade the coordinator and every SDK or
  application that reads task records. Before downgrading, finish or cancel
  object-target runs; old coordinators cannot dispatch stored object targets.

## Sanitized verification evidence

Run from fresh exported source with isolated `HOME`, `TMPDIR` and caches:

| Command | Result |
| :--- | :--- |
| `pnpm install --frozen-lockfile` | Exit 0. |
| `pnpm build` | Exit 0. |
| `pnpm typecheck` | Exit 0. |
| `pnpm test` | Exit 0, including the runtime federation suite and repository runner/pack tests. |
| `pnpm demo:federation` | Exit 0; `Run status: succeeded`, 4 artifacts, 1 mailbox message; attempts plan 1, asset-a 2, asset-b 1, assemble 1. |
| `./scripts/test-installed.mjs` | Exit 0; seven local archives installed externally, daemon/CLI/SDK identity matched, tokenFile and token-redaction checks passed, mock tasks and replay passed. |
| `./scripts/test-stage-example.mjs` | Exit 0; 20/20 happy paths (max 607 ms), rejection/cancellation/malformed CSV exported nothing. |
| `./scripts/test-beam-example.mjs` | Exit 0; 20/20 happy paths (max 656 ms), exact safe-integer limit exported once, invalid cases exported nothing. |
| Standalone daemon + CLI quick start | Exit 0; readiness had no `token` field and reported `tokenFile`; data directory mode `700`, token mode `600`; CLI node ID matched; daemon/CLI output contained no token; SIGTERM exited 0; cleanup removed `.truss`. |
