# Compatibility and support matrix

Verified on 2026-12-26 UTC against the tested historical baseline commit
`b0b3e34` (`0.1.0`, RPC protocol version 1, SQLite schema version 2). All
commits in this table keep package version `0.1.0` and RPC protocol version 1,
so use the commit hash, not the package version, to identify behavior. Version
references below identify tested snapshots rather than a moving current main:
`4f1f948` (#37) adds ambiguous-dispatch handling, `96389b6` (#40) adds optional
restricted compute peer tokens, `f693551` (#39) adds transport-security
checks, and `a3f4f6f` (#41) confines Stage and Beam approved artifact reads to
the workspace. The six documented historical SDK/daemon combinations across
three commits (`b0b3e34`, `5c15116` and `9a51a8f`) remain the recorded
evidence; they were not rerun on those later snapshots.

## Tested environment

- Linux x64, Ubuntu 26.04.1 LTS, Node.js `24.24.0`, pnpm `10.34.10`.
- Fresh `git archive` source trees outside the repository, with isolated `HOME`,
  `TMPDIR`, caches, data directories and loopback ports.
- External consumers installed local `pnpm pack` archives with `@truss` registry
  access blocked, no workspace links and no prebuilt node modules. npm used the
  registry only for third-party dependencies.
- Synthetic loopback credentials only. No production data, real user configs,
  real credentials, paid services or GPUs were used. Legacy daemon readiness
  stdout (which contains the plaintext token) was captured only inside the
  isolated harness; only redacted results were retained, displayed or written
  to documentation.
- CI runs Ubuntu 24.04 with Node.js `24.24.0` and pnpm `10.34.10` in the
  `verify`, `installed-packages`, `stage-example` and `beam-example` jobs.
- Not tested: macOS, Windows, non-x64 platforms, actual cross-host/cross-machine
  operation, remote file transfer, paid workloads, load tests, crash injection
  beyond the isolated SIGKILL drill in [upgrade.md](upgrade.md), or public
  package publication.

## Scope and boundaries

| Surface | Verified boundary |
| :--- | :--- |
| Programmatic client | `@truss/sdk` and optional `@truss/protocol` over loopback RPC. The SDK in this snapshot checks `protocolVersion` before other calls and validates replies. |
| Trusted host and plugins | `@truss/runtime` registers explicit `WorkerExecutor`s and `TrussPlugin`s in code. Stock `trussd` only wires the optional mock plugin (`--mock-workers`). |
| Mock federation demo | `pnpm demo:federation` runs two `TrussRuntime` nodes in one process on loopback with scripted mock workers. It is not a multi-host, GPU, or real-worker test. |
| Stage and Beam examples | Local installed-archive verification with deterministic workers and real files in one workspace. No Stage/Beam application, GPU, model account, or remote host is included. |
| Distribution | Local `pnpm pack` archives only. The repository neither publishes `@truss` packages nor promises a registry release. |
| Remote and paid workloads | Actual cross-host/cross-machine operation, real remote workers, billing and paid workloads remain unverified. In the `f693551` snapshot, plaintext `ws://` clients are allowed only for loopback targets; non-loopback endpoints require trusted `wss://` with certificate-chain and hostname verification, no plaintext fallback and no redirects. Built-in `trussd` is a plaintext listener that needs an external trusted TLS terminator for non-loopback access; built-in TLS termination and production remote deployment are not provided. See [README](../README.md#transport-security) and [architecture](architecture.md#33-transport-layer). |

## Version matrix

| Commit | Position | Package version | Protocol | SQLite schema | Relevant behavior |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `b0b3e34` | tested historical baseline (includes #28, #34 and #36) | `0.1.0` | 1 | 2 | Exact `{ id }` selector (#28), `run.submit` with caller-scoped keys (#34), RPC reply validation, generated `tokenFile` bootstrap and credential-safe readiness/logs (#36), restart recovery |
| `4f1f948` | tested snapshot (adds #37 to `b0b3e34`) | `0.1.0` | 1 | 2 | Baseline plus #37: ambiguous federated dispatch stream error or early close without a terminal event fails once as non-retryable `PEER_STREAM_ERROR` with outcome-unknown diagnostic even if the peer stays connected; explicit retryable failures still retry; late events after a terminal event are ignored; local callback/recording faults stay local without retry; error values use safe fixed text |
| `96389b6` | tested snapshot (adds #40 to `4f1f948`) | `0.1.0` | 1 | 2 | Operator `token`/`additionalTokens` keep full access; optional compute-only peer tokens (`peerTokens`, `TRUSS_PEER_TOKENS` or `TRUSS_PEER_TOKENS_FILE`) are restricted to `node.info`, `federation.dispatch`, `federation.sendInput` and `federation.cancel`; no schema change |
| `f693551` | tested snapshot (adds #39 to `96389b6`) | `0.1.0` | 1 | 2 | Plaintext `ws://` clients only for loopback targets; non-loopback endpoints require trusted `wss://` with certificate-chain and hostname verification, no plaintext fallback and no redirects; built-in plaintext loopback listener needs external trusted TLS termination for non-loopback use |
| `a3f4f6f` | local candidate snapshot (adds #41 to `f693551`) | `0.1.0` | 1 | 2 | Previous snapshot plus #41: Stage and Beam approved artifact reads resolve and verify regular files within the trusted workspace through one descriptor; no protocol or schema change |
| `5c15116` | earlier tested snapshot (before #34 and #36; includes #28) | `0.1.0` | 1 | 1 | Exact `{ id }` selector and reply validation; **no `run.submit`** (#34); **no `tokenFile` or redacted bootstrap** (#36): readiness stdout prints the plaintext `token` |
| `9a51a8f` | earlier tested snapshot (before #28, #32, #34 and #36) | `0.1.0` | 1 | 1 | String-only `target.node` declarations (no #28 exact object selector); **no `run.submit`** (#34); readiness stdout prints the plaintext `token` and writes no `tokenFile` (#36 absent) |

## Tested SDK and daemon combinations

All rows used loopback and synthetic tokens. The no-token readiness/log
guarantee applies **only to the verified `b0b3e34` baseline daemon** (and the
`4f1f948` snapshot, which retains #36 unchanged): it writes an owner-only
`tokenFile`, omits the token from readiness and errors, and was checked with
both daemon and CLI/SDK output. `5c15116` and `9a51a8f` print the
plaintext token in readiness stdout and have no `tokenFile`; protect that raw
output, redirect it to a private file or redact it immediately, and retain only
redacted records. Never display, report or commit raw legacy readiness output.

| SDK | Daemon | Result |
| :--- | :--- | :--- |
| `b0b3e34` | `b0b3e34` | `node.info` returned protocol 1. Basic run succeeded with attempts 1. Exact `{ node: { id } }` succeeded on the requested node. Unknown exact ID failed with `Requested peer node not connected: node_00000000-000` and never fell back (attempts 1). Bad token returned `UNAUTHORIZED`. Protocol-2 stub was rejected before mutation with `PEER_UNAVAILABLE` and zero writes. |
| `b0b3e34` | `5c15116` | Basic run and exact `{ id }` (#28) succeeded. `run.submit` (#34) returned `METHOD_NOT_FOUND` (`Unknown RPC method: run.submit`); keyed submission requires support in both SDK and daemon, and callers must not automatically fall back to keyless `run.create`. Legacy readiness stdout exposed a plaintext `token` and no `tokenFile` (#36 absent); protect/redact it. |
| `b0b3e34` | `9a51a8f` | Basic run succeeded. `run.submit` returned `METHOD_NOT_FOUND` (#34 absent). A task with object selector was rejected with `INVALID_PARAMS` (#28 absent) instead of being auto-dispatched. Legacy readiness stdout exposed a plaintext `token` and no `tokenFile` (#36 absent); protect/redact it. |
| `5c15116` | `b0b3e34` | Basic run and exact `{ id }` creation succeeded (#28 present). The older SDK has no `client.runs.submit` method (#34 absent from SDK); keyed submission requires both sides to support it. |
| `9a51a8f` | `b0b3e34` | Basic run succeeded. The older SDK has no `client.runs.submit` method (#34 absent) and strict TypeScript rejects the object selector (#28 absent). Reading a run stored with `{ id }` returned an object where the old declaration says `string`; calling `.startsWith()` threw `TypeError: node.startsWith is not a function`. Upgrade all readers before writing `{ id }`. |
| `9a51a8f` | `9a51a8f` | Basic run succeeded; newer submission and exact-target features are absent. |

An RPC `protocolVersion` other than 1 is rejected by both current and tested
older SDKs at connect time with `PEER_UNAVAILABLE` before any write. Application
versions may differ while protocol version 1 matches.

## Tested local candidate pairings (M4)

A separate local rerun on 2026-12-26 UTC exercised installed local `pnpm pack`
archives of candidate `a3f4f6f` (#41) and historical `b0b3e34` (`0.1.0`) on
Linux x64, loopback only, with synthetic credentials, disposable data
directories and mock workers. The two archive sets were installed separately
with `@truss` registry access blocked, no workspace links and no prebuilt node
modules. Both snapshots use RPC protocol 1 and SQLite schema 2. These are the
only four candidate/historical pairings run in this rerun; the historical
six-combination matrix above was not rerun.

| SDK | Daemon | RPC | SQLite schema | Result |
| :--- | :--- | :--- | :--- | :--- |
| `a3f4f6f` | `b0b3e34` | 1 | 2 | PASS |
| `b0b3e34` | `a3f4f6f` | 1 | 2 | PASS |
| `a3f4f6f` | `a3f4f6f` | 1 | 2 | PASS |
| `b0b3e34` | `b0b3e34` | 1 | 2 | PASS |

Each row authenticated, matched the readiness identity and fingerprint, and
preserved target values for untargeted and exact-ID tasks that ran on the
expected node. A keyed two-task submission paused at an after gate with zero
downstream attempts; immediate replay returned the same ID. After SDK
disconnect and reconnect, approval succeeded; replay after completion returned
the original ID, and changing the title under the same key returned `CONFLICT`.
Resuming events after cursor 33 returned 34–45 with one gate resolution, and
combined envelopes matched a full replay. All attempts were one. Read-only
SQLite checks after clean shutdown showed one submission, one gate, 45 events
and four successful first dispatches for four distinct tasks per row. Other
historical builds, shared keys across different clients, cross-host operation,
live backup, crash injection, other platforms, paid workloads and publication
were not tested.

The four pairings ran on disposable databases. A separate schema 2 drill with
the retained builds let `b0b3e34` seed and cleanly stop the database before an
offline backup, `a3f4f6f` upgrade one fresh copy, and `b0b3e34` restore another
fresh copy of the untouched original backup; identity and counts were
preserved, and the restore did not include writes made after the switch. The
pairing review checked retained records and snapshots from that drill and from
the separate SQL fixture migration tests (the synthetic repository fixture,
unversioned and explicitly marked `PRAGMA user_version=1`) rather than
rerunning them. A later drill using a real schema 1 database generated by the
`5c15116` daemon with its rollback restore is summarized in
[upgrade.md](upgrade.md#isolated-drill-results-2026-12-26-utc).

### Retained local archive digests

All tested builds still report package version `0.1.0`. Identify them by commit
and retained archive SHA-256 rather than package version alone; a fresh repack
is not guaranteed to produce the same bytes. The verified local archives
(built from `git archive`, frozen offline installs, `pnpm build` and
`pnpm pack`) had these SHA-256 values; `@truss/protocol` is identical across
both commits because its source did not change.

| Package | `a3f4f6f` archive SHA-256 | `b0b3e34` archive SHA-256 |
| :--- | :--- | :--- |
| `@truss/cli` | `6cb74798588d5721c160d62f6af2dcb09d7e1e8a00d3ad8a7483dea773d9c55f` | `f802658a78b27607ac98305722db829d6c7eac16b9c837448b2c0b4303fd2201` |
| `@truss/orchestrator` | `d4de4a58825ff0aa813704120a69b50304cd6f675d127a2d1db096a063c095c1` | `fda21cc1f5ffec2770bb98447497b14bad9b7f6db7f79369eaab1ea3489c7c6b` |
| `@truss/protocol` | `e81faf5da00eeee4164431f99c67dceac1a2d40870884206b6d73cee091d49ae` | `e81faf5da00eeee4164431f99c67dceac1a2d40870884206b6d73cee091d49ae` |
| `@truss/runtime` | `8552e55fbc50db0f7aad7dfad53c6b67f38f973b3c73eb12807342d1588e4f79` | `d8c0d122fcfaf2cc585e3faf22a2ce3e742ef3547ea10b5fd86c11f7c8241849` |
| `@truss/sdk` | `ee05bd275ec6bfad5711d7abd348fd4e4918911124bb7e58d630fc7858942c24` | `d7f66ffbe5bfa919f1d7c2e7698f85917522c9796c0d7c23b971388fd6a1ee86` |
| `@truss/transport` | `16dd4093515644d7d3bf7d59f7e166fdcd43aca0009b98c4ccb7fa6603108658` | `2410f7f90e0932ee07c73674278bf3aeec96d0c413aa9b5c019bb56f8363ac1e` |
| `@truss/trussd` | `b493510b5e5164d09a596f24f3a913084d4fe8665f305d4d7fbadd5c4a58eef0` | `3795730f4fcf9f2747f38a0b403a518c7fa2dee980f73b43b2a54f1882e31012` |

Repacking unchanged source directly matched most of these archives, but a first
repack of `@truss/orchestrator` and `@truss/runtime` differed only in
`package.json` dependency key order, and repeating `pnpm pack` without edits
reproduced each eventual digest. Compare the retained original archives and
their SHA-256; these local archives do not claim reproducible builds or a
public release.

## Tested snapshot beyond the historical baseline (PR #37)

The `4f1f948` snapshot (#37) adds non-retryable handling for ambiguous federated
dispatch. If a peer dispatch stream errors or closes before a terminal
`WorkerEvent`, the task fails once with `PEER_STREAM_ERROR` and an
outcome-unknown diagnostic, even when the peer remains connected; it is not
automatically retried. Late events after a terminal event are ignored. Explicit
retryable failures still honor `maxRetries`. Local callback or recording faults
stay local: nonterminal notifications are warned without blocking terminal
results, terminal settlement faults use the settlement diagnostic, rejected
async callbacks are isolated, and unreadable error values use fixed safe text.
See [architecture.md](architecture.md) for details. The historical six-combination
matrix above was not rerun on later snapshots.

## Idempotent submission limits

`run.submit` is described in [architecture](architecture.md#idempotent-submission).
Observed behavior on the tested `b0b3e34` baseline (unchanged in the `4f1f948`
snapshot):

| Case | Observed result |
| :--- | :--- |
| Same token, key and parameters replayed | Same run ID, attempts stayed 1, workspace run count stayed 1, no new dispatch. |
| Same token and key with changed parameters | `CONFLICT`: `Submission key ... was already used with different parameters`. |
| Two independent SDK connections sharing one bearer token | Same caller scope: the second submission returned the first run ID. The token identifies the node credential, not an end user. |
| Generated token rotated by daemon restart | Same `tokenFile` path contained a new token; old token returned `UNAUTHORIZED`. Replaying the old key with the new token created a second run (run count 2). Deduplication scope does not survive token rotation. |
| Explicit stable token across daemon restart | Replay returned the same run ID, run count 1, attempts 1. No `tokenFile` was written. |
| Old daemon before `run.submit` | `METHOD_NOT_FOUND`; the request was rejected rather than silently creating a keyless run. |

Keyed submission requires both an SDK that exposes `runs.submit` and a daemon
that implements it. Old SDKs have no method and old daemons return
`METHOD_NOT_FOUND`; do not silently fall back to keyless `run.create` when
idempotency is required. Historical `b0b3e34`/`4f1f948` baseline daemons
configured a single full-access operator token. The tested `96389b6` (#40)
snapshot keeps the operator `token` (and optional `additionalTokens`) for full
access and adds optional compute-only peer tokens restricted to `node.info`,
`federation.dispatch`, `federation.sendInput` and `federation.cancel`; see
[README](../README.md#restricted-peer-compute-tokens) and
[architecture](architecture.md#peer-compute-tokens). Peer tokens cannot call
`run.submit`. Replay and conflict scope is tied to the matched operator
credential: callers sharing an operator token share scope, and rotating the
generated operator token creates a new scope. Keep an explicit operator token
stable only from a protected source if cross-restart deduplication is required,
and never use a replay key as permission to retry uncertain external work.

## Upgrade and storage compatibility

- **Schema v1 to v2 only:** the tested `b0b3e34` baseline (and the `4f1f948`,
  `96389b6` and `f693551` snapshots, unchanged for schema) accepts empty stores, the 0.1.0 unversioned
  fixture and schema version 1 stores, and migrates them atomically to schema
  version 2 (adding `run_submissions`). Stored `target` fields are not
  converted. A schema version 1 binary rejects a version 2 store before changing
  journal mode; observed with `5c15116` as exit code 1, schema-newer diagnostic,
  unchanged SQLite bytes and no readiness output. A synthetic v1 sample with an
  open gate preserved runs, tasks and events; restore and re-migration also
  passed. See [upgrade.md](upgrade.md).
- **Object selector is separate from schema:** `{ id }` arrived in commit
  `34e7d69` (#28), before schema v2. The `b0b3e34` baseline (and the `4f1f948`,
  `96389b6` and `f693551` snapshots) can dispatch stored object targets after a
  pure v1 to v2 migration. Before writing new `{ id }` targets,
  upgrade the coordinator and every SDK or application that reads task records;
  old servers return `INVALID_PARAMS`, and old readers treat the field as a
  string. Before downgrading to a coordinator predating `{ id }`, let
  object-target runs finish or cancel because it cannot dispatch stored objects
  and downgrade does not convert them. Downgrading from schema v2 also requires
  restoring a pre-upgrade v1 backup.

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
| Standalone daemon + CLI quick start | Requires Bash; block runs in an isolated `bash --noprofile --norc` child. Generated and explicit-token modes succeeded in a persistent interactive Bash test with consecutive pastes, a failure, and an explicit `/dev/tty` no-echo prompt; parent options, `umask`, traps, variables and environment stayed unchanged, and each child stopped/reaped its process and removed its exact temp directory before the next prompt. Injected no-op `mktemp`, existing destination, early daemon exit, wrong/missing URL, wrong token path, malformed readiness, timeout, CLI JSON failure, explicit-handoff failure and a TERM-ignoring child all exited nonzero with only fixed safe errors, no marker/token echo, bounded cleanup, and zero CLI calls for readiness failure. On merged main with #40, both modes cleared inherited synthetic `TRUSS_PEER_TOKENS` and `TRUSS_PEER_TOKENS_FILE` (including a nonexistent path), left the parent environment unchanged, and bounded TERM-ignoring CLI fixtures with SIGKILL in about 10.2 s with no echo, process or temp leftovers while normal CLI passed. Existing `.truss` sentinel content/modes and an unrelated listener stayed untouched. |
| Backup/verify command failure checks | Bash block runs in an isolated child, prints `BACKUP_DATA=`/`VERIFY_DATA=` on success, and leaves those paths usable after exit while the synthetic source and original backup stay unchanged. No-op `mktemp`, a pre-existing destination, and forced copy failure aborted with fixed safe errors before consuming paths; parent options/`umask`/traps and no `/data` root path or pre-existing directory were touched. |
| `4f1f948` snapshot merge | Fresh export of the merged documentation branch with #37 passed `pnpm install --frozen-lockfile`, `pnpm build`, `pnpm typecheck`, `pnpm test` (including the #37 federation suites), and `pnpm demo:federation`. The historical six-combination matrix above was not rerun on `4f1f948`. |
