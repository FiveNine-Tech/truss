# Upgrade, backup, restore, and recovery

Historical drill baseline: `0.1.0` commit `b0b3e34`; tested snapshots
`4f1f948` (#37) add dispatch-retry behavior, `96389b6` (#40) adds optional
compute peer credentials, and `f693551` (#39) adds transport-security policy,
none changing SQLite schema or target semantics (see
[compatibility.md](compatibility.md)). Architecture details remain in
[architecture.md](architecture.md).

## Safety rules

- Never run upgrade drills or tests against production data, real user profiles,
  real credentials, or paid services. Use only isolated synthetic samples,
  synthetic credentials, and self-created temporary directories on loopback.
- Approve gates, send input, cancel, submit or trigger tasks **only** on
  synthetic sample data with no external effects (for example mock workers and
  throwaway files). Never perform those actions on a copy of real data: they can
  start real work or cause external side effects. Real-backup verification is
  limited to startup/migration and read-only inspection on a disposable copy.
- Stop the daemon and wait for a clean exit before copying or restoring its data
  directory. Only one runtime may own a local data directory at a time; leave
  `runtime-lock.sqlite` in place while the directory is in use.
- Back up the whole stopped data directory, including `identity.json`,
  `truss.sqlite` and any `-wal`/`-shm` sidecars and token handoff files. Do not
  copy a live SQLite file by itself. After stopping the old daemon, keep the
  original backup untouched. Every backup destination and every verification,
  upgrade or restore target must be a brand-new path under a fresh private
  directory; never reuse an existing directory or inspect the only backup
  directly (opening a WAL-mode database can create sidecar files).
- Never blindly resubmit interrupted or failed work. Startup never retries work,
  and a remote worker may still have run or finished without reporting back.
  Check external effects first, then redo only incomplete work.
- Do not downgrade a schema version 2 store with an older binary. Keep the
  previous build and restore the matching schema version 1 backup instead.
- Never print, commit or paste generated or explicit tokens into logs or
  documentation. Use synthetic throwaway tokens for drills.

## Pure schema version 1 to version 2 upgrade

Schema version 1 is used by `0.1.0` commits before `run.submit`, for example
`5c15116`. The tested `b0b3e34` baseline (and the `4f1f948` snapshot, unchanged
for storage) migrates compatible version 1 (and unversioned 0.1.0) stores to
version 2, which adds `run_submissions`. This migration
preserves stored runs, tasks, gates, artifacts, events and target fields; it
does not convert or introduce object-target selectors. A version 1 binary
refuses a version 2 store before changing journal mode.

Recommended order:

1. Record node identity and current schema version (`PRAGMA user_version`).
2. Stop the old daemon cleanly. Create a new backup destination and back up the
   complete data directory there; keep the original backup untouched and keep
   the old build available.
3. Create a new verification target path and copy the backup there. Start the
   new daemon on that copy with a synthetic token. Startup migrates the copy to
   schema version 2. On synthetic samples only, after both the daemon and the
   synthetic client use the new SDK/binary, approve or reject an open gate and
   replay a synthetic `run.submit` key to confirm the new table works. The first
   replay must use the new SDK; if `run.submit` returns `METHOD_NOT_FOUND`, stop
   and upgrade the daemon or SDK rather than falling back to keyless
   `run.create`. On a copy of real data, do not approve gates, send input,
   cancel or trigger tasks, or configure workers that could act externally;
   inspect the migrated state read-only instead.
4. Upgrade clients before calling `run.submit`; older servers return
   `METHOD_NOT_FOUND`. Keyless `run.create` remains available but is not
   idempotent.
5. Apply the same sequence to the real data directory only under an approved
   maintenance window after the isolated synthetic drill passes.

### Schema upgrade versus object-target downgrade

Three separate commit boundaries matter; package version `0.1.0` does not
distinguish them:

- **#28 (`34e7d69`)** added the exact object selector `{ id }`.
- **#34 (`3fb12b8`)** added `run.submit` and SQLite schema v2.
- **#36 (`b0b3e34`)** added generated `tokenFile` handoff and credential-safe startup/logs.

`5c15116` includes #28, so it accepts exact object selectors, but it has neither
#34 keyed submission nor #36 safe bootstrap: readiness stdout includes the
plaintext token and no `tokenFile` exists. `9a51a8f` predates all three, so it
has string-only selectors, no `run.submit` and the same legacy plaintext-token
readiness. Protect and redact raw legacy startup output; keep only redacted
records.

Upgrade rules:

- **Pure v1 to v2 schema upgrade:** the tested `b0b3e34` baseline (and the
  `4f1f948` snapshot) can open compatible v1 data, migrate it to v2, and continue
  dispatching stored object targets. You do
  not need to finish or cancel object-target runs merely to migrate the schema.
  An older binary that supports only schema v1 still refuses the migrated v2
  store.
- **Writing or reading object targets:** before writing new object targets,
  upgrade the coordinator and every SDK or application that reads task records.
  Old servers reject new object-target submissions with `INVALID_PARAMS` rather
  than auto-dispatching; older SDK declarations treat `target.node` as a string
  and can fail validation or throw string-operation errors when reading objects.
- **Keyed submission:** `run.submit` requires both the SDK and daemon to support
  #34. Old SDKs have no method and old daemons return `METHOD_NOT_FOUND`; never
  auto-fallback to keyless `run.create`.
- **Downgrading:** before downgrading to a coordinator that predates #28, let
  runs with object targets finish or cancel; that coordinator cannot dispatch
  already stored `{ id }` tasks even when the worker is connected, and
  downgrading does not convert stored object targets. Legacy string selectors
  can resolve as aliases instead of exact IDs. Check external effects first,
  redo only incomplete work, and never resubmit completed work. Independently,
  downgrading from schema v2 to any schema v1 binary requires stopping the
  daemon and restoring a pre-upgrade version 1 backup. Downgrading to `5c15116`
  (schema v1, with #28 object-selector support but no #34/#36) still needs that
  v1 backup, while downgrading to `9a51a8f` or earlier additionally needs the
  object-target precautions above.

### Isolated drill results (2026-12-26 UTC)

Performed only with fresh exported commits, self-created temporary paths,
loopback, synthetic tokens, synthetic sample data and mock workers:

- Seeded a `5c15116` daemon (schema version 1) with a synthetic completed run and
  a synthetic run with an open pre-execution gate plus pending downstream task.
  Clean stop left `identity.json`, `runtime-lock.sqlite` and `truss.sqlite`; the
  database had `user_version = 1`, no `run_submissions` table, 2 workspaces,
  2 runs, 3 tasks, 1 gate and 15 events.
- Copied the stopped directory into a brand-new backup path (`cp -a`) and kept
  that original backup untouched. Copied the backup into a separate brand-new
  upgrade target and started the historical `b0b3e34` baseline daemon there: startup migrated to
  `user_version = 2`, added `run_submissions`, preserved the open gate and
  pending downstream task, allowed synthetic gate approval to succeed the gated
  run, preserved the synthetic completed run, and persisted a synthetic
  `run.submit` replay with one row.
- Started the old `5c15116` daemon on a fresh copy of the upgraded directory: it
  exited 1 with a schema version 2 newer-than-supported diagnostic, produced no
  readiness JSON, left `user_version = 2`, and left the SQLite bytes unchanged.
- Restored into another brand-new path from the untouched version 1 backup:
  `user_version = 1`, no `run_submissions`; the old daemon read the synthetic
  open gate, pending downstream task and completed run. Starting the current
  daemon on that restored copy migrated again to version 2 and the synthetic
  gate resolved successfully. A content and permission check confirmed the
  original backup directory stayed unchanged throughout.
- Hard-kill recovery drill: started a synthetic slow mock task with `run.submit`
  and a synthetic open gate on a current daemon, then sent `SIGKILL`. After
  restart with the same explicit token, the interrupted task was `failed`,
  attempts stayed `1`, error was `Runtime interrupted while task was running`,
  and the open gate remained actionable and succeeded after synthetic approval.
  Replaying the same key, token and parameters returned the same failed run with
  attempts `1` and run count `1`; no retry was launched.
- Backup/verify command failure simulations (no-op `mktemp`, a pre-existing
  destination supplied by a mock, and forced `cp` failure) aborted immediately
  before any path was consumed; the synthetic source backup stayed unchanged and
  no root path or pre-existing directory was touched.

**Local follow-up drills (candidate pairings and actual `5c15116` v1
database).** On loopback with installed local archives, the four
`a3f4f6f`/`b0b3e34` SDK/daemon pairings passed on disposable databases, as
recorded in
[compatibility.md](compatibility.md#tested-local-candidate-pairings-m4). The
pairing review checked retained records and snapshots from a separate schema 2
drill (`b0b3e34` seed, `a3f4f6f` upgrade of one copy, `b0b3e34` restore of another
copy of the original backup without post-switch writes) and from the separate
SQL fixture migration tests. In a later drill, an installed `5c15116` daemon
generated a real schema version 1 database (no `run_submissions`); candidate
`a3f4f6f` migrated a fresh copy to
schema version 2, preserving the baseline runs, tasks, open gate, artifacts,
annotations and 24 events. Synthetic gate approval (events 25–36, one new
artifact), keyed `run.submit` and replay, and repeated startup all succeeded,
with restart adding no events or dispatches. Starting `5c15116` on a fresh copy
of the migrated schema 2 directory exited 1 with no readiness output and left
schema version and SQLite bytes unchanged. Starting `5c15116` on a fresh copy
of the untouched original v1 backup kept schema 1 and the 24-event baseline;
the candidate approval feedback, keyed run, candidate artifact and events above
24 were absent because the original backup predates the switch. The old build
then approved the restored gate (events 25–36, still schema 1), and the
original backup remained unchanged.

## Backup and restore procedure

Use placeholder paths and a synthetic token; these commands apply only to
isolated copies, never production data. Create fresh private destinations and
keep the original backup untouched.

```bash
# Stop the daemon cleanly and wait for exit 0 before copying the whole directory.
# Requires Bash; this block runs in an isolated child so exit/set/umask do not
# affect the parent shell, and failures leave the parent terminal usable.
bash --noprofile --norc <<'BASH'
set -euo pipefail
umask 077
BACKUP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/truss-backup.XXXXXX" 2>/dev/null)" || { echo 'Backup setup failed' >&2; exit 1; }
[ -n "$BACKUP_ROOT" ] && [ -d "$BACKUP_ROOT" ] && [ ! -L "$BACKUP_ROOT" ] && [ -z "$(ls -A -- "$BACKUP_ROOT" 2>/dev/null)" ] || { echo 'Backup setup failed' >&2; exit 1; }
[ ! -e "$BACKUP_ROOT/data" ] || { echo 'Backup setup failed' >&2; exit 1; }
cp -a -- /path/to/stopped-synthetic-data "$BACKUP_ROOT/data" 2>/dev/null || { echo 'Backup copy failed' >&2; exit 1; }
[ -d "$BACKUP_ROOT/data" ] || { echo 'Backup copy failed' >&2; exit 1; }

# Keep $BACKUP_ROOT/data untouched. Verify only on a fresh target copy.
VERIFY_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/truss-verify.XXXXXX" 2>/dev/null)" || { echo 'Backup setup failed' >&2; exit 1; }
[ -n "$VERIFY_ROOT" ] && [ -d "$VERIFY_ROOT" ] && [ ! -L "$VERIFY_ROOT" ] && [ -z "$(ls -A -- "$VERIFY_ROOT" 2>/dev/null)" ] || { echo 'Backup setup failed' >&2; exit 1; }
[ ! -e "$VERIFY_ROOT/data" ] || { echo 'Backup setup failed' >&2; exit 1; }
cp -a -- "$BACKUP_ROOT/data" "$VERIFY_ROOT/data" 2>/dev/null || { echo 'Backup copy failed' >&2; exit 1; }
[ -d "$VERIFY_ROOT/data" ] || { echo 'Backup copy failed' >&2; exit 1; }
printf 'BACKUP_DATA=%s\nVERIFY_DATA=%s\n' "$BACKUP_ROOT/data" "$VERIFY_ROOT/data"
BASH
```

Every `mktemp` and copy must succeed before its path is used; any failure aborts
only the isolated child immediately. Do not reuse an existing target directory
or continue after a partial copy. On success the block prints `BACKUP_DATA=...`
and `VERIFY_DATA=...`; both paths remain on disk for later upgrade or restore
steps, while the original backup stays untouched.

Restore:

1. Stop the current daemon cleanly and confirm it exited 0.
2. Preserve the current directory separately in a new path if needed.
3. Restore from the untouched backup into a brand-new target path, keeping
   owner-only permissions and the complete file set (including token
   marker/handoff files when the backup used generated tokens). Never restore
   over an existing directory.
4. Start the matching binary: a version 1 backup can be opened by the old binary
   or migrated by the current binary; a version 2 backup requires the current
   binary. Verify node ID/fingerprint, runs, tasks, gates, artifacts and event
   cursors on a fresh copy first. Approve or trigger work only on synthetic
   samples, never on a copy of real data.
5. Generated tokens rotate on startup, so clients must read the current
   `tokenFile`; the previous token is rejected. Explicit tokens are not
   persisted in the data directory and must come from your protected secret
   source. On POSIX, generated directories are `0700` and handoff files `0600`;
   existing directory permissions are preserved. Windows ACL behavior was not
   tested.

## Restart recovery behavior

From [architecture.md](architecture.md#restart-recovery): after locking and
migration, current startup fails interrupted workers, unanswered worker questions
and stranded runnable tasks in one transaction, cancels blocked descendants and
closes terminal runs. Open decision gates remain actionable with their pending
downstream work, and prior artifacts/dispatch outcomes remain available.

Operational rules:

- Inspect failed tasks before creating replacements. Confirm external side
  effects (files, remote jobs, charges) before resubmitting incomplete work.
- Do not resubmit completed runs or reuse a submission key with changed
  parameters (`CONFLICT`). With the same credential and unchanged parameters,
  replay returns the original run without scheduling new work.
- Deduplication scope is derived from the bearer token. Clients sharing a token
  share scope; rotating a generated token on restart starts a new scope, so the
  same key can create another run. Use an explicit stable token from protected
  storage if cross-restart replay protection is required, or treat new-scope
  submissions as new work and check outcomes first.
- Fix token-file collisions instead of deleting unrecognized files: startup
  refuses symlinks, hard links, mismatched markers and unmanaged token files.
  After a crash, inspect leftover temporary/recovery files and use the paired
  files the daemon retains rather than publishing a lone token.

## Common mismatches

| Symptom | Meaning and action |
| :--- | :--- |
| `METHOD_NOT_FOUND` for `run.submit` | Daemon predates #34 idempotent submission (or SDK/daemon support is mismatched). Upgrade both sides; do not automatically fall back to keyless `run.create` when idempotency is required. |
| `INVALID_PARAMS` for `target.node` object | Daemon predates exact object selectors. Upgrade the daemon; old readers also need upgrading before reading `{ id }` records. |
| `Requested peer node not connected` on exact target | The object selector pins an exact ID and intentionally does not fall back to names, `local`, or automatic placement. |
| `PEER_UNAVAILABLE` with incompatible protocol version | RPC protocol must be version 1; application versions may differ. Upgrade the mismatched client or daemon. |
| Token rejected after restart | Generated `token` rotated. Read the current `tokenFile` or configure a stable explicit token through protected environment/config. |
| Startup says schema is newer than supported | An older binary opened a migrated store. Use the newer binary or restore the matching schema backup; do not edit `user_version`. |
