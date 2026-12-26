# Upgrade, backup, restore, and recovery

Applies to `0.1.0` commit `b0b3e34`; see [compatibility.md](compatibility.md) for
tested commit combinations. Architecture details remain in
[architecture.md](architecture.md).

## Safety rules

- Never run upgrade drills or tests against production data, real user profiles,
  real credentials, or paid services. Use an isolated copy of the data directory
  and synthetic credentials on loopback.
- Stop the daemon and wait for a clean exit before copying or restoring its data
  directory. Only one runtime may own a local data directory at a time; leave
  `runtime-lock.sqlite` in place while the directory is in use.
- Back up the whole stopped data directory, including `identity.json`,
  `truss.sqlite` and any `-wal`/`-shm` sidecars and token handoff files. Do not
  copy a live SQLite file by itself. Inspect or test a backup on a copy, because
  opening a WAL-mode database can create sidecar files.
- Never blindly resubmit interrupted or failed work. Startup never retries work,
  and a remote worker may still have run or finished without reporting back.
  Check external effects first, then redo only incomplete work.
- Do not downgrade a schema version 2 store with an older binary. Keep the
  previous build and restore the matching schema version 1 backup instead.
- Never print, commit or paste generated or explicit tokens into logs or
  documentation. Use synthetic throwaway tokens for drills.

## Upgrade path from schema version 1

Schema version 1 is used by `0.1.0` commits before `run.submit`, for example
`5c15116`. Current `b0b3e34` migrates compatible version 1 (and unversioned
0.1.0) stores to version 2, which adds `run_submissions`. A version 1 binary
refuses a version 2 store before changing journal mode.

Recommended order:

1. Finish or cancel object-target runs. Check for other active runs and record
   node identity and current schema version (`PRAGMA user_version`).
2. Stop the old daemon cleanly and back up the complete data directory. Keep the
   old build and backup available for rollback.
3. Start the new daemon on an isolated copy of the backup with a synthetic token
   and verify old runs, tasks, gates, artifacts and events. Startup migrates the
   copy to schema version 2. Approve or reject an open gate on the copy and
   replay a synthetic `run.submit` key to confirm the new table works.
4. For exact node targeting (`target.node: { id }`), upgrade the coordinator and
   every SDK or application that reads task records **before** writing object
   targets. Old servers reject the object with `INVALID_PARAMS`; older readers
   declare it as a string and fail validation or string operations.
5. Upgrade clients before calling `run.submit`; older servers return
   `METHOD_NOT_FOUND`. Keyless `run.create` remains available but is not
   idempotent.
6. Apply the same sequence to the real data directory only under an approved
   maintenance window after the isolated drill passes.

### Isolated drill results (2026-12-26 UTC)

Performed with fresh exported commits, isolated directories, loopback and synthetic
tokens:

- Seeded a `5c15116` daemon (schema version 1) with a completed run and a run with
  an open pre-execution gate plus pending downstream task. Clean stop left
  `identity.json`, `runtime-lock.sqlite` and `truss.sqlite`; the database had
  `user_version = 1`, no `run_submissions` table, 2 workspaces, 2 runs, 3 tasks,
  1 gate and 15 events.
- Copied the stopped directory as the backup (`cp -a`), then copied it for the
  upgrade. Started the `b0b3e34` daemon on the copy: startup migrated to
  `user_version = 2`, added `run_submissions`, preserved the open gate and
  pending downstream task, allowed approval to succeed the gated run, preserved
  the old completed run, and persisted a new `run.submit` replay with one row.
- Started the old `5c15116` daemon on a copy of the upgraded directory: it exited
  1 with a schema version 2 newer-than-supported diagnostic, produced no
  readiness JSON, left `user_version = 2`, and left the SQLite bytes unchanged.
- Restored a fresh copy from the version 1 backup: `user_version = 1`, no
  `run_submissions`; the old daemon read the open gate, pending downstream task
  and completed run. Starting the current daemon on that restored copy migrated
  again to version 2 and the gate resolved successfully.
- Hard-kill recovery drill: started a slow mock task with `run.submit` and an
  open gate on a current daemon, then sent `SIGKILL`. After restart with the same
  explicit token, the interrupted task was `failed`, attempts stayed `1`, error
  was `Runtime interrupted while task was running`, and the open gate remained
  actionable and succeeded after approval. Replaying the same key, token and
  parameters returned the same failed run with attempts `1` and run count `1`;
  no retry was launched.

## Backup and restore procedure

Use placeholder paths and a synthetic token; the commands below were exercised
only on isolated temporary directories.

```sh
# Stop the daemon cleanly first and wait for exit. Then copy the whole directory.
cp -a /path/to/isolated-data /path/to/isolated-backup

# Verify the backup on a disposable copy, never modify the only backup.
cp -a /path/to/isolated-backup /path/to/isolated-verify
```

Restore:

1. Stop the current daemon cleanly and confirm it exited 0.
2. Preserve the current directory separately if you need it.
3. Replace the data directory with the backup copy, keeping owner-only
   permissions and the complete file set (including token marker/handoff files
   when the backup used generated tokens).
4. Start the matching binary: a version 1 backup can be opened by the old binary
   or migrated by the current binary; a version 2 backup requires the current
   binary. Verify node ID/fingerprint, runs, tasks, gates, artifacts and event
   cursors on a copy first.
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
| `METHOD_NOT_FOUND` for `run.submit` | Daemon predates idempotent submission. Upgrade the daemon, or use keyless `run.create` only where duplicate creation is acceptable. |
| `INVALID_PARAMS` for `target.node` object | Daemon predates exact object selectors. Upgrade the daemon; old readers also need upgrading before reading `{ id }` records. |
| `Requested peer node not connected` on exact target | The object selector pins an exact ID and intentionally does not fall back to names, `local`, or automatic placement. |
| `PEER_UNAVAILABLE` with incompatible protocol version | RPC protocol must be version 1; application versions may differ. Upgrade the mismatched client or daemon. |
| Token rejected after restart | Generated `token` rotated. Read the current `tokenFile` or configure a stable explicit token through protected environment/config. |
| Startup says schema is newer than supported | An older binary opened a migrated store. Use the newer binary or restore the matching schema backup; do not edit `user_version`. |
