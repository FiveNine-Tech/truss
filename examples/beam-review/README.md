# Beam parts-list review example

This example runs a Beam parts-list workflow against Truss installed from local
archives outside the monorepo. A strict TypeScript client imports only
`@truss/sdk` and `@truss/protocol`. A separate trusted host imports
`@truss/runtime` and registers only the `beam.validate` and `beam.export`
executors, with no mock workers.

The trusted host requires a persistent `--data-dir` (`:memory:` is rejected)
and accepts an explicit token through `TRUSS_TOKEN` or `--token`. It writes a
generated token to an owner-only `tokenFile` when none is given; readiness
output, logs and errors never include the token value. Managed handoffs rotate
on restart and collisions or links at the token path are rejected.

The example owns the CSV format (`part,description,material,quantity` with
exactly four rows, `A-000` part codes, non-empty description and material, and
positive integer quantities), review feedback (`part A-300 quantity=6`) and
approved export rules. Each dispatch writes an immutable JSON file in the
workspace `.beam` directory and registers its file URI, byte count and SHA-256
on the artifact. Revision creates a second draft; only the approved final draft
is exported.

## Approved artifact file access

Before reading approved bytes, the `beam.export` worker keeps the original
lexical `file:` URL containment check and then resolves both the workspace root
and candidate path with `realpath`. It rejects any URI that resolves outside the
workspace, including a final-file or parent-directory symlink escape, with
`INVALID_ARTIFACT_URI`. Inside the resolved root it rejects directories and
other non-regular files (including FIFOs) before reading, then opens the regular
file with non-blocking and no-follow flags, verifies the opened descriptor with
`fstat`, reads from that same descriptor, and always closes it. Missing or
denied files and non-regular or changed files fail with `EXPORT_INTEGRITY`;
byte count, SHA-256 and beam JSON format checks are unchanged, and failures
write no export file or artifact record while preserving the source artifact
metadata.

Limits: this convention trusts the workspace directory and the host filesystem.
Readers must see the same local or shared root path with the expected
permissions; there is no path translation, byte transfer, new service or real
cross-host claim. Checks and reads apply to one descriptor and fail safely on
observed races, but concurrent in-place modification or replacement by another
trusted writer remains outside the boundary. File mode `0444` and Truss
metadata are not access controls.

## Commands

From the repository root with Node.js 24+ and pnpm 10+:

```sh
pnpm install --frozen-lockfile
./scripts/test-beam-example.mjs
```

The script cleans and builds the repository, packs the five library archives
(`protocol`, `transport`, `orchestrator`, `runtime`, `sdk`), installs them and
the strict TypeScript compiler in a temporary directory outside the repository,
and compiles the example there. It runs a timed installed-package regression
matrix over private temporary directories and synthetic files: path outside the
workspace, final and parent symlink escapes, directory and FIFO artifacts,
missing and access-denied files, byte-count mismatch and same-length SHA-256
mismatch. Each case must fail explicitly with zero export files or records and
a still-queryable source artifact; one structured receipt and negative receipt
checks detect skipped or mismatched cases. It verifies the installed packages
against the built core files, checks the exact safe integer total boundary,
rejects CSV, revision and misreported JSON totals above
`Number.MAX_SAFE_INTEGER` without export, runs rejection, cancellation and
malformed CSV scenarios with zero exports, then runs 20 consecutive happy paths
on one runner, each with a 10-second timeout excluding installation. Every
completed scenario emits one structured receipt only after its assertions, host
shutdown and temporary directory cleanup succeed; the parent validates the
scenario, run ID, terminal state, attempt counts and export start count and
rejects missing, duplicate, invalid or mismatched receipts.

Run one compiled scenario directly outside the repository after the script
installs and compiles it (normally the script removes its temporary directory):

```sh
node dist/run.js --scenario=happy
node dist/run.js --scenario=all
```

The happy path verifies four parts and 18 total units in the first draft,
annotates part A-300, requests quantity 6, restarts the host on the same data
directory at the second review gate, resumes from the saved event cursor,
retains both drafts and the original annotation, approves the second draft, and
checks that only one export starts with the 20-unit approved JSON, matching
digest and approved upstream artifact ID.
