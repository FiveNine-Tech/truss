# Stage shot-list review example

This example runs a Stage shot-list workflow against Truss installed from local
archives outside the monorepo. A strict TypeScript client imports only
`@truss/sdk` and `@truss/protocol`. A separate trusted host imports
`@truss/runtime` and registers only the `stage.normalize` and `stage.export`
executors, with no mock workers.

The trusted host requires a persistent `--data-dir` (`:memory:` is rejected)
and accepts an explicit token through `TRUSS_TOKEN` or `--token`. It writes a
generated token to an owner-only `tokenFile` when none is given; readiness
output, logs and errors never include the token value. Managed handoffs rotate
on restart and collisions or links at the token path are rejected.

The example owns the CSV format (`shot,label,durationMs` with exactly three
rows), review feedback (`row 2 durationMs=2500`) and approved export rules.
Each dispatch writes an immutable JSON file in the workspace `.stage` directory
and registers its file URI, byte count and SHA-256 on the artifact. Revision
creates a second draft; only the approved final draft is exported.

## Commands

From the repository root with Node.js 24+ and pnpm 10+:

```sh
pnpm install --frozen-lockfile
./scripts/test-stage-example.mjs
```

The script cleans and builds the repository, packs the five library archives
(`protocol`, `transport`, `orchestrator`, `runtime`, `sdk`), installs them and
the strict TypeScript compiler in a temporary directory outside the repository,
and compiles the example there. It runs rejection, cancellation and malformed
CSV scenarios with zero exports, then runs 20 consecutive happy paths on one
runner, each with a 10-second timeout excluding installation. Every completed
scenario emits one structured receipt only after its assertions, host shutdown
and temporary directory cleanup succeed; the parent validates the scenario, run
ID, terminal state, attempt counts and export start count and rejects missing,
duplicate, invalid or mismatched receipts.

Run one compiled scenario directly outside the repository after the script
installs and compiles it (normally the script removes its temporary directory):

```sh
node dist/run.js --scenario=happy
node dist/run.js --scenario=all
```

The happy path verifies three rows and 6000 ms in the first draft, annotates
row 2, requests 2500 ms, restarts the host on the same data directory at the
second review gate, resumes from the saved event cursor, retains both drafts
and the original annotation, approves the second draft, and checks that only
one export starts with the 6500 ms approved JSON, matching digest and approved
upstream artifact ID.
