# Working on Truss

- Write all code comments and documentation in concise English.
- Keep each PR focused on one change.

Truss coordinates local and remote workers. Keep the core headless and
domain-agnostic. Workspaces need no Git repository or editor. See the
[architecture guide](docs/architecture.md) for the design.

## Where to make changes

- **RPCs** — Start with the Zod schemas in `packages/protocol/src/rpc.ts`.
  Update `createRpcHandlers` in `packages/runtime/src/runtime.ts` and the
  public client in `packages/sdk/src/client.ts` as needed. Keep framing,
  authentication and streaming over WebSocket and Unix sockets in `packages/transport`.
- **Scheduling** — `packages/orchestrator` owns DAG validation, retries and
  decision gates. Check `packages/orchestrator/src/store.ts` for SQLite
  persistence and the event log when changing task transitions.
- **Workers** — Implement domain logic in a `WorkerExecutor` and register it
  through a `TrussPlugin` (see `packages/protocol/src/plugin.ts`).
  `packages/runtime` routes work to local executors or connected peers.
- **Entry points** — `apps/trussd` starts the runtime. `apps/truss-cli`
  talks to it through the SDK.

Use `.js` extensions on relative imports in TypeScript (NodeNext ESM).

## Run and verify

Use Node.js 24+ and pnpm 10+ from the repository root. Run
`pnpm install --frozen-lockfile` to set up the workspace. After source
changes, run `pnpm build` before `pnpm typecheck`, tests or demos.
Workspace packages export compiled files from `dist/`.

- Run `node --test packages/runtime/dist/federation.test.js` for authentication,
  DAG validation and federated execution. **`pnpm test` can exit zero even
  when tests fail** because package scripts suppress stderr and use `|| true`.
  Run other compiled test files directly with `node --test` as well.
- Run `pnpm demo:federation` to exercise the SDK against two nodes in
  `examples/mock-federation`. Expect a simulated retry followed by
  `Run status: succeeded`.
