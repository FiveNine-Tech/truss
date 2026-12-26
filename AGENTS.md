# Working on Truss

Keep each PR focused on one change. Keep the core headless and workspaces
independent of Git. See the [architecture guide](docs/architecture.md).

## Ripple Rule

Before changing a shared type, RPC, event or task transition, trace its effects.

1. Search for the TypeScript symbol and the literal method or event name.
   Follow imports and re-exports to callers, including plugins and examples.
2. Trace who writes, validates, stores and reads the data. Check local and
   remote execution, existing SQLite rows and replayed events where relevant.
3. Update affected consumers in the same PR. Verify each changed behavior,
   including cases the type checker cannot distinguish.

For example, a change to `GateDecisionSchema` in `packages/protocol/src/primitives.ts`
also affects callers of `gate.resolve`. Follow `client.gates.resolve` from the CLI
through the SDK, transport validation and `createRpcHandlers` in the runtime.
In `packages/orchestrator`, check the status map in `resolveGateRecord` and
both phases in `resolveGate`. Rejecting either gate stores `rejected`, but
the task becomes `cancelled` before execution and `failed` after execution.

## Code Style

- Search for existing logic first. Extend `validateTaskDag` for graph checks.
  Put domain logic in a `WorkerExecutor` registered through a `TrussPlugin`.
- Name modules for their responsibility, such as `dag.ts` or `federation.ts`.
- Derive RPC types from `packages/protocol/src/rpc.ts`. Use `RpcParamsInput`
  for callers and `RpcParamsOutput` for handlers. For `gate.resolve`, callers
  can omit `resolvedBy` because the schema supplies `operator`. Validate
  untrusted input with the schema instead of casting it.
- Use `.js` extensions for relative imports in TypeScript (NodeNext ESM).
- Comment only when the code leaves the reason unclear. Prefer one line
  explaining why. For example, `launchTask` claims a ready task only if its
  run is still running and its attempt count matches the scheduling snapshot.

## Verification

Use Node.js 24+ and pnpm 10+ at the repository root. Set up with
`pnpm install --frozen-lockfile`. After source changes, run `pnpm build`
before `pnpm typecheck` and the relevant checks below. These use files in `dist/`.

- Run `node --test packages/runtime/dist/federation.test.js` for authentication,
  DAG validation, retries and review revisions. Run compiled tests directly
  because package scripts use `|| true` and `pnpm test` can mask failures.
- Run `pnpm demo:federation` for the two-node SDK flow. Expect a simulated
  retry and `Run status: succeeded`.
- Exercise changed branches that these checks miss, such as gate rejection.
  For a regression test, extend the closest existing case, assert the result
  through real code and confirm it fails when the fix is reverted.
