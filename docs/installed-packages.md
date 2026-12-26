# Test the installed packages

Run from the repository root on a Unix-like system with Node.js 24+, npm and pnpm 10.

```sh
pnpm install --frozen-lockfile
./scripts/test-installed.mjs
```

The script runs `pnpm clean` and `pnpm build`, then installs all seven local
archives together in a temporary directory outside the repository. Set
`TMPDIR` to an external directory if needed. npm needs registry access for
third-party dependencies. Registry access for `@truss` is disabled.

A strict NodeNext consumer compiles against the five libraries' installed
declarations. The script starts the installed `trussd` on an ephemeral loopback
port, compares its identity with `truss node info`, and uses the SDK to run
one mock task. It exits nonzero on failure and removes the temporary install
and node data on exit.

The seven publishable manifests explicitly include `dist` (and the runtime
`fixtures` directory), so `pnpm pack` keeps compiled JavaScript, declarations,
source maps, bins, licenses and the schema fixture under pnpm 10 and pnpm 12
without shipping `src`, tsconfig or build metadata. The root ignore rules stay
unchanged, and `pnpm test` checks these declarations so removing them fails
even when CI runs pnpm 10.
