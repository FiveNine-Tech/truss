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
