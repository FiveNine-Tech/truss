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
port with both auto-generated and explicit synthetic tokens. It verifies the
private token file and data directory permissions, checks that daemon, CLI and
SDK output never contain a token on success or failure, compares the identity
with `truss node info`, and uses the SDK to run two mock tasks. It exits nonzero
on failure and removes the temporary install and node data on exit.

The seven publishable manifests explicitly include `dist` and `src` (and the
runtime `fixtures` directory), so `pnpm pack` keeps compiled JavaScript,
declarations, source maps, bins, licenses, the original TypeScript sources
needed for definition navigation, and the schema fixture under pnpm 10 and
pnpm 12 without shipping tsconfig or build metadata. The root ignore rules stay
unchanged, and the tests check these declarations, all built and mapped files,
and installed archive contents so removing them fails even when CI runs pnpm 10.

For tested versions and upgrade/recovery boundaries, see
[compatibility.md](compatibility.md) and [upgrade.md](upgrade.md).
