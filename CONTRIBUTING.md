# Contributing

Sources are `.ts` files with erasable syntax only, so Node.js 22.18+ runs
them directly for the tests. The published package is the `tsc` build of
those sources. Releases are published only by the `release.yml` workflow from a
`v*` tag, through npm trusted publishing; there is no npm token. A tag is
published only if the tagged commit carries a passing release comparison for
the exact tarball, recorded by the `Release candidate` workflow before
tagging; [docs/design/packaging.md](docs/design/packaging.md#releasing) lists
the steps.

```bash
npm ci --ignore-scripts
npm test                  # node --test under type stripping
npm run typecheck         # tsc --noEmit with erasableSyntaxOnly
npm run fixtures:verify   # vendored contract fixtures match their pins
npm run build             # tsc: dist/*.js, .d.ts and declaration maps
npm run check:edge        # no Edge entry of dist/ reaches a node: module
npm run docs              # TypeDoc API reference and landing page into site/build
npm run docs:check        # shared header and footer, links and snippets on every page
```

The site's sources are in `site/`: the landing page, the shared header and
footer, and the quickstart files in `site/snippets/`, which `npm run
typecheck` checks against the SDK. TypeDoc fails on any warning, so every
public export needs a doc comment and every `{@link}` must resolve. The
`TypeScript SDK Pages` workflow deploys the site on each push to `main`.

`test/consumers/pack.sh` packs the package, and each fixture under
`test/consumers/` installs the tarball and runs it the way one kind of
consumer would; [docs/design/packaging.md](docs/design/packaging.md) lists
them.

`npm run test:integration` runs the end-to-end suite against a real Native
Server. Start one with SQLite and point the suite at it:

```bash
docker run -d --rm --name dw-server -p 127.0.0.1:8080:8080 \
  -e DW_AUTH_DRIVER=token -e DW_AUTH_TOKEN=dev-token \
  ghcr.io/durable-workflow/server:3.78.0
DW_SERVER_URL=http://127.0.0.1:8080 DW_SERVER_TOKEN=dev-token npm run test:integration
```

`fixtures/manifest.json` pins each shared contract fixture to a commit of the
repository that owns it. `node scripts/refresh-fixtures.ts --pin
durable-workflow/.github=<commit>` moves a repository's fixtures to a new
commit. Fixtures are never edited by hand.
[docs/design/conformance.md](docs/design/conformance.md) lists each shared
conformance suite and how this SDK runs it.
