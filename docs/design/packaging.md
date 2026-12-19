# Packaging

`@durable-workflow/sdk` ships plain ES modules built by `tsc`, with
declarations, a subpath `exports` map and no runtime dependencies. This page
covers the build, the package layout, the Edge-safety check and the
packed-tarball consumer matrix that CI runs on every change.

## Build

Node.js does not strip types from files under `node_modules`, so the package
cannot ship `.ts` sources as its entry points. `npm run build` runs
`tsc -p tsconfig.build.json` and nothing else (no bundler):

- each `src/**/*.ts` file becomes one `dist/**/*.js` ES module, with its
  `.d.ts` and a declaration map;
- `rewriteRelativeImportExtensions` rewrites relative `./x.ts` imports to
  `./x.js` in the emitted JavaScript. Declarations keep the `.ts`
  specifiers, which TypeScript resolves to the `.d.ts` beside them;
- comments are kept, so the emitted code carries the same documentation as
  the sources.

The sources stay erasable-syntax TypeScript with `.ts` import specifiers.
The repository's own tests run them directly under Node.js type stripping;
only consumers of the package load `dist/`. `npm pack` runs the build
through the `prepack` script, so a tarball always holds a fresh build.

## Package layout

| Field | Value | Why |
| --- | --- | --- |
| `type` | `module` | ESM only. There is no CommonJS build; CommonJS consumers use `require(esm)`. |
| `sideEffects` | `false` | No module does work on import, so bundlers drop whatever is not used. |
| `engines.node` | `>=22.18.0` | The first Node.js 22 release that strips types by default, which the repository's tests rely on. |
| `files` | `dist`, `src` | The build, plus the sources that the declaration maps point into. `npm pack` adds `package.json`, `README.md` and `LICENSE`. |
| `dependencies` | none | The SDK has no runtime dependencies. |
| `private` | `false` | Publishing happens only from a `v*` tag in `release.yml`, through npm trusted publishing; no npm token exists, so a checkout cannot publish (see [Releasing](#releasing)). |

No module uses top-level `await`, so the whole graph loads synchronously and
`require(esm)` works.

### Exports

| Subpath | Exports |
| --- | --- |
| `@durable-workflow/sdk` | Everything below, plus the codec and the transport |
| `@durable-workflow/sdk/client` | `Client`, `WorkflowHandle` and the client errors. It loads the transport, the codec and the workflow reference helpers, but not the worker or the replay engine. |
| `@durable-workflow/sdk/worker` | `Worker`, `implementActivity`, `ActivityStopped` and the activity types |
| `@durable-workflow/sdk/workflow` | `defineWorkflow`, `defineActivity`, `defineSignal`, `defineQuery`, `defineUpdate`, `WorkflowContext`, `DurablePromise` and the workflow errors |
| `@durable-workflow/sdk/testing` | `replay`, `WorkflowRun`, `RunCache` and `NondeterminismError`, for checking a workflow against a recorded history without a Server |
| `@durable-workflow/sdk/package.json` | The manifest |

Every subpath is one module instance: `Client` from `/client` is the same
class as `Client` from the root, so `instanceof` agrees whichever entry a
value came from. Paths outside the map, such as
`@durable-workflow/sdk/dist/client/index.js`, are refused with
`ERR_PACKAGE_PATH_NOT_EXPORTED`.

Each subpath lists its conditions in this order:

```json
"./client": {
  "types": "./dist/client/index.d.ts",
  "edge-light": "./dist/client/index.js",
  "workerd": "./dist/client/index.js",
  "browser": "./dist/client/index.js",
  "node": "./dist/client/index.js",
  "default": "./dist/client/index.js"
}
```

All runtime conditions point at the same file today, because every module
uses only Web APIs: global `fetch`, `AbortController`, `AbortSignal`,
`setTimeout`, `TextDecoder`, `URLSearchParams` and `crypto.randomUUID`, with
`setImmediate` used only when it exists. The conditions are still spelled
out so that Vercel's Edge runtime (`edge-light`), Cloudflare Workers
(`workerd`), browser bundlers (`browser`) and Node.js (`node`) each resolve
an explicit target, and a runtime-specific file can replace one of them
without changing what the others load.

## Edge safety

`scripts/check-edge-imports.ts` walks the module graph from every subpath,
under each of the `edge-light`, `workerd` and `browser` conditions, using
the TypeScript parser to read import specifiers. Every module reached must:

- import only relative paths that resolve to files inside the package, so
  no `node:*` module, no bare built-in such as `fs`, and no dependency;
- load nothing dynamically (`import()` or `require()`), so the static walk
  sees the whole graph;
- use no Node.js-only global (`process`, `Buffer`, `require`, `module`,
  `__dirname`, `__filename`, `global`) and no top-level `await`.

The `/client` graph must also not reach the worker or the replay engine.

| Where | What it walks |
| --- | --- |
| `npm test` (`test/edge-imports.test.ts`) | The sources behind each entry, plus negative controls: a `node:` import two modules deep, a multi-line re-export of `crypto`, a dependency, `import()` and `require()`, `process`, `Buffer` and `__dirname`, top-level `await`, an import that leaves the package, and an entry without the Edge conditions. Comments and strings that only mention `node:` do not count. |
| CI `Packed tarball` | `dist/` after the build, then the unpacked tarball. |

## Consumer matrix

`test/consumers/pack.sh` builds, runs `npm pack`, checks that the tarball
holds only `dist/` (`.js`, `.d.ts`, `.d.ts.map`), `src/` (`.ts`),
`package.json`, `README.md` and `LICENSE`, with every entry's `.js` and
`.d.ts`, and leaves it at `test/consumers/.pack/durable-workflow-sdk.tgz`.
The CI `Packed tarball` job uploads it, and every consumer job installs that
same file into a clean fixture under `test/consumers/`. Fixtures pin their
own tools in their own lockfiles; the SDK gains no dependencies from them.

Most fixtures run `test/consumers/shared/smoke.mjs`, which takes the
imported module namespaces and:

1. checks the subpaths share one module instance with the root, and that
   `/client` exports neither the worker nor the engine;
2. round-trips a payload, decodes in `bigint` mode, and checks a `Date` is
   refused with a `CodecError` code;
3. replays a workflow offline through `/testing`;
4. runs a `Worker` against a local HTTP stand-in for the Server: it
   registers, completes one workflow task (a `schedule_activity` command)
   and one activity task, then shuts down through its `AbortSignal` and
   deregisters;
5. starts the workflow with a `Client` and reads its result;
6. closes the stand-in, and compares `process.getActiveResourcesInfo()` with
   the list taken before step 1: nothing the client or the worker opened
   (sockets, timers) may remain. Every script also has to exit on its own,
   without `process.exit`, under a timeout.

| CI job | Fixture | Runtime | Checks |
| --- | --- | --- | --- |
| `Consumer Node 22.18.0`, `22`, `24`, `26` | `node` | Node.js | ESM `import` of every subpath, `package.json` exported and other paths refused; CommonJS `require(esm)`; a `.ts` consumer run under type stripping; `node:test`; `tsc` type-checks of a `nodenext` ESM consumer and a `.cts` consumer whose imports compile to `require()`, and of an Edge consumer with the DOM library and no Node.js types, each with TypeScript 6.0 and 7.1 and `skipLibCheck: false`. Each run ends with no open handles. |
| `Consumer Next.js and Vite` | `next` | Node.js 24, Next.js 16 | A minified production build (Turbopack) with the client and workflow entries in a client component (browser bundle), the root entry in a prerendered server component, and the codec plus a client start and result in a Node.js route and an Edge route. `next start` then serves the page and both routes. The build log must be free of module and Edge Runtime errors, and the browser bundle must hold the SDK client, be minified and refer to no `node:` module. |
| | `vite` | Node.js 24, Vite 8 | An SSR build with the SDK inlined (`ssr.noExternal`) and minified, run on Node.js through the smoke test with no open handles; and a minified browser build of the client and workflow entries that fails on any Node.js built-in Vite would have to stub, and must load and work afterwards. |
| `Consumer Vitest and Jest` | `vitest` | Node.js 24, Vitest 5 | A TypeScript test, with the SDK inlined through Vite's transform, ending with no open handles. |
| | `jest` | Node.js 24, Jest 30 | An ES module test and a CommonJS test that `require()`s the package, both under `--detectOpenHandles --runInBand`. A handle left open keeps Jest running, which the runner turns into a failure. |
| `Consumer Cloudflare Workers` | `workerd` | workerd through `wrangler dev` (wrangler 4.170.0), Node.js 24, Native Server 3.68.0 | A Worker whose `fetch` handler imports `/client` and `/workflow` (resolved through the `workerd` condition by wrangler's bundler) starts a workflow on a real Native Server, queries it, signals it, reads its result and queries it again. A Node.js worker from the same tarball serves the workflow. `wrangler.jsonc` sets no `compatibility_flags`, and its compatibility date (2026-06-01) is before workerd started defining Node.js globals by default, so the Worker checks that `process` and `Buffer` are undefined and that `navigator.userAgent` is `Cloudflare-Workers`. A second pass repeats the run at a current compatibility date. |
| `Consumer Bun` | `bun` | `oven/bun:1.5.0` | `bun install` of the tarball, ESM, `require()`, and a TypeScript `bun test`, each exiting on its own. |
| `Consumer Deno` | `deno` | `denoland/deno:2.9.9` | The package from `node_modules`, run from TypeScript with network access limited to `127.0.0.1`, and `deno check` against the shipped declarations. |

`Target branch qualification` requires `Packed tarball` and the Node.js,
bundler, test-runner and Cloudflare Workers consumers. Bun and Deno run on every change but do
not gate the branch. Each fixture's npm downloads are cached by
`actions/setup-node` keyed on its lockfile.

### Consumer notes

- **Jest** loads ES modules only with `--experimental-vm-modules`. Its
  CommonJS mode can `require()` the package on Node.js 24.9 and later (with
  the same flag); on Node.js 22, use ES module tests.
- **Next.js 16.5** `next build --webpack` fails on any Edge route handler,
  with or without the SDK (`ENOENT … route_client-reference-manifest.js`),
  so the fixture builds with Turbopack, the Next.js 16 default. Next.js 16
  also warns that the Edge runtime is deprecated; the Edge route stays in
  the fixture because `edge-light` is what Vercel Edge Functions and
  middleware resolve.
- **Deno** `deno install` links a `file:` tarball dependency instead of
  unpacking it, so the fixture installs the tarball with npm and Deno loads
  it from `node_modules`. A registry install has no such step.
- **Cloudflare Workers** throws `Illegal invocation` when its global
  `fetch` is called as a method of any object but the global one. The
  transport therefore calls the default `fetch` as `globalThis.fetch(...)`
  and a supplied `fetch` option with no receiver. The workerd consumer
  found this; the static Edge check cannot.
- **TypeScript** consumers need `moduleResolution` `nodenext`, `node16` or
  `bundler`, which read the `exports` map. The declarations use only types
  from the ES and DOM libraries, so Edge and browser projects need no
  Node.js types.

## Releasing

`.github/workflows/release.yml` publishes the package when a `v*` tag is
pushed. It has no manual trigger and holds no npm token:

1. **Build, test and pack** (`contents: read`). `scripts/check-release.ts`
   checks the tag against `package.json`: the tag must be `v` plus the exact
   SemVer `version`, the name must be `@durable-workflow/sdk`, the version
   must not be the `0.0.0` placeholder, and `private` must be `false` or
   absent. The job then verifies the vendored fixtures, type-checks, runs
   the tests, packs with `test/consumers/pack.sh`, runs the Edge import
   check on the unpacked tarball, checks the packed manifest the same way and
   runs `npm publish --dry-run`. It uploads the tarball as one unzipped file.
2. **Publish to npm** (`environment: npm`, `id-token: write`). The `npm`
   environment deploys only `v*` tags. The job downloads the tarball by
   artifact ID, checks its SHA-256 against the build job's digest with the
   organization's reviewed handoff validator, requires Node.js 22.14 or later
   and npm 11.5.1 or later, checks the tarball's own `package.json` against
   the tag again, and runs `npm publish --provenance`. npm trusted
   publishing authenticates the job through GitHub's OIDC token, so the
   release carries a provenance statement for this repository, workflow and
   commit. A version with a prerelease part (`1.0.0-rc.1`) is published
   under the `next` dist-tag; any other under `latest`.
3. **GitHub release** (`contents: write`). The same validated tarball is
   attached to a release for the tag, with generated notes.

A release is one change that sets `version` (in `package.json` and in
`src/version.ts`, which the tests keep equal) and adds its `CHANGELOG.md`
entry; the tag is pushed after it merges. A tag that doesn't match the
version stops at the first step, before anything is built.

On every change, the CI `Publish dry run` job packs the package with an
unpublishable prerelease version (npm refuses a dry run over the published
`0.0.0` placeholder), checks that `scripts/check-release.ts` accepts the
tarball for its own tag and refuses it for another, and runs
`npm publish --dry-run` on it.
`Target branch qualification` requires that job.
