# Durable Workflow TypeScript SDK

`@durable-workflow/sdk` will be the TypeScript client and worker SDK for the
Durable Workflow Server.

**Status: approved prototype. Nothing is published yet.** The SDK neutrality
contract records TypeScript as an approved prototype with conformance pending.
It becomes a first-party SDK, alongside Go, PHP, Python and Rust, once its
conformance scenarios are published.

The design guardrails and the phased delivery plan are in the
[tracking issue](https://github.com/durable-workflow/.github/issues/763):

- plain ESM TypeScript with no bundler, sandbox, native addon or decorators;
- explicit wire names for workflows, activities, signals, queries and updates;
- replayed `async` workflow functions;
- a zero-dependency, bounded Avro codec;
- releases to npm through trusted publishing only.

## Development

The package is private until npm trusted publishing is set up, so nothing can
be published by accident. Sources are `.ts` files with erasable syntax only:
Node.js 22.18+ and 24+ run them directly, with no build step.

```bash
npm ci --ignore-scripts
npm test                  # node --test under type stripping
npm run typecheck         # tsc --noEmit with erasableSyntaxOnly
npm run fixtures:verify   # vendored contract fixtures match their pins
```

`fixtures/manifest.json` pins each shared contract fixture to a commit of the
repository that owns it. `node scripts/refresh-fixtures.ts --pin
durable-workflow/.github=<commit>` moves a repository's fixtures to a new
commit. Fixtures are never edited by hand.

## License

MIT. See [LICENSE](LICENSE).
