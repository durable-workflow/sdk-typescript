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

## License

MIT. See [LICENSE](LICENSE).
