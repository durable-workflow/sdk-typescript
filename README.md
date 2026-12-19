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

Phase 1, the authoring prototype, chose replayed `async` functions over a
generator fallback. [docs/design/authoring-model.md](docs/design/authoring-model.md)
explains the ordering rules, the combinators, refusals, lifetime guarantees,
the evidence for each, and what Phase 2 needs.

## Payload codec

Every v2 payload is a base64 Avro single-object frame of the fixed
`durable_workflow.protocol.Value` schema. The codec follows the
[polyglot codec round-trip contract](https://github.com/durable-workflow/workflow/blob/main/docs/architecture/polyglot-codec-roundtrip.md)
and has no dependencies:

```ts
import { avroDouble, decodePayload, encodePayload } from '@durable-workflow/sdk';

const blob = encodePayload({ id: 42, ratio: avroDouble(7), tags: ['a'] });
decodePayload(blob); // { id: 42, ratio: 7, tags: ['a'] }
decodePayload(blob, { longs: 'bigint' }); // { id: 42n, ratio: 7, tags: ['a'] }
```

- A safe-integer `number` (not `-0`) or a signed 64-bit `bigint` is a
  `LongValue`; other finite numbers, and `avroDouble(n)`, are a `DoubleValue`.
- A `LongValue` decodes to a `number`. One outside ±(2^53−1) is refused with
  `unsafe_integer` unless you decode with `{ longs: 'bigint' }`, which makes
  every `LongValue` a `bigint`.
- Class instances (`Date` included), functions, symbols, nested `undefined`,
  accessors, cycles, sparse arrays, `NaN`, `±Infinity` and lone surrogates are
  refused with a `CodecError` whose `code` names the reason. The encoder never
  calls `toJSON`, `valueOf` or a getter.
- Decoding is bounded: 1,048,576 values and 1,024 levels by default
  (`maxValues`, `maxDepth`), with an explicit stack instead of recursion.
  `readBodyWithLimit` stops reading a response body past 32 MiB (`maxBytes`).
- `avroJsonToPayload`, `payloadToAvroJson` and `decodeAvroJson` convert the
  Server's Avro JSON form within its bounds of 64 levels and 16,384 values.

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
