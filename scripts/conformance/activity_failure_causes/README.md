# TypeScript failure causes adapter

The TypeScript adapter for the shared
[matrix of activity failure causes](https://github.com/durable-workflow/.github/tree/main/conformance/failures/causes),
with the commands that page lists. Install the SDK first, as for the
[failure envelope adapter](../failure_envelope/README.md).

The activity throws the shared vector: `ledger.limit_exceeded` with details 7,
retryable in the first attempt only, over the `FailureCause`s
`ledger.storage_busy` and `ledger.connection_reset`. The workflow returns what
it caught, with `ActivityFailure.causes`. `replay` checks the envelope's schema
and revision; the matrix runner compares its body with the Server's.
