// Decode limits shared by every Durable Workflow SDK; see "Decode limits" in
// docs/architecture/polyglot-codec-roundtrip.md (durable-workflow/workflow).

/**
 * Default limit on the values one binary payload decodes to. It can be raised
 * or lowered. The encoder always keeps the default, since workers read with it.
 */
export const DEFAULT_MAX_VALUES = 1_048_576;

/**
 * Default and highest nesting depth of arrays and maps in a binary payload.
 * It can be lowered (for example to 64) but never raised: no SDK writes or
 * reads deeper values.
 */
export const MAX_DEPTH = 1024;

/** The Server's nesting bound for Avro JSON datums. */
export const AVRO_JSON_MAX_DEPTH = 64;

/** The Server's value-count bound for Avro JSON datums. */
export const AVRO_JSON_MAX_VALUES = 16_384;

/** Default limit on one HTTP response body: 32 MiB. It can be lowered. */
export const DEFAULT_MAX_RESPONSE_BYTES = 33_554_432;
