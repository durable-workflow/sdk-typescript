// Stable codec failure codes. The binary codes are the ones Go, PHP, Python
// and Rust report; the TypeScript-only codes are listed in the TypeScript
// refusal table of docs/architecture/polyglot-codec-roundtrip.md in
// durable-workflow/workflow.

/** A binary Value frame that cannot be decoded. */
export type FrameErrorCode =
  | 'invalid_payload_framing'
  | 'unsupported_payload_schema'
  | 'payload_envelope_unsupported'
  | 'avro_value_limit_exceeded'
  | 'avro_block_count_exceeds_input'
  | 'unsafe_integer';

/** A JavaScript value that has no Avro Value mapping (encode side). */
export type EncodeErrorCode =
  | 'integer_overflow'
  | 'non_finite_float'
  | 'invalid_utf8_string'
  | 'invalid_map_key'
  | 'cyclic_value'
  | 'sparse_array'
  | 'unsupported_value_type';

/**
 * An Avro JSON datum the Server would refuse, named as in the Server's shared
 * vectors (`tests/Fixtures/Codec/avro-json-value-v2.json`).
 */
export type AvroJsonErrorCode =
  | 'invalid_datum'
  | 'duplicate_map_key'
  | 'invalid_long'
  | 'invalid_double'
  | 'invalid_bytes'
  | 'depth_limit'
  | 'value_limit'
  | 'input_size'
  | 'output_size';

/** A response body larger than the caller's byte limit. */
export type BodyErrorCode = 'response_too_large';

/** Every stable code a {@link CodecError} can carry. */
export type CodecErrorCode = FrameErrorCode | EncodeErrorCode | AvroJsonErrorCode | BodyErrorCode;

/**
 * The error every codec function throws for a value or payload it refuses.
 * `code` is one of the stable codes above; `path` locates the failing element
 * inside a nested value being encoded, for example `.items[2].name`, and is
 * empty otherwise.
 */
export class CodecError extends Error {
  /** The stable failure code. */
  readonly code: CodecErrorCode;
  /** Where in the encoded value the failure is, for example `.items[2].name`; empty when not applicable. */
  readonly path: string;

  constructor(code: CodecErrorCode, message: string, path = '', cause?: unknown) {
    super(path === '' ? `${code}: ${message}` : `${code}: ${path}: ${message}`, cause === undefined ? undefined : { cause });
    this.name = 'CodecError';
    this.code = code;
    this.path = path;
  }
}

/** A response body that grew past the byte limit before it was decoded. */
export class ResponseTooLargeError extends CodecError {
  /** The byte limit the body exceeded. */
  readonly limitBytes: number;

  constructor(limitBytes: number) {
    super('response_too_large', `the response body is larger than ${limitBytes} bytes`);
    this.name = 'ResponseTooLargeError';
    this.limitBytes = limitBytes;
  }
}

export function framingError(message: string): CodecError {
  return new CodecError('invalid_payload_framing', message);
}
