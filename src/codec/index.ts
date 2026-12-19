// The bounded Avro Value codec: the public API.

export { CodecError, ResponseTooLargeError } from './errors.ts';
export type { AvroJsonErrorCode, BodyErrorCode, CodecErrorCode, EncodeErrorCode, FrameErrorCode } from './errors.ts';
export { AvroDouble, avroDouble } from './value.ts';
export type { BigIntPayloadValue, EncodableValue, PayloadValue } from './value.ts';
export { encodePayload, encodeValue } from './encode.ts';
export { decodePayload, decodeValue } from './decode.ts';
export type { BigIntDecodeOptions, DecodeOptions, NumberDecodeOptions } from './decode.ts';
export { avroJsonToFrame, avroJsonToPayload, decodeAvroJson, payloadToAvroJson } from './avro-json.ts';
export type { AvroJsonOptions } from './avro-json.ts';
export { decodeBase64, encodeBase64 } from './base64.ts';
export { readBodyWithLimit } from './body.ts';
export type { BodySource, ReadBodyOptions } from './body.ts';
export { VALUE_SCHEMA_FINGERPRINT, VALUE_SCHEMA_JSON } from './frame.ts';
export {
  AVRO_JSON_MAX_DEPTH,
  AVRO_JSON_MAX_VALUES,
  DEFAULT_MAX_RESPONSE_BYTES,
  DEFAULT_MAX_VALUES,
  MAX_DEPTH,
} from './limits.ts';
