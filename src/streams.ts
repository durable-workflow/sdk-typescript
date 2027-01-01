// Workflow streams: run-scoped output logs that a workflow or a client writes
// and clients read. The checks here follow the Server's workflow-streams
// contract, version 1, for both writers.

import { toEnvelope } from './transport/payload.ts';
import { checkTexts, wrongCall } from './wrong-call.ts';

const NAME = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,190}$/;
const MAX_PENDING_ITEMS = 10_000;
const MAX_RETENTION_SECONDS = 30 * 24 * 60 * 60;
const MAX_TEXT_BYTES = 191;
const MAX_ITEM_TYPE_BYTES = 64;

/** One item to append to a workflow stream. */
export interface WorkflowStreamItemInput {
  /** The item's value. It is stored inline, as Avro, also with external payload storage. */
  payload: unknown;
  /** A tag readers can tell items apart by, at most 64 bytes. */
  itemType?: string;
  /** Describes the payload, for example `text/markdown`; at most 191 bytes. */
  contentType?: string;
}

/** Options for an append to a workflow stream. */
export interface WorkflowStreamAppendOptions {
  /**
   * Refuses the append when the stream would then hold more unread items than
   * this (1 to 10,000, the Server's default).
   */
  maxPendingItems?: number;
}

/** Options for closing or failing a workflow stream. */
export interface WorkflowStreamCloseOptions {
  /** How long the ended stream can still be read, in whole seconds (1 second to 30 days). The Server's default is one hour. */
  retentionSeconds?: number;
}

function limited(what: string, value: unknown, bytes: number): string {
  if (typeof value !== 'string' || value === '' || new TextEncoder().encode(value).length > bytes) {
    throw wrongCall(`${what} is a text of 1 to ${bytes} bytes`, value);
  }
  checkTexts(what, value);
  return value;
}

/** Checks a stream name as the Server does. */
export function streamName(name: unknown): string {
  if (typeof name !== 'string' || !NAME.test(name)) {
    throw wrongCall('the name of a workflow stream has 1 to 191 letters, digits or . _ : - and starts with a letter or digit', name);
  }
  return name;
}

/** The items of one append, checked, with their values as they were given. */
export function streamItems(items: unknown): Record<string, unknown>[] {
  if (!Array.isArray(items)) {
    throw wrongCall('an append to a workflow stream takes a list of items', items);
  }
  return items.map((item: WorkflowStreamItemInput | null, index) => {
    if (item === null || typeof item !== 'object' || !('payload' in item)) {
      throw wrongCall(`workflow stream item ${index} is an object with a payload`, item);
    }
    const checked: Record<string, unknown> = { payload: item.payload ?? null };
    if (item.itemType !== undefined) {
      checked['item_type'] = limited('itemType', item.itemType, MAX_ITEM_TYPE_BYTES);
    }
    if (item.contentType !== undefined) {
      checked['content_type'] = limited('contentType', item.contentType, MAX_TEXT_BYTES);
    }
    return checked;
  });
}

/** The wire form of an item from {@link streamItems}. */
export function encodeStreamItem(item: Record<string, unknown>): Record<string, unknown> {
  return { ...item, payload: toEnvelope(item['payload']), payload_codec: 'avro' };
}

/** The wire fields of an append's options. */
export function streamAppendFields(options: WorkflowStreamAppendOptions): Record<string, unknown> {
  const most = options.maxPendingItems;
  if (most === undefined) {
    return {};
  }
  if (!Number.isSafeInteger(most) || most < 1 || most > MAX_PENDING_ITEMS) {
    throw wrongCall(`maxPendingItems is a whole number from 1 to ${MAX_PENDING_ITEMS}`, most);
  }
  return { max_pending_items: most };
}

/** The wire fields that end a stream, with an error reason or without. */
export function streamCloseFields(options: WorkflowStreamCloseOptions, reason?: string): Record<string, unknown> {
  const retention = options.retentionSeconds;
  if (retention !== undefined && (!Number.isSafeInteger(retention) || retention < 1 || retention > MAX_RETENTION_SECONDS)) {
    throw wrongCall(`retentionSeconds is a whole number from 1 to ${MAX_RETENTION_SECONDS}`, retention);
  }
  return {
    ...(retention === undefined ? {} : { retention_seconds: retention }),
    ...(reason === undefined ? {} : { error_reason: limited("a workflow stream's error reason", reason, MAX_TEXT_BYTES) }),
  };
}
