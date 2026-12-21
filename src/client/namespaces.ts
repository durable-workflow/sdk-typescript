// Namespace administration through the control-plane client: the options it
// sends and the descriptions it reads back.

import { TransportError } from '../transport/http.ts';
import { wireName } from '../workflow/references.ts';

/** The largest workflow timeout the start API, and so a namespace maximum, accepts. */
const MAX_WORKFLOW_TIMEOUT_SECONDS = 3_153_600_000;
const DEFAULT_RETENTION_DAYS = 30;

/** The settings {@link Client.createNamespace} and {@link Client.updateNamespace} share. */
export interface NamespaceTimeouts {
  /**
   * The start-to-close timeout the Server records for a newly scheduled
   * activity that sets no start-to-close, schedule-to-close or heartbeat
   * timeout. `null` is the Server default of 3,600 seconds.
   */
  defaultActivityStartToCloseTimeoutSeconds?: number | null;
  /**
   * The maximum workflow execution timeout, 1 to 3,153,600,000 seconds. A new
   * start that omits the timeout gets it, and a larger request is lowered to
   * it. `null` sets no maximum. Native 3.51.0 and later.
   */
  maxWorkflowExecutionTimeoutSeconds?: number | null;
  /** The same for the workflow run timeout. */
  maxWorkflowRunTimeoutSeconds?: number | null;
}

/** Options for {@link Client.createNamespace}. */
export interface CreateNamespaceOptions extends NamespaceTimeouts {
  /** What the namespace is for. */
  description?: string;
  /** How many days closed runs are kept (default 30). */
  retentionDays?: number;
  /** Aborts the request. */
  signal?: AbortSignal;
}

/**
 * Options for {@link Client.updateNamespace}. A setting that is left out
 * stays as it is. A changed timeout applies to activities scheduled and
 * workflows started after the update.
 */
export interface UpdateNamespaceOptions extends NamespaceTimeouts {
  /** A new description. */
  description?: string;
  /** How many days closed runs are kept. */
  retentionDays?: number;
  /** Aborts the request. */
  signal?: AbortSignal;
}

/** Options for {@link Client.setNamespaceExternalStorage}. */
export interface NamespaceExternalStorageOptions {
  /**
   * The storage driver. The Server stores external payloads with `local` and
   * refuses another driver with a `ServerError` (422,
   * `development_external_storage_driver_unqualified`).
   */
  driver: string;
  /** Whether payloads are stored externally (default `true`). */
  enabled?: boolean;
  /** The payload size, in bytes, from which a payload is stored externally. */
  thresholdBytes?: number;
  /**
   * The driver's settings. For `local`, `uri` is a `file://` directory on the
   * Server's host; without it the Server uses its own directory for the
   * namespace.
   */
  config?: Readonly<Record<string, unknown>>;
  /** Aborts the request. */
  signal?: AbortSignal;
}

/** Options for the namespace calls that take nothing else. */
export interface NamespaceRequestOptions {
  /** Aborts the request. */
  signal?: AbortSignal;
}

/** One namespace and its settings. */
export interface NamespaceDescription {
  /** The namespace's name, in lower case. */
  readonly name: string;
  /** What the namespace is for, if set. */
  readonly description: string | null;
  /** How many days closed runs are kept. */
  readonly retentionDays: number | null;
  /** `active`, or `deleted` in the answer to {@link Client.deleteNamespace}. */
  readonly status: string | null;
  /** When it was created, as the Server wrote it (RFC 3339). */
  readonly createdAt: string | null;
  /** When it was last changed, as the Server wrote it (RFC 3339). */
  readonly updatedAt: string | null;
  /** The external payload storage policy (`driver`, `enabled`, `threshold_bytes`, `config`), if set. */
  readonly externalPayloadStorage: Readonly<Record<string, unknown>> | null;
  /** The start-to-close timeout of an activity that sets no timeout. */
  readonly defaultActivityStartToCloseTimeoutSeconds: number | null;
  /** The maximum workflow execution timeout, if set. */
  readonly maxWorkflowExecutionTimeoutSeconds: number | null;
  /** The maximum workflow run timeout, if set. */
  readonly maxWorkflowRunTimeoutSeconds: number | null;
  /** After {@link Client.deleteNamespace}, how many records of each kind were deleted. */
  readonly deleted: Readonly<Record<string, number>> | null;
  /** The whole answer. */
  readonly raw: Readonly<Record<string, unknown>>;
}

function wholeNumber(name: string, value: unknown, maximum = Number.MAX_SAFE_INTEGER): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > maximum) {
    throw new TypeError(`${name} is a whole number of at least 1${maximum === Number.MAX_SAFE_INTEGER ? '' : ` and at most ${maximum}`}`);
  }
  return value;
}

function text(name: string, value: unknown): string {
  if (typeof value !== 'string' || !value.isWellFormed()) {
    throw new TypeError(`${name} is a well-formed string`);
  }
  return value;
}

/** The settings both requests send: only those that were given. */
function settings(options: CreateNamespaceOptions | UpdateNamespaceOptions): Record<string, unknown> {
  const body: Record<string, unknown> = {};
  if (options.description !== undefined) {
    body['description'] = text('a namespace description', options.description);
  }
  if (options.retentionDays !== undefined) {
    body['retention_days'] = wholeNumber('retentionDays', options.retentionDays);
  }
  for (const [option, field, maximum] of [
    ['defaultActivityStartToCloseTimeoutSeconds', 'default_activity_start_to_close_timeout_seconds', undefined],
    ['maxWorkflowExecutionTimeoutSeconds', 'max_workflow_execution_timeout_seconds', MAX_WORKFLOW_TIMEOUT_SECONDS],
    ['maxWorkflowRunTimeoutSeconds', 'max_workflow_run_timeout_seconds', MAX_WORKFLOW_TIMEOUT_SECONDS],
  ] as const) {
    const seconds = options[option];
    if (seconds !== undefined) {
      body[field] = seconds === null ? null : wholeNumber(option, seconds, maximum);
    }
  }
  return body;
}

/** The body of `POST /namespaces`. */
export function createNamespaceBody(name: string, options: CreateNamespaceOptions): Record<string, unknown> {
  return { name: wireName('namespace', name), description: null, retention_days: DEFAULT_RETENTION_DAYS, ...settings(options) };
}

/** The body of `PUT /namespaces/{name}`. */
export function updateNamespaceBody(options: UpdateNamespaceOptions): Record<string, unknown> {
  return settings(options);
}

/** The body of `PUT /namespaces/{name}/external-storage`. */
export function externalStorageBody(options: NamespaceExternalStorageOptions): Record<string, unknown> {
  const driver = text('an external storage driver', options.driver);
  if (driver === '') {
    throw new TypeError('an external storage driver is a non-empty string');
  }
  const body: Record<string, unknown> = { driver, enabled: options.enabled ?? true };
  if (options.thresholdBytes !== undefined) {
    body['threshold_bytes'] = wholeNumber('thresholdBytes', options.thresholdBytes);
  }
  if (options.config !== undefined) {
    body['config'] = options.config;
  }
  return body;
}

function object(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? (value as Record<string, unknown>) : null;
}

/** Reads one namespace from an answer. */
export function namespaceDescription(operation: string, value: unknown): NamespaceDescription {
  const raw = object(value);
  const name = raw?.['name'];
  if (raw === null || typeof name !== 'string' || name === '') {
    throw new TransportError(operation, 'invalid_response', 'the Server returned no namespace');
  }
  const string = (field: string): string | null => (typeof raw[field] === 'string' ? raw[field] : null);
  const number = (field: string): number | null => (typeof raw[field] === 'number' ? raw[field] : null);
  const deleted = object(raw['deleted']);
  return Object.freeze({
    name,
    description: string('description'),
    retentionDays: number('retention_days'),
    status: string('status'),
    createdAt: string('created_at'),
    updatedAt: string('updated_at'),
    externalPayloadStorage: object(raw['external_payload_storage']),
    defaultActivityStartToCloseTimeoutSeconds: number('default_activity_start_to_close_timeout_seconds'),
    maxWorkflowExecutionTimeoutSeconds: number('max_workflow_execution_timeout_seconds'),
    maxWorkflowRunTimeoutSeconds: number('max_workflow_run_timeout_seconds'),
    deleted: deleted === null ? null : Object.freeze(Object.fromEntries(Object.entries(deleted).filter((entry): entry is [string, number] => typeof entry[1] === 'number'))),
    raw,
  });
}

/** Reads the answer of `GET /namespaces`. */
export function namespaceList(operation: string, answer: unknown): NamespaceDescription[] {
  const entries = object(answer)?.['namespaces'];
  if (!Array.isArray(entries)) {
    throw new TransportError(operation, 'invalid_response', 'the namespace list has no namespaces array');
  }
  return entries.map((entry) => namespaceDescription(operation, entry));
}
