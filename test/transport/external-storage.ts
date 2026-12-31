// A stand-in for the Server's external payload routes and the discovery
// fields they depend on, served through a fake `fetch`. Tests wrap another
// fake with `storage.wrap(fetch)`; requests to /api/cluster/info and
// /api/external-payloads/v1 are answered here and everything else passes on.

import { createHash } from 'node:crypto';

export const REFERENCE_SCHEMA = 'durable-workflow.v2.runtime-external-payload-reference.v1';

export interface StoredObject {
  reference: Record<string, unknown>;
  bytes: Uint8Array;
}

export interface UploadCall {
  headers: Record<string, string>;
  bytes: Uint8Array;
}

type FetchFunction = (url: string, init: RequestInit) => Promise<Response>;

const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';

export function transport(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    schema: 'durable-workflow.v2.runtime-external-payload-transport.v1',
    version: 1,
    reference_schema: REFERENCE_SCHEMA,
    mode: 'authenticated_namespace_runtime',
    upload: {
      method: 'POST',
      path: '/api/external-payloads/v1',
      content_type: 'application/octet-stream',
      completion_context: {
        schema: 'durable-workflow.v2.payload-completion-context.v1',
        prepared_schema: null,
        scope_schema: null,
        header: 'X-Durable-Workflow-Payload-Completion',
        use: 'retry_draining_refusal_for_current_worker_completion_only',
        max_bytes_per_lease: 67108864,
        max_slots_per_lease: 128,
        fenced_or_stale_admission: 'refuse',
      },
    },
    fetch: { method: 'GET', path_template: '/api/external-payloads/v1/{referenceId}', content_type: 'application/octet-stream' },
    limits: { max_payload_bytes: 67108864, request_timeout_seconds: 30 },
    ...overrides,
  };
}

export function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

export class ExternalStorage {
  readonly objects = new Map<string, StoredObject>();
  readonly uploads: UploadCall[] = [];
  readonly fetches: string[] = [];
  discoveries = 0;
  namespace = 'default';
  configured = true;
  status = 'available';
  threshold: number | null = 1024;
  maxPayloadBytes = 2 * 1024 * 1024;
  /** The largest payload that the storage takes. */
  storageMaxBytes = 64 * 1024 * 1024;
  /** Answers the next uploads with this refusal instead of storing. */
  uploadRefusals: Array<{ status: number; body: Record<string, unknown> }> = [];
  /** Changes the fetched bytes or headers, to test verification. */
  tamper: ((object: StoredObject) => { bytes?: Uint8Array; headers?: Record<string, string> }) | null = null;
  #counter = 0;

  info(): Record<string, unknown> {
    return {
      version: '3.82.0',
      limits: { max_payload_bytes: this.maxPayloadBytes, max_workflow_task_completion_bytes: 32 * 1024 * 1024 },
      namespace: {
        name: this.namespace,
        exists: true,
        external_payload_storage: {
          schema: REFERENCE_SCHEMA,
          version: 1,
          configured: this.configured,
          enabled: this.configured,
          status: this.status,
          threshold_bytes: this.threshold,
          transport: transport({ limits: { max_payload_bytes: this.storageMaxBytes, request_timeout_seconds: 30 } }),
        },
      },
      worker_protocol: { server_capabilities: { runtime_external_payload_transport: transport() } },
    };
  }

  /** Stores `blob` as the Server would and returns its wire envelope. */
  store(blob: string): { codec: 'avro'; external_payload: Record<string, unknown> } {
    const bytes = new TextEncoder().encode(blob);
    return { codec: 'avro', external_payload: this.#put(bytes, sha256(bytes)) };
  }

  #put(bytes: Uint8Array, digest: string): Record<string, unknown> {
    for (const object of this.objects.values()) {
      if (object.reference['sha256'] === digest) {
        return object.reference;
      }
    }
    this.#counter++;
    const id = `ep_${'0'.repeat(26 - String(this.#counter).length)}${[...String(this.#counter)].map((digit) => CROCKFORD[Number(digit)]).join('')}`;
    const reference = { schema: REFERENCE_SCHEMA, reference_id: id, codec: 'avro', size_bytes: bytes.byteLength, sha256: digest };
    this.objects.set(id, { reference, bytes });
    return reference;
  }

  wrap(next: FetchFunction): FetchFunction {
    return async (url, init) => {
      const path = new URL(url).pathname;
      const headers = (init.headers ?? {}) as Record<string, string>;
      if (path === '/api/cluster/info') {
        this.discoveries++;
        return json(200, this.info());
      }
      if (path === '/api/external-payloads/v1' && init.method === 'POST') {
        const bytes = init.body as Uint8Array;
        this.uploads.push({ headers, bytes });
        const refusal = this.uploadRefusals.shift();
        if (refusal !== undefined) {
          return json(refusal.status, refusal.body);
        }
        const digest = sha256(bytes);
        if (headers['X-Durable-Workflow-Payload-SHA256'] !== digest || headers['X-Durable-Workflow-Payload-Size'] !== String(bytes.byteLength)) {
          return json(422, { reason: 'external_payload_integrity_mismatch', retryable: false });
        }
        return json(201, { schema: 'durable-workflow.v2.runtime-external-payload-upload.v1', transport_version: 1, reference: this.#put(bytes, digest) });
      }
      if (path.startsWith('/api/external-payloads/v1/') && init.method === 'GET') {
        const id = path.slice('/api/external-payloads/v1/'.length);
        this.fetches.push(id);
        const object = this.objects.get(id);
        if (object === undefined) {
          return json(404, { schema: 'durable-workflow.v2.runtime-external-payload-error.v1', reason: 'external_payload_not_found', retryable: false, status: 404 });
        }
        const changed = this.tamper?.(object) ?? {};
        const bytes = changed.bytes ?? object.bytes;
        return new Response(bytes as Uint8Array<ArrayBuffer>, {
          status: 200,
          headers: {
            'Content-Type': 'application/octet-stream',
            'X-Durable-Workflow-Payload-Codec': 'avro',
            'X-Durable-Workflow-Payload-Size': String(object.reference['size_bytes']),
            'X-Durable-Workflow-Payload-SHA256': String(object.reference['sha256']),
            ...changed.headers,
          },
        });
      }
      return next(url, init);
    };
  }
}

export function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}
