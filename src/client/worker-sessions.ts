// Worker-session diagnostics returned by the control-plane client
// (`GET /api/worker-sessions` and `GET /api/worker-sessions/{sessionId}`).

import { TransportError } from '../transport/http.ts';

/** Lifecycle status of a worker session on the Server. */
export type WorkerSessionStatus = 'active' | 'closed' | 'expired' | 'failed' | 'orphaned' | (string & {});

/** Registration state of the worker currently holding a session, when known. */
export interface WorkerSessionHolder {
  /** The holding worker's id. */
  readonly workerId: string;
  /** The holding worker's registered task queue, if still registered. */
  readonly taskQueue: string | null;
  /** The holding worker's registration status, if still registered. */
  readonly status: string | null;
  /** RFC 3339 timestamp of the holding worker's last fleet heartbeat, if any. */
  readonly lastHeartbeatAt: string | null;
  /** Whether the Server considers the holding worker's registration stale. */
  readonly isStale: boolean;
}

/** Diagnostic snapshot of one worker session (`GET /api/worker-sessions/{id}`). */
export interface WorkerSessionDescription {
  /** The session's identifier within its namespace. */
  readonly sessionId: string;
  /** The namespace owning the session. */
  readonly namespace: string;
  /** Optional queue connection label, when set. */
  readonly connection: string | null;
  /** Task queue routing the session's activities, when set. */
  readonly queue: string | null;
  /** Required worker session capabilities. */
  readonly requirements: readonly string[];
  /** Current session lifecycle status. */
  readonly status: WorkerSessionStatus;
  /** Worker id currently owning the session lease, or `null`. */
  readonly leaseOwner: string | null;
  /** Registration details of the lease owner, or `null` when unowned. */
  readonly holder: WorkerSessionHolder | null;
  /** RFC 3339 timestamp when the current lease expires, or `null`. */
  readonly leaseExpiresAt: string | null;
  /** RFC 3339 timestamp when the absolute TTL expires, or `null`. */
  readonly ttlExpiresAt: string | null;
  /** RFC 3339 timestamp when the session closed, or `null`. */
  readonly closedAt: string | null;
  /** Failure or expiration reason recorded by the Server, or `null`. */
  readonly failureReason: string | null;
  /** Configured lease duration in seconds. */
  readonly leaseSeconds: number;
  /** Configured absolute TTL in seconds. */
  readonly ttlSeconds: number;
  /** Maximum concurrent activities admitted in this session. */
  readonly maxConcurrentActivities: number;
  /** Whether activities may lazily create this session when absent. */
  readonly createIfMissing: boolean;
  /** Whether another worker may take over the session after holder loss. */
  readonly allowReacquireAfterFailure: boolean;
  /** Number of currently running activities bound to this session. */
  readonly activeActivityCount: number;
  /** RFC 3339 timestamp of the last session heartbeat, or `null`. */
  readonly lastHeartbeatAt: string | null;
  /** RFC 3339 creation timestamp, or `null`. */
  readonly createdAt: string | null;
  /** RFC 3339 last-update timestamp, or `null`. */
  readonly updatedAt: string | null;
}

/** Aggregate session status counts returned by `GET /api/worker-sessions`. */
export interface WorkerSessionMetrics {
  /** Total number of sessions returned for the namespace. */
  readonly total: number;
  /** Number of sessions currently active. */
  readonly active: number;
  /** Number of sessions explicitly closed. */
  readonly closed: number;
  /** Number of sessions whose lease or TTL expired. */
  readonly expired: number;
  /** Number of sessions recorded as failed. */
  readonly failed: number;
  /** Number of sessions orphaned after their holder became stale or deregistered. */
  readonly orphaned: number;
}

/** Namespace worker-session listing returned by {@link Client.workerSessions}. */
export interface WorkerSessionList {
  /** The namespace queried. */
  readonly namespace: string;
  /** Counts grouped by session status. */
  readonly metrics: WorkerSessionMetrics;
  /** Sessions in the namespace, newest change first. */
  readonly sessions: readonly WorkerSessionDescription[];
}

/** Options for {@link Client.workerSessions} and {@link Client.workerSession}. */
export interface WorkerSessionQueryOptions {
  /** Aborts the request. */
  signal?: AbortSignal;
}

function optionalString(value: unknown): string | null {
  return typeof value === 'string' && value !== '' ? value : null;
}

function integerOrZero(value: unknown): number {
  return typeof value === 'number' && Number.isFinite(value) ? Math.trunc(value) : 0;
}

function parseHolder(raw: unknown): WorkerSessionHolder | null {
  if (raw === null || raw === undefined || typeof raw !== 'object') {
    return null;
  }
  const record = raw as Record<string, unknown>;
  const workerId = record['worker_id'];
  if (typeof workerId !== 'string' || workerId === '') {
    return null;
  }
  return Object.freeze({
    workerId,
    taskQueue: optionalString(record['task_queue']),
    status: optionalString(record['status']),
    lastHeartbeatAt: optionalString(record['last_heartbeat_at']),
    isStale: record['is_stale'] === true,
  });
}

/** Parses one `session` snapshot object from the Server. */
export function workerSessionDescription(operation: string, raw: unknown): WorkerSessionDescription {
  if (raw === null || raw === undefined || typeof raw !== 'object') {
    throw new TransportError(operation, 'invalid_response', 'the Server returned no worker session object');
  }
  const record = raw as Record<string, unknown>;
  const sessionId = record['session_id'];
  const status = record['status'];
  if (typeof sessionId !== 'string' || sessionId === '' || typeof status !== 'string' || status === '') {
    throw new TransportError(operation, 'invalid_response', 'the worker session response is missing session_id or status');
  }
  const rawRequirements = record['requirements'];
  const requirements = Array.isArray(rawRequirements)
    ? rawRequirements.filter((item): item is string => typeof item === 'string')
    : [];
  return Object.freeze({
    sessionId,
    namespace: typeof record['namespace'] === 'string' ? record['namespace'] : 'default',
    connection: optionalString(record['connection']),
    queue: optionalString(record['queue']),
    requirements: Object.freeze(requirements),
    status,
    leaseOwner: optionalString(record['lease_owner']),
    holder: parseHolder(record['holder']),
    leaseExpiresAt: optionalString(record['lease_expires_at']),
    ttlExpiresAt: optionalString(record['ttl_expires_at']),
    closedAt: optionalString(record['closed_at']),
    failureReason: optionalString(record['failure_reason']),
    leaseSeconds: integerOrZero(record['lease_seconds']),
    ttlSeconds: integerOrZero(record['ttl_seconds']),
    maxConcurrentActivities: integerOrZero(record['max_concurrent_activities']),
    createIfMissing: record['create_if_missing'] !== false,
    allowReacquireAfterFailure: record['allow_reacquire_after_failure'] !== false,
    activeActivityCount: integerOrZero(record['active_activity_count']),
    lastHeartbeatAt: optionalString(record['last_heartbeat_at']),
    createdAt: optionalString(record['created_at']),
    updatedAt: optionalString(record['updated_at']),
  });
}

/** Parses the `GET /api/worker-sessions` listing response. */
export function workerSessionList(operation: string, raw: Record<string, unknown>): WorkerSessionList {
  const rawSessions = raw['sessions'];
  if (!Array.isArray(rawSessions)) {
    throw new TransportError(operation, 'invalid_response', 'the worker session list response has no sessions array');
  }
  const rawMetrics = raw['metrics'] !== null && typeof raw['metrics'] === 'object' ? (raw['metrics'] as Record<string, unknown>) : {};
  const sessions = rawSessions.map((entry) => workerSessionDescription(operation, entry));
  return Object.freeze({
    namespace: typeof raw['namespace'] === 'string' ? raw['namespace'] : 'default',
    metrics: Object.freeze({
      total: integerOrZero(rawMetrics['total']),
      active: integerOrZero(rawMetrics['active']),
      closed: integerOrZero(rawMetrics['closed']),
      expired: integerOrZero(rawMetrics['expired']),
      failed: integerOrZero(rawMetrics['failed']),
      orphaned: integerOrZero(rawMetrics['orphaned']),
    }),
    sessions: Object.freeze(sessions),
  });
}
