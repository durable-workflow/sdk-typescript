// Worker-side session tracking and option validation for worker sessions
// (protocol 1.8+). A worker that opts in via WorkerOptions.workerSessions
// registers `worker_sessions` and its session capabilities, renews leases of
// held sessions at half their lease duration, reports available session slots
// on fleet heartbeats, and closes held sessions on activity request or
// graceful shutdown.

import { wireName } from '../workflow/references.ts';

/** Protocol manifest floor required by Native 1.18+ for `capability_manifest.worker_sessions`. */
export const WORKER_SESSIONS_PROTOCOL_VERSION = '1.18';

/** Default `max_concurrent_worker_sessions` when not configured, matching Native. */
export const DEFAULT_MAX_CONCURRENT_WORKER_SESSIONS = 10;

/** Default session lease in seconds if a claim omits `lease_seconds`. */
const DEFAULT_LEASE_SECONDS = 120;

/** Upper bound accepted by Native (`u32::MAX`) for `max_concurrent_worker_sessions`. */
const MAX_CONCURRENT_WORKER_SESSIONS = 0xffff_ffff;

/** How often the worker checks held sessions for lease renewal. */
export const WORKER_SESSION_RENEWAL_CHECK_MS = 1_000;

/** Activity refusal reasons indicating this worker no longer holds the activity's session. */
export const SESSION_LOST_REASONS: ReadonlySet<string> = new Set([
  'worker_session_unavailable',
  'session_not_active',
  'session_owner_mismatch',
  'session_not_found',
]);

/** Protocol capability names reserved for the worker itself (cannot be used as session requirements). */
const RESERVED_CAPABILITIES: ReadonlySet<string> = new Set([
  'local_activities',
  'worker_sessions',
  'sticky_execution',
  'sticky_history_suffix',
  'cooperative_cancellation',
  'query_tasks',
  'workflow_updates',
  'update_validation_tasks',
  'condition_wait_update_settlement',
  'workflow_entry_arguments_validation',
  'lease_registration_token',
  'timeout_cleanup',
  'message_streams',
  'memo_upserts',
  'typed_search_attributes',
  'parallel_group_policies',
  'activity_cancellation_acknowledgement',
  'activity_heartbeat_resume',
]);

const RESERVED_PREFIXES = [
  'prepared_local_',
  'cancellation_scope',
  'avro_json_',
  'worker_session',
  'activity_',
  'sdk_',
  'workflow_',
] as const;

/** Worker-session configuration on {@link WorkerOptions}. */
export interface WorkerSessionsOptions {
  /**
   * Session capability labels this worker satisfies (for example `'gpu:l4'`).
   * Activities whose `workerSession.requirements` list these labels are routed
   * only to workers that advertise all of them.
   */
  capabilities?: readonly string[];
  /**
   * Maximum number of active worker sessions this worker may hold at once
   * (whole positive integer, default 10).
   */
  maxConcurrentSessions?: number;
}

/** Normalized worker-session settings validated at Worker construction time. */
export interface NormalizedWorkerSessionsConfig {
  readonly capabilities: readonly string[];
  readonly maxConcurrentSessions: number;
}

/** Validates a single worker session capability label. */
export function validateSessionCapability(capability: unknown): string {
  const checked = wireName('worker session capability', capability);
  if (RESERVED_CAPABILITIES.has(checked) || RESERVED_PREFIXES.some((prefix) => checked.startsWith(prefix))) {
    throw new TypeError(`worker session capability ${JSON.stringify(checked)} uses a reserved protocol capability name`);
  }
  return checked;
}

/** Validates and normalizes `WorkerOptions.workerSessions`. Returns `null` when disabled. */
export function normalizeWorkerSessionsOptions(
  option: boolean | WorkerSessionsOptions | undefined,
): NormalizedWorkerSessionsConfig | null {
  if (option === undefined || option === false) {
    return null;
  }
  if (option === true) {
    return Object.freeze({
      capabilities: Object.freeze([]),
      maxConcurrentSessions: DEFAULT_MAX_CONCURRENT_WORKER_SESSIONS,
    });
  }
  if (option === null || typeof option !== 'object') {
    throw new TypeError('workerSessions must be a boolean or an options object');
  }
  const maxSessions = option.maxConcurrentSessions ?? DEFAULT_MAX_CONCURRENT_WORKER_SESSIONS;
  if (!Number.isSafeInteger(maxSessions) || maxSessions < 1 || maxSessions > MAX_CONCURRENT_WORKER_SESSIONS) {
    throw new TypeError(`workerSessions.maxConcurrentSessions must be an integer between 1 and ${MAX_CONCURRENT_WORKER_SESSIONS}`);
  }
  const rawCaps = option.capabilities ?? [];
  if (!Array.isArray(rawCaps)) {
    throw new TypeError('workerSessions.capabilities must be an array of capability strings');
  }
  const seen = new Set<string>();
  const capabilities: string[] = [];
  for (const item of rawCaps) {
    const valid = validateSessionCapability(item);
    if (!seen.has(valid)) {
      seen.add(valid);
      capabilities.push(valid);
    }
  }
  return Object.freeze({
    capabilities: Object.freeze(capabilities),
    maxConcurrentSessions: maxSessions,
  });
}

/** The `worker_session` view an activity claim carries when the activity runs in a session. */
export interface ClaimedWorkerSession {
  readonly sessionId: string;
  readonly status: string;
  readonly leaseOwner: string;
  readonly leaseSeconds: number;
  readonly ttlExpiresAtMs: number | null;
}

/** Parses `task.worker_session` from an activity claim, returning `null` if absent or malformed. */
export function parseClaimedWorkerSession(raw: unknown): ClaimedWorkerSession | null {
  if (raw === null || raw === undefined || typeof raw !== 'object') {
    return null;
  }
  const record = raw as Record<string, unknown>;
  const sessionId = record['session_id'];
  const status = record['status'];
  const leaseOwner = record['lease_owner'];
  if (typeof sessionId !== 'string' || sessionId === '' || typeof status !== 'string' || typeof leaseOwner !== 'string') {
    return null;
  }
  const rawLease = record['lease_seconds'];
  const leaseSeconds = typeof rawLease === 'number' && Number.isFinite(rawLease) && rawLease > 0 ? Math.floor(rawLease) : DEFAULT_LEASE_SECONDS;
  const rawTtl = record['ttl_expires_at'];
  let ttlExpiresAtMs: number | null = null;
  if (typeof rawTtl === 'string' && rawTtl !== '') {
    const parsed = Date.parse(rawTtl);
    if (Number.isFinite(parsed)) {
      ttlExpiresAtMs = parsed;
    }
  }
  return { sessionId, status, leaseOwner, leaseSeconds, ttlExpiresAtMs };
}

/** Mutable tracking state for one session held by this worker incarnation. */
export interface HeldWorkerSession {
  readonly id: string;
  leaseSeconds: number;
  renewedAtMs: number;
  ttlExpiresAtMs: number | null;
  running: number;
  closing: boolean;
  closeReason: string | null;
  ended: boolean;
}

/** Tracks worker sessions currently held by this worker registration. */
export class WorkerSessionManager {
  readonly limit: number;
  readonly #held = new Map<string, HeldWorkerSession>();

  constructor(limit: number) {
    this.limit = limit;
  }

  /**
   * Records that an admitted activity runs in `claim`. Returns the held
   * session entry when this worker owns an active lease for it, else `null`.
   */
  begin(claim: ClaimedWorkerSession | null, workerId: string, nowMs = Date.now()): HeldWorkerSession | null {
    if (claim === null || claim.status !== 'active' || claim.leaseOwner !== workerId) {
      return null;
    }
    let held = this.#held.get(claim.sessionId);
    if (held === undefined || held.ended) {
      held = {
        id: claim.sessionId,
        leaseSeconds: claim.leaseSeconds,
        renewedAtMs: nowMs,
        ttlExpiresAtMs: claim.ttlExpiresAtMs,
        running: 0,
        closing: false,
        closeReason: null,
        ended: false,
      };
      this.#held.set(claim.sessionId, held);
    } else {
      held.leaseSeconds = claim.leaseSeconds;
      held.renewedAtMs = nowMs;
      held.ttlExpiresAtMs = claim.ttlExpiresAtMs;
    }
    held.running++;
    return held;
  }

  /**
   * Records that an activity callback finished. Returns `true` if a close was
   * requested and this was the last running activity in the session.
   */
  end(held: HeldWorkerSession): boolean {
    held.running = Math.max(0, held.running - 1);
    return held.closing && held.running === 0 && !held.ended;
  }

  /** Marks a held session to be closed once its active callback(s) return. Returns `false` if already ended. */
  requestClose(held: HeldWorkerSession, reason?: string): boolean {
    if (held.ended) {
      return false;
    }
    held.closing = true;
    if (reason !== undefined && held.closeReason === null) {
      held.closeReason = reason;
    }
    return true;
  }

  /** Removes a session from the held set (closed, expired, or lost to another worker). */
  drop(held: HeldWorkerSession): void {
    held.ended = true;
    if (this.#held.get(held.id) === held) {
      this.#held.delete(held.id);
    }
  }

  /** Drops a held session by id, if present. */
  dropById(sessionId: string): void {
    const held = this.#held.get(sessionId);
    if (held !== undefined) {
      this.drop(held);
    }
  }

  /** Remaining session slots reported on worker fleet heartbeats. */
  availableSlots(): number {
    return Math.max(0, this.limit - this.#held.size);
  }

  /** Lists held sessions whose leases are at least half spent, dropping any whose TTL has passed. */
  due(nowMs = Date.now()): HeldWorkerSession[] {
    const renewals: HeldWorkerSession[] = [];
    for (const [id, held] of this.#held) {
      if (held.ttlExpiresAtMs !== null && nowMs >= held.ttlExpiresAtMs) {
        held.ended = true;
        this.#held.delete(id);
        continue;
      }
      if (nowMs - held.renewedAtMs >= (held.leaseSeconds * 1_000) / 2) {
        renewals.push(held);
      }
    }
    return renewals;
  }

  /** Snapshot of all currently held sessions (for graceful shutdown close). */
  all(): HeldWorkerSession[] {
    return [...this.#held.values()];
  }

  /** Clears all held sessions (e.g. when registration goes stale). */
  clear(): void {
    for (const held of this.#held.values()) {
      held.ended = true;
    }
    this.#held.clear();
  }
}
