// Schedules: start a workflow on a cron or interval spec, through the
// control plane's `/schedules` routes.

import { type HttpTransport, segment, ServerError } from '../transport/http.ts';
import { encodeArguments } from '../transport/payload.ts';
import { type WorkflowDefinition, wireName } from '../workflow/references.ts';

/** What a schedule does when a fire comes while its previous run is still open. */
export type ScheduleOverlapPolicy = 'skip' | 'buffer_one' | 'buffer_all' | 'cancel_other' | 'terminate_other' | 'allow_all';

/** A schedule's status; other strings pass through unchanged. */
export type ScheduleStatus = 'active' | 'paused' | (string & {});

/** One fixed interval of a schedule spec. */
export interface ScheduleInterval {
  /** Whole seconds between fires, at least 1. */
  everySeconds: number;
  /** Whole seconds to shift each fire by (default 0). */
  offsetSeconds?: number;
}

/** When a schedule fires: cron expressions, fixed intervals, or both. */
export interface ScheduleSpec {
  /** Cron expressions. */
  cronExpressions?: string[];
  /** Fixed intervals. */
  intervals?: ScheduleInterval[];
  /** The IANA time zone cron expressions use (the Server's default is UTC). */
  timezone?: string;
}

/** The workflow a schedule starts on each fire. */
export interface ScheduleAction<Args extends readonly unknown[] = readonly unknown[]> {
  /** The workflow definition, or its wire name. */
  workflow: Pick<WorkflowDefinition, 'kind' | 'name'> | string;
  /** The task queue (the Server's default queue when omitted). */
  taskQueue?: string;
  /** The workflow's arguments (default none). */
  args?: Args;
  /** Caps each started execution, in seconds. */
  executionTimeoutSeconds?: number;
  /** Caps each started run, in seconds. */
  runTimeoutSeconds?: number;
}

/** The fields a schedule update may change; omitted fields stay as they are. */
export interface ScheduleUpdate {
  /** A new spec. */
  spec?: ScheduleSpec;
  /** A new action. */
  action?: ScheduleAction;
  /** A new overlap policy. */
  overlapPolicy?: ScheduleOverlapPolicy;
  /** Random delay added to each fire, in whole seconds up to 3600. */
  jitterSeconds?: number;
  /** How many fires the schedule makes before it stops, at least 1. */
  maxRuns?: number;
  /** Plain JSON values recorded on the schedule and passed to started runs. */
  memo?: Record<string, unknown>;
  /** Search attributes passed to started runs. */
  searchAttributes?: Record<string, unknown>;
  /** A note of at most 1000 characters. */
  note?: string;
}

/** Options for {@link Client.createSchedule}. */
export interface ScheduleOptions extends ScheduleUpdate {
  /** The schedule id; the Server assigns one when omitted. */
  scheduleId?: string;
  /** When it fires. */
  spec: ScheduleSpec;
  /** What it starts. */
  action: ScheduleAction;
  /** Create it paused. */
  paused?: boolean;
}

/** A schedule as the Server describes it. `raw` holds the whole answer. */
export interface ScheduleDescription {
  /** The schedule id. */
  readonly scheduleId: string;
  /** Its status. */
  readonly status: ScheduleStatus;
  /** Its cron expressions. */
  readonly cronExpressions: readonly string[];
  /** Its intervals as ISO 8601 durations, as the Server reports them. */
  readonly intervals: ReadonlyArray<{
    /** The interval. */
    readonly every: string;
    /** The offset, when one is set. */
    readonly offset: string | null;
  }>;
  /** The time zone of its cron expressions. */
  readonly timezone: string | null;
  /** The workflow type it starts. */
  readonly workflowType: string | null;
  /** The task queue it starts on. */
  readonly taskQueue: string | null;
  /** Its overlap policy. */
  readonly overlapPolicy: string | null;
  /** Its note. */
  readonly note: string | null;
  /** How many times it has fired. */
  readonly firesCount: number;
  /** How many fires failed to start a workflow. */
  readonly failuresCount: number;
  /** Fires left before it stops, when `maxRuns` is set. */
  readonly remainingActions: number | null;
  /** When it fires next (ISO 8601). */
  readonly nextFireAt: string | null;
  /** When it last fired (ISO 8601). */
  readonly lastFiredAt: string | null;
  /** The workflow id of the latest run it started. */
  readonly latestWorkflowId: string | null;
  /** Its memo. */
  readonly memo: Record<string, unknown>;
  /** Its search attributes. */
  readonly searchAttributes: Record<string, unknown>;
  /** The whole answer. */
  readonly raw: Record<string, unknown>;
}

/** Filters and paging for {@link Client.listSchedules}. */
export interface ScheduleListOptions {
  /** Only schedules with this status. */
  status?: ScheduleStatus;
  /** Only schedules that start this workflow type. */
  workflowType?: string;
  /** A visibility query, at most 2048 characters. */
  query?: string;
  /** Page size, 1 to 1000. */
  pageSize?: number;
  /** The `nextPageToken` of the previous page. */
  nextPageToken?: string;
}

/** One page of schedules. */
export interface SchedulePage {
  /** The schedules on this page. */
  readonly schedules: readonly ScheduleDescription[];
  /** The token for the next page, or null on the last page. */
  readonly nextPageToken: string | null;
}

/** What a trigger did. */
export interface ScheduleTriggerResult {
  /** The Server's outcome, for example `triggered` or `skipped`. */
  readonly outcome: string | null;
  /** The started workflow id, when one started. */
  readonly workflowId: string | null;
  /** The started run id, when one started. */
  readonly runId: string | null;
  /** Why nothing started, when nothing did. */
  readonly reason: string | null;
}

/** What a backfill did. */
export interface ScheduleBackfillResult {
  /** The Server's outcome. */
  readonly outcome: string | null;
  /** How many fires it attempted. */
  readonly firesAttempted: number;
}

const MAX_NOTE = 1000;

function wholeSeconds(name: string, value: number, minimum: number, maximum = Number.MAX_SAFE_INTEGER): number {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new TypeError(`schedule ${name} is a whole number from ${minimum} to ${maximum}`);
  }
  return value;
}

function text(value: unknown): string | null {
  return typeof value === 'string' && value !== '' ? value : null;
}

function count(value: unknown): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : 0;
}

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? (value as Record<string, unknown>) : {};
}

function scheduleId(id: unknown): string {
  if (typeof id !== 'string' || id === '' || id.trim() !== id || [...id].length > 128) {
    throw new TypeError('a schedule id is 1 to 128 characters without surrounding spaces');
  }
  return id;
}

function specWire(spec: ScheduleSpec): Record<string, unknown> {
  if (spec === null || typeof spec !== 'object') {
    throw new TypeError('a schedule spec is an object');
  }
  const wire: Record<string, unknown> = {};
  const crons = spec.cronExpressions ?? [];
  const intervals = spec.intervals ?? [];
  if (crons.length === 0 && intervals.length === 0) {
    throw new TypeError('a schedule spec needs a cron expression or an interval');
  }
  if (crons.length > 0) {
    if (crons.some((expression) => typeof expression !== 'string' || expression.trim() === '')) {
      throw new TypeError('schedule cron expressions are non-empty strings');
    }
    wire['cron_expressions'] = [...crons];
  }
  if (intervals.length > 0) {
    wire['intervals'] = intervals.map((interval) => {
      const entry: Record<string, string> = { every: `PT${wholeSeconds('interval', interval.everySeconds, 1)}S` };
      if (interval.offsetSeconds !== undefined && interval.offsetSeconds !== 0) {
        entry['offset'] = `PT${wholeSeconds('interval offset', interval.offsetSeconds, 0)}S`;
      }
      return entry;
    });
  }
  if (spec.timezone !== undefined) {
    wire['timezone'] = spec.timezone;
  }
  return wire;
}

function actionWire(action: ScheduleAction): Record<string, unknown> {
  if (action === null || typeof action !== 'object') {
    throw new TypeError('a schedule action is an object');
  }
  const workflow = action.workflow;
  const wire: Record<string, unknown> = {
    workflow_type: wireName('workflow', typeof workflow === 'string' ? workflow : workflow?.name),
    input: encodeArguments(action.args ?? []),
  };
  if (action.taskQueue !== undefined) {
    wire['task_queue'] = wireName('task queue', action.taskQueue);
  }
  if (action.executionTimeoutSeconds !== undefined) {
    wire['execution_timeout_seconds'] = wholeSeconds('execution timeout', action.executionTimeoutSeconds, 1);
  }
  if (action.runTimeoutSeconds !== undefined) {
    wire['run_timeout_seconds'] = wholeSeconds('run timeout', action.runTimeoutSeconds, 1);
  }
  return wire;
}

function noteWire(note: string): string {
  if (typeof note !== 'string' || [...note].length > MAX_NOTE) {
    throw new TypeError(`a schedule note is at most ${MAX_NOTE} characters`);
  }
  return note;
}

function updateWire(update: ScheduleUpdate, body: Record<string, unknown>): Record<string, unknown> {
  if (update.spec !== undefined) {
    body['spec'] = specWire(update.spec);
  }
  if (update.action !== undefined) {
    body['action'] = actionWire(update.action);
  }
  if (update.overlapPolicy !== undefined) {
    body['overlap_policy'] = update.overlapPolicy;
  }
  if (update.jitterSeconds !== undefined) {
    body['jitter_seconds'] = wholeSeconds('jitter', update.jitterSeconds, 0, 3600);
  }
  if (update.maxRuns !== undefined) {
    body['max_runs'] = wholeSeconds('max runs', update.maxRuns, 1);
  }
  for (const [field, value] of [
    ['memo', update.memo],
    ['search_attributes', update.searchAttributes],
  ] as const) {
    if (value !== undefined) {
      if (value === null || typeof value !== 'object' || Array.isArray(value)) {
        throw new TypeError(`schedule ${field} is an object of named values`);
      }
      body[field] = value;
    }
  }
  if (update.note !== undefined) {
    body['note'] = noteWire(update.note);
  }
  return body;
}

/** @internal Reads a schedule answer. */
export function scheduleDescription(answer: Record<string, unknown>): ScheduleDescription {
  const spec = record(answer['spec']);
  const action = record(answer['action']);
  const intervals = Array.isArray(spec['intervals']) ? (spec['intervals'] as unknown[]) : [];
  return {
    scheduleId: text(answer['schedule_id']) ?? '',
    status: text(answer['status']) ?? 'unknown',
    cronExpressions: Array.isArray(spec['cron_expressions']) ? (spec['cron_expressions'] as unknown[]).filter((entry): entry is string => typeof entry === 'string') : [],
    intervals: intervals.map((entry) => ({ every: text(record(entry)['every']) ?? '', offset: text(record(entry)['offset']) })),
    timezone: text(spec['timezone']),
    workflowType: text(action['workflow_type']),
    taskQueue: text(action['task_queue']),
    overlapPolicy: text(answer['overlap_policy']),
    note: text(answer['note']),
    firesCount: count(answer['fires_count']),
    failuresCount: count(answer['failures_count']),
    remainingActions: typeof answer['remaining_actions'] === 'number' ? answer['remaining_actions'] : null,
    nextFireAt: text(answer['next_fire_at']),
    lastFiredAt: text(answer['last_fired_at']),
    latestWorkflowId: text(answer['latest_workflow_instance_id']),
    memo: record(answer['memo']),
    searchAttributes: record(answer['search_attributes']),
    raw: answer,
  };
}

/** @internal A page of the schedule's audit history from the Server's answer. */
function scheduleHistoryPage(answer: Record<string, unknown>): ScheduleHistoryPage {
  const events = Array.isArray(answer['events']) ? (answer['events'] as unknown[]) : [];
  return {
    events: events.map((entry) => {
      const event = record(entry);
      return {
        sequence: count(event['sequence']),
        eventType: text(event['event_type']) ?? '',
        recordedAt: text(event['recorded_at']),
        workflowId: text(event['workflow_instance_id']),
        runId: text(event['workflow_run_id']),
        payload: record(event['payload']),
      };
    }),
    nextAfterSequence: answer['has_more'] === true && typeof answer['next_cursor'] === 'number' ? answer['next_cursor'] : null,
  };
}

/** @internal The create request body. */
export function createScheduleBody(options: ScheduleOptions): Record<string, unknown> {
  if (options === null || typeof options !== 'object') {
    throw new TypeError('createSchedule() takes an options object');
  }
  const body: Record<string, unknown> = { spec: specWire(options.spec), action: actionWire(options.action) };
  if (options.scheduleId !== undefined) {
    body['schedule_id'] = scheduleId(options.scheduleId);
  }
  const { spec: _spec, action: _action, ...rest } = options;
  updateWire(rest, body);
  if (options.paused === true) {
    body['paused'] = true;
  }
  return body;
}

/** @internal The list query. */
export function scheduleListQuery(options: ScheduleListOptions): Record<string, string | number> {
  const query: Record<string, string | number> = {};
  if (options.status !== undefined) {
    query['status'] = options.status;
  }
  if (options.workflowType !== undefined) {
    query['workflow_type'] = options.workflowType;
  }
  if (options.query !== undefined) {
    if (typeof options.query !== 'string' || options.query.length > 2048) {
      throw new TypeError('a schedule query is at most 2048 characters');
    }
    query['query'] = options.query;
  }
  if (options.pageSize !== undefined) {
    query['page_size'] = wholeSeconds('page size', options.pageSize, 1, 1000);
  }
  if (options.nextPageToken !== undefined) {
    query['next_page_token'] = options.nextPageToken;
  }
  return query;
}

/** Which part of a schedule's audit history to read. */
export interface ScheduleHistoryOptions {
  /** The most events one page holds, 1 to 500 (default 100). */
  pageSize?: number;
  /** Reads the events after this sequence: the `nextAfterSequence` of the page before. */
  afterSequence?: number;
}

/** One entry of a schedule's audit history. */
export interface ScheduleHistoryEvent {
  /** The event's position in the schedule's history, from 1. */
  readonly sequence: number;
  /** What happened, for example `ScheduleCreated`, `SchedulePaused`, `ScheduleTriggered` or `ScheduleDeleted`. */
  readonly eventType: string;
  /** When the Server recorded it (RFC 3339). */
  readonly recordedAt: string | null;
  /** The id of the workflow the schedule started, for a fire. */
  readonly workflowId: string | null;
  /** The id of the run the schedule started, for a fire. */
  readonly runId: string | null;
  /** The details the Server recorded, among them who made the change. */
  readonly payload: Record<string, unknown>;
}

/** One page of a schedule's audit history. */
export interface ScheduleHistoryPage {
  /** The events, oldest first. */
  readonly events: readonly ScheduleHistoryEvent[];
  /** The `afterSequence` of the next page, or `null` on the last one. */
  readonly nextAfterSequence: number | null;
}

/** A schedule by id. Get one from {@link Client.createSchedule} or {@link Client.scheduleHandle}. */
export class ScheduleHandle {
  /** The schedule id. */
  readonly scheduleId: string;
  readonly #transport: HttpTransport;

  /** @internal */
  constructor(transport: HttpTransport, id: string) {
    this.#transport = transport;
    this.scheduleId = scheduleId(id);
  }

  async #call(operation: string, method: 'GET' | 'POST' | 'PUT' | 'DELETE', suffix: string, body?: Record<string, unknown>, query: Record<string, number> = {}): Promise<Record<string, unknown>> {
    const request: { plane: 'control'; method: typeof method; body?: unknown; query: Record<string, number> } = { plane: 'control', method, query };
    if (body !== undefined) {
      request.body = body;
    }
    return this.#transport.request<Record<string, unknown>>(operation, `/schedules/${segment(this.scheduleId)}${suffix}`, request);
  }

  /** Describes the schedule. */
  async describe(): Promise<ScheduleDescription> {
    return scheduleDescription(await this.#call('describe schedule', 'GET', ''));
  }

  /**
   * Reads one page of the schedule's audit history: its creation, changes,
   * pauses, fires and skipped fires. The Server keeps it after the schedule
   * is deleted.
   */
  async historyPage(options: ScheduleHistoryOptions = {}): Promise<ScheduleHistoryPage> {
    const query: Record<string, number> = {};
    if (options.pageSize !== undefined) {
      query['limit'] = wholeSeconds('page size', options.pageSize, 1, 500);
    }
    if (options.afterSequence !== undefined) {
      query['after_sequence'] = wholeSeconds('afterSequence', options.afterSequence, 0, Number.MAX_SAFE_INTEGER);
    }
    return scheduleHistoryPage(await this.#call('read schedule history', 'GET', '/history', undefined, query));
  }

  /**
   * Iterates over the schedule's audit history, oldest event first, reading
   * further pages as needed.
   */
  async *history(options: ScheduleHistoryOptions = {}): AsyncGenerator<ScheduleHistoryEvent, void, undefined> {
    let next: ScheduleHistoryOptions | null = options;
    while (next !== null) {
      const page: ScheduleHistoryPage = await this.historyPage(next);
      yield* page.events;
      next = page.nextAfterSequence === null ? null : { ...options, afterSequence: page.nextAfterSequence };
    }
  }

  /** Changes the given fields; omitted fields stay as they are. */
  async update(update: ScheduleUpdate): Promise<void> {
    await this.#call('update schedule', 'PUT', '', updateWire(update, {}));
  }

  /** Pauses it, with an optional note. */
  async pause(note?: string): Promise<void> {
    await this.#call('pause schedule', 'POST', '/pause', note === undefined ? {} : { note: noteWire(note) });
  }

  /** Resumes it, with an optional note. */
  async resume(note?: string): Promise<void> {
    await this.#call('resume schedule', 'POST', '/resume', note === undefined ? {} : { note: noteWire(note) });
  }

  /** Fires it now, optionally with another overlap policy for this fire. */
  async trigger(overlapPolicy?: ScheduleOverlapPolicy): Promise<ScheduleTriggerResult> {
    const answer = await this.#call('trigger schedule', 'POST', '/trigger', overlapPolicy === undefined ? {} : { overlap_policy: overlapPolicy });
    return { outcome: text(answer['outcome']), workflowId: text(answer['workflow_id']), runId: text(answer['run_id']), reason: text(answer['reason']) };
  }

  /** Makes the fires the spec would have made between `start` and `end`. */
  async backfill(start: Date, end: Date, overlapPolicy?: ScheduleOverlapPolicy): Promise<ScheduleBackfillResult> {
    if (!(start instanceof Date) || !(end instanceof Date) || !(end.getTime() > start.getTime())) {
      throw new TypeError('a schedule backfill needs a start before its end');
    }
    const body: Record<string, unknown> = { start_time: start.toISOString(), end_time: end.toISOString() };
    if (overlapPolicy !== undefined) {
      body['overlap_policy'] = overlapPolicy;
    }
    const answer = await this.#call('backfill schedule', 'POST', '/backfill', body);
    return { outcome: text(answer['outcome']), firesAttempted: count(answer['fires_attempted']) };
  }

  /** Deletes it. Runs it already started are not affected. */
  async delete(): Promise<void> {
    await this.#call('delete schedule', 'DELETE', '');
  }
}

/** @internal Checks a create answer and returns the handle. */
export function createdSchedule(transport: HttpTransport, options: ScheduleOptions, answer: Record<string, unknown>): ScheduleHandle {
  const id = text(answer['schedule_id']);
  if (id === null || (options.scheduleId !== undefined && id !== options.scheduleId)) {
    throw new ServerError('create schedule', 200, 'invalid_schedule_identity', 'the create answer names another schedule or none', answer, null);
  }
  return new ScheduleHandle(transport, id);
}
