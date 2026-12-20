// Workflow listing: `GET /api/workflows` with the Server's filters, its
// visibility query and paging. One page per request; `Client.workflows()`
// follows the page tokens. Uses only the transport, so it runs wherever the
// client does, Edge runtimes included.

import { ServerError } from '../transport/http.ts';
import { wireName } from '../workflow/references.ts';
import type { WorkflowStatus } from './client.ts';

/**
 * The status filter of a workflow list. `running` keeps pending, running
 * and waiting runs, `completed` completed ones, and `failed` failed,
 * cancelled and terminated ones; `cancelled` and `terminated` keep only
 * runs with that exact status.
 */
export type WorkflowListStatus = 'running' | 'completed' | 'failed' | 'cancelled' | 'terminated';

/** The status bucket a listed run is in; a newer Server may report another. */
export type WorkflowStatusBucket = 'running' | 'completed' | 'failed' | (string & {});

/** Options for {@link Client.listWorkflows} and {@link Client.workflows}. */
export interface WorkflowListOptions {
  /**
   * A visibility query, such as
   * `WorkflowType = "orders.fulfil" AND OrderStage = "packed"`, over the
   * run fields and the namespace's registered search attributes. A plain
   * term instead matches workflow ids and business keys. The Server refuses
   * a malformed query with a `ServerError` (status 422).
   */
  query?: string;
  /** Only runs of this workflow type. */
  workflowType?: string;
  /** Only runs with this status, or in this status bucket. */
  status?: WorkflowListStatus;
  /** Runs per page, 1 to 200 (the Server's default is 50). */
  pageSize?: number;
  /** The `nextPageToken` of the previous page, sent with the same filters. */
  nextPageToken?: string;
  /** Aborts the request. */
  signal?: AbortSignal;
}

/** One listed run, as the workflow list reports it. `raw` holds the whole entry. */
export interface WorkflowSummary {
  /** The workflow id. */
  readonly workflowId: string;
  /** The listed run's id. Pass both to {@link Client.handle} to work with the run. */
  readonly runId: string;
  /** The workflow type name. */
  readonly workflowType: string;
  /** The run's business key, or `null` when none was set. */
  readonly businessKey: string | null;
  /** The run's task queue, when reported. */
  readonly taskQueue: string | null;
  /** The run's status. */
  readonly status: WorkflowStatus;
  /** The status bucket the run is in: `running`, `completed` or `failed`. */
  readonly statusBucket: WorkflowStatusBucket;
  /** Whether the run has closed. */
  readonly isTerminal: boolean;
  /** The worker build the run is pinned to, or `null` for an unpinned run. */
  readonly buildId: string | null;
  /** When the run started (ISO 8601), when reported. */
  readonly startedAt: string | null;
  /** When the run closed (ISO 8601), or `null` while it is open. */
  readonly closedAt: string | null;
  /** The run's search attributes, by name. */
  readonly searchAttributes: Readonly<Record<string, unknown>>;
  /** The Server's whole list entry. */
  readonly raw: Record<string, unknown>;
}

/** One page of a workflow list. */
export interface WorkflowPage {
  /** The page's runs, in the Server's order (newest first). */
  readonly workflows: readonly WorkflowSummary[];
  /** The token for the next page, or `null` on the last page. */
  readonly nextPageToken: string | null;
}

const LIST_STATUSES: ReadonlySet<string> = new Set(['running', 'completed', 'failed', 'cancelled', 'terminated']);
const MAX_PAGE_SIZE = 200;

/** The query string of `GET /workflows`. Throws a `TypeError` before anything is sent for an option the Server would refuse. */
export function workflowListQuery(options: WorkflowListOptions): Record<string, string | number> {
  if (options === null || typeof options !== 'object') {
    throw new TypeError('listWorkflows() takes an options object');
  }
  const query: Record<string, string | number> = {};
  if (options.query !== undefined) {
    if (typeof options.query !== 'string' || !options.query.isWellFormed()) {
      throw new TypeError('a workflow list query is a well-formed string');
    }
    if (options.query.trim() !== '') {
      query['query'] = options.query;
    }
  }
  if (options.workflowType !== undefined) {
    query['workflow_type'] = wireName('workflow', options.workflowType);
  }
  if (options.status !== undefined) {
    if (!LIST_STATUSES.has(options.status)) {
      throw new TypeError(`a workflow list status is one of ${[...LIST_STATUSES].join(', ')}`);
    }
    query['status'] = options.status;
  }
  if (options.pageSize !== undefined) {
    if (!Number.isSafeInteger(options.pageSize) || options.pageSize < 1 || options.pageSize > MAX_PAGE_SIZE) {
      throw new TypeError(`a workflow list page size is a whole number from 1 to ${MAX_PAGE_SIZE}`);
    }
    query['page_size'] = options.pageSize;
  }
  if (options.nextPageToken !== undefined) {
    if (typeof options.nextPageToken !== 'string' || options.nextPageToken === '') {
      throw new TypeError('a workflow list nextPageToken is the non-empty token of the previous page');
    }
    query['next_page_token'] = options.nextPageToken;
  }
  return query;
}

function invalid(message: string, answer: Record<string, unknown>): ServerError {
  return new ServerError('list workflows', 200, 'invalid_workflow_list', message, answer, null);
}

function optionalText(entry: Record<string, unknown>, field: string): string | null | undefined {
  const value = entry[field];
  if (value === null || value === undefined) {
    return null;
  }
  return typeof value === 'string' ? value : undefined;
}

function requiredText(entry: Record<string, unknown>, field: string): string | undefined {
  const value = entry[field];
  return typeof value === 'string' && value !== '' ? value : undefined;
}

/** One list entry, or `null` when it does not hold together. */
function workflowSummary(entry: unknown): WorkflowSummary | null {
  if (entry === null || typeof entry !== 'object' || Array.isArray(entry)) {
    return null;
  }
  const raw = entry as Record<string, unknown>;
  const workflowId = requiredText(raw, 'workflow_id');
  const runId = requiredText(raw, 'run_id');
  const workflowType = requiredText(raw, 'workflow_type');
  const status = requiredText(raw, 'status');
  const bucket = requiredText(raw, 'status_bucket');
  const optional = ['business_key', 'task_queue', 'compatibility', 'started_at', 'closed_at'].map((field) => optionalText(raw, field));
  if (workflowId === undefined || runId === undefined || workflowType === undefined || status === undefined || bucket === undefined) {
    return null;
  }
  if (typeof raw['is_terminal'] !== 'boolean' || optional.includes(undefined)) {
    return null;
  }
  const attributes = raw['search_attributes'];
  const searchAttributes =
    attributes !== null && typeof attributes === 'object' && !Array.isArray(attributes) ? Object.freeze({ ...(attributes as Record<string, unknown>) }) : Object.freeze({});
  const [businessKey, taskQueue, buildId, startedAt, closedAt] = optional as Array<string | null>;
  return Object.freeze({
    workflowId,
    runId,
    workflowType,
    businessKey: businessKey ?? null,
    taskQueue: taskQueue ?? null,
    status,
    statusBucket: bucket,
    isTerminal: raw['is_terminal'],
    buildId: buildId === '' ? null : (buildId ?? null),
    startedAt: startedAt ?? null,
    closedAt: closedAt ?? null,
    searchAttributes,
    raw,
  });
}

/**
 * Reads one list answer. Throws a `ServerError` with reason
 * `invalid_workflow_list` when the entries, the count or the page token do
 * not hold together, or a page is longer than the page size asked for.
 */
export function workflowPage(answer: Record<string, unknown>, options: WorkflowListOptions): WorkflowPage {
  const entries = answer['workflows'];
  if (!Array.isArray(entries)) {
    throw invalid('the workflow list has no workflows array', answer);
  }
  const count = answer['workflow_count'];
  if (count !== undefined && count !== entries.length) {
    throw invalid(`the workflow list counts ${String(count)} runs but holds ${entries.length}`, answer);
  }
  if (options.pageSize !== undefined && entries.length > options.pageSize) {
    throw invalid(`the workflow list page holds ${entries.length} runs, more than the page size ${options.pageSize}`, answer);
  }
  const token = answer['next_page_token'];
  if (token !== null && token !== undefined && typeof token !== 'string') {
    throw invalid('the workflow list page token is not a string', answer);
  }
  const workflows: WorkflowSummary[] = [];
  for (const [index, entry] of entries.entries()) {
    const summary = workflowSummary(entry);
    if (summary === null) {
      throw invalid(`workflow list entry ${index} has no workflow id, run id, type, status, status bucket or terminal flag, or a field of the wrong type`, answer);
    }
    workflows.push(summary);
  }
  return Object.freeze({ workflows: Object.freeze(workflows), nextPageToken: typeof token === 'string' && token !== '' ? token : null });
}
