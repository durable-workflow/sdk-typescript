// Workflow listing: the filters and paging sent to GET /api/workflows, the
// summaries read back, the async iterator over pages, and the answers and
// options refused.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Client, ServerError } from '../../src/index.ts';

type Answer = { status?: number; body: unknown };

function server(pages: Array<(url: URL) => Answer>) {
  const urls: URL[] = [];
  const fetch = async (input: string, init: RequestInit): Promise<Response> => {
    const url = new URL(input);
    urls.push(url);
    assert.equal(init.method, 'GET');
    assert.equal(url.pathname, '/api/workflows');
    const page = pages.length > 1 ? pages.shift() : pages[0];
    const answer = page === undefined ? { status: 404, body: { reason: 'not_found' } } : page(url);
    return new Response(JSON.stringify(answer.body), { status: answer.status ?? 200 });
  };
  return { urls, client: new Client({ endpoint: 'http://server', token: 'op', namespace: 'orders', fetch }) };
}

function entry(index: number, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    workflow_id: `order-${index}`,
    run_id: `run-${index}`,
    workflow_type: 'orders.fulfil',
    business_key: null,
    status: 'completed',
    status_bucket: 'completed',
    task_queue: 'orders',
    is_terminal: true,
    compatibility: null,
    compatibility_status: 'compatible',
    started_at: '2026-12-20T10:00:00.000000Z',
    closed_at: '2026-12-20T10:00:01.000000Z',
    search_attributes: [],
    task_attention: null,
    ...extra,
  };
}

function page(entries: unknown[], next: string | null): Answer {
  return { body: { workflow_count: entries.length, workflows: entries, next_page_token: next } };
}

describe('Client.listWorkflows', () => {
  test('sends the filters and the visibility query, and reads one page of summaries', async () => {
    const { urls, client } = server([
      () =>
        page(
          [
            entry(2, { status: 'waiting', status_bucket: 'running', is_terminal: false, closed_at: null, business_key: 'acme', search_attributes: { OrderStage: 'packed' } }),
            entry(1, { compatibility: 'build-7' }),
          ],
          'MTA=',
        ),
    ]);
    const result = await client.listWorkflows({
      query: 'WorkflowType = "orders.fulfil" AND OrderStage = "packed"',
      workflowType: 'orders.fulfil',
      status: 'running',
      pageSize: 2,
    });
    const url = urls[0] as URL;
    assert.equal(url.searchParams.get('query'), 'WorkflowType = "orders.fulfil" AND OrderStage = "packed"');
    assert.equal(url.searchParams.get('workflow_type'), 'orders.fulfil');
    assert.equal(url.searchParams.get('status'), 'running');
    assert.equal(url.searchParams.get('page_size'), '2');
    assert.equal(url.searchParams.has('next_page_token'), false);
    assert.equal(result.nextPageToken, 'MTA=');
    assert.equal(result.workflows.length, 2);
    const [open, closed] = result.workflows;
    assert.deepEqual(
      { ...open, raw: undefined },
      {
        workflowId: 'order-2',
        runId: 'run-2',
        workflowType: 'orders.fulfil',
        businessKey: 'acme',
        taskQueue: 'orders',
        status: 'waiting',
        statusBucket: 'running',
        isTerminal: false,
        buildId: null,
        startedAt: '2026-12-20T10:00:00.000000Z',
        closedAt: null,
        searchAttributes: { OrderStage: 'packed' },
        raw: undefined,
      },
    );
    assert.equal(open?.raw['task_attention'], null);
    assert.equal(closed?.buildId, 'build-7');
    assert.deepEqual(closed?.searchAttributes, {});
    assert.ok(Object.isFrozen(result.workflows) && Object.isFrozen(open));
  });

  test('with no options it sends no filters, and an empty page has no token', async () => {
    const { urls, client } = server([() => page([], null)]);
    assert.deepEqual(await client.listWorkflows(), { workflows: [], nextPageToken: null });
    assert.equal(urls[0]?.search, '');
  });

  test('a blank query is not sent, and an empty token ends the list', async () => {
    const { urls, client } = server([() => page([entry(1)], '')]);
    const result = await client.listWorkflows({ query: '   ' });
    assert.equal(urls[0]?.searchParams.has('query'), false);
    assert.equal(result.nextPageToken, null);
  });

  test('workflows() follows every page token with the same filters', async () => {
    const { urls, client } = server([() => page([entry(3), entry(2)], 'Mg=='), () => page([entry(1)], null)]);
    const seen: string[] = [];
    for await (const run of client.workflows({ query: 'OrderStage = "packed"', pageSize: 2 })) {
      seen.push(run.workflowId);
    }
    assert.deepEqual(seen, ['order-3', 'order-2', 'order-1']);
    assert.equal(urls.length, 2);
    assert.equal(urls[1]?.searchParams.get('next_page_token'), 'Mg==');
    assert.equal(urls[1]?.searchParams.get('query'), 'OrderStage = "packed"');
    assert.equal(urls[1]?.searchParams.get('page_size'), '2');
  });

  test('workflows() reads a page only when the loop reaches it', async () => {
    const { urls, client } = server([() => page([entry(3), entry(2)], 'Mg=='), () => page([entry(1)], null)]);
    for await (const run of client.workflows()) {
      assert.equal(run.workflowId, 'order-3');
      break;
    }
    assert.equal(urls.length, 1);
  });

  test('options the Server would refuse are refused before anything is sent', async () => {
    const { urls, client } = server([() => page([], null)]);
    for (const options of [
      { pageSize: 0 },
      { pageSize: 201 },
      { pageSize: 1.5 },
      { status: 'waiting' },
      { workflowType: ' padded ' },
      { query: '\uD800' },
      { nextPageToken: '' },
    ]) {
      await assert.rejects(client.listWorkflows(options as never), TypeError, JSON.stringify(options));
    }
    assert.equal(urls.length, 0);
  });

  test('a malformed query is the Server refusal', async () => {
    const { client } = server([() => ({ status: 422, body: { reason: 'validation_failed', message: 'The query is invalid.', errors: { query: ['unknown field'] } } })]);
    await assert.rejects(client.listWorkflows({ query: 'Nope = 1' }), (error: unknown) => {
      assert.ok(error instanceof ServerError, String(error));
      assert.equal(error.status, 422);
      return true;
    });
  });

  test('an answer that does not hold together is invalid_workflow_list', async () => {
    const answers: unknown[] = [
      { next_page_token: null },
      { workflow_count: 2, workflows: [entry(1)], next_page_token: null },
      { workflow_count: 1, workflows: [entry(1)], next_page_token: 7 },
      { workflow_count: 1, workflows: [entry(1, { run_id: '' })], next_page_token: null },
      { workflow_count: 1, workflows: [entry(1, { is_terminal: 'yes' })], next_page_token: null },
      { workflow_count: 1, workflows: [entry(1, { task_queue: 5 })], next_page_token: null },
      { workflow_count: 1, workflows: ['order-1'], next_page_token: null },
      { workflow_count: 3, workflows: [entry(1), entry(2), entry(3)], next_page_token: null },
    ];
    for (const body of answers) {
      const { client } = server([() => ({ body })]);
      await assert.rejects(client.listWorkflows({ pageSize: 2 }), (error: unknown) => {
        assert.ok(error instanceof ServerError, String(error));
        assert.equal(error.reason, 'invalid_workflow_list', JSON.stringify(body));
        return true;
      });
    }
  });
});
