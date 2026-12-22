// A worker whose workflow leaves a rejected promise behind. Prints whether the
// process outlives it.

import { defineWorkflow, encodeArguments, Worker } from '../../../src/index.ts';
import { FakeServer, workflowTask } from '../fake-server.ts';

const leaves = defineWorkflow('test.leaves', async () => {
  void (async () => {
    throw new Error('left behind');
  })();
});
const server = new FakeServer();
server.workflowTasks.push(workflowTask({ run: 'one', type: 'test.leaves', arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }));
const controller = new AbortController();
const mode = process.argv[2] as 'task' | 'process';
const done = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', fetch: server.fetch, workflows: [leaves], unhandledRejections: mode, logger: {} }).run({ signal: controller.signal });
setTimeout(() => controller.abort(), 300);
await done;
console.log('still running', server.received.filter((request) => request.path.endsWith('/fail')).length);
