// Rejects two promises that belong to no worker, with or without a worker's
// rejection handling in the process, and with the listeners an application may
// have. What the process prints and how it exits must be the same.

import { openRejectionScope } from '../../../src/worker/rejections.ts';

const [, , handling, reasonKind, application] = process.argv;
if (handling === 'on') {
  openRejectionScope();
}
if (application === 'unhandledRejection') {
  process.on('unhandledRejection', (reason) => console.log('application', String(reason)));
}
if (application === 'uncaughtException') {
  process.on('uncaughtException', (error: Error & { code?: string }, origin) => console.log('application', error.code ?? error.message, origin));
}
const reasons: Record<string, unknown> = { error: new Error('boom'), string: 'text', undefined: undefined, object: { a: 1 } };
// One after the other, each a few turns of the event loop later, so the output doesn't depend on how fast the machine is.
const later = async (): Promise<void> => {
  for (let turn = 0; turn < 5; turn++) {
    await new Promise((resolve) => setImmediate(resolve));
  }
};
for (let count = 0; count < 2; count++) {
  await later();
  void Promise.reject(reasons[reasonKind as string]);
}
await later();
console.log('still running');
