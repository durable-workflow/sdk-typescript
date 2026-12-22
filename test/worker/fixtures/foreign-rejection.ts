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
for (const at of [5, 15]) {
  setTimeout(() => void Promise.reject(reasons[reasonKind as string]), at);
}
setTimeout(() => console.log('still running'), 40);
