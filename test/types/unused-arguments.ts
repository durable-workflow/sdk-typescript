// Checked by `npm run typecheck` only: an implementation or a handler may leave out arguments it doesn't use.

import { type ActivityReference, defineActivity, defineQuery, defineSignal, defineUpdate, defineWorkflow, implementActivity } from '../../src/index.ts';
const g = defineActivity<[name: string], string>('g');
export const list = [
  implementActivity(g, () => 'x'), implementActivity(g, (_ctx) => 'x'), implementActivity(g, async (_c, n) => n.trim()),
  implementActivity('h', (_c, n: number) => n), implementActivity('i', () => 1),
];
export const wrap = <A extends readonly unknown[], R>(ref: ActivityReference<A, R> | string, f: (...a: A) => Awaited<R>) => implementActivity(ref, (_c, ...a) => f(...a));
// @ts-expect-error the result is a string
implementActivity(g, () => 1);
// @ts-expect-error the argument is a string
implementActivity(g, (_c, n: number) => String(n));
const s = defineSignal<[number]>('s'), q = defineQuery<[number], number>('q'), u = defineUpdate<[number], number>('u');
export const w = defineWorkflow('w', async (ctx) => {
  ctx.setSignalHandler(s, () => {});
  ctx.setQueryHandler(q, () => 1);
  ctx.setUpdateHandler(u, () => 1);
  ctx.setUpdateHandler(u, () => 1, { validator: () => {} });
});
