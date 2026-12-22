// Random bursts of unhandled rejections from the code of two workers and from
// outside, with a third worker that starts and stops all the time. The process
// survives uncaught exceptions, so each rejection can be counted: it has to
// reach its owner once, or Node.js once. Prints the ones that didn't.

import { openRejectionScope, RejectionOwner } from '../../../src/worker/rejections.ts';

const seed = Number(process.argv[2] ?? 1);
let state = seed;
const random = (): number => {
  state = (state * 1_103_515_245 + 12_345) & 0x7fffffff;
  return state / 0x7fffffff;
};
const pick = (count: number): number => Math.floor(random() * count);

const seen = new Map<string, string[]>();
const expected = new Map<string, string>();
const note = (error: unknown, by: string): void => {
  const id = (error as Error).message;
  seen.set(id, [...(seen.get(id) ?? []), by]);
};
process.on('uncaughtException', (error) => note(error, 'node'));

const scopes = [openRejectionScope(), openRejectionScope()] as const;
const owners = [0, 1].map((worker) => [0, 1, 2].map(() => new RejectionOwner((error) => note(error, `worker ${worker}`))));

function reject(error: Error): void {
  const ways = [
    () => void Promise.reject(error),
    () =>
      void (async () => {
        throw error;
      })(),
    () =>
      void Promise.resolve().then(() => {
        throw error;
      }),
    () => queueMicrotask(() => void Promise.reject(error)),
    () => process.nextTick(() => void Promise.reject(error)),
  ];
  (ways[pick(ways.length)] as () => void)();
}

function fire(): void {
  const error = new Error(`r${expected.size}`);
  const from = pick(3);
  expected.set(error.message, from === 2 ? 'node' : `worker ${from}`);
  if (from === 2) {
    reject(error);
  } else {
    scopes[from as 0 | 1].run((owners[from] as RejectionOwner[])[pick(3)], () => reject(error));
  }
}

const rounds = 400;
for (let round = 0; round < rounds; round++) {
  for (let left = 1 + pick(8); left > 0; left--) {
    fire();
  }
  if (random() < 0.3) {
    setImmediate(fire);
  }
  if (random() < 0.3) {
    setTimeout(fire, 0);
  }
  if (random() < 0.5) {
    await new Promise((resolve) => (random() < 0.5 ? setImmediate(resolve) : setTimeout(resolve, 1)));
  }
  if (random() < 0.2) {
    const other = openRejectionScope();
    if (random() < 0.5) {
      other.close();
    } else {
      setImmediate(() => other.close());
    }
  }
  if (round === rounds / 2) {
    // The second worker stops; the first one's handling must not change.
    scopes[1].close();
  }
}
await new Promise((resolve) => setTimeout(resolve, 50));

const wrong = [...expected].filter(([id, by]) => seen.get(id)?.join() !== by).map(([id, by]) => `${id}: expected ${by}, got ${seen.get(id)?.join() ?? 'nothing'}`);
scopes[0].close();
const listeners = process.listenerCount('unhandledRejection') + process.listenerCount('uncaughtExceptionMonitor');
console.log(JSON.stringify({ total: expected.size, wrong, listeners }));
