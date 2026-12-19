// Runs every rejection workload with no rejection listeners installed. Under
// Node's default --unhandled-rejections=throw, one unhandled rejection ends
// the process with a non-zero exit code.

import { runRejectionCases } from '../rejection-cases.ts';

const iterations = Number(process.argv[2] ?? 100);
const summary = await runRejectionCases(iterations);
await new Promise((resolve) => setImmediate(resolve));
console.log(JSON.stringify({ ...summary, node: process.version, execArgv: process.execArgv }));
