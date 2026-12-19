// Runs Jest with ES module support and --detectOpenHandles, and fails if
// Jest reports any open handle or a test that kept running after the suite.
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const jest = fileURLToPath(new URL('./node_modules/jest/bin/jest.js', import.meta.url));
const run = spawnSync(process.execPath, ['--experimental-vm-modules', '--no-warnings', jest, '--ci', '--runInBand', '--detectOpenHandles'], {
  encoding: 'utf8',
  // A handle left open keeps Jest from exiting; the timeout turns that into a failure.
  timeout: 60_000,
});
process.stdout.write(run.stdout);
process.stderr.write(run.stderr);
const output = `${run.stdout}\n${run.stderr}`;
if (run.status !== 0) {
  throw new Error(`jest exited with ${run.status ?? `${run.signal} (still running after 60 s: an open handle?)`}`);
}
for (const problem of [/open handle/i, /did not exit one second after/i, /Cannot log after tests are done/i]) {
  if (problem.test(output)) {
    throw new Error(`jest reported ${problem}`);
  }
}
console.log('jest: passed with no open handles');
