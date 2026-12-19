// Serves the production build with `next start` and calls the page and both
// routes. `npm run build` must already have passed; its log is checked for
// module and Edge Runtime problems here too.
import { spawn } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

for (const file of ['build.log']) {
  const log = readFileSync(file, 'utf8');
  for (const problem of [/Node\.js API/i, /Node\.js module/i, /not supported in the Edge Runtime/i, /Module not found/i, /Critical dependency/i, /node:/, /Failed to compile/i]) {
    if (problem.test(log)) {
      throw new Error(`${file} reports ${problem}:\n${log}`);
    }
  }
  console.log(`next: ${file} is clean`);
}

// The SDK client is in the minified browser bundle, which loads no node:
// module, and in the Edge bundle. (Next.js's own Edge runtime glue loads the
// node: modules the Edge Runtime provides, so only the browser bundle is
// scanned; the Edge route running below is the Edge check.)
function chunks(directory) {
  return readdirSync(directory, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile() && entry.name.endsWith('.js'))
    .map((entry) => join(entry.parentPath, entry.name));
}
const marker = 'X-Durable-Workflow-Control-Plane-Version';
for (const [label, directory] of [
  ['browser', '.next/static'],
  ['edge', '.next/server/edge'],
]) {
  const files = chunks(directory);
  const withSdk = files.filter((file) => readFileSync(file, 'utf8').includes(marker));
  if (withSdk.length === 0) {
    throw new Error(`no ${label} chunk contains the SDK client`);
  }
  if (label === 'browser') {
    for (const file of files) {
      if (/["'`]node:[a-z]/.test(readFileSync(file, 'utf8'))) {
        throw new Error(`${label} chunk ${file} refers to a node: module`);
      }
    }
    for (const file of withSdk) {
      const text = readFileSync(file, 'utf8');
      if (text.length / text.split('\n').length < 1000) {
        throw new Error(`${file} does not look minified`);
      }
    }
  }
  console.log(`next: the ${label} bundle holds the SDK client in ${withSdk.length} chunk(s)`);
}

const port = 3210;
const server = spawn(process.execPath, ['node_modules/next/dist/bin/next', 'start', '-p', String(port), '-H', '127.0.0.1'], {
  stdio: ['ignore', 'inherit', 'inherit'],
  env: { ...process.env, NEXT_TELEMETRY_DISABLED: '1' },
});

async function get(path) {
  const deadline = Date.now() + 30_000;
  for (;;) {
    try {
      const response = await fetch(`http://127.0.0.1:${port}${path}`);
      return { status: response.status, text: await response.text() };
    } catch (error) {
      if (Date.now() > deadline) {
        throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
}

const expected = (runtime) => ({
  runtime,
  roundTrip: { id: 42, tags: ['a'] },
  code: 'unsupported_value_type',
  runId: 'run-next',
  result: { greeting: 'hello ada' },
});

try {
  const page = await get('/');
  if (page.status !== 200 || !page.text.includes('on the server') || !page.text.includes('function next.greeter')) {
    throw new Error(`page: ${page.status} ${page.text.slice(0, 500)}`);
  }
  for (const runtime of ['edge', 'nodejs']) {
    const route = runtime === 'edge' ? '/api/edge' : '/api/node';
    const answer = await get(route);
    if (answer.status !== 200 || answer.text !== JSON.stringify(expected(runtime))) {
      throw new Error(`${route}: ${answer.status} ${answer.text}`);
    }
    console.log(`next ${route}: ${answer.text}`);
  }
  console.log('next: production build served the page, the Node.js route and the Edge route');
} finally {
  server.kill('SIGTERM');
}
