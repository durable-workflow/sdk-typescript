// Follows the README's "Quickstart" section literally: every command runs as it
// is written there, every file has the content shown there, and the output has
// the lines shown there. Then, in the same project, it runs the worker and the
// client of the landing page (site/snippets) in two terminals.
//
//   test/consumers/pack.sh
//   node test/consumers/quickstart/run.ts [node image] [README]
//
// The project is made in a clean Node.js container. The Server runs on this
// machine, on port 8080 as the README says. The only thing arranged behind the
// README's back is where `npm install @durable-workflow/sdk` gets the package:
// from a registry in this process that serves the packed tarball.

import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = dirname(fileURLToPath(import.meta.url));
const IMAGE = process.argv[2] ?? 'node:22.18.0-slim';
const README = process.argv[3] ?? join(HERE, '../../../README.md');
const PROJECT = `general-readme-quickstart-${process.pid}`;

interface Block {
  language: string;
  text: string;
  /** For a file, the name in the sentence before it. */
  file: string | null;
}

/** The code blocks of the section, in order. */
function blocks(readme: string): Block[] {
  const start = readme.indexOf('\n## Quickstart\n');
  const section = readme.slice(start, readme.indexOf('\n## ', start + 1));
  const found: Block[] = [];
  // Prose and code blocks take turns between the fences.
  let before = '';
  section.split('\n```').forEach((part, index) => {
    if (index % 2 === 0) {
      before = part.trimEnd().split('\n\n').at(-1) ?? '';
      return;
    }
    const end = part.indexOf('\n');
    const language = part.slice(0, end);
    const file = language === 'ts' ? (/`([\w.]+\.ts)`/.exec(before)?.[1] ?? null) : null;
    const text = `${part.slice(end + 1)}\n`;
    if (language === 'ts' && file === null) {
      throw new Error(`the README names no file for this block:\n${text}`);
    }
    found.push({ language, text, file });
  });
  return found;
}

/** Runs a command and returns its output. The registry answers meanwhile, so this doesn't block. */
async function run(command: string, args: string[], input = ''): Promise<string> {
  const child = spawn(command, args, { timeout: 120_000 });
  let output = '';
  for (const stream of [child.stdout, child.stderr]) {
    stream.on('data', (data) => {
      output += data;
      process.stdout.write(data);
    });
  }
  child.stdin.end(input);
  const code = await new Promise((resolve, reject) => child.once('error', reject).once('close', resolve));
  if (code !== 0) {
    throw new Error(`failed (exit code ${code}): ${args.at(-1)}`);
  }
  return output;
}

/** Runs a command in the container, in the directory the last one ended in. */
const terminal = (command: string): string[] => ['exec', '-i', PROJECT, 'bash', '-c', `cd "$(cat /tmp/cwd)"\nset -e\n${command}\npwd > /tmp/cwd`];

function expect(output: string, pattern: RegExp): void {
  if (!pattern.test(output)) {
    throw new Error(`the output doesn't match ${pattern}`);
  }
}

/** Starts the worker in one terminal and the client in another, then stops the worker as Ctrl+C does. */
async function twoTerminals(workerCommand: string, clientCommand: string): Promise<void> {
  const worker = spawn('docker', terminal(`echo $$ > /tmp/worker\nexec env ${workerCommand}`)); // NOSONAR: a CI script uses the docker of its machine
  let printed = '';
  worker.stdout.on('data', (data) => (printed += data));
  worker.stderr.on('data', (data) => (printed += data));
  const ended = new Promise<number | null>((resolve) => worker.once('exit', resolve));
  try {
    expect(await run('docker', terminal(clientCommand)), /^receipt-order-\w+-1999$/m);
  } finally {
    await run('docker', terminal('kill -INT "$(cat /tmp/worker)"'));
    const code = await ended;
    process.stdout.write(printed);
    if (code !== 0) {
      process.exitCode = 1;
      process.stderr.write(`the worker ended with exit code ${code}\n`);
    }
  }
  expect(printed, /worker registered/);
}

const tarball = readFileSync(join(HERE, '../.pack/durable-workflow-sdk.tgz'));
const manifest = JSON.parse(await run('tar', ['-xOzf', join(HERE, '../.pack/durable-workflow-sdk.tgz'), 'package/package.json'])) as { name: string; version: string };
const registry = createServer((request, response) => {
  if (request.url?.endsWith('.tgz') === true) {
    response.end(tarball);
    return;
  }
  const dist = { tarball: `http://${request.headers.host}/sdk.tgz`, integrity: `sha512-${createHash('sha512').update(tarball).digest('base64')}` };
  response.setHeader('content-type', 'application/json');
  response.end(JSON.stringify({ name: manifest.name, 'dist-tags': { latest: manifest.version }, versions: { [manifest.version]: { ...manifest, dist } } }));
});
await new Promise<void>((resolve) => registry.listen(0, '127.0.0.1', resolve));
const { port } = registry.address() as AddressInfo;

let cleanUp: string | null = null;
try {
  const user = `${process.getuid?.() ?? 1000}:${process.getgid?.() ?? 1000}`;
  await run('docker', ['run', '-d', '--rm', '--memory', '4g', '--name', PROJECT, '--network', 'host', '--user', user, '-e', 'HOME=/tmp', IMAGE, 'sleep', '600']);
  await run('docker', ['exec', PROJECT, 'bash', '-c', `mkdir /tmp/empty && echo /tmp/empty > /tmp/cwd && echo '@durable-workflow:registry=http://127.0.0.1:${port}/' > /tmp/.npmrc && node --version`]);
  const all = blocks(readFileSync(README, 'utf8'));
  // The block that starts the Server removes an old container too, but not its data.
  cleanUp = all.find(({ text }) => text.includes('docker volume rm'))?.text ?? null;
  if (cleanUp === null) {
    throw new Error("the README's quickstart no longer says how to remove the Server and its data");
  }
  const done: string[] = [];
  let printed = '';
  for (const { language, text, file } of all) {
    if (text === cleanUp) {
      continue;
    }
    if (language === 'text') {
      for (const line of text.trimEnd().split('\n')) {
        const parts = line.split('…').map((part) => part.replaceAll(/[$()*+.?[\\\]^{|}]/g, '\\$&'));
        expect(printed, new RegExp(`^${parts.join('.+')}$`, 'm'));
      }
      done.push('the output');
      continue;
    }
    if (file !== null) {
      console.log(`\n### ${file}`);
      await run('docker', ['exec', '-i', PROJECT, 'bash', '-c', `cat > "$(cat /tmp/cwd)/${file}"`], text);
      done.push(file);
      continue;
    }
    console.log(`\n$ ${text.trimEnd()}`);
    const [first = ''] = text.split('\n');
    if (text.includes('docker run')) {
      expect(await run('bash', ['-e', '-c', text]), /^The Server is ready\.$/m);
    } else {
      printed = await run('docker', terminal(text));
    }
    done.push(first);
  }
  for (const step of ['main.ts', 'node main.ts', 'the output']) {
    if (!done.includes(step)) {
      throw new Error(`the README's quickstart no longer has the step "${step}"`);
    }
  }
  console.log('\nThe README quickstart works as written.\n');

  for (const file of ['workflows.ts', 'worker.ts', 'client.ts']) {
    await run('docker', ['exec', '-i', PROJECT, 'bash', '-c', `cat > "$(cat /tmp/cwd)/${file}"`], readFileSync(join(HERE, '../../../site/snippets', file), 'utf8'));
  }
  await twoTerminals('DW_WORKER_TOKEN=dev-token node worker.ts', 'DW_OPERATOR_TOKEN=dev-token node client.ts');
  console.log("\nThe landing page's worker and client work as written.");
} finally {
  if (cleanUp !== null) {
    await run('bash', ['-c', cleanUp]).catch((error: unknown) => console.error(error));
  }
  await run('docker', ['rm', '-f', PROJECT]).catch((error: unknown) => console.error(error));
  registry.close();
}
