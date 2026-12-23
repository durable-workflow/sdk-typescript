// The Edge import check (scripts/check-edge-imports.ts) over the sources, and
// negative controls that show it catches each way a Node.js dependency can
// slip into an Edge bundle. CI also runs it over the built package and the
// unpacked tarball.

import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { after, describe, test } from 'node:test';

import { checkPackage, EDGE_CONDITIONS, walkGraph } from '../scripts/check-edge-imports.ts';

const root = join(import.meta.dirname, '..');
const manifest = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')) as {
  exports: Record<string, string | Record<string, string>>;
  files: string[];
};

describe('the exports map', () => {
  test('has the root and the client, worker, workflow and testing subpaths', () => {
    assert.deepEqual(Object.keys(manifest.exports), ['.', './client', './worker', './workflow', './testing', './package.json']);
  });

  test('gives every entry types first, the Edge conditions, node and default, all built from src', () => {
    for (const [subpath, target] of Object.entries(manifest.exports)) {
      if (subpath === './package.json') {
        continue;
      }
      assert.equal(typeof target, 'object', subpath);
      const conditions = target as Record<string, string>;
      assert.deepEqual(Object.keys(conditions), ['types', ...EDGE_CONDITIONS, 'node', 'default'], subpath);
      const js = conditions['default'] as string;
      assert.match(js, /^\.\/dist\/.*index\.js$/);
      for (const condition of [...EDGE_CONDITIONS, 'node']) {
        assert.equal(conditions[condition], js, `${subpath} ${condition}`);
      }
      assert.equal(conditions['types'], js.replace(/\.js$/, '.d.ts'));
      const source = js.replace(/^\.\/dist\//, 'src/').replace(/\.js$/, '.ts');
      assert.ok(readFileSync(join(root, source), 'utf8').length > 0, `${subpath} is built from ${source}`);
    }
  });

  test('ships only the build, its sources and the changelog', () => {
    assert.deepEqual(manifest.files, ['dist', 'src', 'CHANGELOG.md']);
  });
});

describe('the sources behind each entry', () => {
  const entries = Object.values(manifest.exports)
    .filter((target): target is Record<string, string> => typeof target === 'object')
    .map((target) => join(root, (target['default'] as string).replace(/^\.\/dist\//, 'src/').replace(/\.js$/, '.ts')));

  test('reach no node: module, dependency, dynamic load, Node.js global or top-level await', () => {
    const { files, problems } = walkGraph(root, entries);
    assert.deepEqual(problems, []);
    assert.ok(files.includes(join('src', 'client', 'client.ts')));
    assert.ok(files.includes(join('src', 'workflow', 'engine.ts')));
  });

});

describe('negative controls', () => {
  const scratch = mkdtempSync(join(tmpdir(), 'dw-edge-'));
  after(() => rmSync(scratch, { recursive: true, force: true }));
  let count = 0;

  function fixture(files: Record<string, string>, exportsMap?: unknown): string {
    const directory = join(scratch, `pkg-${count++}`);
    const pkg = {
      name: 'fixture',
      type: 'module',
      exports: exportsMap ?? {
        '.': { types: './index.d.ts', 'edge-light': './index.js', workerd: './index.js', browser: './index.js', default: './index.js' },
      },
    };
    mkdirSync(directory, { recursive: true });
    writeFileSync(join(directory, 'package.json'), JSON.stringify(pkg));
    for (const [name, text] of Object.entries(files)) {
      mkdirSync(dirname(join(directory, name)), { recursive: true });
      writeFileSync(join(directory, name), text);
    }
    return directory;
  }

  function problems(files: Record<string, string>, exportsMap?: unknown): string {
    return checkPackage(fixture(files, exportsMap)).problems.join('\n');
  }

  test('a clean package passes, and comments or strings that mention node: do not count', () => {
    const report = checkPackage(
      fixture({
        'index.js': "// import { readFile } from 'node:fs';\nexport { a } from './a.js';\nexport const hint = \"import 'node:fs'\";\n",
        'a.js': 'export const a = globalThis.process?.env ?? {};\nexport const o = { process: 1, Buffer: 2 };\n',
      }),
    );
    assert.deepEqual(report.problems, []);
    assert.deepEqual(report.files, ['a.js', 'index.js']);
  });

  test('a node: import two modules deep', () => {
    assert.match(problems({ 'index.js': "export * from './a.js';\n", 'a.js': "import './b.js';\n", 'b.js': "import { readFile } from 'node:fs';\n" }), /b\.js: imports "node:fs"/);
  });

  test('a multi-line re-export of a built-in without the node: prefix', () => {
    assert.match(problems({ 'index.js': "export {\n  createHash,\n} from\n  'crypto';\n" }), /imports "crypto"/);
  });

  test('a dependency', () => {
    assert.match(problems({ 'index.js': "export { z } from 'zod';\n" }), /imports "zod"/);
  });

  test('dynamic loading', () => {
    const found = problems({ 'index.js': "export const load = () => import('./a.js');\nexport const fs = () => require('fs');\n", 'a.js': '' });
    assert.match(found, /dynamic import\(\) at line 1/);
    assert.match(found, /imports "fs"/);
    assert.match(found, /Node\.js global require at line 2/);
  });

  test('Node.js globals', () => {
    const found = problems({ 'index.js': 'export const env = process.env;\nexport const b = Buffer.from("");\nexport const d = __dirname;\n' });
    assert.match(found, /global process at line 1/);
    assert.match(found, /global Buffer at line 2/);
    assert.match(found, /global __dirname at line 3/);
  });

  test('top-level await, but not await inside functions', () => {
    const found = problems({ 'index.js': 'export const f = async () => { await 1; };\nawait Promise.resolve();\nfor await (const x of []) {}\n' });
    assert.match(found, /top-level await at line 2/);
    assert.match(found, /top-level await at line 3/);
    assert.doesNotMatch(found, /line 1/);
  });

  test('an import that leaves the package or does not exist', () => {
    const found = problems({ 'index.js': "import '../outside.js';\nimport './missing.js';\n" });
    assert.match(found, /"\.\.\/outside\.js", which does not resolve/);
    assert.match(found, /"\.\/missing\.js", which does not resolve/);
  });

  test('an entry without the Edge conditions', () => {
    const found = problems({ 'index.js': '' }, { '.': './index.js', './client': { node: './index.js', default: './index.js' } });
    assert.match(found, /\.: needs a conditions object/);
    for (const condition of EDGE_CONDITIONS) {
      assert.match(found, new RegExp(`\\./client: has no ${condition} condition`));
    }
  });
});
