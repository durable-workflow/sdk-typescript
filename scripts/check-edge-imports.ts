// Checks that the Edge-safe entry points of a built package reach no Node.js
// built-in, transitively.
//
//   node scripts/check-edge-imports.ts [package-directory]
//
// The package directory defaults to this repository (run `npm run build`
// first); CI also points it at the unpacked `npm pack` tarball. For every
// subpath in the package's `exports` map, the target under each Edge
// condition (`edge-light`, `workerd`, `browser`) is the start of a walk over
// the emitted module graph. Every file reached must:
//
// - import only relative paths that resolve to files inside the package, so
//   no `node:*` module, no bare built-in such as `fs`, and no dependency;
// - load nothing dynamically (`import()` or `require()`), so the static walk
//   sees the whole graph;
// - use no Node.js-only global (`process`, `Buffer`, `require`, `module`,
//   `__dirname`, `__filename`, `global`) and no top-level `await`.
//
// Specifiers come from the TypeScript parser, so comments and strings that
// merely mention `node:` do not count and multi-line exports are not missed.

import { existsSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

import ts from 'typescript';

import { compareCodeUnits, confineToRepo } from './repo.ts';

export const EDGE_CONDITIONS = ['edge-light', 'workerd', 'browser'] as const;

const NODE_GLOBALS = new Set(['process', 'Buffer', 'require', 'module', '__dirname', '__filename', 'global']);

export interface EdgeReport {
  /** Each entry checked, as `subpath (condition) -> file`. */
  readonly entries: string[];
  /** Files reached from at least one entry, relative to the package. */
  readonly files: string[];
  /** The files each subpath reaches, relative to the package. */
  readonly reached: Record<string, string[]>;
  /** Problems found; empty when the package is Edge-safe. */
  readonly problems: string[];
}

function isFile(path: string): boolean {
  return existsSync(path) && statSync(path).isFile();
}

function isInside(root: string, path: string): boolean {
  const rel = relative(root, path);
  return rel !== '' && !rel.startsWith('..') && !rel.startsWith(sep) && !rel.includes(`..${sep}`);
}

function freeIdentifierUses(file: ts.SourceFile): string[] {
  const found: string[] = [];
  const visit = (node: ts.Node): void => {
    if (ts.isIdentifier(node) && NODE_GLOBALS.has(node.text)) {
      const parent = node.parent;
      const isMemberName =
        (ts.isPropertyAccessExpression(parent) && parent.name === node) ||
        (ts.isPropertyAssignment(parent) && parent.name === node) ||
        (ts.isPropertyDeclaration(parent) && parent.name === node) ||
        (ts.isPropertySignature(parent) && parent.name === node) ||
        (ts.isMethodDeclaration(parent) && parent.name === node) ||
        (ts.isMethodSignature(parent) && parent.name === node) ||
        (ts.isGetAccessorDeclaration(parent) && parent.name === node) ||
        (ts.isSetAccessorDeclaration(parent) && parent.name === node) ||
        (ts.isBindingElement(parent) && parent.propertyName === node) ||
        ts.isQualifiedName(parent) ||
        ts.isImportSpecifier(parent) ||
        ts.isExportSpecifier(parent);
      const isDeclaration =
        (ts.isVariableDeclaration(parent) && parent.name === node) ||
        (ts.isParameter(parent) && parent.name === node) ||
        (ts.isFunctionDeclaration(parent) && parent.name === node) ||
        (ts.isBindingElement(parent) && parent.name === node);
      if (!isMemberName && !isDeclaration) {
        const { line } = file.getLineAndCharacterOfPosition(node.getStart(file));
        found.push(`${node.text} at line ${line + 1}`);
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(file);
  return found;
}

function topLevelAwaits(file: ts.SourceFile): number[] {
  const lines: number[] = [];
  const visit = (node: ts.Node): void => {
    if (ts.isFunctionLike(node) || ts.isClassStaticBlockDeclaration(node)) {
      return;
    }
    if (ts.isAwaitExpression(node) || (ts.isForOfStatement(node) && node.awaitModifier !== undefined)) {
      lines.push(file.getLineAndCharacterOfPosition(node.getStart(file)).line + 1);
    }
    ts.forEachChild(node, visit);
  };
  visit(file);
  return lines;
}

/** Walks the module graph from `entries` (absolute paths) inside `root`. */
export function walkGraph(root: string, entries: readonly string[]): { files: string[]; problems: string[] } {
  const seen = new Set<string>();
  const problems: string[] = [];
  const queue = [...entries];
  while (queue.length > 0) {
    const file = queue.shift() as string;
    if (seen.has(file)) {
      continue;
    }
    seen.add(file);
    const name = relative(root, file);
    if (!isInside(root, file) || !isFile(file)) {
      problems.push(`${name}: not a file inside the package`);
      continue;
    }
    const text = readFileSync(file, 'utf8');
    const info = ts.preProcessFile(text, true, true);
    const parsed = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
    for (const imported of info.importedFiles) {
      const specifier = imported.fileName;
      if (!specifier.startsWith('./') && !specifier.startsWith('../')) {
        problems.push(`${name}: imports ${JSON.stringify(specifier)}, which is not a file of this package`);
        continue;
      }
      const target = resolve(dirname(file), specifier);
      if (!isInside(root, target) || !isFile(target)) {
        problems.push(`${name}: imports ${JSON.stringify(specifier)}, which does not resolve to a file inside the package`);
        continue;
      }
      queue.push(target);
    }
    const visitDynamic = (node: ts.Node): void => {
      if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword) {
        problems.push(`${name}: dynamic import() at line ${parsed.getLineAndCharacterOfPosition(node.getStart(parsed)).line + 1}`);
      }
      ts.forEachChild(node, visitDynamic);
    };
    visitDynamic(parsed);
    for (const use of freeIdentifierUses(parsed)) {
      problems.push(`${name}: uses the Node.js global ${use}`);
    }
    for (const line of topLevelAwaits(parsed)) {
      problems.push(`${name}: top-level await at line ${line}`);
    }
  }
  return { files: [...seen].map((file) => relative(root, file)).sort(compareCodeUnits), problems };
}

type ExportTarget = string | null | { [condition: string]: ExportTarget } | ExportTarget[];

function resolveCondition(target: ExportTarget, condition: string): string | undefined {
  if (typeof target === 'string') {
    return target;
  }
  if (target === null) {
    return undefined;
  }
  if (Array.isArray(target)) {
    for (const item of target) {
      const found = resolveCondition(item, condition);
      if (found !== undefined) {
        return found;
      }
    }
    return undefined;
  }
  for (const [key, value] of Object.entries(target)) {
    // `types` names declarations, never runtime code.
    if (key === condition || key === 'import' || key === 'default') {
      const found = resolveCondition(value, condition);
      if (found !== undefined) {
        return found;
      }
    }
  }
  return undefined;
}

/** Checks every `exports` subpath of the package in `directory`. */
export function checkPackage(directory: string): EdgeReport {
  const root = resolve(directory);
  const manifest = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')) as { exports?: Record<string, ExportTarget> };
  const problems: string[] = [];
  const entries: string[] = [];
  const files = new Set<string>();
  const reached: Record<string, string[]> = {};
  const exportsMap = manifest.exports ?? {};
  const subpaths = Object.keys(exportsMap).filter((subpath) => !subpath.endsWith('.json'));
  if (subpaths.length === 0) {
    problems.push('package.json has no exports to check');
  }
  for (const subpath of subpaths) {
    const target = exportsMap[subpath] as ExportTarget;
    if (typeof target !== 'object' || target === null || Array.isArray(target)) {
      problems.push(`${subpath}: needs a conditions object with ${EDGE_CONDITIONS.join(', ')}`);
      continue;
    }
    for (const condition of EDGE_CONDITIONS) {
      if (!(condition in target)) {
        problems.push(`${subpath}: has no ${condition} condition`);
      }
      const file = resolveCondition(target, condition);
      if (file === undefined || !file.endsWith('.js')) {
        problems.push(`${subpath} (${condition}): resolves to ${String(file)}, not a .js file`);
        continue;
      }
      entries.push(`${subpath} (${condition}) -> ${file}`);
      const walk = walkGraph(root, [resolve(root, file)]);
      for (const file of walk.files) {
        files.add(file);
      }
      reached[subpath] = [...new Set([...(reached[subpath] ?? []), ...walk.files])].sort(compareCodeUnits);
      for (const problem of walk.problems) {
        problems.push(`${subpath} (${condition}): ${problem}`);
      }
    }
  }
  return { entries, files: [...files].sort(compareCodeUnits), reached, problems: [...new Set(problems)] };
}

if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const directory = confineToRepo(process.argv[2] ?? join(dirname(fileURLToPath(import.meta.url)), '..'));
  const report = checkPackage(directory);
  for (const entry of report.entries) {
    console.log(`entry ${entry}`);
  }
  for (const [subpath, files] of Object.entries(report.reached)) {
    console.log(`${subpath} reaches ${files.length} files`);
  }
  // The client bundles without the worker and the replay engine.
  const client = report.reached['./client'] ?? [];
  for (const file of client) {
    if (file.split(sep).includes('worker') || file.endsWith(join('workflow', 'engine.js'))) {
      report.problems.push(`./client reaches ${file}`);
    }
  }
  console.log(`${report.files.length} files reached from ${report.entries.length} Edge entries`);
  if (report.problems.length > 0) {
    for (const problem of report.problems) {
      console.error(`error: ${problem}`);
    }
    process.exitCode = 1;
  } else {
    console.log('no node: imports, bare imports, dynamic loads, Node.js globals or top-level await');
  }
}
