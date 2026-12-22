// Assembles https://typescript.durable-workflow.com/ from the TypeDoc API
// reference and the hand-written landing page, and applies the shared Durable
// Workflow identity (header, footer, styles and analytics) to every page.
//
//   npm run docs                      # TypeDoc into site/build/api, then this script
//   node scripts/build-site.ts [out]  # this step alone; out defaults to site/build
//
// The landing page (site/index.html) and site/404.html mark where the shared
// chrome goes with `<!-- dw:header -->` and `<!-- dw:footer -->`, and where each
// quickstart file goes with `<!-- dw:snippet name.ts -->`. The example beside the
// headline is an excerpt of such a file, `<!-- dw:snippet name.ts#homepage -->`,
// which the project's homepage shows too. The snippets live in
// site/snippets/, where `npm run typecheck` checks them against the SDK.
// TypeDoc pages get the header after `<body>` and the footer before `</body>`.
// Each applied region is wrapped in start/end markers, so a second run
// replaces it instead of adding another copy.
//
// When CLOUDFLARE_WEB_ANALYTICS_TOKEN is set, it replaces the analytics
// runtime's placeholder; `--require-analytics-token` makes a missing or
// malformed token an error, for the deployed build.

import { createHash } from 'node:crypto';
import { cpSync, existsSync, lstatSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import { SDK_VERSION } from '../src/version.ts';
import { compareCodeUnits, confineToRepo } from './repo.ts';

const SITE = join(dirname(fileURLToPath(import.meta.url)), '..', 'site');

/** The shared chrome every page receives. */
export interface Chrome {
  readonly header: string;
  readonly footer: string;
  readonly head: string;
}

/** The stylesheet, scripts and icon each page loads, in `<head>`. */
export const HEAD = [
  '<link rel="icon" type="image/svg+xml" href="/assets/logo.svg">',
  '<link rel="stylesheet" href="/assets/layout.css">',
  '<script type="module" src="/assets/site.js"></script>',
  '<script type="module" src="/analytics/analytics.js"></script>',
].join('\n');

export function region(name: string, content: string): string {
  return `<!-- dw:${name}:start -->\n${content.trim()}\n<!-- dw:${name}:end -->`;
}

/** Loads the header and footer partials from site/. */
export function loadChrome(site: string = SITE): Chrome {
  return {
    header: region('header', readFileSync(join(site, 'header.html'), 'utf8')),
    footer: region('footer', readFileSync(join(site, 'footer.html'), 'utf8')),
    head: region('head', HEAD),
  };
}

function escapeHtml(text: string): string {
  return text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
}

function replaceOnce(html: string, pattern: RegExp, replacement: (match: string) => string, what: string): string {
  const matches = html.match(new RegExp(pattern.source, pattern.flags.includes('g') ? pattern.flags : `${pattern.flags}g`));
  if (matches === null || matches.length !== 1) {
    throw new Error(`expected exactly one ${what}, found ${matches?.length ?? 0}`);
  }
  return html.replace(pattern, replacement);
}

/** Puts `value` in place of an existing region, a source marker or an anchor. */
function placeRegion(html: string, name: string, value: string, anchor: RegExp, insert: (match: string) => string): string {
  const existing = new RegExp(`<!-- dw:${name}:start -->[\\s\\S]*?<!-- dw:${name}:end -->`);
  if (existing.test(html)) return replaceOnce(html, existing, () => value, `${name} region`);
  const marker = `<!-- dw:${name} -->`;
  if (html.includes(marker)) return replaceOnce(html, new RegExp(marker), () => value, `${name} marker`);
  return replaceOnce(html, anchor, insert, `${name} anchor`);
}

/** Which kind of page an HTML file is: hand-written, generated or unknown. */
export function pageKind(html: string): 'landing' | 'reference' | null {
  if (html.includes('<!-- dw:header')) return 'landing';
  if (html.includes('class="tsd-page-toolbar"')) return 'reference';
  return null;
}

/** A snippet's excerpts between the lines `// homepage:start` and `// homepage:end`, or the whole file without those lines. */
export function snippetText(source: string, homepage: boolean): string {
  const lines = source.trimEnd().split('\n');
  if (!homepage) return lines.filter((line) => !/^\/\/ homepage:(start|end)$/.test(line)).join('\n');
  const excerpts = source.split('// homepage:start\n').slice(1).map((part) => part.split('// homepage:end\n'));
  if (excerpts.length === 0 || excerpts.some((part) => part.length !== 2)) throw new Error('the homepage:start and homepage:end lines of a snippet must come in pairs');
  return excerpts.map(([text = '']) => text.trimEnd()).join('\n\n');
}

/**
 * Fills each `<!-- dw:snippet name.ts -->` marker with the escaped snippet
 * file, and `<!-- dw:snippet name.ts#homepage -->` with its homepage excerpt.
 */
export function fillSnippets(html: string, snippets: string): string {
  return html.replace(/<!-- dw:snippet ([\w.-]+\.ts)(#homepage)? -->/g, (_, name: string, homepage?: string) => {
    const path = join(snippets, name);
    if (!existsSync(path)) throw new Error(`missing snippet ${name}`);
    const text = escapeHtml(snippetText(readFileSync(path, 'utf8'), homepage !== undefined));
    return text.replaceAll(/(^ *|; |, )(\/\/.*)$|('[^'\n]*')/gm, (_match, before: string | undefined, comment: string | undefined, literal: string | undefined) =>
      comment === undefined ? `<span class="dw-string">${literal}</span>` : `${before}<span class="dw-comment">${comment}</span>`,
    );
  });
}

/** Puts the package's version in place of `<!-- dw:version -->`. */
export function fillVersion(html: string, version: string): string {
  return html.replaceAll('<!-- dw:version -->', escapeHtml(version));
}

/** Applies the shared chrome to one page. Idempotent. */
export function applyChrome(html: string, chrome: Chrome): string {
  const kind = pageKind(html);
  if (kind === null) throw new Error('not a portal page');
  let result = placeRegion(html, 'head', chrome.head, /<\/head>/, (end) => `${chrome.head}\n${end}`);
  result = placeRegion(result, 'header', chrome.header, /<body\b[^>]*>/, (body) => `${body}\n${chrome.header}`);
  result = placeRegion(result, 'footer', chrome.footer, /<\/body>/, (end) => `${chrome.footer}\n${end}`);
  if (kind === 'reference') {
    result = result.replace(/<body\b([^>]*)>/, (body, attributes: string) => {
      if (/\bclass="[^"]*\bdw-reference\b/.test(attributes)) return body;
      if (/\bclass="/.test(attributes)) return body.replace(/\bclass="/, 'class="dw-reference ');
      return `<body class="dw-reference"${attributes}>`;
    });
    // The skip link targets the generated content column.
    if (!result.includes('id="main-content"')) {
      result = replaceOnce(result, /<div class="col-content">/, () => '<div class="col-content" id="main-content">', 'content column');
    }
  }
  return result;
}

function htmlFiles(directory: string): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isSymbolicLink()) throw new Error(`${path}: the site must hold regular files only`);
    if (entry.isDirectory()) files.push(...htmlFiles(path));
    else if (entry.name.endsWith('.html')) files.push(path);
  }
  return files.sort(compareCodeUnits);
}

/** Replaces the analytics placeholder with the site token, when one is given. */
export function configureAnalytics(out: string, token: string | undefined, required: boolean): boolean {
  const path = join(out, 'analytics', 'analytics.js');
  if (token === undefined || token === '') {
    if (required) throw new Error('CLOUDFLARE_WEB_ANALYTICS_TOKEN must be set for the deployed site');
    return false;
  }
  if (!/^[a-f0-9]{32}$/.test(token)) throw new Error('CLOUDFLARE_WEB_ANALYTICS_TOKEN must be a 32-character site token');
  const runtime = readFileSync(path, 'utf8');
  if (!runtime.includes('__CLOUDFLARE_WEB_ANALYTICS_TOKEN__')) throw new Error('analytics runtime has no token placeholder');
  writeFileSync(path, runtime.replace('__CLOUDFLARE_WEB_ANALYTICS_TOKEN__', token));
  return true;
}

/**
 * Adds `?v=` and the start of the file's hash to each address of the site's own
 * stylesheets and scripts. Browsers and the CDN keep those files for hours, so
 * without it a new page would be shown with the old styles.
 */
export function versionAssets(text: string, out: string): string {
  return text.replaceAll(/(["'])(\/(?:assets|analytics)\/[\w.-]+\.(?:css|js))(?:\?v=[0-9a-f]+)?\1/g, (_match, quote: string, path: string) => {
    const hash = createHash('sha256').update(readFileSync(join(out, path))).digest('hex').slice(0, 10);
    return `${quote}${path}?v=${hash}${quote}`;
  });
}

/** Copies the landing page and assets next to the API reference and applies the chrome. */
export function buildSite(out: string, options: { site?: string; token?: string | undefined; requireToken?: boolean } = {}): number {
  const site = options.site ?? SITE;
  if (!existsSync(join(out, 'api', 'index.html'))) throw new Error(`${out}/api/index.html is missing: run TypeDoc first`);
  for (const name of ['assets', 'analytics']) {
    rmSync(join(out, name), { recursive: true, force: true });
    cpSync(join(site, name), join(out, name), { recursive: true });
  }
  for (const name of ['index.html', '404.html']) {
    writeFileSync(join(out, name), fillVersion(fillSnippets(readFileSync(join(site, name), 'utf8'), join(site, 'snippets')), SDK_VERSION));
  }
  configureAnalytics(out, options.token, options.requireToken ?? false);

  // First the stylesheet's own import, because it's part of the stylesheet's hash.
  const stylesheet = join(out, 'assets', 'layout.css');
  writeFileSync(stylesheet, versionAssets(readFileSync(stylesheet, 'utf8'), out));

  const chrome = loadChrome(site);
  const pages = htmlFiles(out);
  // Render everything before writing anything, so a bad page leaves the site untouched.
  const rendered = pages.map((path) => {
    if (lstatSync(path).isSymbolicLink()) throw new Error(`${path}: the site must hold regular files only`);
    try {
      return versionAssets(applyChrome(readFileSync(path, 'utf8'), chrome), out);
    } catch (error) {
      throw new Error(`${relative(out, path)}: ${(error as Error).message}`);
    }
  });
  pages.forEach((path, index) => writeFileSync(path, rendered[index]!));
  return pages.length;
}

if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const requireToken = args.includes('--require-analytics-token');
  const positional = args.filter((arg) => !arg.startsWith('--'));
  const out = confineToRepo(positional[0] ?? join(SITE, 'build'));
  const count = buildSite(out, { token: process.env['CLOUDFLARE_WEB_ANALYTICS_TOKEN'], requireToken });
  console.log(`Applied the shared identity to ${count} pages in ${relative(process.cwd(), out) || '.'}.`);
}
