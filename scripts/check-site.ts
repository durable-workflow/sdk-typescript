// Checks the assembled documentation site before it is deployed.
//
//   npm run docs && npm run docs:check   # or: node scripts/check-site.ts [out]
//
// Every page must carry the shared identity exactly once: the head region
// (stylesheet, site script, one module analytics runtime), the header and the
// footer. The header's SDK switcher and the footer's SDK column must list
// Go, PHP, Python, Rust and TypeScript in that order, with TypeScript marked
// as the current site. The landing page must link to the API reference and
// to each subpath module, embed every quickstart snippet, and every local
// link and asset on every page must resolve to a file in the site. No
// hand-written page may describe the SDK with release-status wording.

import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

import { fillSnippets, versionAssets } from './build-site.ts';
import { compareCodeUnits, confineToRepo } from './repo.ts';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');

/** The SDK sites in the shared order, with the current site last. */
export const SDK_LINKS = [
  { name: 'Go', href: 'https://go.durable-workflow.com/' },
  { name: 'PHP', href: 'https://php.durable-workflow.com/' },
  { name: 'Python', href: 'https://python.durable-workflow.com/' },
  { name: 'Rust', href: 'https://rust.durable-workflow.com/' },
  { name: 'TypeScript', href: '/' },
] as const;

/** The subpath modules and where TypeDoc documents them. */
export const MODULES = [
  { name: '@durable-workflow/sdk', path: '/api/sdk/' },
  { name: '@durable-workflow/sdk/client', path: '/api/sdk/client/' },
  { name: '@durable-workflow/sdk/worker', path: '/api/sdk/worker/' },
  { name: '@durable-workflow/sdk/workflow', path: '/api/sdk/workflow/' },
  { name: '@durable-workflow/sdk/testing', path: '/api/sdk/testing/' },
] as const;

const STATUS_WORDING = /\b(prototype|preview|beta|alpha|not yet released|coming soon|experimental)\b/i;

/** The first release-status phrase in a page's visible text, or null. */
export function statusWording(html: string): string | null {
  const text = html.replace(/<script\b[\s\S]*?<\/script>/g, '').replace(/<[^>]+>/g, ' ');
  return STATUS_WORDING.exec(text)?.[0] ?? null;
}

/** The content between a region's start and end markers, or null. */
export function regionOf(html: string, name: string): string | null {
  const parts = html.split(`<!-- dw:${name}:start -->`);
  if (parts.length !== 2) return null;
  const inner = parts[1]!.split(`<!-- dw:${name}:end -->`);
  return inner.length === 2 ? inner[0]! : null;
}

/** Problems with the SDK links in one header or footer region. */
export function sdkLinkProblems(chrome: string, where: string): string[] {
  const problems: string[] = [];
  const links = [...chrome.matchAll(/<a\b([^>]*)>([\s\S]*?)<\/a>/g)]
    .map((match) => ({ attributes: match[1]!, text: match[2]!.replace(/<[^>]+>/g, '').replace('✓', '').trim() }))
    .filter((link) => SDK_LINKS.some((sdk) => sdk.name === link.text));
  const names = links.map((link) => link.text);
  const expected = SDK_LINKS.map((sdk) => sdk.name);
  if (names.join(',') !== expected.join(',')) {
    problems.push(`${where}: SDK links are ${names.join(', ') || 'missing'}, expected ${expected.join(', ')}`);
    return problems;
  }
  links.forEach((link, index) => {
    const sdk = SDK_LINKS[index]!;
    if (!link.attributes.includes(`href="${sdk.href}"`)) problems.push(`${where}: ${sdk.name} must link to ${sdk.href}`);
    const current = link.attributes.includes('aria-current="page"');
    if (current !== (sdk.name === 'TypeScript')) {
      problems.push(`${where}: ${sdk.name} ${current ? 'must not be' : 'must be'} marked as the current site`);
    }
  });
  return problems;
}

/** Problems with the shared identity on one page. */
export function pageProblems(html: string, where: string): string[] {
  const problems: string[] = [];
  for (const name of ['head', 'header', 'footer']) {
    if (html.split(`<!-- dw:${name}:start -->`).length !== 2) problems.push(`${where}: needs exactly one ${name} region`);
  }
  const header = regionOf(html, 'header');
  const footer = regionOf(html, 'footer');
  if (header !== null) {
    problems.push(...sdkLinkProblems(header, `${where} header`));
    if (!header.includes('class="dw-brand"') || !header.includes('<span class="dw-brand__surface">typescript</span>')) {
      problems.push(`${where} header: needs the Durable Workflow / typescript brand`);
    }
  }
  if (footer !== null) problems.push(...sdkLinkProblems(footer, `${where} footer`));
  if ((html.match(/class="dw-site-header"/g) ?? []).length !== 1) problems.push(`${where}: needs exactly one shared header`);
  if ((html.match(/class="dw-site-footer"/g) ?? []).length !== 1) problems.push(`${where}: needs exactly one shared footer`);
  if ((html.match(/<script type="module" src="\/analytics\/analytics\.js(?:\?v=[0-9a-f]{10})?"><\/script>/g) ?? []).length !== 1) {
    problems.push(`${where}: must load one module analytics runtime`);
  }
  if (!/href="\/assets\/layout\.css(\?v=[0-9a-f]{10})?"/.test(html)) problems.push(`${where}: must load the shared stylesheet`);
  if (!html.includes('id="main-content"')) problems.push(`${where}: needs the skip link target #main-content`);
  if ((html.match(/<h1[\s>]/g) ?? []).length !== 1) problems.push(`${where}: needs exactly one h1`);
  return problems;
}

/** Local hrefs and srcs on a page that do not resolve to a file in the site. */
export function brokenLinks(html: string, page: string, out: string): string[] {
  const broken: string[] = [];
  const base = new URL(`https://site.invalid/${relative(out, page).split('\\').join('/')}`);
  for (const match of html.matchAll(/\s(?:href|src)="([^"]*)"/g)) {
    const target = match[1]!.replaceAll('&amp;', '&');
    if (target === '' || target.startsWith('#') || /^[a-z][a-z0-9+.-]*:/i.test(target)) continue;
    const url = new URL(target, base);
    if (url.origin !== base.origin) continue;
    let path = decodeURIComponent(url.pathname);
    if (path.endsWith('/')) path += 'index.html';
    const file = resolve(out, `.${path}`);
    if (!file.startsWith(resolve(out) + sep) || !existsSync(file)) broken.push(target);
  }
  return [...new Set(broken)];
}

function htmlFiles(directory: string): string[] {
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) return htmlFiles(path);
    return entry.name.endsWith('.html') ? [path] : [];
  });
}

/** Every problem with the assembled site in `out`; empty when it is ready to deploy. */
export function checkSite(out: string, root: string = ROOT): string[] {
  const problems: string[] = [];
  const landingPath = join(out, 'index.html');
  if (!existsSync(landingPath)) return [`${out}: no landing page`];
  const pages = htmlFiles(out).sort(compareCodeUnits);
  for (const page of pages) {
    const where = relative(out, page);
    const html = readFileSync(page, 'utf8');
    problems.push(...pageProblems(html, where));
    for (const target of brokenLinks(html, page, out)) problems.push(`${where}: broken link ${target}`);
    if (where.startsWith('api')) {
      if (!/<body class="dw-reference"/.test(html)) problems.push(`${where}: API pages need body.dw-reference`);
    } else {
      // Hand-written pages only: the reference legitimately says `Promise.prototype`.
      const status = statusWording(html);
      if (status !== null) problems.push(`${where}: release-status wording "${status}"`);
    }
  }

  const landing = readFileSync(landingPath, 'utf8');
  if (versionAssets(landing, out) !== landing) problems.push('index.html: the addresses of the stylesheet and the scripts must carry the hash of their file');
  if (!landing.includes('href="/api/"')) problems.push('index.html: must link to the API reference');
  for (const module of MODULES) {
    if (!landing.includes(`href="${module.path}"`)) problems.push(`index.html: must link to ${module.name} at ${module.path}`);
    const page = join(out, module.path, 'index.html');
    if (!existsSync(page)) {
      problems.push(`${module.path}: no page for ${module.name}`);
    } else if (!readFileSync(page, 'utf8').includes(`<title>${module.name} |`)) {
      problems.push(`${module.path}: the page title must name ${module.name}`);
    }
  }
  if (/<!-- dw:(snippet|version)/.test(landing)) problems.push('index.html: a quickstart snippet or the version was not filled');
  const snippets = join(root, 'site', 'snippets');
  for (const name of readdirSync(snippets).filter((file) => file.endsWith('.ts'))) {
    if (!landing.includes(fillSnippets(`<!-- dw:snippet ${name} -->`, snippets))) problems.push(`index.html: must show site/snippets/${name}`);
  }
  if (!landing.includes('npm install @durable-workflow/sdk')) problems.push('index.html: must show the npm install command');

  const analytics = join(out, 'analytics', 'analytics.js');
  if (!existsSync(analytics)) {
    problems.push('analytics/analytics.js: missing');
  } else {
    const runtime = readFileSync(analytics, 'utf8');
    if (!runtime.includes("'typescript.durable-workflow.com'")) problems.push('analytics.js: must allow typescript.durable-workflow.com');
    if (!runtime.includes('navigator.webdriver === true')) problems.push('analytics.js: must stay off under WebDriver');
    if (/localStorage|sessionStorage|document\.cookie|googletagmanager|google-analytics/.test(runtime)) {
      problems.push('analytics.js: must be cookie-free and storage-free');
    }
  }
  return problems;
}

if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const out = confineToRepo(process.argv[2] ?? join(ROOT, 'site', 'build'));
  const problems = checkSite(out);
  for (const problem of problems) console.error(problem);
  if (problems.length > 0) {
    process.exitCode = 1;
  } else {
    console.log(`Checked ${htmlFiles(out).length} pages in ${relative(process.cwd(), out) || '.'}: shared identity, SDK order, links and snippets.`);
  }
}
