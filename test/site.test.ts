// The documentation site's shared identity (scripts/build-site.ts and
// scripts/check-site.ts) over synthetic pages, the real header and footer
// partials, and the analytics runtime. CI's API reference job also builds the
// whole site with TypeDoc and runs the site check over it.

import assert from 'node:assert/strict';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, describe, test } from 'node:test';
import vm from 'node:vm';

import { applyChrome, buildSite, configureAnalytics, fillSnippets, loadChrome, pageKind, snippetText } from '../scripts/build-site.ts';
import { checkSite, MODULES, pageProblems, regionOf, sdkLinkProblems, statusWording } from '../scripts/check-site.ts';

const root = join(import.meta.dirname, '..');
const site = join(root, 'site');
const chrome = loadChrome(site);
const scratch = mkdtempSync(join(tmpdir(), 'dw-site-'));
after(() => rmSync(scratch, { recursive: true, force: true }));

const landing = '<!doctype html><html><head><title>t</title></head><body class="dw-landing"><!-- dw:header --><main id="main-content"><h1>Landing</h1></main><!-- dw:footer --></body></html>';
const reference = '<!DOCTYPE html><html><head><title>@durable-workflow/sdk/client | SDK</title></head><body><script>x()</script><header class="tsd-page-toolbar"></header><div class="container container-main"><div class="col-content"><h1>Module</h1><a href="#client">Client</a></div></div><footer></footer></body></html>';

const SDK_ORDER = ['Go', 'PHP', 'Python', 'Rust', 'TypeScript'];

function sdkNames(region: string): string[] {
  return [...region.matchAll(/<a\b[^>]*>([^<]*)/g)].map((match) => match[1]!.trim()).filter((name) => SDK_ORDER.includes(name));
}

describe('the shared header and footer partials', () => {
  for (const name of ['header', 'footer'] as const) {
    test(`${name} lists Go, PHP, Python, Rust and TypeScript in order, with TypeScript current`, () => {
      const partial = chrome[name];
      assert.deepEqual(sdkNames(partial), SDK_ORDER);
      assert.deepEqual(sdkLinkProblems(partial, name), []);
      assert.match(partial, /<a href="\/" aria-current="page">TypeScript/);
      assert.equal((partial.match(/aria-current="page"/g) ?? []).length, 1);
    });
  }

  test('the header carries the Durable Workflow / typescript brand and Docs before SDKs', () => {
    assert.match(chrome.header, /<span class="dw-brand__name">Durable Workflow<\/span><span class="dw-brand__separator" aria-hidden="true">\/<\/span><span class="dw-brand__surface">typescript<\/span>/);
    assert.ok(chrome.header.indexOf('>Docs<') < chrome.header.indexOf('SDKs'));
  });

  test('the footer has the Brand, SDKs, Run and Project columns', () => {
    const labels = [...chrome.footer.matchAll(/<h2>([^<]+)<\/h2>/g)].map((match) => match[1]);
    assert.deepEqual(labels, ['SDKs', 'Run', 'Project']);
    assert.match(chrome.footer, /class="dw-footer-brand"/);
  });

  test('reports SDK links out of order or with the wrong current site', () => {
    const swapped = chrome.header.replace('>Go</a>', '>TMP</a>').replace('>PHP</a>', '>Go</a>').replace('>TMP</a>', '>PHP</a>');
    assert.match(sdkLinkProblems(swapped, 'h').join('\n'), /expected Go, PHP, Python, Rust, TypeScript/);
    const wrongCurrent = chrome.header.replace('<a href="https://rust.durable-workflow.com/">', '<a href="https://rust.durable-workflow.com/" aria-current="page">');
    assert.match(sdkLinkProblems(wrongCurrent, 'h').join('\n'), /Rust must not be marked/);
  });
});

describe('applying the chrome', () => {
  test('fills the landing page markers and wraps each region', () => {
    const html = applyChrome(landing, chrome);
    for (const name of ['head', 'header', 'footer']) assert.notEqual(regionOf(html, name), null, name);
    assert.deepEqual(pageProblems(html, 'index.html'), []);
    assert.ok(html.indexOf('dw-site-header') < html.indexOf('<main'));
    assert.ok(html.indexOf('dw-site-footer') > html.indexOf('</main>'));
  });

  test('puts the header first and the footer last on TypeDoc pages, without touching generated content', () => {
    const html = applyChrome(reference, chrome);
    assert.equal(pageKind(reference), 'reference');
    assert.match(html, /<body class="dw-reference">\n<!-- dw:header:start -->/);
    assert.match(html, /<!-- dw:footer:end -->\n<\/body>/);
    assert.ok(html.includes('<div class="col-content" id="main-content"><h1>Module</h1><a href="#client">Client</a></div>'));
    assert.deepEqual(pageProblems(html, 'api/page.html'), []);
  });

  test('is idempotent', () => {
    for (const page of [landing, reference]) {
      const once = applyChrome(page, chrome);
      assert.equal(applyChrome(once, chrome), once);
    }
  });

  test('refuses pages it does not recognise and ambiguous anchors', () => {
    assert.throws(() => applyChrome('<html><body></body></html>', chrome), /not a portal page/);
    assert.throws(() => applyChrome(reference.replace('</body>', '</body></body>'), chrome), /footer anchor/);
    assert.throws(() => applyChrome(landing.replace('<!-- dw:footer -->', '<!-- dw:footer --><!-- dw:footer -->'), chrome), /footer marker/);
  });
});

describe('the landing page snippets', () => {
  test('are the type-checked files in site/snippets, HTML-escaped', () => {
    const filled = fillSnippets('<pre><code><!-- dw:snippet workflows.ts --></code></pre>', join(site, 'snippets'));
    assert.ok(filled.includes('defineActivity&lt;[id: string], string&gt;'));
    assert.ok(filled.includes('<span class="dw-comment">// 30 seconds or three days:</span>'));
    assert.ok(!filled.includes('homepage:'));
    assert.throws(() => fillSnippets('<!-- dw:snippet missing.ts -->', join(site, 'snippets')), /missing snippet missing\.ts/);
  });

  test('the example beside the headline is 12 to 18 lines that fit a phone', () => {
    const source = readFileSync(join(site, 'snippets', 'workflows.ts'), 'utf8');
    const example = snippetText(source, true).split('\n');
    assert.ok(example.length >= 12 && example.length <= 18, `${example.length} lines`);
    assert.ok(Math.max(...example.map((line) => line.length)) <= 45);
    assert.equal(example[0], 'export const order = defineWorkflow(');
    assert.equal(snippetText('// homepage:start\na\n// homepage:end\nb\n// homepage:start\nc\n// homepage:end\n', true), 'a\n\nc');
    assert.throws(() => snippetText('// homepage:start\na\n', true), /come in pairs/);
  });

  test('each file in site/snippets is shown on the landing page', () => {
    const source = readFileSync(join(site, 'index.html'), 'utf8');
    for (const name of ['workflows.ts', 'worker.ts', 'client.ts']) assert.ok(source.includes(`<!-- dw:snippet ${name} -->`), name);
  });

  test('the hand-written pages and partials use no release-status wording', () => {
    for (const name of ['index.html', '404.html', 'header.html', 'footer.html']) {
      assert.equal(statusWording(readFileSync(join(site, name), 'utf8')), null, name);
    }
    assert.equal(statusWording('<p>A preview of the SDK.</p>'), 'preview');
  });
});

describe('building and checking a site', () => {
  function fakeReference(out: string): void {
    for (const module of MODULES) {
      const directory = join(out, module.path);
      mkdirSync(directory, { recursive: true });
      writeFileSync(join(directory, 'index.html'), reference.replace('@durable-workflow/sdk/client', module.name));
    }
    writeFileSync(join(out, 'api', 'index.html'), reference.replace('@durable-workflow/sdk/client', 'Durable Workflow TypeScript SDK'));
  }

  test('assembles the landing page, assets and reference into a site that passes the check', () => {
    const out = join(scratch, 'ok');
    fakeReference(out);
    assert.equal(buildSite(out, { site }), MODULES.length + 3);
    assert.deepEqual(checkSite(out, root), []);
    // A changed stylesheet has a new address, so no browser shows a new page with old styles.
    writeFileSync(join(out, 'assets', 'layout.css'), 'body {}');
    assert.match(checkSite(out, root).join('\n'), /index\.html: the addresses of the stylesheet/);
  });

  test('the check reports broken local links and missing chrome', () => {
    const out = join(scratch, 'broken');
    fakeReference(out);
    buildSite(out, { site });
    const page = join(out, 'api', 'sdk', 'client', 'index.html');
    writeFileSync(page, readFileSync(page, 'utf8').replace('<a href="#client">', '<a href="../Missing/">'));
    writeFileSync(join(out, 'api', 'sdk', 'worker', 'index.html'), reference);
    const problems = checkSite(out, root).join('\n');
    assert.match(problems, /api\/sdk\/client\/index\.html: broken link \.\.\/Missing\//);
    assert.match(problems, /api\/sdk\/worker\/index\.html: needs exactly one header region/);
  });

  test('refuses a symbolic link in the output, before writing any page', () => {
    const out = join(scratch, 'linked');
    fakeReference(out);
    symlinkSync(join(out, 'api', 'index.html'), join(out, 'api', 'linked.html'));
    const before = readFileSync(join(out, 'api', 'index.html'), 'utf8');
    assert.throws(() => buildSite(out, { site }), /regular files only/);
    assert.equal(readFileSync(join(out, 'api', 'index.html'), 'utf8'), before);
  });
});

describe('the analytics runtime', () => {
  const runtime = readFileSync(join(site, 'analytics', 'analytics.js'), 'utf8');
  const token = '0123456789abcdef0123456789abcdef';

  function execute(webdriver: boolean, hostname: string): unknown[] {
    const appended: unknown[] = [];
    const document = {
      createElement: () => ({ dataset: {} as Record<string, string> }),
      getElementById: () => null,
      head: { appendChild: (script: unknown) => appended.push(script) },
      querySelector: (selector: string) => (selector === '[data-cloudflare-web-analytics-token]' ? { dataset: { cloudflareWebAnalyticsToken: token } } : null),
    };
    vm.runInNewContext(runtime, { document, navigator: { webdriver }, window: { location: { hostname, pathname: '/' } } });
    return appended;
  }

  test('loads the cookie-free beacon as a module on typescript.durable-workflow.com', () => {
    const [script] = execute(false, 'typescript.durable-workflow.com') as { src: string; type: string; dataset: { cfBeacon: string } }[];
    assert.equal(script?.src, 'https://static.cloudflareinsights.com/beacon.min.js');
    assert.equal(script?.type, 'module');
    assert.deepEqual(JSON.parse(script!.dataset.cfBeacon), { token });
  });

  test('stays off under WebDriver and on other hosts', () => {
    assert.deepEqual(execute(true, 'typescript.durable-workflow.com'), []);
    assert.deepEqual(execute(false, 'localhost'), []);
  });

  test('the build fills a valid token and refuses a malformed or missing one when required', () => {
    const out = join(scratch, 'analytics');
    cpSync(join(site, 'analytics'), join(out, 'analytics'), { recursive: true });
    assert.throws(() => configureAnalytics(out, 'not-a-token', false), /32-character/);
    assert.throws(() => configureAnalytics(out, undefined, true), /must be set/);
    assert.equal(configureAnalytics(out, undefined, false), false);
    assert.equal(configureAnalytics(out, token, true), true);
    assert.ok(readFileSync(join(out, 'analytics', 'analytics.js'), 'utf8').includes(`|| '${token}'`));
  });
});
