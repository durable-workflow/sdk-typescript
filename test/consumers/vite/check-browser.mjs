// The browser bundle is self-contained (no imports left), refers to no node:
// module, holds the SDK client and still works once minified.
import { readFileSync } from 'node:fs';

const file = new URL('./dist/browser/browser-entry.js', import.meta.url);
const text = readFileSync(file, 'utf8');
if (/\bimport\s*[\s{*"']/.test(text.replace(/import\.meta/g, ''))) {
  throw new Error('the browser bundle still imports modules');
}
if (/["'`]node:[a-z]/.test(text)) {
  throw new Error('the browser bundle refers to a node: module');
}
if (!text.includes('X-Durable-Workflow-Control-Plane-Version')) {
  throw new Error('the browser bundle does not hold the SDK client');
}
const bundle = await import(file.href);
const client = bundle.connect('https://server.test');
if (typeof client.start !== 'function' || bundle.greeter.name !== 'vite.greeter' || typeof bundle.payload !== 'string') {
  throw new Error('the minified browser bundle does not work');
}
console.log(`vite browser: ${text.length} bytes, minified and self-contained`);
