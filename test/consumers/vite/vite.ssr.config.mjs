// SSR build: the SDK is bundled into the server output (noExternal) rather
// than left for Node.js to load from node_modules.
import { defineConfig } from 'vite';

export default defineConfig({
  logLevel: 'warn',
  ssr: { noExternal: ['@durable-workflow/sdk'] },
  build: {
    ssr: 'ssr-entry.mjs',
    outDir: 'dist/ssr',
    emptyOutDir: true,
    minify: true,
  },
});
