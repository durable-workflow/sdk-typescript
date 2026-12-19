// Browser build of the client and workflow entries, minified. Vite resolves
// the `browser` export condition here; any Node.js built-in it would have to
// stub out fails the build.
import { defineConfig } from 'vite';

export default defineConfig({
  logLevel: 'warn',
  build: {
    outDir: 'dist/browser',
    emptyOutDir: true,
    minify: true,
    rollupOptions: {
      input: 'browser-entry.mjs',
      preserveEntrySignatures: 'exports-only',
      output: { entryFileNames: 'browser-entry.js' },
      onwarn(warning, warn) {
        if (/externalized for browser compatibility|node:/i.test(warning.message)) {
          throw new Error(`browser build: ${warning.message}`);
        }
        warn(warning);
      },
    },
  },
});
