import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    environment: 'node',
    include: ['smoke.spec.ts'],
    // Vite-transform the SDK too, as an app that inlines it would.
    server: { deps: { inline: ['@durable-workflow/sdk'] } },
  },
});
