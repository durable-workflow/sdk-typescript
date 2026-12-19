// TypeDoc plugin for the TypeScript SDK reference: clean URLs that follow the
// package's import paths, so `@durable-workflow/sdk/client` documents at
// /api/sdk/client/ and its `Client` class at /api/sdk/client/Client/.
import { StructureDirRouter } from 'typedoc';

class SdkRouter extends StructureDirRouter {
  getIdealBaseName(reflection) {
    return super.getIdealBaseName(reflection).replace(/^_durable-workflow\/sdk(?=\/|$)/, 'sdk');
  }
}

/** @param {import('typedoc').Application} app */
export function load(app) {
  app.renderer.defineRouter('durable-workflow-sdk', SdkRouter);
}
