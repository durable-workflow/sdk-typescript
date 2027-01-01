// The SDK's own version. It matches package.json's `version` (a unit test
// checks this), and a worker advertises it to the Server at registration.

/** The `@durable-workflow/sdk` version, as published in its package.json. */
export const SDK_VERSION = '0.14.1';

/** The `sdk_version` a worker registers with, for example `durable-workflow-typescript/1.2.3`. */
export const SDK_IDENTITY = `durable-workflow-typescript/${SDK_VERSION}`;
