// A CommonJS TypeScript consumer: under `module: nodenext` these imports
// compile to require() of the ES module package, which Node.js 22.12+ and
// TypeScript 5.8+ allow.
import { Client } from '@durable-workflow/sdk/client';
import sdk = require('@durable-workflow/sdk');

export const client: InstanceType<typeof sdk.Client> = new Client({ endpoint: 'http://localhost:8080' });
export const blob: string = sdk.encodePayload([1, 2, 3]);
