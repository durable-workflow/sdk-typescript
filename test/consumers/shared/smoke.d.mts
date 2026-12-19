// Types for smoke.mjs, for consumers that type-check their entry files.
export interface SmokeModules {
  root: object;
  client: object;
  worker: object;
  workflow: object;
  testing: object;
}
export interface SmokeSummary {
  requests: number;
  baseline: string[] | null;
}
export function runSmoke(sdk: SmokeModules, options?: { log?: (message: string) => void }): Promise<SmokeSummary>;
export function openHandles(baseline: string[] | null): Promise<string[] | null>;
