// The Server release this SDK needs, checked once when a worker starts.

/** The oldest Server release that this SDK works with. */
export const MINIMUM_SERVER_VERSION = '3.77.0';

/** Whether the version that a Server reports is this SDK's minimum or later. A pre-release of the minimum is older. A Server built from source calls itself 0.0.0. */
export function serverVersionFits(version: string): boolean {
  const parts = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[^+]*)?(?:\+.*)?$/.exec(version);
  if (parts === null) {
    return false;
  }
  const found = parts.slice(1, 4).map(Number);
  if (found.every((part) => part === 0)) {
    return true;
  }
  const minimum = MINIMUM_SERVER_VERSION.split('.').map(Number);
  const differs = found.findIndex((part, index) => part !== minimum[index]);
  return differs === -1 ? parts[4] === undefined : (found[differs] as number) > (minimum[differs] as number);
}

/** Throws unless the Server at `endpoint` reported a version that fits. `cause` is why it reported none. */
export function checkServerVersion(version: unknown, endpoint: string, cause?: unknown): void {
  if (typeof version === 'string' && serverVersionFits(version)) {
    return;
  }
  const found = typeof version === 'string' && version !== '' ? `is ${version}` : "didn't say which version it is";
  throw new Error(`This SDK needs Durable Workflow Server ${MINIMUM_SERVER_VERSION} or later. The Server at ${endpoint} ${found}.`, cause === undefined ? undefined : { cause });
}
