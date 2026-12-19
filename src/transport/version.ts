// Server release versions, as `GET /api/cluster/info` reports them.

/** Whether a Server release version, as discovery reports it, is at least `release`. A pre-release of that release is older. */
export function serverAtLeast(version: string, release: readonly [number, number, number]): boolean {
  const [withoutBuild = ''] = version.split('+');
  const dash = withoutBuild.indexOf('-');
  const core = dash === -1 ? withoutBuild : withoutBuild.slice(0, dash);
  const parts = core.split('.');
  if (parts.length !== 3) {
    return false;
  }
  for (let index = 0; index < 3; index++) {
    const part = parts[index]!;
    if (!/^(0|[1-9][0-9]*)$/.test(part)) {
      return false;
    }
    const number = Number(part);
    if (number !== release[index]) {
      return number > release[index]!;
    }
  }
  return dash === -1;
}
