// Worker answers without the repeated `server_capabilities` object
// (Server `docs/contracts/server-capabilities-digest.md`, worker protocol
// OpenAPI `x-durable-workflow-server-capabilities-digest`).
//
// Every worker-plane request names the capabilities the transport holds in
// `X-Durable-Workflow-Server-Capabilities-Digest`: their digest, or `none`.
// A Server that supports the header answers each copy of its current
// capabilities either with the object tagged by a `digest` member, which the
// transport strips and keeps for later requests, or with the 71-byte digest
// string, which the transport puts back before anything reads the answer.
// Older Servers ignore the header and answer in full, so the worker always
// reads complete capabilities.
//
// The Server replaces copies only with the digest that request sent, so an
// answer is resolved against the pair captured when its request was sent,
// not the pair held when it arrives. Overlapping requests across a change of
// capabilities (a rolling deploy) each restore their own object.
//
// Uses only JSON, so it runs wherever the transport runs.

/** The request header that carries the held digest, or `none`. */
export const CAPABILITIES_DIGEST_HEADER = 'X-Durable-Workflow-Server-Capabilities-Digest';

const FIELD = 'server_capabilities';
const PREFIX = 'sha256:';
/** The top level and up to two objects deep, as in `activity_poll.answer` or `workflow_poll.answer`. */
const MAX_DEPTH = 3;

/** One digest and the compact JSON text of the capabilities it names, without the `digest` member. */
export interface CapabilitiesPair {
  readonly digest: string;
  readonly text: string;
}

/** The header value a request sent with `pair` carries. */
export function digestHeader(pair: CapabilitiesPair | null): string {
  return pair === null ? 'none' : pair.digest;
}

/**
 * The newest pair the transport learned. Requests capture it when they are
 * sent; tagged copies in answers replace it; a digest the transport cannot
 * resolve clears it, so the next request asks for a tagged copy again.
 */
export class CapabilitiesDigest {
  #held: CapabilitiesPair | null = null;

  /** The pair a request is sent with. Its answer resolves against this pair. */
  capture(): CapabilitiesPair | null {
    return this.#held;
  }

  /** Keeps `pair` for requests sent afterwards. */
  learn(pair: CapabilitiesPair): void {
    this.#held = pair;
  }

  /** Drops the held pair, so the next request sends `none`. */
  forget(): void {
    this.#held = null;
  }
}

/** What restoring one answer found. */
export interface CapabilitiesRestore {
  /** The shallowest tagged copy in the answer, or `null`. */
  readonly learned: CapabilitiesPair | null;
  /** The objects whose `server_capabilities` is a digest string the answer could not resolve, in answer order. */
  readonly unresolved: Record<string, unknown>[];
  /** The first unresolved digest string, or `null`. */
  readonly unknownDigest: string | null;
  /** Each unresolved digest string, in the order of `unresolved`. */
  readonly unknownDigests: readonly string[];
}

/**
 * Restores the capabilities of one parsed answer in place: strips the
 * `digest` member from each tagged copy and learns it, then replaces each
 * digest string with a tagged copy from the same answer or the pair the
 * request was sent with. Digest strings that match neither are left in place
 * and listed in `unresolved`, for {@link fillUnresolved}.
 */
export function restoreCapabilities(answer: Record<string, unknown>, sent: CapabilitiesPair | null): CapabilitiesRestore {
  const levels = capabilityLevels(answer);
  const learned = new Map<string, string>();
  let newest: CapabilitiesPair | null = null;
  // Deepest first, so the shallowest (top-level) copy is the one kept.
  for (let index = levels.length - 1; index >= 0; index--) {
    const level = levels[index] as Record<string, unknown>;
    const value = level[FIELD];
    if (!isPlainObject(value)) {
      continue;
    }
    const digest = value['digest'];
    if (typeof digest !== 'string' || !digest.startsWith(PREFIX)) {
      continue;
    }
    delete value['digest'];
    const text = JSON.stringify(value);
    learned.set(digest, text);
    newest = { digest, text };
  }
  const unresolved: Record<string, unknown>[] = [];
  const unknownDigests: string[] = [];
  let unknownDigest: string | null = null;
  for (const level of levels) {
    const value = level[FIELD];
    if (typeof value !== 'string' || !value.startsWith(PREFIX)) {
      continue;
    }
    const text = learned.get(value) ?? (sent !== null && sent.digest === value ? sent.text : undefined);
    if (text !== undefined) {
      level[FIELD] = JSON.parse(text) as unknown;
      continue;
    }
    unresolved.push(level);
    unknownDigests.push(value);
    unknownDigest ??= value;
  }
  return { learned: newest, unresolved, unknownDigest, unknownDigests };
}

/**
 * Puts `substitute` (the compact JSON text of capabilities read separately)
 * in place of each unresolved digest string, or removes the member when
 * there is none.
 */
export function fillUnresolved(unresolved: readonly Record<string, unknown>[], substitute: string | null): void {
  for (const level of unresolved) {
    if (substitute === null) {
      delete level[FIELD];
    } else {
      level[FIELD] = JSON.parse(substitute) as unknown;
    }
  }
}

/**
 * The objects of an answer that can hold a copy the Server replaces: the
 * answer itself and plain objects below it, down to {@link MAX_DEPTH}, in
 * answer order (each object before the objects inside it).
 */
function capabilityLevels(answer: Record<string, unknown>): Record<string, unknown>[] {
  const levels: Record<string, unknown>[] = [];
  const visit = (level: Record<string, unknown>, depth: number): void => {
    levels.push(level);
    if (depth >= MAX_DEPTH) {
      return;
    }
    for (const name of Object.keys(level)) {
      const child = level[name];
      if (name !== FIELD && isPlainObject(child)) {
        visit(child, depth + 1);
      }
    }
  };
  visit(answer, 1);
  return levels;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
