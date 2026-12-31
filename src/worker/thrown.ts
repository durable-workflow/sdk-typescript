// How an error or a rejection's reason is written to the log.

/** An error's name and message, or the value as text. Never throws. */
export function describeReason(reason: unknown): string {
  try {
    return String(reason);
  } catch {
    return 'a value that has no text form';
  }
}

/** An error's stack without the calls inside this SDK and Node.js, which say nothing about the author's code. */
export function ownStack(stack: unknown): unknown {
  if (typeof stack !== 'string') {
    return stack;
  }
  let sdk: string;
  try {
    sdk = new URL('..', import.meta.url).href;
  } catch {
    return stack; // a CommonJS bundle has no import.meta.url
  }
  const lines = stack.split('\n');
  const isCall = (line: string): boolean => /^\s+at /.test(line);
  const own = lines.filter((line) => !isCall(line) || !(line.includes(sdk) || line.includes('(node:') || line.includes('at node:') || line.includes('async node:') || /\((?:<anonymous>|native)\)$/.test(line)));
  // Without a line of its own, as in a bundle, the whole stack is worth more.
  return own.some(isCall) ? own.join('\n') : stack;
}

/** The stack of a rejection's reason for the log, or its text. */
export function reasonStack(reason: unknown): string {
  return reason instanceof Error && typeof reason.stack === 'string' ? reason.stack : describeReason(reason);
}
