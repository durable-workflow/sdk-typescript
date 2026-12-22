// The logger that the client and the worker share, and the one they use when the application passes none.

/** A structured logger. Every method is optional; `console` fits. */
export interface Logger {
  /** Routine detail, such as a warm run falling back to cold replay. */
  debug?(message: string, fields?: Record<string, unknown>): void;
  /** Lifecycle events, such as registration. */
  info?(message: string, fields?: Record<string, unknown>): void;
  /** Recoverable problems, such as a failed workflow task or a retried request. */
  warn?(message: string, fields?: Record<string, unknown>): void;
  /** Failures that stop work. */
  error?(message: string, fields?: Record<string, unknown>): void;
}

/**
 * Prints everything but the routine detail, so that nothing fails
 * without a word. It all goes to standard error: other programs may read what
 * the application prints on standard output.
 */
export const CONSOLE_LOGGER: Logger = {
  info: (message, fields) => print('warn', message, fields),
  warn: (message, fields) => print('warn', message, fields),
  error: (message, fields) => print('error', message, fields),
};

function print(method: 'warn' | 'error', message: string, fields: Record<string, unknown> | undefined): void {
  const line = `[durable-workflow] ${message}`;
  if (fields === undefined || Object.keys(fields).length === 0) {
    console[method](line);
  } else {
    console[method](line, fields);
  }
}
