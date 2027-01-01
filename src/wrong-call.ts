// What a call gets that it doesn't take. In workflow code, such a call fails
// the workflow task, whatever the code does with the error: see `guarded` in
// `workflow/engine.ts`.

const SHOWN = 80;

/** `value` for a message: a text in quotes, shortened if it's long, or what kind of value it is. */
export function shown(value: unknown): string {
  if (typeof value === 'string') {
    return value.length > SHOWN ? `${JSON.stringify(`${value.slice(0, SHOWN)}…`)} with ${value.length} characters` : JSON.stringify(value);
  }
  if (typeof value === 'function') {
    return 'a function';
  }
  if (Array.isArray(value)) {
    return `an array of ${value.length}`;
  }
  return typeof value === 'object' && value !== null ? 'an object' : String(value);
}

/** An argument or an option that a call doesn't take. Outside workflow code it's an ordinary `TypeError`. */
export class WrongCallError extends TypeError {}

/** Refuses a value with a text that the Server can't take: it has a NUL character, or half an emoji, which JSON can't hold. */
export function checkTexts(what: string, value: unknown): void {
  try {
    JSON.stringify(value, (key: string, member: unknown) => {
      const text = [key, member].find((one) => typeof one === 'string' && (one.includes('\0') || !one.isWellFormed()));
      if (text !== undefined) {
        throw wrongCall(`${what} is well-formed Unicode without a NUL character`, text);
      }
      return member;
    });
  } catch (error) {
    throw error instanceof WrongCallError ? error : new WrongCallError(`${what} can't be sent: ${(error as Error).message}`);
  }
}

/** The error for `value`, where `rule` says what the call takes. */
export function wrongCall(rule: string, value: unknown): WrongCallError {
  return new WrongCallError(`${rule}, not ${shown(value)}`);
}
