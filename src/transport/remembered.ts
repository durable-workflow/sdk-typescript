// What the SDK remembers of the Server's settings, such as its limits.
// A request uses what is known, so it never waits for the next read.

/** How long an answer counts as new. */
const NEW_MS = 60_000;
/** How long the SDK waits after a failed read before a request starts the next one. */
const PAUSE_MS = 5_000;

/** One answer of the Server. It is read again beside the requests once it is a minute old, and stays if that fails. */
export class Remembered<T> {
  readonly #now: () => number;
  #answer: { readonly value: T } | null = null;
  #new = false;
  /** When the last read ended, and how long the next one can wait. */
  #read = 0;
  #rest = 0;
  #reading: Promise<T> | null = null;

  constructor(now: () => number) {
    this.#now = now;
  }

  /** What is known, or null before the first answer. */
  get value(): T | null {
    return this.#answer?.value ?? null;
  }

  /** Remembers an answer that just came. */
  learn(value: T): T {
    this.#answer = { value };
    this.#end(true);
    return value;
  }

  /** What is known. Only if that is nothing, the caller waits for `read`. */
  async known(read: () => Promise<T>): Promise<T> {
    if (this.#answer === null) {
      return this.#start(read);
    }
    if (this.#due()) {
      this.#start(read).catch(() => {}); // what is known stays
    }
    return this.#answer.value;
  }

  /** An answer that is at most a minute old. The caller waits for `read` if what is known is older. */
  async latest(read: () => Promise<T>): Promise<T> {
    return this.#answer !== null && this.#new && !this.#due() ? this.#answer.value : this.#start(read);
  }

  #due(): boolean {
    const passed = this.#now() - this.#read;
    return passed < 0 || passed >= this.#rest;
  }

  #end(answered: boolean): void {
    this.#new = answered;
    this.#read = this.#now();
    this.#rest = answered ? NEW_MS : PAUSE_MS;
  }

  /** Starts a read, or joins the one that is under way. */
  #start(read: () => Promise<T>): Promise<T> {
    this.#reading ??= (async () => {
      try {
        return this.learn(await read());
      } catch (error) {
        this.#end(false);
        throw error;
      } finally {
        this.#reading = null;
      }
    })();
    return this.#reading;
  }
}
