/** Error that should not be retried — retrying will never change the outcome. */
export class PermanentError extends Error {
  constructor(message, { cause } = {}) {
    super(message, { cause });
    this.name = "PermanentError";
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Retries with exponential backoff plus full jitter.
 *
 * Jitter matters more than it looks: without it, every publisher that failed
 * during the same broker hiccup retries at the same instant and stampedes the
 * recovering service. Randomising the delay spreads the load out.
 */
export async function withRetry(fn, options = {}) {
  const {
    attempts = 5,
    baseDelayMs = 200,
    maxDelayMs = 10_000,
    onRetry = () => {},
    signal,
  } = options;

  let lastError;
  for (let attempt = 1; attempt <= attempts; attempt += 1) {
    if (signal?.aborted) throw new Error("Aborted before attempt");
    try {
      return await fn(attempt);
    } catch (error) {
      lastError = error;
      if (error instanceof PermanentError || attempt === attempts) break;

      const ceiling = Math.min(maxDelayMs, baseDelayMs * 2 ** (attempt - 1));
      const delay = Math.random() * ceiling;
      onRetry({ attempt, delay, error });
      await sleep(delay);
    }
  }
  throw lastError;
}
