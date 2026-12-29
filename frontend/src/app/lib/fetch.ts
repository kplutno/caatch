export const DEFAULT_FETCH_TIMEOUT_MS = 15_000;

export class FetchTimeoutError extends Error {
  constructor(message = 'The request timed out. Please try again.') {
    super(message);
    this.name = 'FetchTimeoutError';
  }
}

export function isAbortError(err: unknown): boolean {
  return (
    !(err instanceof FetchTimeoutError) &&
    ((err instanceof DOMException && err.name === 'AbortError') ||
      (err instanceof Error && err.name === 'AbortError'))
  );
}

/**
 * Wrapper around `fetch` with a hard timeout so stalled sockets or backend/DB
 * hiccups never leave pages stuck on an infinite loading spinner.
 *
 * External `init.signal` aborts propagate cleanly as AbortError (silent cancel),
 * while timeout aborts reject with `FetchTimeoutError` so UIs display a retryable error.
 */
export async function fetchWithTimeout(
  input: string,
  init: RequestInit = {},
  timeoutMs: number = DEFAULT_FETCH_TIMEOUT_MS
): Promise<Response> {
  const controller = new AbortController();
  let timedOut = false;

  const externalSignal = init.signal;
  const onExternalAbort = () => {
    controller.abort(externalSignal?.reason);
  };

  if (externalSignal) {
    if (externalSignal.aborted) {
      controller.abort(externalSignal.reason);
    } else {
      externalSignal.addEventListener('abort', onExternalAbort, { once: true });
    }
  }

  const timerId = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);

  try {
    return await fetch(input, {
      ...init,
      signal: controller.signal,
    });
  } catch (err: unknown) {
    if (timedOut) {
      throw new FetchTimeoutError();
    }
    throw err;
  } finally {
    clearTimeout(timerId);
    if (externalSignal) {
      externalSignal.removeEventListener('abort', onExternalAbort);
    }
  }
}
