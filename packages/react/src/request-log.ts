import { StreamdError, redactSecrets, withHooks, type EventAdapter, type EventDescriptor } from "@streamd/core";

/** One settled `fetchEvents` call; the page's fields are absent when it failed. */
export interface RequestLogEntry {
  /** When it settled, in ms since the Unix epoch. */
  at: number;
  descriptor: EventDescriptor;
  durationMs: number;
  /** How many events the page held. */
  events?: number;
  /** Whether the page's cursor differs from the one asked with. */
  cursorMoved?: boolean;
  hasMore?: boolean;
  final?: boolean;
  /** The failure's message, with URLs and credentials taken out. */
  error?: string;
}

/** A bounded log of an adapter's `fetchEvents` calls, for `StreamdDevtools`. */
export interface RequestLog {
  /** Give this to the client. */
  adapter: EventAdapter;
  /** The most recent calls, newest first. */
  entries(): RequestLogEntry[];
}

/** Wraps `adapter` to keep its last `limit` (default 100) `fetchEvents` calls. No event or cursor is kept. */
export function requestLog(adapter: EventAdapter, { limit = 100 }: { limit?: number } = {}): RequestLog {
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new StreamdError(`Invalid request log limit: ${String(limit)} (expected a positive integer)`);
  }
  const entries: RequestLogEntry[] = [];
  return {
    adapter: withHooks(adapter, {
      onResponse: ({ descriptor, options, durationMs, page, error }) => {
        const base = { at: Date.now(), descriptor, durationMs };
        entries.unshift(
          page === undefined
            ? { ...base, error: redactSecrets(error instanceof Error ? error.message : String(error)) }
            : {
                ...base,
                events: page.events.length,
                cursorMoved: page.nextCursor !== options?.cursor,
                hasMore: page.hasMore,
                final: page.final === true,
              },
        );
        if (entries.length > limit) entries.pop();
      },
    }),
    entries: () => [...entries],
  };
}
