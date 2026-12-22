import { StreamdError } from "./errors.js";
import type { StreamdEvent, Subscription, SubscriptionOptions } from "./types.js";

const SAVE_RETRY_MS = 10;
const CURSOR_SAVE_INTERVAL_MS = 5_000;
const DISPOSE: typeof Symbol.dispose = (Symbol.dispose ?? Symbol.for("Symbol.dispose")) as typeof Symbol.dispose;
const ASYNC_DISPOSE: typeof Symbol.asyncDispose = (Symbol.asyncDispose ?? Symbol.for("Symbol.asyncDispose")) as typeof Symbol.asyncDispose;

/** A subscription's position, saved under its name in the same write as its events. */
export interface Checkpoint {
  name: string;
  /** `undefined` saves nothing. */
  cursor: string | undefined;
}

/** What `checkpointedSubscription` needs of a store. */
export interface CheckpointStore {
  readCursor(name: string): Promise<string | undefined>;
  write(events: readonly StreamdEvent[], checkpoint?: Checkpoint): Promise<void>;
}

/**
 * A subscription that saves each batch together with its cursor, resuming from
 * the one saved under `name` unless `listener.cursor` is given: the loop
 * behind the asynchronous stores' `storeEvents` and its siblings, which state
 * the resume and failure rules. For store authors.
 */
export async function checkpointedSubscription(
  store: CheckpointStore,
  name: string,
  listener: SubscriptionOptions,
  write: (events: StreamdEvent[], checkpoint: Checkpoint) => Promise<void>,
  subscribe: (deliver: (events: StreamdEvent[]) => Promise<void>, options: SubscriptionOptions) => Subscription,
): Promise<Subscription> {
  const cursor = listener.cursor ?? (await store.readCursor(name));
  // These run off the poller's stack, so route throws as it does: to onError,
  // and a throw from onError itself to an uncaught error on a microtask.
  const report = (error: Error) => {
    try {
      listener.onError?.(error);
    } catch (thrown) {
      queueMicrotask(() => {
        throw thrown;
      });
    }
  };
  let lastSaved = cursor;
  let saving = false;
  let failed = false;
  let stopped = false;
  let inflight: Promise<void> = Promise.resolve();
  const saveCursor = (target: string | undefined): Promise<void> => {
    if (failed || stopped || target === undefined || target === lastSaved) return inflight;
    const next = inflight.then(async () => {
      if (failed || stopped || target === lastSaved) return;
      try {
        await store.write([], { name, cursor: target });
        lastSaved = target;
      } catch {
        // The cursor saved with the batch stands; resuming there only redelivers it.
      }
    });
    inflight = next;
    return next;
  };
  const subscription: Subscription = subscribe(
    async (events) => {
      const before = subscription.cursor;
      try {
        await write(events, { name, cursor: before });
        if (before !== undefined) lastSaved = before;
      } catch (err) {
        failed = true;
        clearInterval(timer);
        // Pausing stops the cursor moving past this batch and still lets the
        // rejection reach onError, which an ended subscription would drop. It
        // then ends, because a resumed one would skip the batch it has marked
        // seen; on a timer, since the poller sees the rejection a microtask later.
        subscription.pause();
        setTimeout(() => subscription.unsubscribe(), 0);
        throw err;
      }
      // The poller moves its cursor past this page once the page's last
      // delivery settles; a timer usually runs after that. Saving that cursor
      // means a relative or head start never re-resolves after the first
      // batch. One pending save covers every write of a page, and waits while
      // a later write, async predicate or view holds the cursor where it was.
      if (saving) return;
      saving = true;
      const save = () => {
        if (stopped || failed) {
          saving = false;
          return;
        }
        if (subscription.active && subscription.cursor === before) {
          setTimeout(save, SAVE_RETRY_MS);
          return;
        }
        saving = false;
        void saveCursor(subscription.cursor);
      };
      setTimeout(save, 0);
    },
    {
      ...listener,
      cursor,
      onCaughtUp: () => {
        // Every page so far is stored, so the live cursor is safe to save. A
        // failed save reaches onError, and onCaughtUp is still called.
        const cur = subscription.cursor;
        const writeCatchUp = inflight.then(async () => {
          if (failed || cur === undefined) return;
          try {
            await store.write([], { name, cursor: cur });
            lastSaved = cur;
          } catch (err: unknown) {
            report(new StreamdError("Saving the cursor on catching up failed", err));
          }
        });
        inflight = writeCatchUp;
        void writeCatchUp.then(() => {
          try {
            listener.onCaughtUp?.();
          } catch (err) {
            report(new StreamdError("onCaughtUp threw", err));
          }
        });
      },
    },
  );
  const timer = setInterval(() => {
    if (stopped || (!subscription.active && !subscription.paused)) {
      clearInterval(timer);
      return;
    }
    if (!failed && !saving && subscription.active) void saveCursor(subscription.cursor);
  }, CURSOR_SAVE_INTERVAL_MS);
  timer.unref?.();

  const stopOnly = () => {
    clearInterval(timer);
    subscription.unsubscribe();
    void saveCursor(subscription.cursor).finally(() => {
      stopped = true;
    });
  };
  return {
    id: subscription.id,
    get active() {
      return subscription.active;
    },
    get paused() {
      return subscription.paused;
    },
    get cursor() {
      return subscription.cursor;
    },
    get status() {
      return subscription.status;
    },
    caughtUp: subscription.caughtUp,
    pause: () => subscription.pause(),
    resume: () => subscription.resume(),
    unsubscribe: stopOnly,
    [DISPOSE]: stopOnly,
    [ASYNC_DISPOSE]: async () => {
      clearInterval(timer);
      await subscription[ASYNC_DISPOSE]();
      await saveCursor(subscription.cursor);
      stopped = true;
    },
  };
}
