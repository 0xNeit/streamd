import { deliver, descriptorKey, serializeEvent, sleep, webhookSink } from "@streamd/core";
import type { DeliverySink as Sink, StreamdClient, StreamdEvent, Subscription } from "@streamd/core";
import type { ForwardOptions } from "./args.js";
import { readCursor, writeCursor } from "./cursor-file.js";
import { filterPredicate } from "./filter.js";
import { message, scrubber } from "./format.js";
import { connectKafka, kafkaSink, type KafkaLike } from "./kafka.js";
import { connectNats, natsSink, type NatsLike } from "./nats.js";
import { connectRedis, redisSink, type RedisLike } from "./redis.js";

export interface ForwardIO {
  client: Pick<StreamdClient, "onBatch">;
  /** Reports one diagnostic message, without a trailing newline. */
  error(message: string): void;
  /** Aborting abandons any in-flight POST and ends the forwarder with exit code 0. */
  signal: AbortSignal;
  /** First retry wait in ms, doubling per attempt (default 1000). */
  retryDelay?: number;
  /** The source's head version; read once, and only for a `toVersion` run. */
  headVersion(): Promise<bigint>;
  /** Opens the Redis client for a Redis `--to` (default `connectRedis`). */
  redis?(url: string, timeout: number): RedisLike | Promise<RedisLike>;
  /** Opens the NATS client for a NATS `--to` (default `connectNats`); it connects on the first publish. */
  nats?(url: string): NatsLike;
  /** Opens the Kafka client for a Kafka `--to` (default `connectKafka`); it connects on the first send. */
  kafka?(url: string, timeout: number): KafkaLike | Promise<KafkaLike>;
}

// Delivery lives in core so the gateway's webhooks share it; these are the names the CLI's sinks use.
export type { DeliveryAttempt as Attempt, DeliverySink as Sink } from "@streamd/core";
export { deliver, webhookSink } from "@streamd/core";

/** Events per page for a paced replay, whose pages must be read faster than they are played. */
const REPLAY_PAGE = 1000;
/** The longest a timer can wait. */
const MAX_WAIT = 2_147_483_647;

/** `events` cut into deliveries of at most `size`, and with `byTime` of one event time each. */
function* batches(events: StreamdEvent[], size: number, byTime: boolean): Generator<StreamdEvent[]> {
  for (let start = 0, end = 0; start < events.length; start = end) {
    const time = events[start]!.timestamp;
    end = start + 1;
    while (end < events.length && end - start < size && (!byTime || events[end]!.timestamp === time)) end++;
    yield events.slice(start, end);
  }
}

/**
 * Waits before each delivery until chain time over `speed` has passed since
 * the first one, so time spent fetching or sending is caught up rather than
 * added. An event without a time waits for nothing; an abort ends the wait.
 */
function pacer(speed: number, signal: AbortSignal): (event: StreamdEvent) => Promise<void> {
  let first: { stamp: bigint; at: number } | undefined;
  return async ({ timestamp: stamp }) => {
    if (stamp === undefined) return;
    first ??= { stamp, at: Date.now() };
    const ms = Number(stamp - first.stamp) / 1000 / speed - (Date.now() - first.at);
    if (ms > 0) await sleep(Math.min(ms, MAX_WAIT), signal).catch(() => {});
  };
}

/**
 * Follows `options.descriptor`, delivering each batch to the webhook, the
 * Redis stream, the NATS subject or the Kafka topic, and resolves to the process exit code: 0 when the signal
 * aborts or a `toVersion` range is done, 1 when a delivery fails past its
 * retries, a broker client cannot be opened, polling gives up, the cursor
 * file cannot be read or written, or the bound is above the head.
 *
 * Delivery is at least once: the cursor file only ever holds a position
 * whose events the destination has acknowledged.
 */
export async function runForward(options: ForwardOptions, io: ForwardIO): Promise<number> {
  let saved: string | undefined;
  try {
    saved = readCursor(options.cursorFile);
  } catch (err) {
    io.error(`streamd: cannot read cursor file: ${message(err)}`);
    return 1;
  }
  if (io.signal.aborted) return 0;
  const { toVersion } = options;
  if (toVersion !== undefined) {
    let head: bigint;
    try {
      head = await io.headVersion();
    } catch (err) {
      io.error(`streamd: cannot read the head version: ${message(err)}`);
      return 1;
    }
    // Catching up is how a bounded run knows it is done, so the bound must be history.
    if (toVersion > head) {
      io.error(`streamd: --to-version ${toVersion} is above the head version ${head}`);
      return 1;
    }
  }

  const { stream, subject, topic } = options;
  let sink: Sink;
  try {
    sink =
      subject !== undefined
        ? natsSink((io.nats ?? connectNats)(options.to), { ...options, subject })
        : topic !== undefined
          ? kafkaSink(await (io.kafka ?? connectKafka)(options.to, options.timeout), {
              ...options,
              topic,
              key: descriptorKey(options.descriptor)!,
            })
          : stream === undefined
            ? webhookSink(options)
            : redisSink(await (io.redis ?? connectRedis)(options.to, options.timeout), { ...options, stream });
  } catch (err) {
    // The client's own errors are not known to leave the URL or password out.
    const name = subject !== undefined ? "NATS" : topic !== undefined ? "Kafka" : "Redis";
    io.error(`streamd: cannot open the ${name} client: ${scrubber(options.to)(message(err))}`);
    return 1;
  }
  // Opening can await a dynamic import, long enough for a SIGINT to land before the listener below.
  if (io.signal.aborted) {
    sink.close?.();
    return 0;
  }
  return new Promise<number>((resolve) => {
    let sub: Subscription | undefined;
    let done = false;

    // The subscription's cursor only moves past a page once its batch callback
    // returns, and every failure path stops the subscription first, so it is
    // safe to persist at any moment.
    const checkpoint = (): boolean => {
      const cursor = sub?.cursor;
      if (cursor === undefined || cursor === saved) return true;
      try {
        writeCursor(options.cursorFile, cursor);
        saved = cursor;
        return true;
      } catch (err) {
        io.error(`streamd: cannot write cursor file: ${message(err)}`);
        return false;
      }
    };
    const finish = (code: number) => {
      if (done) return;
      done = true;
      sub?.unsubscribe();
      sink.close?.();
      io.signal.removeEventListener("abort", onAbort);
      resolve(checkpoint() ? code : 1);
    };
    const onAbort = () => finish(0);
    io.signal.addEventListener("abort", onAbort, { once: true });

    const { fromVersion, fromTime, pollInterval, batchSize, filter, decode, replaySpeed } = options;
    const pageSize = batchSize ?? (replaySpeed === undefined ? undefined : REPLAY_PAGE);
    const pace = replaySpeed === undefined ? undefined : pacer(replaySpeed, io.signal);
    sub = io.client.onBatch(
      options.descriptor,
      async (all) => {
        const events = toVersion === undefined ? all : all.filter((e) => e.version <= toVersion);
        // Sources return whole transactions, so a page can exceed batchSize.
        const size = batchSize ?? events.length;
        let delivered = true;
        try {
          for (const chunk of batches(events, size, pace !== undefined)) {
            await pace?.(chunk[0]!);
            delivered = !io.signal.aborted && await deliver(`[${chunk.map(serializeEvent).join(",")}]`, sink, options.retries, io);
            if (!delivered) break;
          }
        } catch (err) {
          delivered = false;
          io.error(`streamd: ${message(err)}`);
        } finally {
          // Stopping before returning, even on a throw, keeps the poller's cursor
          // on this undelivered page.
          if (!delivered) finish(io.signal.aborted ? 0 : 1);
        }
        if (!delivered) return;
        // Past the bound: stop with the cursor before this page, so a later run
        // beyond the bound redelivers it rather than skipping what follows.
        if (events.length < all.length) return finish(0);
        // The poller moves its cursor past the page once this callback's promise
        // settles, on a microtask; a timer runs after that.
        setTimeout(() => {
          if (!done && !checkpoint()) finish(1);
        }, 0);
      },
      {
        ...(saved !== undefined && { cursor: saved }),
        ...(fromVersion !== undefined && { fromVersion }),
        ...(fromTime !== undefined && { fromTime }),
        ...(pollInterval !== undefined && { pollInterval }),
        ...(pageSize !== undefined && { batchSize: pageSize }),
        ...(decode !== undefined && { decode }),
        ...(filter !== undefined && { where: filterPredicate(filter) }),
        ...(toVersion !== undefined && { onCaughtUp: () => finish(0) }),
        onError: (err) => {
          io.error(`streamd: ${message(err)}`);
          if (!sub?.active) finish(1);
        },
      },
    );
  });
}
