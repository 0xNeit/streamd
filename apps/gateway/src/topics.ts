import { StreamdNetworkError, descriptorKey, eventId, parseEvent, redactSecrets, serializeEvent } from "@streamd/core";
import type { EventDescriptor, StreamdClient, Subscription } from "@streamd/core";
import type { SavedTopic, TopicHistory } from "./history.js";

/** One event as a topic holds it: its place in the topic and its `serializeEvent` line. */
export interface Entry {
  seq: number;
  line: string;
}

/** A stream following a topic. Neither method may throw. */
export interface Subscriber {
  deliver(entries: readonly Entry[]): void;
  /** The topic stopped for good, its poller having given up. */
  end(message: string): void;
}

export interface TopicStatus {
  descriptor: EventDescriptor;
  clients: number;
  lastEventId: string;
  buffered: number;
}

export interface TopicsOptions {
  client: StreamdClient;
  maxTopics: number;
  /** Events kept per topic for resuming streams and topic cursors. */
  buffer: number;
  /** How long, in ms, a topic outlives its last client or topic-cursor read. */
  linger: number;
  pollInterval?: number;
  batchSize?: number;
  /** Keeps topics across a restart, and more of their events than `buffer`. */
  history?: TopicHistory;
  onError?: (error: Error, descriptor: EventDescriptor) => void;
}

/**
 * One descriptor's live walk from the head, shared by every client on it.
 * Event ids are `<epoch>:<seq>`: the epoch is new each time the topic starts
 * afresh, so an id from an earlier run of the same descriptor is never taken as
 * held. A topic reopened from the history keeps its epoch and numbering.
 */
export class Topic {
  readonly epoch: string;
  readonly subscribers = new Set<Subscriber>();
  seq: number;
  /** Every entry above this seq is still in memory. */
  private floor: number;
  private readonly entries: Entry[] = [];
  subscription?: Subscription;
  timer?: ReturnType<typeof setTimeout>;
  /** Ids of the events held that the walk, reopened behind them, has still to read again. */
  readonly repeats: Set<string>;
  /** The cursor it was reopened at. */
  readonly from?: string;

  constructor(
    readonly key: string,
    readonly descriptor: EventDescriptor,
    private readonly buffer: number,
    private readonly history?: TopicHistory,
    saved?: SavedTopic,
  ) {
    this.epoch = saved?.epoch ?? crypto.randomUUID().slice(0, 8);
    this.seq = this.floor = saved?.seq ?? 0;
    this.from = saved?.cursor;
    this.repeats = new Set(saved?.repeats.map((line) => eventId(parseEvent(line))));
  }

  id(seq: number): string {
    return `${this.epoch}:${seq}`;
  }

  /** Where `id` is in the topic, or `undefined` when what follows it is no longer all held. */
  position(id: string): number | undefined {
    const match = /^([0-9a-f]{8}):(\d{1,15})$/.exec(id);
    if (match === null || match[1] !== this.epoch) return undefined;
    const seq = Number(match[2]);
    return seq <= this.seq && this.holds(seq) ? seq : undefined;
  }

  private holds(seq: number): boolean {
    return seq >= this.floor || (this.history !== undefined && seq >= this.history.floor(this.key, this.seq));
  }

  /** At most `limit` entries after `seq`, or `undefined` when they are no longer all held. */
  read(seq: number, limit: number): Entry[] | undefined {
    if (!this.holds(seq)) return undefined;
    if (seq < this.floor) return this.history!.read(this.key, seq, limit);
    const start = this.entries.length - (this.seq - seq);
    return this.entries.slice(start, start + limit);
  }

  /** Numbers and holds `lines`, evicting the oldest past `buffer`, and returns the new entries; nothing changes if they cannot be saved. */
  add(lines: readonly string[]): Entry[] {
    const added = lines.map((line, i) => ({ seq: this.seq + i + 1, line }));
    if (added.length > 0) this.history?.append(this.key, this.epoch, added);
    this.seq += added.length;
    this.entries.push(...added);
    // ponytail: shift is O(buffer) per evicted event; a ring index if buffers grow large.
    while (this.entries.length > this.buffer) this.floor = this.entries.shift()!.seq;
    return added;
  }

  /** Whether it can be reopened, with its ids, once it ends. */
  get kept(): boolean {
    return this.history !== undefined;
  }

  get buffered(): number {
    return this.entries.length;
  }
}

export function describe(error: Error): string {
  return error.cause instanceof Error ? `${error.message}: ${error.cause.message}` : error.message;
}

/** The gateway's topics: at most `maxTopics` live walks, keyed by descriptor value. */
export class Topics {
  private readonly topics = new Map<string, Topic>();
  private readonly saver?: ReturnType<typeof setInterval>;
  /** Why a topic the history can reopen last ended, until it reads again. */
  private readonly failures = new Map<string, string>();

  constructor(private readonly options: TopicsOptions) {
    if (options.history === undefined) return;
    const { history } = options;
    this.saver = setInterval(() => {
      // A quiet topic's position moves with no event, and a crash should not cost it.
      this.topics.forEach((topic) => this.checkpoint(topic));
      try {
        history.sweep(this.topics.keys());
      } catch {
        // Old rows cost only space, and the next tick tries again.
      }
    }, history.saveInterval);
    this.saver.unref?.();
  }

  /** The running topic on `descriptor`, if any. */
  get(descriptor: EventDescriptor): Topic | undefined {
    const key = descriptorKey(descriptor);
    return key === undefined ? undefined : this.topics.get(key);
  }

  /**
   * The topic on `descriptor`, started when there is none: where the history
   * left it, else at the head. A new topic with no client stops after
   * `linger`, as an idle one does.
   */
  open(descriptor: EventDescriptor): Topic {
    const existing = this.get(descriptor);
    if (existing !== undefined) return existing;
    if (this.topics.size >= this.options.maxTopics) {
      throw new StreamdNetworkError(`The gateway follows at most ${this.options.maxTopics} descriptors`, 503);
    }
    const key = descriptorKey(descriptor)!;
    const { client, pollInterval, batchSize, onError, history } = this.options;
    const saved = history?.load(key);
    const topic = new Topic(key, descriptor, this.options.buffer, history, saved);
    topic.subscription = client.onBatch(
      descriptor,
      (events) => {
        let added: Entry[];
        try {
          added = topic.add(events.filter((event) => !topic.repeats.has(eventId(event))).map(serializeEvent));
        } catch (err) {
          // An id sent for an event that was not saved could name another one after a restart.
          onError?.(err instanceof Error ? err : new Error(String(err)), descriptor);
          this.end(topic, "The gateway could not save this topic's events");
          return;
        }
        // Only once the page is saved, so a failed one leaves the position telling the truth.
        for (const event of events) topic.repeats.delete(eventId(event));
        this.failures.delete(key);
        if (added.length > 0) for (const subscriber of topic.subscribers) subscriber.deliver(added);
        // The poller moves its cursor past the page once this returns, on a microtask.
        if (history !== undefined) setTimeout(() => this.checkpoint(topic), 0);
      },
      {
        pollInterval,
        batchSize,
        ...(saved !== undefined && { cursor: saved.cursor }),
        onCaughtUp: () => {
          this.failures.delete(key);
          this.checkpoint(topic);
        },
        onError: (error) => {
          onError?.(error, descriptor);
          if (topic.subscription?.active !== false) return;
          this.end(topic, redactSecrets(describe(error)));
          // The node pruned the saved position, so reopening there would fail for good.
          if (error.cause instanceof StreamdNetworkError && error.cause.statusCode === 410) this.saving(topic, () => history?.forget(key));
        },
      },
    );
    this.topics.set(key, topic);
    this.idle(topic);
    return topic;
  }

  /**
   * Why `topic` last ended, while reopening it has not worked yet. A reader by
   * cursor sees no stream end, so without this it would read nothing for ever.
   */
  failure(topic: Topic): string | undefined {
    // A walk past where it was reopened is reading again, even through pages that hold no event.
    if (topic.subscription?.cursor !== topic.from) this.failures.delete(topic.key);
    return this.failures.get(topic.key);
  }

  /** The running topic, or one the history can reopen; never a fresh one. */
  reopen(descriptor: EventDescriptor): Topic | undefined {
    const running = this.get(descriptor);
    if (running !== undefined || this.options.history === undefined) return running;
    const key = descriptorKey(descriptor);
    return key !== undefined && this.options.history.load(key) !== undefined ? this.open(descriptor) : undefined;
  }

  /** Saves the position with the events it covers: all but `repeats`, which are always the last ones. */
  private checkpoint(topic: Topic): void {
    const { history } = this.options;
    const cursor = topic.subscription?.cursor;
    if (history === undefined || cursor === undefined || this.topics.get(topic.key) !== topic) return;
    this.saving(topic, () => history.checkpoint(topic.key, topic.epoch, cursor, topic.seq - topic.repeats.size));
  }

  /** A position that cannot be saved is reported, not fatal: the events are, and are skipped when read again. */
  private saving(topic: Topic, write: () => void): void {
    try {
      write();
    } catch (err) {
      this.options.onError?.(err instanceof Error ? err : new Error(String(err)), topic.descriptor);
    }
  }

  join(topic: Topic, subscriber: Subscriber): void {
    clearTimeout(topic.timer);
    topic.timer = undefined;
    topic.subscribers.add(subscriber);
  }

  leave(topic: Topic, subscriber: Subscriber): void {
    topic.subscribers.delete(subscriber);
    this.idle(topic);
  }

  /** Restarts an idle topic's linger, as a topic-cursor read does. */
  touch(topic: Topic): void {
    this.idle(topic);
  }

  private idle(topic: Topic): void {
    if (topic.subscribers.size > 0 || this.topics.get(topic.key) !== topic) return;
    clearTimeout(topic.timer);
    topic.timer = setTimeout(() => this.stop(topic), this.options.linger);
  }

  private stop(topic: Topic): void {
    clearTimeout(topic.timer);
    this.checkpoint(topic);
    topic.subscription?.unsubscribe();
    if (this.topics.get(topic.key) === topic) this.topics.delete(topic.key);
  }

  private end(topic: Topic, message: string): void {
    this.stop(topic);
    if (this.options.history !== undefined) {
      this.failures.delete(topic.key);
      this.failures.set(topic.key, message);
      if (this.failures.size > this.options.maxTopics) this.failures.delete(this.failures.keys().next().value!);
    }
    for (const subscriber of topic.subscribers) subscriber.end(message);
    topic.subscribers.clear();
  }

  status(): TopicStatus[] {
    return [...this.topics.values()].map((topic) => ({
      descriptor: topic.descriptor,
      clients: topic.subscribers.size,
      lastEventId: topic.id(topic.seq),
      buffered: topic.buffered,
    }));
  }

  get size(): number {
    return this.topics.size;
  }

  /** Stops every topic; their subscribers are the caller's to close. */
  close(): void {
    clearInterval(this.saver);
    for (const topic of [...this.topics.values()]) this.stop(topic);
  }
}
