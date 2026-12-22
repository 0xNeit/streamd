import {
  StreamdError,
  StreamdNetworkError,
  checkpointedSubscription,
  parseEvent,
  requireEventType,
  serializeEvent,
} from "@streamd/core";
import type {
  Checkpoint,
  CheckpointStore,
  EventAdapter,
  EventDescriptor,
  EventPage,
  FetchOptions,
  StreamdClient,
  StreamdEvent,
  Subscription,
  SubscriptionOptions,
  TransactionEvents,
} from "@streamd/core";
import { Connection, failure, request } from "./idb.js";
import type { IdbFactoryLike, IdbRequestLike } from "./pages.js";

const EVENTS = "events";
const META = "meta";
const EDGE_KEY = "edge";
/** Counts `clear()` calls, so a subscription begun before one can tell. */
const GENERATION_KEY = "generation";
const CURSOR_PREFIX = "cursor:";
const TYPE_INDEX = "type";
const STRUCT_INDEX = "struct";
const DEFAULT_LIMIT = 25;
const U64_MAX = 2n ** 64n - 1n;
const CURSOR = /^(\d{1,20}):(-1|\d+)$/;

type Key = string | number | readonly Key[];
/** Sorts after every string and number, as arrays do in IndexedDB. */
const LAST: Key = [];

/** The part of the `IDBKeyRange` constructor this store uses. */
export interface IdbKeyRangeLike {
  bound(lower: unknown, upper: unknown, lowerOpen?: boolean, upperOpen?: boolean): unknown;
}

export interface IndexedDbEventStoreOptions {
  /** Names the database, so one network's events never mix with another's, for example `"mainnet"`. */
  namespace: string;
  /** The IndexedDB factory (default: the global `indexedDB`). */
  indexedDB?: IdbFactoryLike;
  /** The key range constructor that goes with it (default: the global `IDBKeyRange`). */
  IDBKeyRange?: IdbKeyRangeLike;
}

interface Row {
  /** Zero-padded, since IndexedDB has no bigint keys. */
  version: string;
  eventIndex: number;
  type: string;
  /** `type` without its type arguments. */
  struct: string;
  event: string;
}

// What this file calls beyond the page store's types. Kept apart so that a
// factory written against those public types still satisfies them.
interface Source {
  getAll(range: unknown, count?: number): IdbRequestLike<Row[]>;
}
interface Store extends Source {
  put(value: unknown, key?: string): IdbRequestLike;
  get(key: string): IdbRequestLike;
  delete(range: unknown): IdbRequestLike;
  clear(): IdbRequestLike;
  index(name: string): Source;
  createIndex(name: string, keyPath: string[]): unknown;
  openCursor(range: null, direction: "next" | "prev"): IdbRequestLike<{ value: Row } | null>;
}
interface Transaction {
  error: unknown;
  objectStore(name: string): Store;
  oncomplete: (() => void) | null;
  onabort: (() => void) | null;
}
interface Database {
  createObjectStore(name: string, options?: { keyPath: string[] }): Store;
  transaction(stores: string[], mode: "readonly" | "readwrite"): Transaction;
}

function versionKey(version: unknown): string {
  if (typeof version !== "bigint" || version < 0n || version > U64_MAX) {
    throw new StreamdError(`Not a valid version: ${String(version)} (expected a u64 bigint)`);
  }
  return version.toString().padStart(20, "0");
}

const generationOf = (stored: unknown): number => (typeof stored === "number" ? stored : 0);

const structOf = (type: string): string => type.split("<", 1)[0]!;

function rowOf(event: StreamdEvent): Row {
  const { type, version, eventIndex } = event;
  if (typeof type !== "string" || type === "") throw new StreamdError("A stored event needs a type");
  if (!Number.isSafeInteger(eventIndex) || eventIndex < 0) throw new StreamdError(`Not a valid eventIndex: ${String(eventIndex)}`);
  return { version: versionKey(version), eventIndex, type, struct: structOf(type), event: serializeEvent(event) };
}

function requireName(name: unknown): string {
  if (typeof name !== "string" || name === "") throw new StreamdError("A cursor needs a non-empty name");
  return CURSOR_PREFIX + name;
}

/**
 * Events in the browser's IndexedDB, keyed on `(version, eventIndex)`, with
 * named cursors saved in the same transaction. Read them back through
 * `IndexedDbStoreAdapter`.
 */
export class IndexedDbEventStore implements CheckpointStore {
  private readonly connection: Connection;
  private readonly ranges?: IdbKeyRangeLike;

  constructor(options: IndexedDbEventStoreOptions) {
    const { namespace, indexedDB, IDBKeyRange } = options ?? {};
    if (typeof namespace !== "string" || namespace === "") {
      throw new StreamdError("IndexedDbEventStore needs a namespace, one per network or source");
    }
    this.connection = new Connection(`streamd-events-${namespace}`, indexedDB, (created) => {
      const db = created as unknown as Database;
      const events = db.createObjectStore(EVENTS, { keyPath: ["version", "eventIndex"] });
      events.createIndex(TYPE_INDEX, ["type", "version", "eventIndex"]);
      events.createIndex(STRUCT_INDEX, ["struct", "version", "eventIndex"]);
      db.createObjectStore(META);
    });
    this.ranges = IDBKeyRange ?? (globalThis as { IDBKeyRange?: IdbKeyRangeLike }).IDBKeyRange;
  }

  /**
   * Upserts `events` and, given a checkpoint, saves its cursor, in one
   * transaction: either everything lands or nothing does. A write past the
   * origin's storage quota rejects with a `StreamdError` naming the quota.
   */
  async write(events: readonly StreamdEvent[], checkpoint?: Checkpoint): Promise<void> {
    return this.writeSince(undefined, events, checkpoint);
  }

  /** @internal `write`, refused once `clear()` has run since `generation()` answered `generation`. */
  async writeSince(generation: number | undefined, events: readonly StreamdEvent[], checkpoint?: Checkpoint): Promise<void> {
    // Checked before the transaction opens, so a bad event writes nothing.
    const rows = events.map(rowOf);
    const name = checkpoint === undefined ? undefined : requireName(checkpoint.name);
    const cursor = checkpoint?.cursor;
    if (cursor !== undefined && typeof cursor !== "string") {
      throw new StreamdError("A checkpoint cursor must be a string or undefined");
    }
    let cleared = false;
    await this.update((tx) => {
      const meta = tx.objectStore(META);
      const put = () => {
        for (const row of rows) tx.objectStore(EVENTS).put(row);
        if (name !== undefined && cursor !== undefined) meta.put(cursor, name);
      };
      if (generation === undefined) return put();
      const current = meta.get(GENERATION_KEY);
      current.onsuccess = () => {
        cleared = generationOf(current.result) !== generation;
        if (!cleared) put();
      };
    });
    if (cleared) throw new StreamdError("The store was cleared; call storeEvents again to start over");
  }

  /** @internal Changes with every `clear()`, in any tab. */
  async generation(): Promise<number> {
    return generationOf(await this.read((tx) => request(tx.objectStore(META).get(GENERATION_KEY), "read")));
  }

  /** The cursor saved under `name`, or `undefined`. */
  async readCursor(name: string): Promise<string | undefined> {
    const key = requireName(name);
    const cursor = await this.read((tx) => request(tx.objectStore(META).get(key), "read"));
    return typeof cursor === "string" ? cursor : undefined;
  }

  /**
   * Deletes every event below `beforeVersion` and records that edge, so a read
   * below it fails instead of returning a short history. Saved cursors stay,
   * and the edge never goes down.
   */
  async prune(options: { beforeVersion: bigint }): Promise<void> {
    const key = versionKey(options?.beforeVersion);
    // [""] sorts before every row, whose version is never empty.
    const below = this.range([""], [key], false, true);
    await this.update((tx) => {
      tx.objectStore(EVENTS).delete(below);
      const meta = tx.objectStore(META);
      const edge = meta.get(EDGE_KEY);
      edge.onsuccess = () => {
        if (!(typeof edge.result === "string" && edge.result >= key)) meta.put(key, EDGE_KEY);
      };
    });
  }

  /**
   * Forgets everything stored: events, cursors and the pruned edge, for
   * example on sign-out. A `storeEvents` subscription begun before it, in any
   * tab, writes nothing more: its next batch fails and ends it.
   */
  async clear(): Promise<void> {
    await this.update((tx) => {
      const meta = tx.objectStore(META);
      const current = meta.get(GENERATION_KEY);
      current.onsuccess = () => {
        tx.objectStore(EVENTS).clear();
        meta.clear();
        meta.put(generationOf(current.result) + 1, GENERATION_KEY);
      };
    });
  }

  /** @internal Rows after `after` and up to `to`, matching any of `types`, at most `count`, with the pruned edge. */
  async select(
    types: readonly string[] | undefined,
    after: readonly [string, number],
    to: string | undefined,
    count: number,
    check: (edge: bigint) => void,
  ): Promise<Row[]> {
    // IndexedDB takes counts as unsigned 32-bit integers.
    const most = Math.min(count, 2 ** 32 - 1);
    return this.read(async (tx) => {
      const store = tx.objectStore(EVENTS);
      const upper: Key[] = to === undefined ? [LAST] : [to, LAST];
      // Every request goes out before the first await, which could otherwise end the transaction.
      const edge = request(tx.objectStore(META).get(EDGE_KEY), "read");
      const reads =
        types === undefined
          ? [request(store.getAll(this.range(after, upper, true), most), "read")]
          : types.map((type) => {
              // A type written without type arguments also matches its struct with any.
              const index = store.index(type.includes("<") ? TYPE_INDEX : STRUCT_INDEX);
              return request(index.getAll(this.range([type, ...after], [type, ...upper], true), most), "read");
            });
      const [pruned, ...found] = await Promise.all([edge, ...reads]);
      check(typeof pruned === "string" ? BigInt(pruned) : 0n);
      // Two listed types can overlap, as `T` and `T<u64>` do, so a row can come back twice.
      const rows = new Map((found as Row[][]).flat().map((row) => [`${row.version}:${row.eventIndex}`, row]));
      return [...rows.values()]
        .sort((a, b) => (a.version === b.version ? a.eventIndex - b.eventIndex : a.version < b.version ? -1 : 1))
        .slice(0, count);
    });
  }

  /** @internal The lowest or highest stored version, never below the pruned edge. */
  async bound(direction: "next" | "prev"): Promise<bigint> {
    return this.read(async (tx) => {
      const edge = request(tx.objectStore(META).get(EDGE_KEY), "read");
      const row = request(tx.objectStore(EVENTS).openCursor(null, direction), "read");
      const stored = BigInt((await row)?.value.version ?? 0);
      const pruned = await edge;
      const floor = typeof pruned === "string" ? BigInt(pruned) : 0n;
      return stored > floor ? stored : floor;
    });
  }

  private range(lower: unknown, upper: unknown, lowerOpen = false, upperOpen = false): unknown {
    if (this.ranges === undefined) throw new StreamdError("IndexedDB is not available here");
    return this.ranges.bound(lower, upper, lowerOpen, upperOpen);
  }

  private async read<T>(run: (tx: Transaction) => Promise<T>): Promise<T> {
    return run(((await this.connection.open()) as unknown as Database).transaction([EVENTS, META], "readonly"));
  }

  private async update(run: (tx: Transaction) => void): Promise<void> {
    const tx = ((await this.connection.open()) as unknown as Database).transaction([EVENTS, META], "readwrite");
    // A quota failure arrives as the transaction's abort, not on any request.
    const done = new Promise<void>((resolve, reject) => {
      tx.oncomplete = () => resolve();
      tx.onabort = () => reject(failure("write", tx.error));
    });
    run(tx);
    await done;
  }
}

function parseCursor(cursor: string): readonly [bigint, number] {
  const match = typeof cursor === "string" ? CURSOR.exec(cursor) : null;
  const eventIndex = Number(match?.[2]);
  if (match === null || !Number.isSafeInteger(eventIndex)) {
    throw new StreamdError(`Not a cursor this adapter issued: ${String(cursor)}`);
  }
  return [BigInt(match[1]!), eventIndex];
}

function count(value: number | undefined, label: string, fallback: number): number {
  if (value === undefined) return fallback;
  if (!Number.isSafeInteger(value) || value < 0) throw new StreamdError(`Not a valid ${label}: ${value}`);
  return value;
}

/**
 * Serves the events an `IndexedDbEventStore` holds, as an `EventAdapter`, so
 * a client can query and follow them offline. It answers only what the
 * store's subscriptions caught, and only `module` descriptors.
 */
export class IndexedDbStoreAdapter implements EventAdapter {
  constructor(private readonly store: IndexedDbEventStore) {
    if (!(store instanceof IndexedDbEventStore)) throw new StreamdError("IndexedDbStoreAdapter needs an IndexedDbEventStore");
  }

  /** The highest stored version, never below the pruned edge; `0n` for an empty store. */
  async getHeadVersion(): Promise<bigint> {
    return this.store.bound("prev");
  }

  /** The lowest readable version: the lowest stored, or the pruned edge if that is higher. */
  async getEarliestVersion(): Promise<bigint> {
    return this.store.bound("next");
  }

  async fetchEvents(descriptor: EventDescriptor, options: FetchOptions = {}): Promise<EventPage> {
    if (descriptor?.kind !== "module") {
      throw new StreamdError(`IndexedDbStoreAdapter serves module descriptors only, not ${String((descriptor as { kind?: unknown } | null)?.kind)}`);
    }
    const listed = Array.isArray(descriptor.eventType) ? (descriptor.eventType as string[]) : [descriptor.eventType as string];
    if (listed.length === 0) throw new StreamdError("Module descriptor requires at least one eventType");
    const types = [...new Set(listed.map(requireEventType))];
    const { cursor, fromVersion, toVersion } = options;
    const limit = count(options.limit, "limit", DEFAULT_LIMIT);
    const offset = cursor === undefined ? count(options.offset, "offset", 0) : 0;
    // Without a start it is the oldest version kept, which reading from 0 finds.
    let [version, eventIndex] = cursor !== undefined ? parseCursor(cursor) : [fromVersion ?? 0n, -1];
    // One row past the page says whether another is waiting.
    const rows = await this.store.select(
      types,
      [versionKey(version), eventIndex],
      toVersion === undefined ? undefined : versionKey(toVersion),
      offset + limit + 1,
      (edge) => {
        if (cursor === undefined && fromVersion === undefined) version = edge;
        // A cursor just below the edge fails too: that version's later events may be gone.
        if (version < edge || (toVersion !== undefined && toVersion < edge)) throw pruned(edge);
      },
    );
    const page = rows.slice(offset, offset + limit);
    const last = page.at(-1);
    const events = page.map((row) => parseEvent(row.event));
    if (options.orderBy === "desc") events.reverse();
    return {
      events,
      nextCursor: last === undefined ? `${version}:${eventIndex}` : `${BigInt(last.version)}:${last.eventIndex}`,
      hasMore: limit > 0 && rows.length > offset + limit,
      // No throughVersion: another tab may still add rows below the cursor.
    };
  }

  /** Every stored event at `version`, in transaction order; `undefined` when none is stored, a 410 below the pruned edge. */
  async getTransactionEventsByVersion(version: bigint): Promise<TransactionEvents | undefined> {
    const key = versionKey(version);
    const rows = await this.store.select(undefined, [key, -1], key, Number.MAX_SAFE_INTEGER, (edge) => {
      if (version < edge) throw pruned(edge);
    });
    if (rows.length === 0) return undefined;
    // A store keeps no status, so even a failed transaction's stored fee statement reads as a success.
    return { version, success: true, vmStatus: "", events: rows.map((row) => parseEvent(row.event)) };
  }
}

function pruned(edge: bigint): StreamdNetworkError {
  return new StreamdNetworkError(`Version pruned from this store; the oldest kept is ${edge}`, 410);
}

export interface StoreEventsOptions extends SubscriptionOptions {
  /** The name the subscription's cursor is saved under, so a reload resumes from it. */
  name: string;
}

/**
 * An `onBatch` subscription writing each batch to `store` together with the
 * subscription's cursor. It resumes from the cursor saved under
 * `options.name` unless `options.cursor` is given. The cursor is also saved on
 * first catching up, which fixes a head start before any event matches. A
 * failed write, a full quota included, reaches `onError` and ends the
 * subscription before its cursor moves past the batch; start it again to
 * retry. `resource` and `object` changes are refused, since the adapter could
 * only serve them back as events.
 */
export async function storeEvents(
  client: StreamdClient,
  store: IndexedDbEventStore,
  descriptor: EventDescriptor,
  options: StoreEventsOptions,
): Promise<Subscription> {
  const { name, ...listener } = options ?? {};
  requireName(name);
  if (descriptor?.kind === "resource" || descriptor?.kind === "object") {
    throw new StreamdError(`IndexedDbEventStore keeps events, so it cannot store ${descriptor.kind} changes`);
  }
  // Read before the cursor, so a clear in between refuses the writes rather than hiding what it deleted.
  const generation = await store.generation();
  const write = (events: readonly StreamdEvent[], checkpoint?: Checkpoint) => store.writeSince(generation, events, checkpoint);
  return checkpointedSubscription(
    { readCursor: (saved) => store.readCursor(saved), write },
    name,
    listener,
    write,
    (deliver, resolved) => client.onBatch(descriptor, deliver, resolved),
  );
}
