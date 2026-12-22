import { StreamdError, type PageStore } from "@streamd/core";
import { Connection, failure, request } from "./idb.js";

const DATABASE = "streamd-pages";
const STORE = "pages";
const KEY_INDEX = "key";
// Every write keeps the page count here, since count() walks the whole store.
const COUNT_KEY = "count";

// Handlers take `never` so the DOM's own `IDBFactory`, whose handlers take
// specific event types, is assignable without the DOM lib.

/** The parts of an IndexedDB request this store reads. */
export interface IdbRequestLike<T = unknown> {
  result: T;
  error: unknown;
  onsuccess: ((event: never) => void) | null;
  onerror: ((event: never) => void) | null;
}

export interface IdbOpenRequestLike extends IdbRequestLike<IdbDatabaseLike> {
  onupgradeneeded: ((event: never) => void) | null;
}

export interface IdbIndexLike {
  get(key: string): IdbRequestLike<unknown>;
  getKey(key: string): IdbRequestLike<unknown>;
}

export interface IdbObjectStoreLike {
  add(value: unknown): IdbRequestLike<unknown>;
  delete(key: unknown): IdbRequestLike<unknown>;
  get(key: string): IdbRequestLike<unknown>;
  put(value: unknown, key: string): IdbRequestLike<unknown>;
  getAllKeys(query: null, count: number): IdbRequestLike<unknown[]>;
  index(name: string): IdbIndexLike;
  createIndex(name: string, keyPath: string, options: { unique: boolean }): unknown;
}

export interface IdbTransactionLike {
  error: unknown;
  objectStore(name: string): IdbObjectStoreLike;
  oncomplete: ((event: never) => void) | null;
  onabort: ((event: never) => void) | null;
}

export interface IdbDatabaseLike {
  objectStoreNames: { contains(name: string): boolean };
  createObjectStore(name: string, options: { autoIncrement: boolean }): IdbObjectStoreLike;
  transaction(store: string, mode: "readonly" | "readwrite"): IdbTransactionLike;
  close(): void;
  onversionchange: ((event: never) => void) | null;
  onclose: ((event: never) => void) | null;
}

/** The part of `IDBFactory` (the browser's `indexedDB`) this store uses. */
export interface IdbFactoryLike {
  open(name: string, version: number): IdbOpenRequestLike;
}

export interface IndexedDbPageStoreOptions {
  /**
   * Keeps one network's pages from answering another's, since page keys name
   * only the request. Use one per network or source, for example `"mainnet"`.
   */
  namespace: string;
  /** Drop the oldest written past this many pages, across the database (default: no limit). */
  maxEntries?: number;
  /** The IndexedDB factory (default: the global `indexedDB`). */
  indexedDB?: IdbFactoryLike;
}

/** A `PageStore` for `CachingAdapter`, over the browser's IndexedDB. */
export class IndexedDbPageStore implements PageStore {
  private readonly namespace: string;
  private readonly maxEntries?: number;
  private readonly connection: Connection;

  constructor(options: IndexedDbPageStoreOptions) {
    const { namespace, maxEntries, indexedDB } = options ?? {};
    if (typeof namespace !== "string" || namespace === "") {
      throw new StreamdError("IndexedDbPageStore needs a namespace, one per network or source");
    }
    if (maxEntries !== undefined && (!Number.isSafeInteger(maxEntries) || maxEntries < 1)) {
      throw new StreamdError(`Invalid maxEntries: ${String(maxEntries)} (expected a positive integer)`);
    }
    this.namespace = namespace;
    this.maxEntries = maxEntries;
    this.connection = new Connection(DATABASE, indexedDB, (db) => {
      if (!db.objectStoreNames.contains(STORE)) {
        db.createObjectStore(STORE, { autoIncrement: true }).createIndex(KEY_INDEX, KEY_INDEX, { unique: true });
      }
    });
  }

  async get(key: string): Promise<string | undefined> {
    const tx = (await this.connection.open()).transaction(STORE, "readonly");
    const record = await request(tx.objectStore(STORE).index(KEY_INDEX).get(this.scoped(key)), "read");
    const page = (record as { page?: unknown } | undefined)?.page;
    return typeof page === "string" ? page : undefined;
  }

  async set(key: string, page: string): Promise<void> {
    const scoped = this.scoped(key);
    const tx = (await this.connection.open()).transaction(STORE, "readwrite");
    // A quota failure arrives as the transaction's abort, not on any request.
    const done = new Promise<void>((resolve, reject) => {
      tx.oncomplete = () => resolve();
      // A failed request also aborts, and only by then is tx.error set.
      tx.onabort = () => reject(failure("write", tx.error));
    });
    const store = tx.objectStore(STORE);
    const max = this.maxEntries;
    const lookup = store.index(KEY_INDEX).getKey(scoped);
    const counted = store.get(COUNT_KEY);
    counted.onsuccess = () => {
      // Delete then add gives the key a new auto-increment id, so id order is write order.
      if (lookup.result !== undefined) store.delete(lookup.result);
      store.add({ key: scoped, page });
      let rows = (typeof counted.result === "number" ? counted.result : 0) + (lookup.result === undefined ? 1 : 0);
      if (max !== undefined && rows > max) {
        // String keys sort after the numeric ids, so these are pages, oldest first.
        const oldest = store.getAllKeys(null, rows - max);
        oldest.onsuccess = () => {
          for (const id of oldest.result) if (typeof id === "number") store.delete(id);
        };
        rows = max;
      }
      store.put(rows, COUNT_KEY);
    };
    await done;
  }

  private scoped(key: string): string {
    return `${this.namespace}\n${key}`;
  }
}
