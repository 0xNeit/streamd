import { StreamdError } from "@streamd/core";
import type { IdbDatabaseLike, IdbFactoryLike, IdbRequestLike } from "./pages.js";

const VERSION = 1;

export function failure(what: string, error: unknown): StreamdError {
  const name = (error as { name?: unknown } | null)?.name;
  if (name === "QuotaExceededError") {
    return new StreamdError(`IndexedDB ${what} failed: the origin's storage quota is exhausted`, { cause: error });
  }
  return new StreamdError(`IndexedDB ${what} failed`, { cause: error });
}

export function request<T>(req: IdbRequestLike<T>, what: string): Promise<T> {
  return new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(failure(what, req.error));
  });
}

/** One database, opened on first use, and again after a failure or another tab closing it. */
export class Connection {
  private readonly factory?: IdbFactoryLike;
  private db?: Promise<IdbDatabaseLike>;

  constructor(
    private readonly name: string,
    factory: IdbFactoryLike | undefined,
    private readonly create: (db: IdbDatabaseLike) => void,
  ) {
    if (factory !== undefined && typeof factory?.open !== "function") {
      throw new StreamdError("Expected an IndexedDB factory with open()");
    }
    // Resolved here but checked on use, so a store built during server rendering throws nothing.
    this.factory = factory ?? (globalThis as { indexedDB?: IdbFactoryLike }).indexedDB;
  }

  open(): Promise<IdbDatabaseLike> {
    this.db ??= this.openDatabase().then(
      (db) => {
        // Another tab upgrading the database waits until every connection closes.
        db.onversionchange = () => {
          db.close();
          this.db = undefined;
        };
        db.onclose = () => {
          this.db = undefined;
        };
        return db;
      },
      (err: unknown) => {
        this.db = undefined;
        throw err;
      },
    );
    return this.db;
  }

  private openDatabase(): Promise<IdbDatabaseLike> {
    const { factory } = this;
    if (factory === undefined) return Promise.reject(new StreamdError("IndexedDB is not available here"));
    return new Promise((resolve, reject) => {
      const req = factory.open(this.name, VERSION);
      req.onupgradeneeded = () => this.create(req.result);
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(failure("open", req.error));
    });
  }
}
